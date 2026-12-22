"""Public typing probes for workflow actors, DAG wiring, loops, and run boundaries.

Both pinned checkers run this file under ``tests/typeprobe``'s strict
configuration. Clean lines stay clean, and every ``MUST_ERROR(rules...)``
marker names a wrong-shape call that must fail on each checker with one of
its declared rule ids.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, assert_type

import asyncpg
from pydantic import BaseModel

from taskq import ItemOutcomes, JobContext, JobId
from taskq.testing import JobContext as TestingJobContext
from taskq.workflows import (
    CompiledWorkflow,
    Done,
    FlowRunner,
    Promise,
    Refine,
    RouteArm,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowRunResult,
    build,
    gather,
    loop,
    map_source,
    route,
    run,
    step,
)
from taskq.workflows.api import WorkflowActor


class Ingest(BaseModel):
    doc_id: str


class OtherPayload(BaseModel):
    other: str


class Report(BaseModel):
    ref: str


class Config(BaseModel):
    key: str


class Deps(BaseModel):
    label: str


class Carry(BaseModel):
    n: int = 0


class ImageItem(BaseModel):
    doc_id: str


class AudioItem(BaseModel):
    doc_id: str


app = WorkflowApp()


# ── actors: inferred payload and result, direct calls, erased handles ───


@app.actor
async def bare_actor(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


@app.actor(queue="cpu", max_attempts=2)
async def options_actor(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


@app.actor()
async def zero_arg_actor(ctx: StepContext) -> Report:
    return Report(ref="zero")


@app.actor()
async def multi_arg_actor(ctx: StepContext, count: int, label: str) -> Report:
    return Report(ref=f"{label}:{count}")


@app.actor()
async def non_model_actor(ctx: StepContext, doc_id: str) -> Report:
    return Report(ref=doc_id)


@app.actor()
async def deps_actor(ctx: StepContext, params: Ingest, deps: Deps) -> Report:
    return Report(ref=f"{params.doc_id}:{deps.label}")


@app.actor()
async def config_actor(ctx: StepContext, params: Ingest) -> Config:
    return Config(key=params.doc_id)


def expects_ingest_fn(fn: Callable[[StepContext, Ingest], Awaitable[Report]]) -> None:
    _ = fn


def expects_zero_arg_fn(fn: Callable[[StepContext], Awaitable[Report]]) -> None:
    _ = fn


def expects_multi_arg_fn(fn: Callable[[StepContext, int, str], Awaitable[Report]]) -> None:
    _ = fn


def expects_non_model_fn(fn: Callable[[StepContext, str], Awaitable[Report]]) -> None:
    _ = fn


def expects_deps_fn(fn: Callable[[StepContext, Ingest, Deps], Awaitable[Report]]) -> None:
    _ = fn


def expects_config_fn(fn: Callable[[StepContext, Ingest], Awaitable[Config]]) -> None:
    _ = fn


def actor_decorator_infers_payload_and_result() -> None:
    assert_type(zero_arg_actor, WorkflowActor[[], Report])
    expects_ingest_fn(bare_actor.fn)
    expects_ingest_fn(options_actor.fn)
    expects_zero_arg_fn(zero_arg_actor.fn)
    expects_multi_arg_fn(multi_arg_actor.fn)
    expects_non_model_fn(non_model_actor.fn)
    expects_deps_fn(deps_actor.fn)
    expects_config_fn(config_actor.fn)


async def direct_call_preserves_only_the_result_type(ctx: StepContext) -> None:
    assert_type(await bare_actor(ctx, Ingest(doc_id="d")), Report)
    assert_type(await options_actor(ctx, Ingest(doc_id="d")), Report)
    assert_type(await zero_arg_actor(ctx), Report)
    assert_type(await multi_arg_actor(ctx, 1, "one"), Report)
    assert_type(await non_model_actor(ctx, "d"), Report)
    assert_type(await deps_actor(ctx, Ingest(doc_id="d"), Deps(label="deps")), Report)
    assert_type(await config_actor(ctx, Ingest(doc_id="d")), Config)
    assert_type(await bare_actor(ctx, "wrong payload", 42), Report)
    assert_type(await bare_actor(ctx), Report)


async def actor_fn_payload_mismatches_are_rejected(ctx: StepContext) -> None:
    await options_actor.fn(
        ctx, OtherPayload(other="wrong")
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): options preserve Ingest
    await multi_arg_actor.fn(
        ctx, "not an int", 42
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): multi-arg actors preserve each payload
    await non_model_actor.fn(
        ctx, Ingest(doc_id="wrong")
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): non-model actors preserve str
    await deps_actor.fn(
        ctx, Ingest(doc_id="d"), OtherPayload(other="wrong")
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): deps actors preserve Deps


async def direct_call_rejects_keyword_arguments(ctx: StepContext) -> None:
    await bare_actor(
        ctx, params=Ingest(doc_id="d")
    )  # MUST_ERROR(reportCallIssue, unknown-argument): the actor call is positional-only


def erased_handle_accepts_concrete_actors(handle: WorkflowActor[..., object]) -> None:
    _ = handle


def erased_handle_spelling_accepts_concrete_handles() -> None:
    erased_handle_accepts_concrete_actors(bare_actor)
    erased_handle_accepts_concrete_actors(config_actor)


def other_payload_actor(handle: WorkflowActor[[OtherPayload], Report]) -> None:
    _ = handle


def any_params_report_actor(handle: WorkflowActor[..., Report]) -> None:
    _ = handle


def any_params_config_actor(handle: WorkflowActor[..., Config]) -> None:
    _ = handle


def actor_handles_carry_their_result_across_the_erased_spelling() -> None:
    any_params_report_actor(bare_actor)
    any_params_report_actor(options_actor)
    any_params_report_actor(zero_arg_actor)
    any_params_report_actor(multi_arg_actor)
    any_params_report_actor(non_model_actor)
    any_params_report_actor(deps_actor)
    any_params_config_actor(config_actor)


def actor_handle_specialization_is_checked() -> None:
    other_payload_actor(
        bare_actor
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Ingest is not OtherPayload
    any_params_report_actor(
        config_actor
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Config is not Report


# ── DAG wiring: step, map_source, RouteArm/route, gather, build ─────────


async def list_source(ctx: StepContext) -> list[Ingest]:
    return [Ingest(doc_id="d")]


async def media_source(ctx: StepContext) -> list[ImageItem | AudioItem]:
    return [ImageItem(doc_id="d")]


@app.actor()
async def image_arm_actor(ctx: StepContext, item: ImageItem) -> Report:
    return Report(ref=item.doc_id)


@app.actor()
async def audio_arm_actor(ctx: StepContext, item: AudioItem) -> Config:
    return Config(key=item.doc_id)


@app.workflow("public_typing_actor_flow")
def public_typing_actor_flow() -> Promise[Report]:
    return build(step(bare_actor, Ingest(doc_id="d"), key="ingest"))


def step_preserves_actor_result() -> None:
    wired = step(bare_actor, Ingest(doc_id="d"))
    assert_type(wired, Promise[Report])


def map_source_preserves_actor_result() -> None:
    source = step(list_source, key="source")
    mapped = map_source(source, bare_actor)
    assert_type(mapped, Promise[list[Report]])


def actor_route_arms_preserve_their_result_union() -> None:
    arm = RouteArm(body=image_arm_actor)
    assert_type(arm, RouteArm[Report])
    routed = route(
        step(media_source, key="media"),
        {
            ImageItem: RouteArm(body=image_arm_actor),
            AudioItem: RouteArm(body=audio_arm_actor),
        },
    )
    assert_type(routed, Promise[list[Report | Config]])
    bare_routed = route(
        step(media_source, key="bare_media"),
        {
            ImageItem: image_arm_actor,
            AudioItem: audio_arm_actor,
        },
    )
    assert_type(bare_routed, Promise[list[Report | Config]])
    mapped = map_source(
        step(media_source, key="mapped_media"),
        {
            ImageItem: RouteArm(body=image_arm_actor),
            AudioItem: RouteArm(body=audio_arm_actor),
        },
    )
    assert_type(mapped, Promise[list[Report | Config]])
    mixed_routed = route(
        step(media_source, key="mixed_media"),
        {
            ImageItem: RouteArm(body=image_arm_actor),
            AudioItem: audio_arm_actor,
        },
    )
    assert_type(mixed_routed, Promise[list[Report | Config]])
    mixed_mapped = map_source(
        step(media_source, key="mixed_mapped_media"),
        {
            ImageItem: image_arm_actor,
            AudioItem: RouteArm(body=audio_arm_actor),
        },
    )
    assert_type(mixed_mapped, Promise[list[Report | Config]])


def gather_preserves_actor_result() -> None:
    wired = step(bare_actor, Ingest(doc_id="d"))
    joined = gather([wired])
    assert_type(joined, Promise[list[Report]])
    # The portable heterogeneous shapes: the union arrives from the
    # annotated list, and the object upcast is the caller's.
    mixed: list[Promise[Report | Config]] = [
        wired,
        step(config_actor, Ingest(doc_id="d")),
    ]
    assert_type(gather(mixed), Promise[list[Report | Config]])
    upcast: list[Promise[object]] = [
        step(bare_actor, Ingest(doc_id="d")),
        step(config_actor, Ingest(doc_id="d")),
    ]
    assert_type(gather(upcast), Promise[list[object]])


def build_preserves_actor_result() -> None:
    wired = step(bare_actor, Ingest(doc_id="d"))
    assert_type(build(wired), Promise[Report])


def chain_step_preserves_actor_result() -> None:
    chain_step = Step(body=bare_actor, outcomes=Report)
    assert_type(chain_step, Step[object, Report])


def wants_config_promise(promise: Promise[Config]) -> None:
    _ = promise


def wants_config_list_promise(promise: Promise[list[Config]]) -> None:
    _ = promise


def actor_wiring_result_mismatch_is_rejected() -> None:
    wants_config_promise(
        step(bare_actor, Ingest(doc_id="d"))
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Promise[Report] is not Promise[Config]
    source = step(list_source, key="source")
    wants_config_list_promise(
        map_source(source, bare_actor)
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Promise[list[Report]] is not Promise[list[Config]]


# ── loops: Done payload inference with the permissive fallback ──────────


async def done_and_refine_body(ctx: StepContext, carry: Carry) -> Done[Report] | Refine[Carry]:
    return Done(Report(ref=str(carry.n)))


async def done_only_body(ctx: StepContext, carry: Carry) -> Done[int]:
    return Done(carry.n)


async def branch_done_body(
    ctx: StepContext, carry: Carry
) -> Done[Report] | Done[Config] | Refine[Carry]:
    if carry.n:
        return Done(Report(ref=str(carry.n)))
    return Done(Config(key=str(carry.n)))


@app.actor()
async def branch_done_actor(
    ctx: StepContext, carry: Carry
) -> Done[Report] | Done[Config] | Refine[Carry]:
    return await branch_done_body(ctx, carry)


@app.actor()
async def loop_actor_body(ctx: StepContext, carry: Carry) -> Done[Report] | Refine[Carry]:
    return Done(Report(ref=str(carry.n)))


@app.actor()
async def loop_done_actor(ctx: StepContext, carry: Carry) -> Done[int]:
    return Done(carry.n)


async def refine_only_body(ctx: StepContext, carry: Carry) -> Refine[Carry]:
    return Refine(carry)


async def unshaped_body(ctx: StepContext, carry: Carry) -> Any:
    return Report(ref=str(carry.n))


async def raw_payload_body(ctx: StepContext, carry: Carry) -> Report:
    return Report(ref=str(carry.n))


@app.actor()
async def refine_only_actor(ctx: StepContext, carry: Carry) -> Refine[Carry]:
    return Refine(carry)


@app.actor()
async def unshaped_actor(ctx: StepContext, carry: Carry) -> Any:
    return Report(ref=str(carry.n))


@app.actor()
async def raw_payload_actor(ctx: StepContext, carry: Carry) -> Report:
    return Report(ref=str(carry.n))


def loop_infers_done_payload() -> None:
    assert_type(loop("done_and_refine", done_and_refine_body), Promise[Report])
    assert_type(loop("done_only", done_only_body), Promise[int])
    assert_type(loop("actor_loop", loop_actor_body), Promise[Report])
    assert_type(loop("actor_done_only", loop_done_actor), Promise[int])
    assert_type(loop("branch_done", branch_done_body), Promise[Report | Config])
    assert_type(loop("actor_branch_done", branch_done_actor), Promise[Report | Config])


def done_payload_is_read_only() -> None:
    done = Done(Report(ref="report"))
    done.payload = Report(
        ref="other"
    )  # MUST_ERROR(reportAttributeAccessIssue, invalid-assignment): the covariant result payload is read-only


def loop_fallback_keeps_unshaped_bodies_clean() -> None:
    refine_only = loop("refine_only", refine_only_body)
    unshaped = loop("unshaped", unshaped_body)
    raw_payload = loop("raw_payload", raw_payload_body)
    actor_refine_only = loop("actor_refine_only", refine_only_actor)
    actor_unshaped = loop("actor_unshaped", unshaped_actor)
    actor_raw_payload = loop("actor_raw_payload", raw_payload_actor)
    assert_type(refine_only, Promise[Any])
    assert_type(unshaped, Promise[Any])
    assert_type(raw_payload, Promise[Any])
    assert_type(actor_refine_only, Promise[Any])
    assert_type(actor_unshaped, Promise[Any])
    assert_type(actor_raw_payload, Promise[Any])
    _ = (
        build(refine_only),
        build(unshaped),
        build(raw_payload),
        build(actor_refine_only),
        build(actor_unshaped),
        build(actor_raw_payload),
    )


def loop_result_mismatch_is_rejected() -> None:
    wants_config_promise(
        loop("done_report", done_and_refine_body)
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Promise[Report] is not Promise[Config]
    wants_config_promise(
        loop("actor_done_report", loop_actor_body)
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the actor loop also preserves Report


# ── run and FlowRunner boundaries: decoded JSONB object | None ──────────


async def run_boundaries_are_honest(
    pool: asyncpg.Pool,
    schema: str,
    compiled: CompiledWorkflow,
) -> None:
    outcome = await run(public_typing_actor_flow, pool, schema)
    assert_type(outcome, WorkflowRunResult)
    assert_type(outcome.result, object | None)
    Report.model_validate(outcome.result)
    if isinstance(outcome.result, Report):
        assert_type(outcome.result, Report)

    runner = FlowRunner(public_typing_actor_flow, pool, schema)
    assert_type(runner, FlowRunner)
    result = await runner.result(outcome.flow_id)
    assert_type(result, object | None)
    Report.model_validate(result)

    compiled_outcome = await run(compiled, pool, schema)
    assert_type(compiled_outcome, WorkflowRunResult)
    assert_type(compiled_outcome.result, object | None)

    compiled_runner = FlowRunner(compiled, pool, schema)
    compiled_result = await compiled_runner.result(outcome.flow_id)
    assert_type(compiled_result, object | None)


def run_result_attribute_access_is_rejected(outcome: WorkflowRunResult) -> None:
    if outcome.result is not None:
        _ = outcome.result.missing_attribute  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): decoded JSONB is object, not a model


async def runner_result_attribute_access_is_rejected(
    runner: FlowRunner,
    flow_id: JobId,
) -> None:
    result = await runner.result(flow_id)
    if result is not None:
        _ = result.missing_attribute  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): decoded JSONB is object, not a model


# ── context, for_each, and metadata boundaries ─────────────────────────


async def async_counter() -> int:
    return 1


def sync_counter() -> int:
    return 1


async def async_value_callback(item: int) -> int:
    return item + 1


async def context_and_metadata_boundaries_are_honest(
    ctx: StepContext,
    job_ctx: JobContext[Ingest],
    mirror_ctx: TestingJobContext[Ingest],
) -> None:
    assert_type(ctx.input, object)
    Ingest.model_validate(ctx.input)
    assert_type(await ctx.substep("count", async_counter), object)
    await ctx.progress(50, "half", {"page": 1})
    await ctx.progress(50, "half", data={"page": 1})
    await ctx.record_decision("route", "chosen", data={"key": "value"})
    await ctx.record_decision("route", "chosen", data=Carry(n=1))
    outcomes = await job_ctx.for_each([1, 2], async_value_callback)
    assert_type(outcomes, ItemOutcomes[int])
    assert_type(outcomes.failed[0], tuple[int, Exception])
    mirror_outcomes = await mirror_ctx.for_each([1, 2], async_value_callback)
    assert_type(mirror_outcomes, ItemOutcomes[int])
    assert_type(mirror_outcomes.failed[0], tuple[int, Exception])
    await job_ctx.progress(percent=50, detail="half", data={"page": 1})
    await mirror_ctx.progress(percent=50, detail="half", data={"page": 1})
    await job_ctx.record_decision("route", "chosen", data={"key": "value"})
    await mirror_ctx.record_decision("route", "chosen", data={"key": "value"})


def context_input_attribute_access_is_rejected(ctx: StepContext) -> None:
    _ = (
        ctx.input.missing
    )  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): decoded input JSON is object


async def substep_result_attribute_access_is_rejected(ctx: StepContext) -> None:
    _ = (
        await ctx.substep("count", async_counter)
    ).missing  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): substep returns object


async def substep_rejects_sync_callback(ctx: StepContext) -> None:
    await ctx.substep(
        "count", sync_counter
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the substep callback must be awaitable


async def progress_rejects_non_dict_data(
    ctx: StepContext,
    job_ctx: JobContext[Ingest],
    mirror_ctx: TestingJobContext[Ingest],
) -> None:
    await ctx.progress(
        50, "half", data="not-a-dict"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): progress data must be a dict
    await job_ctx.progress(
        percent=50, data="not-a-dict"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the job progress data must be a dict
    await mirror_ctx.progress(
        percent=50, data="not-a-dict"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the testing mirror progress data must be a dict


async def record_decision_rejects_non_mapping_data(
    ctx: StepContext,
    job_ctx: JobContext[Ingest],
    mirror_ctx: TestingJobContext[Ingest],
) -> None:
    await ctx.record_decision(
        "route", "chosen", data=["not-mapping"]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): decision data must be a Mapping or BaseModel
    await job_ctx.record_decision(
        "route", "chosen", data=["not-mapping"]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the job decision data must be a Mapping or BaseModel
    await mirror_ctx.record_decision(
        "route", "chosen", data=["not-mapping"]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the testing mirror decision data must be a Mapping or BaseModel

"""The workflow SYMBOL's typed surface: the authoring decorator's five forms
and the doors that take a decorated symbol instead of a stringly name.

``@app.workflow`` returns the ORIGINAL builder, typed
``Callable[[], Promise[R]]`` (``WorkflowSymbol[R]``), so the decorated function
IS the workflow: ``app.get``/``app.has``, ``run``, ``FlowRunner`` and
``ctx.spawn_flow`` accept it directly, and a helper can annotate a workflow
parameter without a string.

The checks:

* every authoring form (bare, empty call, legacy positional name, ``name=``,
  keyword-only options) decorates a typed builder cleanly and keeps the
  builder's own call signature;
* the typed door still refuses a builder whose declared return is not a
  promise, on the bare form too (the refusals the string forms pin, applied
  to the form the type story must not lose);
* a callable with the wrong builder signature is refused where a workflow is
  typed: ``app.get``, ``app.has``, ``run``, ``FlowRunner`` and
  ``ctx.spawn_flow``. Runtime registration refusals live in the behavioural
  suite because this callable alias is structural;
* ``ctx.spawn_flow`` keeps its mandatory ``result=`` and its
  ``type[BaseModel]`` bound.
"""

from __future__ import annotations

import asyncpg
from pydantic import BaseModel

from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    WorkflowSymbol,
    build,
    run,
    step,
)


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


async def _body(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


app = WorkflowApp()


# ── the five authoring forms (the green face: no markers) ───────────────


@app.workflow
def bare_form() -> Promise[Report]:
    return build(step(_body, Ingest(doc_id="d"), key="bare"))


@app.workflow()
def empty_call_form() -> Promise[Report]:
    return build(step(_body, Ingest(doc_id="d"), key="empty"))


@app.workflow("legacy_positional_form")
def legacy_positional_form() -> Promise[Report]:
    return build(step(_body, Ingest(doc_id="d"), key="positional"))


@app.workflow(name="legacy_keyword_form")
def legacy_keyword_form() -> Promise[Report]:
    return build(step(_body, Ingest(doc_id="d"), key="keyword"))


@app.workflow(max_active_runs=5)
def options_only_form() -> Promise[Report]:
    return build(step(_body, Ingest(doc_id="d"), key="options"))


def the_symbols_are_the_builders() -> list[WorkflowSymbol[Report]]:
    """The decorated functions ARE the symbols: annotatable as
    ``WorkflowSymbol[R]`` and directly callable with the builder's own
    signature (no wrapper to see through)."""
    return [
        bare_form,
        empty_call_form,
        legacy_positional_form,
        legacy_keyword_form,
        options_only_form,
    ]


def the_builder_is_still_callable() -> Promise[Report]:
    return bare_form()


# ── the doors accept a symbol; the compile stays accepted too ──────────


def symbol_doors_green(pool: asyncpg.Pool, schema: str) -> None:
    _ = app.get(bare_form)
    _ = app.get("legacy_positional_form")
    _ = app.has(bare_form)
    _ = app.has("legacy_positional_form")
    _ = FlowRunner(bare_form, pool, schema)
    _ = FlowRunner(app.get(bare_form), pool, schema)


async def packaged_run_green(pool: asyncpg.Pool, schema: str) -> None:
    await run(bare_form, pool, schema)
    await run(app.get(bare_form), pool, schema)


# ── a callable with the wrong signature is not a workflow symbol ──────


def plain_builder() -> object:
    return object()


def get_refuses_a_plain_callable() -> None:
    app.get(
        plain_builder
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): a builder returning object is not a WorkflowSymbol


def has_refuses_a_plain_callable() -> None:
    app.has(
        plain_builder
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): app.has takes the declared name or the decorated symbol


def runner_refuses_a_plain_callable(pool: asyncpg.Pool, schema: str) -> None:
    FlowRunner(
        plain_builder, pool, schema
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): FlowRunner's door is CompiledWorkflow | WorkflowSymbol[object]


async def run_refuses_a_plain_callable(pool: asyncpg.Pool, schema: str) -> None:
    await run(
        plain_builder, pool, schema
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): run's door is CompiledWorkflow | WorkflowSymbol[object]


async def spawn_refuses_a_plain_callable(ctx: StepContext) -> None:
    await ctx.spawn_flow(
        plain_builder, result=Report
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the spawn's child is a registered name or a decorated symbol


# ── the bare form keeps the typed builder door ─────────────────────────


@app.workflow  # MUST_ERROR(reportArgumentType, invalid-argument-type, reportCallIssue, no-matching-overload): the -> object decl is refused on the bare form too
def bare_wrong_decl() -> object:
    return _body


@app.workflow()  # MUST_ERROR(reportArgumentType, invalid-argument-type, reportCallIssue, no-matching-overload): the empty call form refuses the -> object decl
async def empty_call_wrong_decl() -> object:
    return _body


@app.workflow(  # MUST_ERROR(reportArgumentType, invalid-argument-type, no-matching-overload): the legacy positional form refuses the -> object decl
    "wrong_decl_return"
)
def named_wrong_decl() -> object:
    return _body


@app.workflow(  # MUST_ERROR(reportArgumentType, invalid-argument-type, no-matching-overload): the keyword-name form refuses the -> object decl
    name="keyword_wrong_decl_return"
)
def keyword_wrong_decl() -> object:
    return _body


# ── ctx.spawn_flow keeps result= mandatory and typed ───────────────────


async def spawn_without_result(ctx: StepContext, child: WorkflowSymbol[Report]) -> None:
    await ctx.spawn_flow(
        child
    )  # MUST_ERROR(reportCallIssue, missing-argument): result= is the child's result contract, never inferred


async def spawn_symbol_green(ctx: StepContext, child: WorkflowSymbol[Report]) -> None:
    _ = await ctx.spawn_flow(child, result=Report)


async def spawn_refuses_a_non_model_result(ctx: StepContext) -> None:
    await ctx.spawn_flow(
        "child", result=dict
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): result= is type[BaseModel], never an arbitrary class

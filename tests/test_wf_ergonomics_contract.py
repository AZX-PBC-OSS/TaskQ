"""The ergonomics-contract pins (the authoring surface's paper cuts).

The bar-walk compiles the authoring agent's original graph (unchanged shapes)
with ZERO boilerplate: the bar is "first-try correct, no boilerplate, IDE
autocompletion resolves the wiring."
"""

from __future__ import annotations

import inspect

import pytest
from pydantic import BaseModel

from taskq.workflows import (
    Promise,
    StepContext,
    WorkflowApp,
    build,
    gather,
    sink,
    step,
)
from taskq.workflows.api._runner import FlowRunner
from taskq.workflows.api._validate import validate_compiled

# ── the bar-walk's module-level wiring (the annotations resolve) ────────


class DocIngest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


class Vec(BaseModel):
    v: list[float]


async def _fetch(ctx: StepContext, params: DocIngest) -> Report:
    return Report(ref=f"report-{params.doc_id}")


async def _embed(ctx: StepContext, report: Report) -> Vec:
    return Vec(v=[1.0])


async def _summarize(ctx: StepContext, reports: list[Report]) -> dict[str, int]:
    return {"count": len(reports)}


async def _reduce_join(ctx: StepContext, a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    return {"total": a["n"] + b["n"]}


async def _stage_a(ctx: StepContext, params: DocIngest) -> dict[str, int]:
    return {"n": 1}


async def _stage_b(ctx: StepContext, params: DocIngest) -> dict[str, int]:
    return {"n": 2}


async def _tail(ctx: StepContext, total: dict[str, int]) -> dict[str, int]:
    return total


async def _chooser(ctx: StepContext, params: DocIngest) -> dict[str, str]:
    return {"pick": "b"}


async def _branch_a(ctx: StepContext, params: DocIngest) -> dict[str, int]:
    return {}


async def _branch_b(ctx: StepContext, params: DocIngest) -> dict[str, int]:
    return {}


def test_bar_walk() -> None:
    """The bar walk (the API reference's 2): the authoring agent's original
    graph — the shapes the paper cuts were hit on — compiles with zero
    boilerplate: plain-type data, Promise wiring, a gather-join,
    sequencing, a consumed terminal, the input parameter on create_flow."""
    app = WorkflowApp()

    @app.workflow("bar_walk_doc_ingest")
    def doc_ingest() -> Promise[object]:
        fetched = step(_fetch, DocIngest(doc_id="d1"))  # Promise[Report]
        embed_p = step(_embed, fetched)  # Promise[Vec] — sequenced
        sink(embed_p)  # the explicit fire-and-forget (recorded, never silent)
        both = gather([fetched, fetched])  # the all-upstream join
        return build(step(_summarize, both, key="summarize"))

    compiled = app.get("bar_walk_doc_ingest")
    # the compiled graph's own properties — the node census, the edges, the
    # terminal, the sunk declaration.
    assert compiled.name == "bar_walk_doc_ingest"
    keys = set(compiled.node_keys())
    assert {"_fetch", "_embed", "summarize"} <= keys, keys
    assert compiled.parents_of("_embed") == ["_fetch"], keys
    assert compiled.terminal == "summarize"
    assert "_embed" in compiled.sunk, "the fire-and-forget declaration is missing"
    # validate() raises on error severity only — a warning regression (W1, W2)
    # sails a bare validate() green. The budget reads the report.
    diagnostics = validate_compiled(compiled)
    assert diagnostics == (), (
        f"the zero-warning budget is VIOLATED: {[d.rule for d in diagnostics]}"
    )


def test_paper_cut_1_join_user_body() -> None:
    """Cut #1 (BLOCKER): a join's USER reducer body, spelled in the wiring —
    no out-of-engine decode, no multi-flow glue; its result cascades."""
    app = WorkflowApp()

    @app.workflow("join_body_walk")
    def join_body() -> Promise[object]:
        a = step(_stage_a, DocIngest(doc_id="d1"), key="stage_a")
        b = step(_stage_b, DocIngest(doc_id="d1"), key="stage_b")
        reducer = step(_reduce_join, a, b, key="reducer")
        return build(step(_tail, reducer, key="tail"))

    compiled = app.get("join_body_walk")
    # the reducer node fans in both stages; `tail` consumes the reducer's
    # promise — the cascade spelled in the wiring, the census closed.
    assert compiled.name == "join_body_walk"
    assert set(compiled.node_keys()) == {"stage_a", "stage_b", "reducer", "tail"}
    assert compiled.parents_of("reducer") == ["stage_a", "stage_b"]
    assert compiled.parents_of("tail") == ["reducer"]
    assert compiled.terminal == "tail"
    # the zero-warning budget at both severities (a warning regression
    # sails a bare validate() green — the budget reads the report).
    diagnostics = validate_compiled(compiled)
    assert diagnostics == (), (
        f"the zero-warning budget is VIOLATED: {[d.rule for d in diagnostics]}"
    )


def test_paper_cut_7_create_flow_takes_input() -> None:
    """Cut #7 (friction): ``create_flow(spec, input)`` — cross-flow data
    rides the run row, never a Python closure."""
    app = WorkflowApp()

    @app.workflow("input_walk")
    def input_walk() -> Promise[object]:
        return build(step(_tail, step(_stage_a, DocIngest(doc_id="d"), key="a"), key="tail"))

    compiled = app.get("input_walk")
    # the graph's own shape (the API raises on an unknown name — `is not None`
    # could never fire).
    assert compiled.name == "input_walk"
    assert set(compiled.node_keys()) == {"a", "tail"}
    assert compiled.parents_of("tail") == ["a"]
    assert compiled.terminal == "tail"
    diagnostics = validate_compiled(compiled)
    assert diagnostics == (), (
        f"the zero-warning budget is VIOLATED: {[d.rule for d in diagnostics]}"
    )
    # the signature exists and accepts the input (the runtime behavior is
    # the typed API's runner pins; this walk pins the ergonomic shape: the parameter
    # is there, ide-discoverable).
    assert "input" in inspect.signature(FlowRunner.create_flow).parameters


def test_paper_cut_4_dispatch_time_predicate() -> None:
    """Cut #4 (CRITICAL): a Maybe guard decided at DISPATCH, not create —
    a sibling-reading guard is expressible."""
    app = WorkflowApp()

    @app.workflow("dispatch_guard_walk")
    def dispatch_guard() -> Promise[object]:
        pick = step(_chooser, DocIngest(doc_id="d"), key="pick")
        guarded = step(
            _branch_a,
            pick,
            key="branch_a",
            skip=lambda state: (
                (state["results"].get("pick") or {}).get("pick")  # pyright: ignore[reportUnknownArgumentType, reportAttributeAccessIssue]  # Why: the predicate receives the runner's state dict — the walk's shape is the runner's contract.
                == "b"
            ),
        )
        sink(guarded)  # the skipped branch's drop is explicit (recorded)
        return build(step(_branch_b, pick, key="branch_b"))

    compiled = app.get("dispatch_guard_walk")
    # the guard is stored as a callable on the node's definition — decided when
    # the node dispatches, against the flow's state; the skipped branch's drop
    # is explicit (sunk), the census and the edges named.
    assert compiled.name == "dispatch_guard_walk"
    assert set(compiled.node_keys()) == {"pick", "branch_a", "branch_b"}
    assert callable(compiled.skip_predicate("branch_a"))
    assert compiled.skip_predicate("branch_b") is None
    assert "branch_a" in compiled.sunk, "the skipped branch's explicit drop is missing"
    assert compiled.parents_of("branch_b") == ["pick"]
    # the zero-warning budget at both severities (a warning regression
    # sails a bare validate() green — the budget reads the report).
    diagnostics = validate_compiled(compiled)
    assert diagnostics == (), (
        f"the zero-warning budget is VIOLATED: {[d.rule for d in diagnostics]}"
    )


def test_promise_type_story() -> None:
    """The wiring's typed vocabulary is REAL: a promise carries its
    producer's key + declared data type (the compile's compatibility rule
    reads it); promises are recorder-minted, never hand-built."""
    app = WorkflowApp()

    @app.workflow("promise_types")
    def promise_types() -> Promise[object]:
        fetched = step(_fetch, DocIngest(doc_id="d"), key="fetch")
        assert fetched.key == "fetch"
        # The declaration is the annotation's spelling; the resolved type
        # is the validator's (the zero-false-positive compat rule reads
        # the resolved hints — under future-annotations the declaration
        # arrives a string, and both faces are the contract).
        from taskq.workflows.api._hints import body_hints

        assert body_hints(_fetch)["return"] is Report
        assert fetched.data_type == "Report"
        return build(fetched)

    app.get("promise_types")


# ── the workflow symbol: five authoring forms, one declaration ───────────
#
# ``@app.workflow`` is the workflow's registration AND its typed identity: the
# decorator hands back the original builder, stamped with the name it
# registered under and the app that registered it. These pins hold the five
# forms the authoring surface teaches, the identity the symbols resolve by, and
# the defaulted name: the shapes every symbol-accepting door (`app.get`,
# `app.has`, `run`, `FlowRunner`, `ctx.spawn_flow`) reads.


def test_workflow_symbol_is_exported_from_both_public_packages() -> None:
    """The symbol type is one public alias, available from either supported
    import location rather than only from the decorator's private module."""
    import taskq.workflows as workflows
    import taskq.workflows.api as api

    assert workflows.WorkflowSymbol is api.WorkflowSymbol
    assert "WorkflowSymbol" in workflows.__all__
    assert "WorkflowSymbol" in api.__all__


def test_every_authoring_form_registers_the_original_builder() -> None:
    """The five forms declare one workflow each, name it (defaulting to the
    builder's own name), and return the builder itself: the function object
    the app registered, so Go-to-Definition and a direct call reach the
    author's code."""
    app = WorkflowApp()

    @app.workflow
    def bare_form() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    @app.workflow()
    def called_form() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    @app.workflow("legacy_positional_name")
    def positional_builder() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    @app.workflow(name="legacy_keyword_name")
    def keyword_builder() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    @app.workflow(max_active_runs=2)
    def options_only_form() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    for builder, name in (
        # the named forms declare their OWN name, which outranks the builder's
        (bare_form, "bare_form"),
        (called_form, "called_form"),
        (positional_builder, "legacy_positional_name"),
        (keyword_builder, "legacy_keyword_name"),
        (options_only_form, "options_only_form"),
    ):
        assert inspect.isfunction(builder), builder
        assert builder.__wf_name__ == name, builder  # type: ignore[attr-defined]  # Why: the stamp IS the decorator's contract.
        assert builder.__wf_app__ is app  # type: ignore[attr-defined]  # Why: as above, the owning app resolves the symbol.
        # the symbol and the declared name are the same workflow
        assert app.has(builder) and app.has(name), name
        assert app.get(builder).name == name

    # the keyword-only form's declaration rides the compile like any other
    assert app.get(options_only_form).max_active_runs == 2


def test_the_decorator_returns_the_builder_it_was_given() -> None:
    """Identity, not equivalence: the builder object handed to the decorator
    comes back (the bare form and the three call forms alike), so a direct
    call runs the author's body and an IDE jump lands on it."""
    app = WorkflowApp()

    def first() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    def second() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    def third() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    def fourth() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    assert app.workflow(first) is first
    assert app.workflow()(second) is second
    assert app.workflow("third_identity")(third) is third
    assert app.workflow(name="fourth_identity")(fourth) is fourth


def test_a_name_is_declared_once_per_app() -> None:
    """Two names that disagree, and a second declaration of one name, are the
    same coding error: the name is ONE value, and one name is ONE graph."""
    app = WorkflowApp()

    with pytest.raises(ValueError, match="disagree"):
        app.workflow("positional_name", name="keyword_name")

    @app.workflow("declared_twice")
    def declared_twice() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    from taskq.workflows.definitions import DuplicateWorkflowError

    with pytest.raises(DuplicateWorkflowError, match="already declared"):

        @app.workflow
        def declared_twice() -> Promise[Report]:
            return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))


def test_a_symbol_resolves_only_on_the_app_that_declared_it() -> None:
    """``get``/``has`` resolve by IDENTITY: another app's same-named builder,
    and a builder that was never decorated, are not this app's workflow, and
    the foreign case says so instead of compiling this app's graph under the
    other function's name."""
    first = WorkflowApp()
    second = WorkflowApp()

    @first.workflow("shared_symbol_name")
    def first_flow() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    @second.workflow("shared_symbol_name")
    def second_flow() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    assert first.has(first_flow) and first.get(first_flow).name == "shared_symbol_name"
    # the foreign app's same-named function is never this app's workflow
    assert not first.has(second_flow)
    assert not second.has(first_flow)
    with pytest.raises(KeyError, match="not declared on this app"):
        first.get(second_flow)

    def never_decorated() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    assert not first.has(never_decorated)
    with pytest.raises(KeyError, match="not declared on this app"):
        first.get(never_decorated)


def test_a_builder_cannot_be_redeclared_on_another_app_or_under_a_second_name() -> None:
    """A workflow symbol owns one app and one registered name.

    Re-decorating the same builder function on another ``WorkflowApp`` (or on
    the same app under a different name) must fail closed at declaration time
    without overwriting the first app's symbol identity.
    """
    first = WorkflowApp()
    second = WorkflowApp()

    @first.workflow("first_owned_flow")
    def shared_builder() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    with pytest.raises(ValueError, match="already declared on another WorkflowApp"):
        second.workflow("second_owned_flow")(shared_builder)

    with pytest.raises(ValueError, match="already declared on this app"):
        first.workflow("alias_name")(shared_builder)

    assert first.has(shared_builder)
    assert first.get(shared_builder).name == "first_owned_flow"
    assert not second.has(shared_builder)
    assert not second.has("second_owned_flow")
    assert not first.has("alias_name")


def test_symbol_resolution_reuses_the_compiled_graph_by_identity() -> None:
    """Repeated symbol resolutions reuse one compiled graph without recompiling.

    ``app.get(name)`` keeps its fresh-compile semantics, while
    ``compile_workflow_symbol`` (used by ``ctx.spawn_flow`` and ``FlowRunner``)
    reuses the active compiled graph by identity and refreshes cleanly if the
    global compile registry is reset.
    """
    from taskq.workflows._worker_execution import reset_app_registry_for_tests
    from taskq.workflows.api._app import compile_workflow_symbol

    app = WorkflowApp()
    build_calls = 0

    @app.workflow
    def memoized_symbol_flow() -> Promise[Report]:
        nonlocal build_calls
        build_calls += 1
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    first_compiled = compile_workflow_symbol(memoized_symbol_flow)
    second_compiled = compile_workflow_symbol(memoized_symbol_flow)

    assert first_compiled is second_compiled
    assert build_calls == 1

    # Direct app.get() continues to re-derive fresh compiles when asked.
    recompiled = app.get("memoized_symbol_flow")
    assert recompiled is not first_compiled
    assert build_calls == 2
    assert compile_workflow_symbol(memoized_symbol_flow) is recompiled
    assert build_calls == 2

    # Clearing the global compile registry forces a clean re-compile/re-register.
    reset_app_registry_for_tests()
    refreshed = compile_workflow_symbol(memoized_symbol_flow)
    assert refreshed is not recompiled
    assert build_calls == 3
    assert compile_workflow_symbol(memoized_symbol_flow) is refreshed
    assert build_calls == 3


def test_unstampable_workflow_builders_fail_atomically_without_leaving_registry_entries() -> None:
    """Callables that cannot carry symbol metadata (bound methods, __slots__
    callables) raise an actionable TypeError and leave zero partial entry in
    the app registry.
    """
    app = WorkflowApp()

    class _Holder:
        def bound_flow(self) -> Promise[Report]:
            return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    class _SlotsCallable:
        __slots__ = ()

        def __call__(self) -> Promise[Report]:
            return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    holder = _Holder()
    bound_method = holder.bound_flow

    with pytest.raises(TypeError, match="workflow symbol metadata"):
        app.workflow("bound_method_declaration")(bound_method)

    assert app.has("bound_method_declaration") is False
    assert app.has(bound_method) is False
    assert "bound_method_declaration" not in app.workflow_names()

    slots_callable = _SlotsCallable()
    with pytest.raises(TypeError, match="workflow symbol metadata"):
        app.workflow("slots_callable_declaration")(slots_callable)

    assert app.has("slots_callable_declaration") is False
    assert app.has(slots_callable) is False
    assert "slots_callable_declaration" not in app.workflow_names()

    # The rejected name remains free for a valid plain-function declaration.
    @app.workflow("bound_method_declaration")
    def valid_replacement() -> Promise[Report]:
        return build(step(_fetch, DocIngest(doc_id="d"), key="fetch"))

    assert app.has("bound_method_declaration") is True
    assert app.has(valid_replacement) is True
    assert app.get(valid_replacement).name == "bound_method_declaration"

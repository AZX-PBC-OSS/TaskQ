"""The validate pins: the checker-independent validator's mutation
matrix. A valid graph pins CLEAN; one mutation at a time flips EXACTLY
the intended rule and nothing else (§15.6's discipline) — the
zero-false-positive budget is the pin, not an aspiration.

Every pin here RED-then-GREENs by construction: the mutation IS the red
(the diagnostic fires), the clean graph the green — both verdicts read
back from the captured run (BUILD-PROTOCOL §2/§3).
"""

from __future__ import annotations

import gc
import typing
import weakref
from dataclasses import dataclass
from typing import Any

import pytest
from pydantic import BaseModel, RootModel

from taskq.workflows import (
    Promise,
    StepContext,
    WorkflowApp,
    WorkflowBuildError,
    build,
    gather,
    loop,
    sink,
    step,
)
from taskq.workflows.api._app import CompiledWorkflow
from taskq.workflows.api._validate import WorkflowValidationError
from tests._wf_fixtures import runtime_refusal_builder

# ── the clean corpus (the shared graph — one mutation per pin) ──────────


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


async def _annotated_body(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


async def _consumer_body(ctx: StepContext, report: Report) -> dict[str, int]:
    return {"n": 1}


def _clean_app() -> tuple[WorkflowApp, str]:
    """The clean graph: two sequenced nodes, the terminal spelled."""
    app = WorkflowApp()

    @app.workflow("clean")
    def clean() -> Promise[object]:
        produced = step(_annotated_body, Ingest(doc_id="d1"), key="produce")
        consumed = step(_consumer_body, produced, key="consume")
        return build(consumed)

    app.get("clean")  # compile + register (idempotent)
    return app, "clean"


def _compiled(name: str, app: WorkflowApp) -> CompiledWorkflow:
    # The probe seam (app._compile): the door (app.get) validates — the
    # mutation pins' subject is the invalid graph's diagnostics, so the
    # probes compile without the door's raise.
    return app._compile(name)


def _rules(compiled: CompiledWorkflow) -> set[str]:
    from taskq.workflows.api._validate import _run_rules

    return {d.rule for d in _run_rules(compiled)}


# ── the mutation matrix: one mutation → exactly one rule ────────────────


def test_clean_graph_validates_clean() -> None:
    """The zero-false-positive baseline: the clean graph produces ZERO
    diagnostics of either class."""
    app, name = _clean_app()
    assert _rules(_compiled(name, app)) == set()


def test_validate_returns_the_diagnostics() -> None:
    """The public door RETURNS the diagnostics: a graph with a warning
    validates and the warning is the return value (empty when clean) —
    the zero-warning budget a doc example claims is CHECKABLE through
    the same call that runs the rules."""
    app = WorkflowApp()

    @app.workflow("warned")
    def warned() -> Promise[object]:
        produced = step(_annotated_body, Ingest(doc_id="d1"), key="produce")
        consumed = step(_consumer_body, produced, key="consume")
        return build(consumed)

    compiled = app._compile("warned")
    object.__setattr__(compiled, "known_queues", frozenset({"some-other-queue"}))
    diagnostics = compiled.validate()
    assert isinstance(diagnostics, tuple)
    assert {d.rule for d in diagnostics} == {"W2-unknown-queue"}


def test_cycle_mutation_flips_only_acyclicity() -> None:
    """E1 (the unconditional owner): a self-referential wiring → the
    cycle error; pyright is absent at runtime — the validator owns it."""
    app = WorkflowApp()

    @app.workflow("cyclic")
    def cyclic() -> Promise[object]:
        a = step(_annotated_body, Ingest(doc_id="d"), key="a")
        b = step(_consumer_body, a, key="b")
        return build(b)

    compiled = _compiled("cyclic", app)
    # the back-edge — 'a' consumes 'b' (the wiring's cycle).
    node = compiled.nodes["a"]
    node.parents = (*node.parents, "b")
    rules = _rules(compiled)
    assert rules == {"E1-acyclicity"}, rules


def test_unconsumed_residual_mutation() -> None:
    """E2: a promise nobody consumes/sinks/terminals — the residual red."""
    app = WorkflowApp()

    @app.workflow("residual")
    def residual() -> Promise[object]:
        step(_annotated_body, Ingest(doc_id="d"), key="orphan")  # nobody consumes it
        fed = step(_annotated_body, Ingest(doc_id="d"), key="fed")
        return build(step(_consumer_body, fed, key="consumer"))

    rules = _rules(_compiled("residual", app))
    assert rules == {"E2-produced-never-consumed"}, rules


def test_sink_clears_the_residual() -> None:
    """The explicit fire-and-forget: a SUNK promise is recorded, never
    flagged — the metadata carries the drop."""
    app = WorkflowApp()

    @app.workflow("sunk")
    def sunk() -> Promise[object]:
        orphaned = step(_annotated_body, Ingest(doc_id="d"), key="orphan")
        sink(orphaned)
        fed = step(_annotated_body, Ingest(doc_id="d"), key="fed")
        return build(step(_consumer_body, fed, key="consumer"))

    assert _rules(_compiled("sunk", app)) == set()


def test_edgeless_join_mutation() -> None:
    """E3: a gather over zero upstreams is the stranded invisible join —
    refused at the VERB (the compile's door, before any row)."""
    with pytest.raises(WorkflowBuildError, match="stranded invisible join"):
        gather([])


def test_unannotated_step_mutation() -> None:
    """E4: the return annotation IS the wiring — an unannotated body
    reds."""

    async def unannotated(ctx: StepContext, params: Ingest):  # pyright: ignore[reportMissingTypeStubs, reportMissingParameterType, reportUnknownParameterType, reportReturnType]  # Why: the probe — the unannotated body is the mutation under test; the root pyproject's tests relaxation would mute it.
        return params

    app = WorkflowApp()

    @app.workflow("unannotated")
    def unannotated_wf() -> Promise[object]:
        produced = step(unannotated, Ingest(doc_id="d"), key="produce")
        return build(produced)

    rules = _rules(_compiled("unannotated", app))
    assert rules == {"E4-unannotated-step"}, rules


class Unrelated(BaseModel):
    """The E5 probe's consumer model — deliberately unrelated to Report
    (module-level: the annotations must resolve — a function-local model
    is invisible to the compile's hint resolution by construction)."""

    other: str


async def _unrelated_consumer(ctx: StepContext, u: Unrelated) -> dict[str, int]:
    return {"n": 1}


def test_incompatible_consumer_mutation() -> None:
    """E5: an unrelated payload model consumed — the compile refuses what
    the checker would flag (the checker-independent half of the story)."""
    app = WorkflowApp()

    @app.workflow("incompatible")
    def incompatible() -> Promise[object]:
        produced = step(_annotated_body, Ingest(doc_id="d"), key="produce")
        consumed = step(_unrelated_consumer, produced, key="consume")
        return build(consumed)

    rules = _rules(_compiled("incompatible", app))
    assert rules == {"E5-incompatible-consumer"}, rules


class Word(BaseModel):
    """The E5 ELEMENT probe's producer element — module-level: the
    annotations must resolve (a function-local model is invisible to the
    compile's hint resolution by construction)."""

    text: str


async def _words_body(ctx: StepContext, params: Ingest) -> list[Word]:
    return [Word(text=params.doc_id)]


async def _str_list_consumer(ctx: StepContext, words: list[str]) -> dict[str, int]:
    return {"n": len(words)}


async def _words_list_consumer(ctx: StepContext, words: list[Word]) -> dict[str, int]:
    return {"n": len(words)}


async def _unrelated_list_consumer(ctx: StepContext, words: list[Unrelated]) -> dict[str, int]:
    return {"n": 1}


async def _any_list_consumer(ctx: StepContext, words: list[Any]) -> dict[str, int]:
    return {"n": len(words)}


async def _ints_body(ctx: StepContext, params: Ingest) -> list[int]:
    return [len(params.doc_id)]


async def _words_scalar_consumer(ctx: StepContext, word: Word) -> dict[str, int]:
    return {"n": len(word.text)}


class WordList(RootModel[list[Word]]):
    """The RootModel door's shape (a list payload IS its contract)."""


async def _root_list_consumer(ctx: StepContext, words: WordList) -> dict[str, int]:
    return {"n": len(words.root)}


async def _duck_consumer(ctx: StepContext, words: str) -> dict[str, int]:
    return {"n": len(words)}


def test_incompatible_list_element_mutation() -> None:
    """E5's ELEMENT LAW (the typed wiring's
    whole promise): a ``list[Word]`` producer wired into a
    ``list[str]`` consumer is refused at BUILD — a wiring that would die
    at RUNTIME with a pydantic ValidationError on every attempt (the
    LIST level checked, the ELEMENT level not) must never validate. The
    element compatibility is the same totality discipline E1-E16 apply
    at the node level."""
    app = WorkflowApp()

    @app.workflow("list_elem")
    def list_elem() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_str_list_consumer, words, key="sink_words"))

    rules = _rules(_compiled("list_elem", app))
    assert rules == {"E5-incompatible-consumer"}, rules


def test_matching_list_element_stays_clean() -> None:
    """The element law's GREEN face (the zero-false-positive budget): a
    ``list[Word]`` producer wired into a ``list[Word]`` consumer — the
    element types agree — produces ZERO diagnostics."""
    app = WorkflowApp()

    @app.workflow("list_elem_ok")
    def list_elem_ok() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_words_list_consumer, words, key="sink_words"))

    assert _rules(_compiled("list_elem_ok", app)) == set()


def test_unrelated_list_element_models_mutation() -> None:
    """The element law's model-vs-model face: ``list[Word]`` consumed as
    ``list[Unrelated]`` — the join's element and the consumer's element
    are different models."""
    app = WorkflowApp()

    @app.workflow("list_elem_unrel")
    def list_elem_unrel() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_unrelated_list_consumer, words, key="sink_words"))

    rules = _rules(_compiled("list_elem_unrel", app))
    assert rules == {"E5-incompatible-consumer"}, rules


def test_duck_list_element_is_the_skipped_face() -> None:
    """The zero-false-positive skip: ``list[Any]`` — the duck-shaped
    element consumes anything the codec delivers, unguessable, never a
    refusal."""
    app = WorkflowApp()

    @app.workflow("list_elem_any")
    def list_elem_any() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_any_list_consumer, words, key="sink_words"))

    assert _rules(_compiled("list_elem_any", app)) == set()


def test_scalar_list_elements_are_the_codecs_face() -> None:
    """Both elements non-model (``list[int]`` → ``list[str]``): the
    codec's TypeAdapter owns the scalar coercions — the element law
    rejects the MODEL mismatches, never a guessed scalar one."""
    app = WorkflowApp()

    @app.workflow("list_scalar")
    def list_scalar() -> Promise[object]:
        nums = step(_ints_body, Ingest(doc_id="d"), key="nums")
        return build(step(_str_list_consumer, nums, key="sink_words"))

    assert _rules(_compiled("list_scalar", app)) == set()


def test_list_producer_into_single_model_param_mutation() -> None:
    """The element law's other face: a LIST producer wired into a
    SINGLE-model param — the decode feeds a list payload to a model
    expecting fields; the ValidationError is certain."""
    app = WorkflowApp()

    @app.workflow("list_into_model")
    def list_into_model() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_words_scalar_consumer, words, key="sink_word"))

    rules = _rules(_compiled("list_into_model", app))
    assert rules == {"E5-incompatible-consumer"}, rules


def test_root_model_list_param_is_the_skipped_door() -> None:
    """The RootModel door: a consumer declaring
    ``RootModel[list[Word]]`` TAKES the list payload — the element law's
    single-model refusal does not fire on it."""
    app = WorkflowApp()

    @app.workflow("list_into_root")
    def list_into_root() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_root_list_consumer, words, key="sink_words"))

    assert _rules(_compiled("list_into_root", app)) == set()


def test_list_producer_into_duck_param_is_the_skipped_face() -> None:
    """The duck-shaped param under a list producer (``str`` is no model,
    no list): unguessable — the zero-false-positive skip, never a
    refusal."""
    app = WorkflowApp()

    @app.workflow("list_into_duck")
    def list_into_duck() -> Promise[object]:
        words = step(_words_body, Ingest(doc_id="d"), key="words")
        return build(step(_duck_consumer, words, key="sink_words"))

    assert _rules(_compiled("list_into_duck", app)) == set()


def test_the_drills_runtime_death_is_real() -> None:
    """The runtime door the element law pre-empts: the codec's TypeAdapter
    reds the scenario's payload — the pydantic ValidationError the scenario hit
    on every attempt. The build door pre-empts it; this pin holds
    the runtime's own red so the law's necessity is never arguable."""
    from pydantic import ValidationError

    from taskq.workflows.api._runner_codec import coerce_arg

    with pytest.raises(ValidationError):
        coerce_arg([{"text": "payload arrives as the model's dicts"}], param=list[str])


def test_fan_in_bound_mutation() -> None:
    """E6: the fan-in bound bound — past MAX_FAN_IN_PER_JOIN the compile refuses
    (the error names the bound)."""
    from taskq.workflows.definitions import MAX_FAN_IN_PER_JOIN

    app = WorkflowApp()

    @app.workflow("overbound")
    def overbound() -> Promise[object]:
        promises = [
            step(_annotated_body, Ingest(doc_id=f"d{i}"), key=f"p{i}")
            for i in range(MAX_FAN_IN_PER_JOIN + 1)
        ]
        return build(step(_consumer_body, gather(promises), key="join"))

    rules = _rules(_compiled("overbound", app))
    assert rules == {"E6-fan-in-bound"}, rules


def test_eternal_wait_is_a_warning_never_a_refusal() -> None:
    """W1: a gate with no timeout — the warning class (over-refusing
    valid graphs is the compile's over-rejection)."""
    from taskq.workflows.api._graph import GateDecl

    async def gated_body(ctx: StepContext, params: Ingest) -> object:
        # E14's law: the declared gate's body waits on it (a declared
        # seat with no waiter is the E14 build refusal, not W1's subject).
        return await ctx.wait_signal((Report,), timeout_s=None)

    app = WorkflowApp()

    @app.workflow("eternal")
    def eternal() -> Promise[object]:
        produced = step(
            gated_body,
            Ingest(doc_id="d"),
            key="gate",
            gates=(GateDecl(name="Approval", payload_models=(Report,), timeout_s=None),),
        )
        return build(produced)

    rules = _rules(_compiled("eternal", app))
    assert rules == {"W1-eternal-wait"}, rules
    compiled = _compiled("eternal", app)
    compiled.validate()  # the warning does not refuse — the report passes


# ── the error report is one-pass (tsc-style): every rule's verdict ──────


def test_error_report_names_every_error() -> None:
    """The report carries every error, not the first alone."""
    app = WorkflowApp()

    def multi_error() -> None:
        step(_annotated_body, Ingest(doc_id="d"), key="orphan1")
        step(_annotated_body, Ingest(doc_id="d"), key="orphan2")
        return None

    app.workflow("multi_error")(runtime_refusal_builder(multi_error))

    with pytest.raises(WorkflowValidationError) as excinfo:
        _compiled("multi_error", app).validate()
    message = str(excinfo.value)
    assert "orphan1" in message and "orphan2" in message


# ── the typing pins: the Never-residual / the redefinition door ─────────


def test_differing_redefinition_refused() -> None:
    """The registry's idempotence is EXACT: the same bodies re-register
    (the deterministic recompile); a DIFFERING body map is the shadow —
    refused."""
    app, name = _clean_app()
    _compiled(name, app)  # recompile — identical, idempotent

    async def shadow_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref="shadow")

    app2 = WorkflowApp()

    @app2.workflow("shadow")
    def shadow() -> Promise[object]:
        return build(step(shadow_body, Ingest(doc_id="d"), key="produce"))

    app2.get("shadow")
    # A differing re-registration through the raw registry:
    from taskq.workflows.definitions import DuplicateWorkflowError, WorkflowDef, get_registry

    with pytest.raises(DuplicateWorkflowError):
        get_registry().register(WorkflowDef(name="shadow", bodies={"produce": _annotated_body}))
    _ = (Promise, step, gather, build, sink, WorkflowBuildError)


# ── the claim path's reflection memos + the verdict memo ────────────────


def _counting_reads(kind: str, original: Any, reads: dict[str, int]) -> Any:
    """A delegating spy over one stdlib reflection read, counting only the
    reads of the test's own body — unrelated machinery keeps its normal
    behaviour."""

    def spy(*args: Any, **kwargs: Any) -> Any:
        if args and getattr(args[0], "__name__", "") == "repeated_body":
            reads[kind] = reads.get(kind, 0) + 1
        return original(*args, **kwargs)

    return spy


def test_the_reflection_reads_run_once_per_body(monkeypatch: pytest.MonkeyPatch) -> None:
    """The claim path's reflection is a fact about the FUNCTION, read
    once: the source inspection, the type-hint resolution and the
    signature inspection each execute ONCE for a repeatedly-consulted
    body, and every repeat answers byte-identically."""
    from taskq.workflows.api import _deps, _hints
    from taskq.workflows.api._deps import deps_param_declared
    from taskq.workflows.api._hints import body_hints, own_source

    async def repeated_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    reads: dict[str, int] = {}
    monkeypatch.setattr(
        _hints.inspect, "getsource", _counting_reads("source", _hints.inspect.getsource, reads)
    )
    monkeypatch.setattr(
        typing, "get_type_hints", _counting_reads("hints", typing.get_type_hints, reads)
    )
    monkeypatch.setattr(
        _deps.inspect, "signature", _counting_reads("signature", _deps.inspect.signature, reads)
    )

    sources = {own_source(repeated_body) for _ in range(5)}
    hints = [body_hints(repeated_body) for _ in range(5)]
    verdicts = {deps_param_declared(repeated_body, 0) for _ in range(5)}
    assert deps_param_declared(repeated_body, 1) is False

    assert reads == {"source": 1, "hints": 1, "signature": 1}, (
        f"the reflection ran per call instead of per body: {reads}"
    )
    assert len(sources) == 1 and None not in sources
    assert all(resolved == hints[0] for resolved in hints)
    assert verdicts == {True}


def test_body_hints_hands_each_caller_its_own_copy() -> None:
    """A caller mutating the returned hints cannot corrupt the cached
    resolution every later rule and codec reads."""
    from taskq.workflows.api._hints import body_hints

    first = body_hints(_annotated_body)
    first.clear()
    first["return"] = "corrupted"
    again = body_hints(_annotated_body)
    assert again["return"] is Report
    assert list(again) == ["ctx", "params", "return"]


def test_the_reflection_memos_release_a_dynamic_body() -> None:
    """A dynamically defined body (the test-local shape) is collected once
    nothing references it: the memos hold their keys weakly, so a body
    minted per test cannot accumulate memory in a long-lived worker."""
    from taskq.workflows.api._deps import deps_param_declared
    from taskq.workflows.api._hints import body_hints, own_source
    from taskq.workflows.api._runner import FlowRunner

    def mint() -> weakref.ref[object]:
        async def dynamic_body(ctx: StepContext, params: Ingest) -> Report:
            return Report(ref=params.doc_id)

        own_source(dynamic_body)
        body_hints(dynamic_body)
        deps_param_declared(dynamic_body, 0)
        runner = object.__new__(FlowRunner)  # the pure hash read needs no runner resources
        assert runner._body_code_version("dynamic", None, dynamic_body) is not None  # pyright: ignore[reportPrivateUsage]  # Why: the code-version memo is the fourth cache whose key lifetime this pin owns.
        return weakref.ref(dynamic_body)

    reference = mint()
    gc.collect()
    assert reference() is None, "the reflection memo pinned a body nothing else references"


def test_the_hints_memo_releases_a_dynamic_class_body_cycle() -> None:
    """A resolved hint may own its body through the defining class. The
    cache must not turn that collectable class/body cycle into a root."""
    from taskq.workflows.api._hints import body_hints

    def mint() -> weakref.ref[object]:
        class DynamicReport(BaseModel):
            ref: str

            @staticmethod
            async def body(ctx: StepContext, params: Ingest) -> DynamicReport:
                return DynamicReport(ref=params.doc_id)

        body = DynamicReport.body
        body.__annotations__["return"] = DynamicReport
        assert body_hints(body)["return"] is DynamicReport
        return weakref.ref(body)

    reference = mint()
    gc.collect()
    assert reference() is None, "the hints memo's value rooted its weakly held body"


def test_function_owned_memos_do_not_cross_a_wraps_boundary() -> None:
    """``wraps`` copies a function's dictionary. A wrapper's subsequent
    annotation edit must not inherit the wrapped function's cached hints."""
    from functools import wraps

    from taskq.workflows.api._hints import body_hints

    async def wrapped_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    assert body_hints(wrapped_body)["return"] is Report

    @wraps(wrapped_body)
    async def wrapper_body(ctx: StepContext, params: Ingest) -> Report:
        return await wrapped_body(ctx, params)

    wrapper_body.__annotations__["return"] = Unrelated
    assert body_hints(wrapper_body)["return"] is Unrelated
    assert body_hints(wrapped_body)["return"] is Report


def test_equal_callable_objects_keep_distinct_signature_verdicts() -> None:
    """Callable identity, not author-defined value equality, keys the
    signature verdict: two distinct callable objects may compare equal
    while declaring different dependency-injection shapes."""
    from taskq.workflows.api._deps import deps_param_declared

    class EqualCallable:
        def __hash__(self) -> int:
            return 1

        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqualCallable)

    class WithoutDeps(EqualCallable):
        async def __call__(self, ctx: StepContext, params: Ingest) -> Report:
            return Report(ref=params.doc_id)

    class WithDeps(EqualCallable):
        async def __call__(self, ctx: StepContext, params: Ingest, deps: object) -> Report:
            return Report(ref=params.doc_id)

    without_deps = WithoutDeps()
    with_deps = WithDeps()
    assert without_deps == with_deps  # the hostile equality relation is real
    assert deps_param_declared(without_deps, 0) is True
    assert deps_param_declared(with_deps, 0) is False


def test_an_equal_callable_replacement_changes_the_graph_shape() -> None:
    """A node body replaced after a clean verdict is a new validation
    input even when its author-defined equality matches the old body."""
    from taskq.workflows.api._validate import validate_compiled

    class EqualCallable:
        def __hash__(self) -> int:
            return 1

        def __eq__(self, other: object) -> bool:
            return isinstance(other, EqualCallable)

    class WithoutDeps(EqualCallable):
        __annotations__ = {"ctx": StepContext, "params": Ingest, "return": Report}

        async def __call__(self, ctx: StepContext, params: Ingest) -> Report:
            return Report(ref=params.doc_id)

    class WithDeps(EqualCallable):
        __annotations__ = {
            "ctx": StepContext,
            "params": Ingest,
            "deps": Report,
            "return": Report,
        }

        async def __call__(self, ctx: StepContext, params: Ingest, deps: Report) -> Report:
            return Report(ref=params.doc_id)

    app = WorkflowApp()

    @app.workflow("equal_callable_replacement")
    def equal_callable_replacement() -> Promise[object]:
        return build(step(WithoutDeps(), Ingest(doc_id="d1"), key="produce"))

    compiled = app._compile("equal_callable_replacement")  # pyright: ignore[reportPrivateUsage]  # Why: compile without registration so the test controls the first clean verdict.
    validate_compiled(compiled)
    compiled.nodes["produce"].body = WithDeps()

    with pytest.raises(WorkflowValidationError, match="E12-deps-contract"):
        validate_compiled(compiled)


def test_a_callable_without_weakref_support_is_read_without_crashing() -> None:
    """A callable the runtime cannot weak-reference (a slotted object) is
    still answered: the memo declines to hold it, computing each read
    instead of raising or growing without bound."""
    from taskq.workflows.api._deps import deps_param_declared
    from taskq.workflows.api._hints import body_hints, own_source

    class SlottedBody:
        __slots__ = ()

        async def __call__(self, ctx: StepContext, params: Ingest) -> Report:
            return Report(ref=params.doc_id)

    body = SlottedBody()
    assert own_source(body) is None
    assert body_hints(body) == {}
    assert deps_param_declared(body, 0) is True


def test_an_unchanged_graph_reuses_its_verdict(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validation is re-PROVED once per unchanged graph: a repeated
    ``validate_compiled`` reads the recorded verdict back instead of
    walking every rule (the cost a spawn, a drive or a runner
    construction would otherwise pay per call)."""
    from taskq.workflows.api import _validate

    passes: list[object] = []
    original = _validate._run_rules  # pyright: ignore[reportPrivateUsage]  # Why: the rules pass is the work the memo elides — the only observable that can count it.

    def counting_rules(compiled: CompiledWorkflow) -> list[Any]:
        passes.append(compiled)
        return original(compiled)

    monkeypatch.setattr(_validate, "_run_rules", counting_rules)

    _app, name = _clean_app()
    compiled = _app._compile(name)  # pyright: ignore[reportPrivateUsage]  # Why: the probe seam — compile without the door's validate, so the pin owns the count.
    _validate.validate_compiled(compiled)
    _validate.validate_compiled(compiled)
    _validate.validate_compiled(compiled)
    assert [c for c in passes if c is compiled] == [compiled], (
        "an unchanged graph re-ran the rules pass on a repeated validation"
    )


@pytest.mark.parametrize("carry_kind", ["mapping", "model"], ids=["mapping", "model"])
def test_a_nested_loop_carry_edit_after_a_clean_verdict_is_revalidated(
    carry_kind: str,
) -> None:
    """The loop declaration is nested inside its node: an in-place edit
    to its carry tree must not hide behind the node's clean verdict.
    A subsequently introduced Promise is E11's unencodable carry."""
    from taskq.workflows.api._validate import validate_compiled

    class Carry(BaseModel):
        handle: object = None

    captured: list[Promise[object]] = []
    initial: dict[str, object] | Carry = {} if carry_kind == "mapping" else Carry()

    async def loop_body(ctx: StepContext, carry: object) -> dict[str, object]:
        return {"carry": carry}

    app = WorkflowApp()

    @app.workflow("nested_loop_carry_mutation")
    def nested_loop_carry_mutation() -> Promise[object]:
        produced = step(_annotated_body, Ingest(doc_id="d1"), key="produce")
        captured.append(produced)
        sink(produced)
        return build(loop("iterate", loop_body, initial=initial, max_iterations=1))

    compiled = app._compile("nested_loop_carry_mutation")  # pyright: ignore[reportPrivateUsage]  # Why: compile without registration so the test controls the first clean verdict.
    validate_compiled(compiled)
    if isinstance(initial, dict):
        initial["handle"] = captured[0]
    else:
        initial.handle = captured[0]

    with pytest.raises(WorkflowValidationError, match="E11-loop-promise-carry"):
        validate_compiled(compiled)


def test_the_validation_verdict_releases_its_compiled_graph() -> None:
    """A per-request compile is not pinned by its remembered verdict."""
    from taskq.workflows.api._validate import validate_compiled

    app, name = _clean_app()
    compiled = app._compile(name)  # pyright: ignore[reportPrivateUsage]  # Why: an unregistered graph has no registry owner, leaving the memo as the only possible retainer.
    validate_compiled(compiled)
    reference = weakref.ref(compiled)
    del compiled

    gc.collect()
    assert reference() is None, "the validation verdict pinned a graph nothing else references"


def test_the_validation_verdict_releases_a_graph_body_reference_cycle() -> None:
    """A closure-generated body may reference its own graph. The memo
    must not turn that collectable cycle into a process-lifetime root."""
    from taskq.workflows.api._validate import validate_compiled

    def mint() -> weakref.ref[object]:
        graph_references: list[CompiledWorkflow] = []

        async def body(ctx: StepContext, params: Ingest) -> Report:
            return Report(ref=params.doc_id if graph_references else "missing")

        app = WorkflowApp()

        @app.workflow("graph_body_cycle")
        def graph_body_cycle() -> Promise[object]:
            return build(step(body, Ingest(doc_id="d1"), key="produce"))

        compiled = app._compile("graph_body_cycle")  # pyright: ignore[reportPrivateUsage]  # Why: an unregistered graph leaves the memo as the only possible external root.
        graph_references.append(compiled)
        validate_compiled(compiled)
        return weakref.ref(compiled)

    reference = mint()
    gc.collect()
    assert reference() is None, "the verdict's callable snapshot rooted the graph/body cycle"


def test_the_validation_verdict_releases_a_graph_dependency_reference_cycle() -> None:
    """A bound dependency may refer back to its graph without the verdict
    turning that collectable cycle into a process-lifetime root."""
    from taskq.workflows.api._validate import validate_compiled

    @dataclass
    class Dependency:
        graph: CompiledWorkflow | None = None

    def mint() -> weakref.ref[object]:
        dependency = Dependency()
        app = WorkflowApp(deps=dependency)

        @app.workflow("graph_dependency_cycle")
        def graph_dependency_cycle() -> Promise[object]:
            return build(step(_annotated_body, Ingest(doc_id="d1"), key="produce"))

        compiled = app._compile("graph_dependency_cycle")  # pyright: ignore[reportPrivateUsage]  # Why: an unregistered graph leaves the memo as the only possible external root.
        dependency.graph = compiled
        validate_compiled(compiled)
        return weakref.ref(compiled)

    reference = mint()
    gc.collect()
    assert reference() is None, "the verdict's dependency snapshot rooted the graph cycle"


def test_the_validation_verdict_releases_a_factory_reference_cycle() -> None:
    """A lazy dependency factory may close over its dynamically built graph.

    The validation snapshot must record the declaration's identity and product
    type without retaining the factory's closure through the cached verdict.
    """
    from taskq.workflows.api._validate import validate_compiled

    def mint() -> weakref.ref[object]:
        graph_references: list[CompiledWorkflow] = []

        def dependency_factory() -> Report:
            return Report(ref="present" if graph_references else "missing")

        app = WorkflowApp(deps_factory=dependency_factory)

        @app.workflow("graph_factory_cycle")
        def graph_factory_cycle() -> Promise[object]:
            return build(step(_annotated_body, Ingest(doc_id="d1"), key="produce"))

        compiled = app._compile("graph_factory_cycle")  # pyright: ignore[reportPrivateUsage]  # Why: an unregistered graph leaves the memo as the only possible external root.
        graph_references.append(compiled)
        validate_compiled(compiled)
        return weakref.ref(compiled)

    reference = mint()
    gc.collect()
    assert reference() is None, "the verdict's factory snapshot rooted the graph cycle"


def test_a_graph_mutated_after_its_verdict_is_revalidated_and_refused() -> None:
    """The compile is only SHALLOWLY frozen: a post-validation mutation to
    the node mapping or a declaration still re-validates and is refused.
    The clean verdict earned earlier vouches for nothing else."""
    from taskq.workflows.api._validate import validate_compiled

    app, name = _clean_app()
    compiled = app.get(name)  # the door validated + remembered the clean verdict
    validate_compiled(compiled)  # the verdict is read back here

    # a parent edge added after the verdict: the cycle is still refused.
    compiled.nodes["produce"].parents = (*compiled.nodes["produce"].parents, "consume")
    with pytest.raises(WorkflowValidationError, match="E1-acyclicity"):
        validate_compiled(compiled)

    # a declaration removed from the compiled mapping: re-walked, refused.
    other_app, other_name = _clean_app()
    other = other_app.get(other_name)
    other.nodes.pop("consume")
    with pytest.raises(WorkflowValidationError, match="E2-produced-never-consumed"):
        validate_compiled(other)

# Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The API surface's pins (E9, E10, E5's signature order):

* **E9-ctx-annotation**: a LYING ctx annotation (a fabricated
  stand-in) is the BUILD refusal (the PICKED door: the annotation is
  verification, not documentation — the docs' claim "the checker
  verifies the body's ctx.* reads" is unconditional).
* **E10-arity**: a body taking MORE params than wired is the
  BUILD refusal (the mismatch is caught at build, never riding the
  retry ladder mid-flow).
* **E5's signature-ordered map**: the LEGITIMATE mixed signature
  (``step(body, p, 3)`` for ``body(ctx, item: Report, page: int)``)
  GREENS (the cross-product's false positive is dead) and the genuine
  mismatch still refuses (both faces pinned).
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
from taskq.workflows.api._validate import WorkflowValidationError


class Report(BaseModel):
    ref: str


class Ingest(BaseModel):
    doc_id: str


class Other(BaseModel):
    n: int


class _FabricatedCtx:
    """The lie (F3-1's rejected stand-in): an anything-goes context —
    the checker verifies the body's ctx.* reads against THIS, every face
    reports clean, nothing verified."""


# ── F3-1: E9 — the ctx annotation's conformance ─────────────────────────


def test_e9_the_fabricated_ctx_annotation_is_the_build_refusal() -> None:
    """The lie is the build refusal: a body whose ctx annotation is a
    fabricated stand-in never compiles (the docs' verification claim is
    unconditional now)."""
    app = WorkflowApp()

    async def lying_body(ctx: _FabricatedCtx, params: Ingest) -> Report:  # type: ignore[reportInvalidTypeForm]  # Why: the lie itself — the probe's subject.
        return Report(ref=params.doc_id)  # type: ignore[return-value]  # Why: the lie's body reads nothing.

    @app.workflow("e9_lying_ctx")
    def e9_lying_ctx() -> Promise[object]:
        return build(
            step(lying_body, Ingest(doc_id="d1"), key="solo")  # pyright: ignore[reportCallIssue]  # Why: the fabricated ctx body is this pin's deliberate static-door violation.
        )

    # the probe seam (app._compile): the door (app.get) raises on the
    # graph's error — the pin's subject is the compiled graph's own
    # validate() report, so the probe compiles without the door.
    compiled = app._compile("e9_lying_ctx")
    from taskq.workflows.api._validate import _run_rules

    e9 = [d for d in _run_rules(compiled) if d.rule == "E9-ctx-annotation"]
    assert e9, "the fabricated ctx annotation was not rejected (the erasure ships)"
    assert "StepContext" in e9[0].message
    # And the build door refuses (the errors raise):
    with pytest.raises(WorkflowValidationError, match="E9-ctx-annotation"):
        compiled.validate()


def test_e9_the_honest_annotation_greens() -> None:
    """The HONEST annotation: ``ctx: StepContext`` (the documented
    annotation) greens — the rule refuses lies, never the truth."""
    app = WorkflowApp()

    async def honest_body(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    @app.workflow("e9_honest_ctx")
    def e9_honest_ctx() -> Promise[object]:
        return build(step(honest_body, Ingest(doc_id="d1"), key="solo"))

    compiled = app.get("e9_honest_ctx")
    compiled.validate()  # zero findings


# ── F3-2: E10 — the arity gap ────────────────────────────────────────────


def test_e10_the_over_arity_body_is_the_build_refusal() -> None:
    """The arity gap's fix: a body taking MORE params than wired is the
    BUILD refusal — the mismatch never reaches the ladder."""
    app = WorkflowApp()

    async def over_arity(ctx: Any, params: Ingest, extra: str, more: int) -> Report:
        return Report(ref=params.doc_id)

    @app.workflow("e10_over_arity")
    def e10_over_arity() -> Promise[object]:
        return build(step(over_arity, Ingest(doc_id="d1"), key="solo"))

    # the probe seam (app._compile): the door would raise — the pin's
    # subject is the graph's own validate() report.
    compiled = app._compile("e10_over_arity")
    with pytest.raises(WorkflowValidationError, match="E10-arity"):
        compiled.validate()


def test_e10_the_exact_arity_greens() -> None:
    """The exact arity greens (the rule refuses the mismatch, never the
    wiring)."""
    app = WorkflowApp()

    async def exact(ctx: Any, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    @app.workflow("e10_exact")
    def e10_exact() -> Promise[object]:
        return build(step(exact, Ingest(doc_id="d1"), key="solo"))

    app.get("e10_exact").validate()


# ── F3-4: E5's signature-ordered map ────────────────────────────────────


def test_e5_the_legitimate_mixed_signature_greens() -> None:
    """The zero-false-positive pin: ``step(body, p, 3)`` for
    ``body(ctx, item: Report, page: int)`` — the mixed promise/data
    signature GREENS (the cross-product rejected it before; the map is
    by signature order now)."""
    app = WorkflowApp()

    async def source_body(ctx: Any, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    async def mixed_body(ctx: Any, item: Report, page: int) -> str:
        return f"{item.ref}:{page}"

    @app.workflow("e5_mixed")
    def e5_mixed() -> Promise[object]:
        p = step(source_body, Ingest(doc_id="d1"), key="src")
        return build(step(mixed_body, p, 3, key="tail"))

    app.get("e5_mixed").validate()  # the mixed signature: green


def test_e5_the_genuine_mismatch_still_refuses() -> None:
    """The genuine mismatch still refuses (the signature-ordered
    comparison sees it): the consumer's param model is unrelated to its
    own wired parent's product."""
    app = WorkflowApp()

    async def source_body(ctx: Any, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    async def mismatched(ctx: Any, item: Other) -> str:
        return item.n.__str__()

    @app.workflow("e5_mismatch")
    def e5_mismatch() -> Promise[object]:
        p = step(source_body, Ingest(doc_id="d1"), key="src")
        return build(step(mismatched, p, key="tail"))

    with pytest.raises(WorkflowValidationError, match="E5-incompatible-consumer"):
        app.get("e5_mismatch").validate()


# ── finding 13: E10's message states the signature's counts ─────────────


def test_e10_the_message_states_the_signature_actually_declared() -> None:
    """(de-slopped): the arity rule fires on the
    signature the body ACTUALLY declares — never the resolved-hints
    count. An annotated-only count misses: a
    partially-annotated body (``def body(ctx, params: Ingest, page)``)
    slipped the rule entirely (the runtime TypeError this rule exists to
    refuse). The contract is the RULE + the SUBJECT: E10-arity on the
    offending body, naming the signature's own param identifiers — the
    numbers' sentence is wording, never pinned (the de-slop law)."""
    app = WorkflowApp()

    async def partial(ctx: Any, params: Ingest, page: object) -> Ingest:
        # `page` is unannotated-in-kind on purpose: an annotated-only rule
        # counted only the annotated params and skipped this body
        # entirely. `object` keeps pyright quiet without adding the
        # annotation the old message counted.
        return params

    @app.workflow("e10_partial_arity_message")
    def e10_partial_arity_message() -> object:
        return build(step(partial, key="solo"))

    compiled = app._compile("e10_partial_arity_message")
    with pytest.raises(WorkflowValidationError, match="E10-arity") as exc_info:
        compiled.validate()
    message = str(exc_info.value)
    # the signature's own identifiers — both params the body declares,
    # annotated or not.
    assert "params" in message and "page" in message, (
        f"the message omits the signature's own identifiers: {message}"
    )


def test_e10_the_message_counts_the_wiring_actually_provided() -> None:
    """The provided-count face (de-slopped): a body of 4 declared params
    wired 2 sources is E10's class on the offending node — the rule
    firing on the right subject is the contract. the PARTITION (the E12
    merge's ruling): exactly one param beyond the wiring is the deps
    contract's opt-in (E12's class — it names the bind-or-drop fix);
    TWO or MORE beyond the wiring can never be a deps shape — the arity
    mismatch is E10's."""
    app = WorkflowApp()

    async def four(ctx: Any, a: Ingest, b: Ingest, c: Ingest, d: Ingest) -> Ingest:
        return a

    @app.workflow("e10_provided_count")
    def e10_provided_count() -> object:
        return build(step(four, Ingest(doc_id="1"), Ingest(doc_id="2"), key="solo"))

    with pytest.raises(WorkflowValidationError, match="E10-arity") as exc_info:
        app._compile("e10_provided_count").validate()
    message = str(exc_info.value)
    assert "'solo'" in message, f"the refusal must NAME the offending node: {message}"
    assert "a, b, c, d" in message, (
        f"the refusal must carry the signature's own identifiers: {message}"
    )


def test_e12_owns_the_single_param_beyond_the_wiring() -> None:
    """The partition's other face (the E12 merge's ruling, pinned from
    the boundary): a body of 3 declared params wired 2 sources — the
    +1 shape — is E12's class, not E10's: the wiring never provides the
    third, so the deps contract owns it (refused here because the app
    binds no deps). A pin written against the pre-E12 world (this shape
    expecting E10-arity) — the
    partition is now pinned from both sides."""
    app = WorkflowApp()

    async def three(ctx: Any, a: Ingest, b: Ingest, c: Ingest) -> Ingest:
        return a

    @app.workflow("e12_owns_the_plus_one_shape")
    def e12_plus_one() -> Promise[object]:
        return build(step(three, Ingest(doc_id="1"), Ingest(doc_id="2"), key="solo"))

    with pytest.raises(WorkflowValidationError, match="E12-deps-contract") as exc_info:
        app.get("e12_owns_the_plus_one_shape")
    message = str(exc_info.value)
    assert "E10" not in message, f"the +1 shape leaked into E10's class: {message}"
    assert "'solo'" in message, f"the refusal must NAME the offending node: {message}"
    assert "'c'" in message, f"the refusal must name the deps param's own identifier: {message}"


# ── finding 12: E11 walks the carry's structure ──────────────────────────


def test_e11_the_nested_promise_carry_is_refused() -> None:
    """a promise handle NESTED inside the
    initial carry — a dict's value — died the same mid-flow death the
    bare handle does (the rehydration's walk passes the handle through
    unchanged into the jsonb write; the claim→crash→reclaim loop died
    UnencodableValue after the rows existed, untyped by any compile
    rule). The validator walks the carry's STRUCTURE — the
    same walk the rehydration does — and refuses the nested handle at
    the construction door, E11 at any depth."""
    from taskq.workflows import loop

    class Carry(BaseModel):
        n: int

    async def loop_body(ctx: Any, carry: Carry) -> Carry:
        return carry

    app = WorkflowApp()

    @app.workflow("e11_nested_carry")
    def e11_nested_carry() -> object:
        parent = step(lambda ctx: None, key="parent")  # pyright: ignore[reportCallIssue]  # Why: a graph handle seed only; the sync lambda never runs and the nested-carry refusal is the pin.
        return build(loop("l1", loop_body, initial={"parent": parent}))

    with pytest.raises(WorkflowValidationError, match="E11-loop-promise-carry") as exc_info:
        app._compile("e11_nested_carry").validate()
    message = str(exc_info.value)
    assert "l1" in message, (
        f"the refusal must NAME the offending loop (the bare-handle face's subject): {message}"
    )


def test_e11_the_nested_promise_deep_in_generics_is_refused() -> None:
    """The structure walk's depth face: a handle inside a list inside a
    dict is refused — the walk reaches every shape the rehydration's
    codec can reach."""
    from taskq.workflows import loop

    class Carry(BaseModel):
        n: int

    async def loop_body(ctx: Any, carry: Carry) -> Carry:
        return carry

    app = WorkflowApp()

    @app.workflow("e11_deep_carry")
    def e11_deep_carry() -> object:
        parent = step(lambda ctx: None, key="parent")  # pyright: ignore[reportCallIssue]  # Why: a graph handle seed only; the sync lambda never runs and the nested-carry refusal is the pin.
        return build(loop("l1", loop_body, initial=[Carry(n=0), {"deep": parent}]))

    with pytest.raises(WorkflowValidationError, match="E11-loop-promise-carry"):
        app._compile("e11_deep_carry").validate()


def test_e11_the_honest_value_carry_still_greens() -> None:
    """The walk refuses HANDLES, never values: an honest dict/list/model
    carry validates clean (the zero-false-positive doctrine's own
    balance)."""
    from taskq.workflows import loop

    class Carry(BaseModel):
        n: int

    async def loop_body(ctx: Any, carry: Carry) -> Carry:
        return carry

    app = WorkflowApp()

    @app.workflow("e11_honest_carry")
    def e11_honest_carry() -> object:
        return build(loop("l1", loop_body, initial=[Carry(n=0), {"deep": "value"}]))

    app._compile("e11_honest_carry").validate()

"""The api-surface pins: the decorator's composition contract
(F3 — no second, invisible actor population), the gate
declaration doors, and the Mermaid emission's shape vocabulary (the
golden's grammar).

Coverage note: these pins exist because the estate floor (90 branch)
APPLIES to the API modules — every branch below is a behavior, and a
behavior without a pin is a defect on layaway.
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, sink, step
from taskq.workflows.api._graph import GateDecl
from tests._wf_fixtures import runtime_refusal_builder


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


class Approval(BaseModel):
    verdict: str


class Escalate(BaseModel):
    reason: str


async def _body(ctx: StepContext, params: Ingest) -> Report:
    """The report body (the direct-call form's probe)."""
    return Report(ref=params.doc_id)  # pragma: no cover - the runner drives real bodies


# ── the F3 composition: the workflow actor is visible to the estate ────


def test_actor_projects_the_estate_carrier() -> None:
    """Pin 9's composition assertion (the registry-omits variant reds):
    the workflow actor projects the ``ActorConfig``-compatible carrier —
    the same shape the config sync + the guards + ``TASKQ_QUEUES_STRICT``
    consume, IN the REAL PROJECTION'S one VOCABULARY (the — the
    ``ActorConfig`` field set, the ``workflow_actor`` metadata mark; the
    the workflow-namespaced actor name and the
    ``ActorRef``-shaped max_attempts/retry_kind fields were a second,
    divergent scheme). The capacity terms declared ride the row; the
    reservations do not (no field — the ensure-slots pass owns their
    materialization) and ``max_pending`` is off the wf surface (the —
    the row seeds it UNSET)."""
    app = WorkflowApp()
    decorate = app.actor(queue="gpu", max_attempts=5, retry_kind="permanent")
    handle = decorate(_body)
    config = handle.actor_config()
    assert config == {
        "actor": "_body",
        "queue": "gpu",
        "max_concurrent": None,
        "result_ttl": None,
        "metadata": {"workflow_actor": True},
        "capacity_owner": "operator",
    }
    assert handle.max_attempts == 5 and handle.retry_kind == "permanent"


def test_actor_preserves_the_function_identity() -> None:
    """The decorator is SUGAR: the handle preserves ``__name__``/
    ``__doc__``/``__annotations__`` (attribute reads fall through) and is
    DIRECTLY callable for unit tests (the body's own signature)."""
    app = WorkflowApp()
    decorate = app.actor()
    handle = decorate(_body)
    assert handle.name == "_body"
    assert handle.__name__ == "_body"  # type: ignore[attr-defined]  # Why: the fall-through is the pin (the callable-preserving decorator).
    assert "workflow actor handle" in handle.__doc__  # type: ignore[attr-defined]
    assert handle.__annotations__ is _body.__annotations__
    # The direct call (the unit-test form) runs the body.
    report = asyncio_run(handle(None, Ingest(doc_id="d1")))
    assert isinstance(report, Report)


def asyncio_run(coro: Any) -> Any:
    import asyncio

    return asyncio.new_event_loop().run_until_complete(coro)


# ── the declaration doors ───────────────────────────────────────────────


def test_the_removed_channel_registry_is_absent_from_the_public_surface() -> None:
    """The live ``GateDecl`` graph has no second channel registry on the
    modules, app, or compiled workflow."""
    import taskq.workflows as workflows_surface
    import taskq.workflows.api as api_surface
    from taskq.workflows import CompiledWorkflow

    for module in (workflows_surface, api_surface):
        for name in ("SignalChannel", "TypedGate"):
            assert not hasattr(module, name)
            assert name not in module.__all__

    app = WorkflowApp()
    compiled = CompiledWorkflow("without_channel", {}, (), None)
    assert not hasattr(app, "channel")
    assert not hasattr(compiled, "channel")


def test_duplicate_declaration_refused() -> None:
    """Two declarations of one workflow name on one app — a coding
    error, refused (the same no-shadow law the registry enforces)."""
    app = WorkflowApp()

    @app.workflow("dup")
    def first() -> Promise[object]:
        return build(step(_body, Ingest(doc_id="d"), key="a"))

    with pytest.raises(Exception, match="already declared"):

        @app.workflow("dup")
        def second() -> Promise[object]:
            return build(step(_body, Ingest(doc_id="d"), key="b"))


def test_unknown_workflow_get_refused_loudly() -> None:
    """``get`` of an undeclared name — the LOUD KeyError (never a silent
    empty compile)."""
    app = WorkflowApp()
    with pytest.raises(KeyError, match="not declared"):
        app.get("never-declared")


def test_non_promise_build_return_refused() -> None:
    """The build function's return IS the terminal promise — a bare dict
    (the closure-shaped mistake) is the loud build error."""
    app = WorkflowApp()

    def bad_return() -> object:
        step(_body, Ingest(doc_id="d"), key="a")
        return {"not": "a promise"}

    app.workflow("bad_return")(runtime_refusal_builder(bad_return))

    with pytest.raises(TypeError, match="terminal promise"):
        app.get("bad_return")


def test_gate_declaration_rides_the_compile() -> None:
    """The gate is COMPILE-VISIBLE: the node's declared gates ride the
    compiled graph (the mermaid render's hold nodes + the W1 warning
    read them from here)."""
    from taskq.workflows import gather

    async def gated(ctx: StepContext, params: Ingest) -> object:
        # E14's law: the declared gate's body waits on it (a declared
        # seat with no waiter is the build refusal).
        return await ctx.wait_signal(
            (Approval, Escalate), timeout_s=30.0
        )  # pragma: no cover - the runner drives real bodies

    app = WorkflowApp()

    @app.workflow("gated")
    def gated_wf() -> Promise[object]:
        gate = GateDecl(
            name="Approval",
            payload_models=(Approval, Escalate),
            timeout_s=30.0,
            on_timeout="fail",
        )
        return build(step(gated, Ingest(doc_id="d"), key="g", gates=(gate,)))

    compiled = app.get("gated")
    node = compiled.nodes["g"]
    assert node.gates[0].payload_models == (Approval, Escalate)
    assert node.gates[0].timeout_s == 30.0
    _ = gather


# ── the Mermaid shape vocabulary ────────────────────────────────────────


def test_mermaid_shape_vocabulary() -> None:
    """The emission's grammar: rectangle = plain actor, ``[[...]]`` =
    the gather join, ``{{...}}`` = the collapsed map's join, ``([(...)])``
    = the HOLD node (its gate + timeout policy ON the node), and the
    label fallback for an unresolvable type."""
    from taskq.workflows import gather, map_source

    async def map_item(ctx: StepContext, report: Report) -> dict[str, int]:
        return {"n": 1}  # pragma: no cover - the runner drives real bodies

    async def hold_body(ctx: StepContext, params: Ingest) -> object:
        # E14's law: the declared gate's body waits on it.
        return await ctx.wait_signal((Approval,), timeout_s=None)  # pragma: no cover

    app = WorkflowApp()

    @app.workflow("shapes")
    def shapes() -> Promise[object]:
        gate = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=None)
        plain = step(_body, Ingest(doc_id="d"), key="plain")
        sink(plain)
        joined = gather([plain])
        sink(joined)
        mapped = map_source(plain, map_item)
        sink(mapped)
        return build(
            step(
                hold_body,
                Ingest(doc_id="d"),
                key="hold",
                gates=(gate,),
            )
        )

    text = app.get("shapes").mermaid()
    assert (
        'plain(["plain' in text
    )  # the map source's stadium (it forks children — the arms-render fix)
    assert "⇢ map:" in text  # the map's item body on the label
    assert 'gather[["gather"]]' in text  # the gather join
    assert 'plain.join{{"plain.join"}}' in text  # the collapsed map join
    assert "hold([(" in text  # the hold node
    assert "⏳" in text and "Approval" in text  # the gate's policy rides it


def test_mermaid_gate_timeout_renders_the_normalized_seconds() -> None:
    """The hold node's timeout policy renders the duration law's own
    form: the normalized seconds float. A ``timedelta`` declaration and
    a bare-number declaration render the identical policy text —
    Python's ``timedelta`` repr never leaks into the diagram."""
    from datetime import timedelta

    async def hold_body(ctx: StepContext, params: Ingest) -> object:
        # E14's law: the declared gate's body waits on it.
        return await ctx.wait_signal((Approval,), timeout_s=None)  # pragma: no cover

    def _emission(timeout_s: object) -> str:
        app = WorkflowApp()

        @app.workflow("timedelta-hold")
        def timedelta_hold() -> Promise[object]:
            gate = GateDecl(name="Approval", payload_models=(Approval,), timeout_s=timeout_s)
            return build(
                step(
                    hold_body,
                    Ingest(doc_id="d"),
                    key="hold",
                    gates=(gate,),
                )
            )

        return app.get("timedelta-hold").mermaid()

    assert "⏳Approval/30.0s" in _emission(timedelta(seconds=30))
    assert "⏳Approval/30.0s" in _emission(30.0)  # the dual form renders identically
    assert "⏳Approval/90.0s" in _emission(
        timedelta(minutes=1, seconds=30)
    )  # 90s, the normalized form
    assert "0:01:30" not in _emission(timedelta(minutes=1, seconds=30))  # no repr leak
    assert "⏳Approval/∞" in _emission(None)  # the undeclared-timeout face


def test_mermaid_label_and_shape_edges() -> None:
    """The emission's edge branches (the pure functions' unit lane): the
    unresolvable label's fallback, the class-path shortening, and the
    non-gated map shapes."""
    from taskq.workflows.api._mermaid import _label_of, _shape

    assert _label_of(None) == "?"  # the fallback (a bodyless parent)
    assert _label_of(Report) == "Report"  # the class path shortens
    assert _label_of("list[Report]") == "list[Report]"  # the string spelling passes through
    assert _shape("step", False) == ("[", "]")
    assert _shape("step", True) == ("([(", ")])")  # the hold shape
    assert _shape("map_source", False) == ("([", "])")
    assert _shape("map_join", False) == ("{{", "}}")
    assert _shape("gather", False) == ("[[", "]]")


def test_the_documented_backpressure_control_is_importable_at_its_documented_path() -> None:
    """The docs bless ``taskq.workflows.EmitBackpressure`` (the guide's
    saturation section and the API reference's control route) — the
    author-facing typed control is a PUBLIC SURFACE name: importable at the
    documented root path, present in the package's own ``__all__`` (a
    documented type cannot vanish from the surface without a red pin)."""
    import taskq.workflows as workflows_surface
    from taskq.workflows import EmitBackpressure

    assert workflows_surface.EmitBackpressure is EmitBackpressure
    assert "EmitBackpressure" in workflows_surface.__all__
    # The control's vocabulary: the signal is the typed capacity control,
    # deliberately NOT an error-ladder member.
    control = EmitBackpressure(page_width=2, bound=3, outstanding=1)
    assert control.page_width == 2 and control.bound == 3 and control.outstanding == 1


def test_cancel_vocabulary_is_reexported_from_the_workflows_surface() -> None:
    """``from taskq.workflows import CancelOrigin`` resolves to the CORE
    enum (``taskq.context.CancelOrigin``) a workflow body compares against —
    one vocabulary, never a shadow copy — and the injectable carrier the
    direct door's ``cancel_state=`` accepts rides the same public surface.
    Both names are in the package's own ``__all__`` so neither can vanish
    without a red pin."""
    import taskq.context as core_context
    import taskq.workflows as workflows_surface
    from taskq.workflows import CancelOrigin, CancelState

    assert CancelOrigin is core_context.CancelOrigin
    assert {"CancelOrigin", "CancelState"} <= set(workflows_surface.__all__)
    # the injected carrier's default: unset event, no origin, no metadata.
    state = CancelState()
    assert state.cancel_event.is_set() is False
    assert state.cancel_origin is CancelOrigin.NONE
    assert state.cancel_reason is None and state.cancel_principal is None


def test_cancel_carrier_annotations_resolve_for_runtime_reflection() -> None:
    """The new injection surface is introspectable by dependency-injection
    and documentation tools: every newly annotated door can resolve its
    ``CancelCarrier`` annotation outside the type checker's process."""
    from typing import get_type_hints

    from taskq.workflows import FlowRunner, run
    from taskq.workflows._worker_execution import execute_flow_job
    from taskq.workflows.api._ctx import build_step_context
    from taskq.workflows.api._ctx_cancel import CancelCarrier
    from taskq.workflows.api._runner_loop import LoopOps

    doors = (
        run,
        FlowRunner.__init__,
        FlowRunner.run_fleet_claimed_step,
        build_step_context,
        execute_flow_job,
        LoopOps._run_loop_node,
        LoopOps._drive_loop,
    )
    for door in doors:
        assert get_type_hints(door)["cancel_state"] == CancelCarrier | None, door


def test_actor_and_loop_annotations_resolve_for_runtime_reflection() -> None:
    """Public actor-handle and loop doors stay introspectable at runtime so
    documentation and reflection tools can resolve their annotations via
    ``typing.get_type_hints``."""
    from typing import get_overloads, get_type_hints

    from taskq.workflows import StepContext, WorkflowApp, loop
    from taskq.workflows.api import WorkflowActor

    fn_getter = WorkflowActor.fn.fget
    assert fn_getter is not None

    assert isinstance(get_type_hints(WorkflowActor), dict)
    init_hints = get_type_hints(WorkflowActor.__init__)
    fn_hints = get_type_hints(fn_getter)
    call_hints = get_type_hints(WorkflowActor.__call__)
    actor_hints = get_type_hints(WorkflowApp.actor)
    loop_hints = get_type_hints(loop)

    assert "fn" in init_hints
    assert "return" in fn_hints
    assert call_hints["ctx"] is StepContext
    assert "fn" in actor_hints
    assert "body" in loop_hints

    for door in (WorkflowApp.actor, loop):
        overloads = get_overloads(door)
        assert overloads
        for overload in overloads:
            assert "return" in get_type_hints(overload), overload


def test_map_source_annotations_resolve_for_runtime_reflection() -> None:
    """Mapping overloads stay resolvable for runtime documentation tools."""
    from typing import get_overloads, get_type_hints

    from taskq.workflows import map_source

    assert "body" in get_type_hints(map_source)
    overloads = get_overloads(map_source)
    assert overloads
    for overload in overloads:
        assert "body" in get_type_hints(overload), overload

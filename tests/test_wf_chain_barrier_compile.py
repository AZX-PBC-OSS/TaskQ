"""Compile-time, validation, Mermaid, and FlowRunner lease tests for ``chain_barrier``."""

from __future__ import annotations

import enum
from datetime import timedelta
from typing import Any, cast

import pytest
from pydantic import BaseModel

import taskq.workflows as workflows
from taskq.workflows import (
    Chain,
    ChainBarrierSummary,
    FlowRunner,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowBuildError,
    build,
    chain_barrier,
    chain_source,
    gather,
    step,
)
from taskq.workflows.api._graph import BuildGraph, active_graph
from taskq.workflows.api._graph import Promise as GraphPromise
from taskq.workflows.api._validate import WorkflowValidationError, _run_rules
from taskq.workflows.chain import DONE, Route


class _Outcome(enum.Enum):
    OK = "ok"


class _OtherReport(BaseModel):
    total: int


async def _leaf(ctx: StepContext, item: object) -> _Outcome:
    return _Outcome.OK


async def _source_body(ctx: StepContext) -> None:
    return None


async def _commit_body(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


async def _unrelated_body(ctx: StepContext, value: object) -> dict[str, object]:
    return {"value": value}


async def _incompatible_consumer(ctx: StepContext, summary: _OtherReport) -> dict[str, object]:
    return {}


def _chain(name: str, *, step_key: str = "leaf") -> Chain:
    return Chain(
        name=f"barrier-chain-{name}",
        start=step_key,
        steps={step_key: Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


def _single_barrier_flow(
    name: str,
    *,
    source_actor: str = "wf",
    source_queue: str = "default",
    actor: str | None = None,
    queue: str | None = None,
    consumer: Any = _commit_body,
) -> Any:
    app = WorkflowApp()

    @app.workflow(name, max_in_flight=2)
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(
            _chain(name), _source_body, key="src", actor=source_actor, queue=source_queue
        )
        return build(step(consumer, chain_barrier(src, actor=actor, queue=queue), key="commit"))

    return app.get(name)


def test_public_exports_include_chain_barrier_and_summary() -> None:
    from taskq.workflows.chain import ChainBarrierSummary as ChainModuleSummary

    assert workflows.ChainBarrierSummary is ChainModuleSummary
    assert {"chain_barrier", "ChainBarrierSummary"} <= set(workflows.__all__)


@pytest.mark.parametrize(
    ("actor", "queue", "expected"),
    [
        (None, None, ("chain-src", "chain-q")),
        ("barrier-actor", None, ("barrier-actor", "chain-q")),
        (None, "barrier-q", ("chain-src", "barrier-q")),
        ("barrier-actor", "barrier-q", ("barrier-actor", "barrier-q")),
    ],
)
def test_single_barrier_wiring_placement_and_idempotent_recompile(
    actor: str | None, queue: str | None, expected: tuple[str, str]
) -> None:
    app = WorkflowApp()
    name = f"barrier_single_{expected[0]}_{expected[1]}".replace("-", "_")

    @app.workflow(name)
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(
            _chain(name), _source_body, key="src", actor="chain-src", queue="chain-q"
        )
        return build(step(_commit_body, chain_barrier(src, actor=actor, queue=queue), key="commit"))

    first, second = app.get(name), app.get(name)
    barrier = first.nodes["src.barrier"]
    assert first.nodes.keys() == second.nodes.keys()
    assert (barrier.kind, barrier.barrier_source, barrier.parents) == ("chain_barrier", "src", ())
    assert (barrier.actor, barrier.queue) == expected
    assert first.nodes["commit"].parents == ("src.barrier",)


def test_multiple_barriers_compile_independently_into_shared_fanin() -> None:
    app = WorkflowApp()

    @app.workflow("barrier_multi_target")
    def build_flow() -> Promise[list[ChainBarrierSummary]]:
        left = chain_barrier(
            chain_source(_chain("left", step_key="left_leaf"), _source_body, key="left")
        )
        right = chain_barrier(
            chain_source(_chain("right", step_key="right_leaf"), _source_body, key="right")
        )
        return build(gather([left, right]))

    compiled = app.get("barrier_multi_target")
    assert compiled.nodes["left.barrier"].barrier_source == "left"
    assert compiled.nodes["right.barrier"].barrier_source == "right"
    gather_node = next(node for node in compiled.nodes.values() if node.kind == "gather")
    assert set(gather_node.parents) == {"left.barrier", "right.barrier"}


def test_compile_rejects_non_chain_missing_and_duplicate_barrier_targets() -> None:
    app = WorkflowApp()

    @app.workflow("barrier_non_chain")
    def over_step() -> Promise[ChainBarrierSummary]:
        return build(chain_barrier(step(_unrelated_body, {"a": 1}, key="plain")))

    with pytest.raises(WorkflowBuildError, match="waits on a chain_source"):
        app.get("barrier_non_chain")

    @app.workflow("barrier_missing_target")
    def missing_target() -> Promise[ChainBarrierSummary]:
        return build(chain_barrier(GraphPromise("ghost", None, active_graph())))

    with pytest.raises(WorkflowBuildError, match="names no node"):
        app.get("barrier_missing_target")

    @app.workflow("barrier_duplicate")
    def duplicate() -> Promise[ChainBarrierSummary]:
        src = chain_source(_chain("dup"), _source_body, key="src")
        return build(chain_barrier(src), chain_barrier(src))

    with pytest.raises(WorkflowBuildError, match="already has a barrier"):
        app.get("barrier_duplicate")


@pytest.mark.parametrize("field", ["actor", "queue"])
@pytest.mark.parametrize("value", ["", "   ", "\t\n"])
def test_compile_rejects_blank_placement_override(field: str, value: str) -> None:
    with pytest.raises(WorkflowBuildError, match=f"explicit {field} must be a non-empty string"):
        _single_barrier_flow(f"barrier_blank_{field}", **{field: value})


def test_compile_rejects_chain_step_key_shadowing() -> None:
    app = WorkflowApp()
    shadow_chain = Chain(
        name="barrier-shadow-chain",
        start="leaf",
        steps={
            "leaf": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE})),
            "src.barrier": Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE})),
        },
    )

    @app.workflow("barrier_shadows_chain")
    def flow_a() -> Promise[ChainBarrierSummary]:
        return build(chain_barrier(chain_source(shadow_chain, _source_body, key="src")))

    with pytest.raises(WorkflowBuildError, match="declared chain already uses as a step key"):
        app.get("barrier_shadows_chain")

    @app.workflow("post_barrier_shadows_chain")
    def flow_b() -> Promise[dict[str, object]]:
        src = chain_source(_chain("post_shadow"), _source_body, key="src")
        return build(step(_commit_body, chain_barrier(src), key="leaf"))

    with pytest.raises(WorkflowBuildError, match="shadows a declared chain's step key"):
        app.get("post_barrier_shadows_chain")


def test_validation_rejects_cross_graph_incompatible_consumer_and_cycle() -> None:
    app = WorkflowApp()

    @app.workflow("barrier_cross_graph")
    def cross_flow() -> Promise[ChainBarrierSummary]:
        return build(chain_barrier(GraphPromise("src", None, BuildGraph())))

    cross_rules = [d.rule for d in _run_rules(app._compile("barrier_cross_graph"))]  # pyright: ignore[reportPrivateUsage]
    assert "E7-cross-graph-promise" in cross_rules

    with pytest.raises(WorkflowValidationError, match="E5-incompatible-consumer"):
        _single_barrier_flow("barrier_bad_consumer", consumer=_incompatible_consumer)

    cyclic = _single_barrier_flow("barrier_cycle")
    cyclic.nodes["src"].parents = (*cyclic.nodes["src"].parents, "commit")
    assert [d.rule for d in _run_rules(cyclic)] == ["E1-acyclicity"]


def test_acyclicity_includes_the_barriers_wait_on_its_source() -> None:
    """The barrier's key-based wait is a dependency for the cycle check.

    A barrier has no ``wf_edge`` from its source, so its wait is declared in
    metadata. If the cycle walk read only ``parents``, a source that depends on
    the barrier's own downstream — or on the barrier — would compile into rows
    that can never release one another.
    """
    compiled = _single_barrier_flow("barrier_source_cycle")
    compiled.nodes["src"].parents = ("commit",)
    assert [d.rule for d in _run_rules(compiled)] == ["E1-acyclicity"]

    self_waiting = _single_barrier_flow("barrier_self_wait")
    self_waiting.nodes["src.barrier"].parents = (
        *self_waiting.nodes["src.barrier"].parents,
        "src.barrier",
    )
    assert [d.rule for d in _run_rules(self_waiting)] == ["E1-acyclicity"]


def test_validation_rejects_mismatched_chain_barrier_kind_and_barrier_source() -> None:
    """``validate_compiled`` rejects both mutable-field broken shapes:
    a non-barrier carrying a ``barrier_source``, and a barrier without one.
    """
    from taskq.workflows import sink
    from taskq.workflows.api._validate import validate_compiled

    non_barrier_with_source = _single_barrier_flow("barrier_mutated_kind")
    non_barrier_with_source.nodes["src.barrier"].kind = "step"
    with pytest.raises(WorkflowValidationError):
        validate_compiled(non_barrier_with_source)

    app = WorkflowApp()

    @app.workflow("barrier_mutated_missing_source")
    def build_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain("mutated_missing_src"), _source_body, key="src")
        sink(src)
        return build(step(_commit_body, chain_barrier(src), key="commit"))

    missing_source_barrier = app.get("barrier_mutated_missing_source")
    missing_source_barrier.nodes["src.barrier"].barrier_source = None
    with pytest.raises(WorkflowValidationError):
        validate_compiled(missing_source_barrier)


def test_validation_rejects_barrier_whose_source_is_no_longer_chain_source() -> None:
    from taskq.workflows.api._validate import validate_compiled

    compiled = _single_barrier_flow("barrier_mutated_source_kind")
    compiled.nodes["src"].kind = "step"

    with pytest.raises(WorkflowValidationError, match="E24-chain-barrier-source"):
        validate_compiled(compiled)


def test_mermaid_renders_barrier_node_and_edges() -> None:
    diagram = _single_barrier_flow("barrier_mermaid").mermaid()
    assert '    src.barrier{"src.barrier ⏸ waits on src"}' in diagram
    assert "    src -.->|all emitted| src.barrier" in diagram
    assert "    src.barrier -->|ChainBarrierSummary| commit" in diagram


@pytest.mark.parametrize(
    "bad_lease", [timedelta(0), timedelta(seconds=-1), timedelta(microseconds=-1)]
)
def test_flow_runner_rejects_non_positive_lock_lease(bad_lease: timedelta) -> None:
    compiled = _single_barrier_flow("barrier_lease_check")
    dummy_pool = cast("Any", object())

    with pytest.raises(ValueError, match="lock_lease must be a positive duration"):
        FlowRunner(compiled, dummy_pool, "public", lock_lease=bad_lease)

    assert FlowRunner(compiled, dummy_pool, "public", lock_lease=None) is not None
    assert FlowRunner(compiled, dummy_pool, "public", lock_lease=timedelta(seconds=30)) is not None

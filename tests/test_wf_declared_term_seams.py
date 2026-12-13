"""The declared-term seams: the wiring faces' stated laws where a term is
declared twice — once by an actor handle, once by the wiring site — or
declared in a second accepted spelling.

Each pin below names a contract the adoption cures state in their own
docstrings and guides, at the input that tells the two declarations apart:

* the step's explicit retry terms override the wired handle's — including
  the value that equals the step's own default (three attempts);
* ``capture_policy=`` and its ``capture=`` alias are one value on the
  workflow decorator, and a disagreement is refused (never a silent winner);
* one workflow name keeps one redactor: a second app redeclaring the
  same name over the same bodies with a different ``redact`` hook is
  refused;
* ``result_ttl=`` accepts a ``timedelta`` on the route arm and the stored
  form is the seconds number (the duration law's "every face").
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from pydantic import BaseModel

from taskq.workflows import (
    Promise,
    RouteArm,
    StepContext,
    WorkflowApp,
    build,
    route,
    step,
)
from taskq.workflows._worker_execution import project_workflow_actor_configs
from taskq.workflows.definitions import DuplicateWorkflowError, WorkflowDef


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


class Item(BaseModel):
    v: int


async def _ingest_body(ctx: StepContext, params: Ingest) -> Report:
    return Report(ref=params.doc_id)


async def _item_source(ctx: StepContext) -> list[Item]:
    return [Item(v=1)]


async def _item_arm(ctx: object, item: Item) -> Item:
    return item


def test_a_step_declaring_three_attempts_overrides_a_handle_declaring_seven() -> None:
    """The explicit-three seam: ``step(max_attempts=3)`` is a DECLARED
    three — the same number as the step's own default, which is why the
    fold's sentinel comparison cannot see it. The wiring site's explicit
    term overrides the handle's seven, exactly as every other explicit
    step term does (``max_concurrent``, ``result_ttl``, ``start_to_close``)
    and as the fold's own docstring states ("the step's explicit param
    still overrides"). A step wired with three attempts against an actor
    declared for seven must ladder three times, not seven.
    """
    app = WorkflowApp()

    @app.actor(max_attempts=7)
    async def seven(ctx: StepContext, params: Ingest) -> Report:
        return await _ingest_body(ctx, params)

    @app.workflow("retry-explicit-three-flow")
    def wf() -> Promise[object]:
        return build(step(seven, Ingest(doc_id="d1"), key="probe", max_attempts=3))

    node = app.get("retry-explicit-three-flow").nodes["probe"]
    assert node.max_attempts == 3, (
        "the step's explicit max_attempts=3 was treated as 'unset': the "
        f"handle's declared {node.max_attempts} attempts won instead — the "
        "explicit step term never overrode, so this node ladders more "
        "attempts than its wiring declares"
    )


def test_a_workflow_capture_policy_and_capture_alias_disagreeing_is_refused() -> None:
    """TWO SPELLINGS, one VALUE: ``capture_policy=`` is the canonical
    workflow-decorator name and ``capture=`` rides as the alias; a
    declaration passing both with different values is refused at the
    workflow declaration. A silent winner here decides which
    payloads a flow captures — the author's ``none`` accidentally
    capturing ``all`` (or the reverse) is a data-handling decision made by
    argument order, not by the author.
    """
    app = WorkflowApp()

    with pytest.raises(ValueError, match="capture"):

        @app.workflow("capture-disagreement-flow", capture="all", capture_policy="none")
        def wf() -> Promise[object]:
            return build(step(_ingest_body, Ingest(doc_id="d1"), key="probe"))


def test_the_capture_alias_accepts_agreeing_and_single_declarations() -> None:
    """The refusal's other side: only two DECLARED values that disagree
    are refused. Unset both (the errors-only default), one spelling
    declared (that value wins), and both declared with the same value are
    all accepted — the None sentinel separates "unset" from "declared the
    default", and equality is agreement, never a disagreement. The
    capture policy is a WORKFLOW-level term: the actor handle carries
    none, so the workflow declaration is the only place it is read from."""
    app = WorkflowApp()

    @app.actor()
    async def the_actor(ctx: StepContext, params: Ingest) -> Report:
        return Report(ref=params.doc_id)

    @app.workflow("capture-agreement-flow", capture_policy="all", capture="all")
    def by_both_same() -> Promise[object]:
        return build(step(the_actor, Ingest(doc_id="d1"), key="ingest"))

    @app.workflow("capture-unset-flow")
    def by_unset() -> Promise[object]:
        return build(step(the_actor, Ingest(doc_id="d1"), key="ingest"))

    @app.workflow("capture-alias-only-flow", capture="none")
    def by_alias_only() -> Promise[object]:
        return build(step(the_actor, Ingest(doc_id="d1"), key="ingest"))

    assert app.get("capture-agreement-flow").capture == "all"
    assert app.get("capture-unset-flow").capture == "errors-only"
    assert app.get("capture-alias-only-flow").capture == "none"


def test_workflow_definition_rejects_the_removed_capture_policy() -> None:
    """Capture is declared on the workflow, not stored as an unused
    definition field. Passing the removed field fails loudly instead of
    suggesting that the registry will honor it."""
    with pytest.raises(TypeError, match="capture_policy"):
        WorkflowDef(
            name="definition-without-capture-policy",
            bodies={},
            capture_policy="all",  # pyright: ignore[reportCallIssue]  # The removed argument is the runtime contract under test.
        )


def test_one_workflow_name_keeps_one_redactor_across_apps() -> None:
    """One workflow name keeps one redactor. The registry's idempotence is
    the deterministic recompile: the same graph registers again as a no-op.
    A second app redeclaring the same name over the same bodies with a
    different ``redact`` hook is refused, because silently keeping the
    first hook would swap, or silently adopt, the function that masks that
    workflow's captured payloads and hold contexts while the graph says
    nothing changed."""

    async def body(ctx: StepContext) -> Report:  # pragma: no cover - identity only
        return Report(ref="r")

    def first_hook(text: str) -> str:
        return text.replace("tenant-acme", "[tenant]")

    def second_hook(text: str) -> str:
        return text

    first = WorkflowApp()

    @first.workflow("redact-conflict-flow", redact=first_hook)
    def by_first_hook() -> Promise[object]:
        return build(step(body, key="work"))

    assert first.get("redact-conflict-flow").redact is first_hook
    # The deterministic recompile through the decoration door is no-op.
    assert first.get("redact-conflict-flow").redact is first_hook

    second = WorkflowApp()

    @second.workflow("redact-conflict-flow", redact=second_hook)
    def by_second_hook() -> Promise[object]:
        return build(step(body, key="work"))

    with pytest.raises(DuplicateWorkflowError, match="redact-conflict-flow"):
        second.get("redact-conflict-flow")


def test_a_route_arms_timedelta_result_ttl_projects_as_seconds() -> None:
    """The duration law's route-arm face: ``RouteArm(result_ttl=…)`` is a
    second-denominated term, so the duration law's "every face" accepts a
    ``timedelta`` and normalizes it to the seconds number that is the only
    stored form. The arm's terms project onto its effective cohort's
    ``ActorConfig`` — the row the boot's config sync writes. A
    ``timedelta`` left unnormalized reaches that row as a duration object
    where the column (and every reader of it) expects seconds.
    """
    app = WorkflowApp()

    @app.workflow("route-arm-ttl-flow")
    def wf() -> Promise[object]:
        src = step(_item_source, key="source")
        routed = route(
            src,
            {
                Item: RouteArm(
                    body=_item_arm,
                    result_ttl=timedelta(minutes=2),
                )
            },
        )
        return build(routed)

    projected = [c for c in project_workflow_actor_configs() if c.actor == "wf"]
    assert projected, "the route arm's cohort never projected"
    assert projected[0].result_ttl == 120.0, (
        "the route arm's declared two-minute result_ttl did not project as "
        f"the seconds number: got {projected[0].result_ttl!r}"
    )

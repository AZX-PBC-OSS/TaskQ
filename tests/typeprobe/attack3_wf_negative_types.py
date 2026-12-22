"""The phase-3 public surface's negative type probes.

Each ``MUST_ERROR(rules...)`` marker names a wrong-shape call that must
RED on both pinned checkers (``[dependency-groups].typeprobe``) with a rule-id
from the marker's DECLARED set — the typed-doors law (BUILD-PROTOCOL
§7b). the EVIDENCE-INTEGRITY ROUND'S WIRING: this file ran DIRECTLY
under its own invocation and ROTTED off the gate (the markers
carried no rule-id declaration — the gate refuses a bare MUST_ERROR, the
assertion must name what it asserts). Wired into ``_gate.py``'s corpus;
the rule-ids below name both checkers' vocabularies.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import Any, assert_type

from pydantic import BaseModel

from taskq.workflows import Promise, WorkflowApp, build, loop, step


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    n: int


class Approval(BaseModel):
    verdict: str


async def _body(ctx: Any, params: Ingest) -> Report:
    return Report(n=1)


def probe_exhaustion_policy_literal() -> None:
    """The ExhaustionPolicy Literal: an off-vocabulary policy must red
    (statically and at runtime the shipped surface never checks it —
    the static door is the only one)."""
    app = WorkflowApp()

    @app.workflow("a3t1")
    def a3t1() -> Promise[object]:
        return build(
            loop("l1", _body, on_exhausted="abort")
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type, no-matching-overload): "abort" is not in Literal["escalate", "fail"]


def probe_sync_until_predicate() -> None:
    """The until= predicate's type: a SYNC closure (returning bool) is
    the rejected dragon — the API demands Callable[[], Awaitable[bool]]."""
    app = WorkflowApp()

    def sync_until() -> bool:
        return True

    @app.workflow("a3t2")
    def a3t2() -> Promise[object]:
        return build(
            loop("l2", _body, until=sync_until)
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type, no-matching-overload): a sync bool-returning closure is not Awaitable[bool]


def probe_resolve_takes_a_dict_not_a_model() -> None:
    """HitlClient.resolve's decision: the shipped signature wants
    ``dict[str, object]`` — a model INSTANCE (the natural thing an
    operator holds) must red, naming the door's own shape gap."""
    from taskq.workflows.api._hitl import HitlClient

    async def probe(client: HitlClient) -> None:  # pyright: ignore[reportUnusedFunction] — the probe call's diagnostics are the assertion
        await client.resolve(
            "00000000-0000-0000-0000-000000000000", Approval(verdict="ok")
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type): an Approval instance is not a dict[str, object]


def probe_awaiting_a_promise_again() -> None:
    """The wiring handle is not awaitable (the claim door regression guard on
    the new surface's verbs)."""
    app = WorkflowApp()

    @app.workflow("a3t4")
    def a3t4() -> Promise[object]:
        produced = step(_body, Ingest(doc_id="d"), key="produce")
        _pending = asyncio.ensure_future(
            produced
        )  # MUST_ERROR(reportCallIssue, reportArgumentType, no-matching-overload): a Promise is not a future/coroutine — no ensure_future overload accepts it
        assert _pending is not None  # the reference is stored (RUF006) and never awaited
        return build(produced)


def probe_loop_body_wrong_union() -> None:
    """A loop body returning the raw payload type is a runtime shape error;
    statically it stays clean through loop's permissive ``Promise[Any]``
    fallback, so this probe is intentionally not a marked assertion."""
    app = WorkflowApp()

    async def raw_body(ctx: Any, carry: Any) -> Report:
        return Report(n=1)

    @app.workflow("a3t5")
    def a3t5() -> Promise[object]:
        wired = loop("l5", raw_body, max_iterations=2)
        assert_type(wired, Promise[Any])
        return build(wired)


_ = Awaitable

"""Positive type probe for the typed context: the complement to the
MUST_ERROR corpus. A workflow body declaring ``ctx: StepContext`` and
reading the documented surface must pass both pinned checkers clean, with
zero errors from Pyright or ty (``_gate.py`` checks this file under this
directory's strict pyrightconfig alongside the negative corpus; this probe
asserts the green door the docs promise).

The reads the docs teach (every one must resolve against the real
frozen dataclass, no ``Any`` laundering):

* ``ctx.input`` — the run's carried input;
* ``await ctx.substep(name, fn, *args)`` — the ledger's replay contract;
* ``await ctx.progress(pct, message, data)`` — the emission op (the progress reporting op);
* ``await ctx.wait_signal((Model,), timeout_s=...)`` — the typed wait (the hold machinery);
* ``await ctx.cursor()`` + ``await ctx.emit_batch(children, cursor=...)``
  — the streaming source's pair (the streaming router).
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from taskq.workflows import StepContext


class Approval(BaseModel):
    verdict: str


class Params(BaseModel):
    doc_id: str


class Outcome(BaseModel):
    ref: str


async def documented_body(ctx: StepContext, params: Params) -> Outcome:
    """The docs' body shape — the annotation is the type story."""
    carried: object = ctx.input

    async def side_effect(_carried: object) -> int:
        return 1

    raw_n = await ctx.substep("the-step", side_effect, carried)
    assert isinstance(raw_n, int), "the documented substep result is an int"
    n: int = raw_n
    await ctx.progress(50, "half", {"page": 1})
    approval = await ctx.wait_signal((Approval,), timeout_s=30.0, tool="review")
    _ = n, approval
    return Outcome(ref=params.doc_id)


async def streaming_source(ctx: StepContext) -> None:
    """The streaming router pair (the paged generator body's reads)."""
    from taskq.workflows._types import EmitChild

    cursor: dict[str, object] = await ctx.cursor()
    children: list[EmitChild] = []
    _ = await ctx.emit_batch(children, cursor=cursor)


_ = Any  # the probe's surface is the annotated ctx — Any appears only here, unused

"""Type probes for the transaction-joining emit and the all-emitted barrier.

The typed doors this corpus locks down:

* ``ctx.cursor(conn=...)`` / ``ctx.emit_batch(..., conn=...)`` accept ONLY the
  ``asyncpg`` connections the preflight can verify (a wrapper object, a DSN
  string, or any other connection type is a checker error at the call site),
  and ``cursor`` stays a required keyword on ``emit_batch``;
* ``chain_barrier(source, *, actor=..., queue=...)`` accepts a promise (never a
  raw ``Chain`` or a string) and its placement overrides are strings — and it
  has NO collection mode, so the ``on_failure`` spelling is refused;
* ``ChainBarrierSummary`` requires its whole per-record account and its counts
  are integers (a wrong-shaped read reds).

The clean lines are part of the contract too: the gate fails an error outside
a marker, so the positive faces below are asserted green by both checkers.
"""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING

import asyncpg

from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    step,
)
from taskq.workflows._types import EmitChild

if TYPE_CHECKING:
    from collections.abc import Sequence


class _Outcome(enum.Enum):
    OK = "ok"


async def _hop(ctx: StepContext, item: object) -> _Outcome:
    return _Outcome.OK


def _chain() -> Chain:
    return Chain(
        name="probe-durable-importer-chain",
        start="hop",
        steps={"hop": Step(body=_hop, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


async def _source(ctx: StepContext) -> None:
    return None


async def _consume(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


# ── the green faces ─────────────────────────────────────────────────────


async def positive_emit_usage(ctx: StepContext, conn: asyncpg.Connection) -> None:
    """The caller's own connection and the pool path."""
    children: Sequence[EmitChild] = []
    seen: dict[str, object] = await ctx.cursor(conn=conn)
    pooled: dict[str, object] = await ctx.cursor()
    _ = await ctx.emit_batch(children, cursor=seen, conn=conn)
    _ = await ctx.emit_batch(children, cursor=pooled)


async def positive_pool_proxy_usage(
    ctx: StepContext, proxy: asyncpg.pool.PoolConnectionProxy
) -> None:
    """A connection acquired from a pool is the other verified shape."""
    children: Sequence[EmitChild] = []
    _ = await ctx.emit_batch(children, cursor={"page": 0}, conn=proxy)
    _ = await ctx.cursor(conn=proxy)


def positive_barrier_usage() -> None:
    """The barrier over a real chain source: once inheriting the source's
    placement, once with explicit overrides, each consumed downstream."""
    app = WorkflowApp()

    @app.workflow("probe-durable-importer-inherited")
    def inherited_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain(), _source, key="src", actor="probe-actor", queue="probe-q")
        return build(step(_consume, chain_barrier(src), key="commit"))

    @app.workflow("probe-durable-importer-overridden")
    def overridden_flow() -> Promise[dict[str, object]]:
        src = chain_source(_chain(), _source, key="src", actor="probe-actor", queue="probe-q")
        barrier = chain_barrier(src, actor="barrier-actor", queue="barrier-q")
        return build(step(_consume, barrier, key="commit"))

    assert inherited_flow is not None and overridden_flow is not None


def positive_summary_usage(summary: ChainBarrierSummary) -> int:
    """The documented account: a str source key, four integer counts, a cursor
    document, and the conservation relation the barrier guarantees."""
    record: dict[str, object] = summary.cursor
    total: int = summary.succeeded_records + summary.failed_records + summary.cancelled_records
    assert record is not None and summary.emitted_records == total
    assert summary.source_key
    return total


# ── the refused faces ───────────────────────────────────────────────────


async def a_wrapper_or_dsn_connection_is_refused(ctx: StepContext, conn: object) -> None:
    children: Sequence[EmitChild] = []
    _ = await ctx.emit_batch(
        children, cursor={}, conn=conn
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the transaction join accepts only the asyncpg connections the preflight can verify
    _ = await ctx.cursor(
        conn="postgresql://database/name"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): a DSN is not a connection — the caller must open and unwrap its own asyncpg connection


async def the_cursor_keyword_is_required_and_keyword_only(
    ctx: StepContext, conn: asyncpg.Connection
) -> None:
    children: Sequence[EmitChild] = []
    _ = await ctx.emit_batch(
        children, conn=conn
    )  # MUST_ERROR(reportCallIssue, missing-argument): a page with no cursor checkpoint is not an emit — the checkpoint is the page's own contract
    _ = await ctx.cursor(
        conn
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): the connection is a keyword-only override


def the_barrier_refuses_a_non_promise_source() -> None:
    chain_barrier(
        _chain()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the barrier waits on the promise a chain_source returned, never on a bare Chain
    chain_barrier(
        "src"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): a node key is a string, not the promise the barrier's identity derives from


def the_barrier_placement_overrides_are_strings() -> None:
    app = WorkflowApp()

    @app.workflow("probe-durable-importer-refused-placement")
    def flow() -> Promise[ChainBarrierSummary]:
        src = chain_source(_chain(), _source, key="src")
        return build(
            chain_barrier(src, actor=1)
        )  # MUST_ERROR(reportArgumentType, invalid-argument-type): placement is a string name

    assert flow is not None


def the_barrier_has_no_collection_mode() -> None:
    app = WorkflowApp()

    @app.workflow("probe-durable-importer-refused-collect")
    def flow() -> Promise[ChainBarrierSummary]:
        src = chain_source(_chain(), _source, key="src")
        return build(
            chain_barrier(src, on_failure="collect")
        )  # MUST_ERROR(reportCallIssue, unknown-argument): v1 is fail-closed only — there is no collection mode to declare

    assert flow is not None


def the_summary_account_is_complete() -> None:
    ChainBarrierSummary(
        source_key="src"
    )  # MUST_ERROR(reportCallIssue, missing-argument): a summary without its per-record counts is not the barrier's account


def the_summary_counts_are_not_text(summary: ChainBarrierSummary) -> None:
    def expects_text(value: str) -> None:
        assert value == ""

    expects_text(
        summary.emitted_records
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): a count is an int on every read, never text

"""Composition contract between ``chain_barrier`` and ``wf_loop``.

Three invariants hold for combining ``chain_barrier`` and ``loop``:

1. A ``chain_barrier`` cannot be DECLARED from inside a loop body. The wiring
   verbs resolve their recorder from a compile-scoped ``ContextVar``
   (``_graph.active_graph``), and a loop body runs at claim time on a worker
   with no recorder — so the attempt is a ``WorkflowBuildError`` naming the
   build-function rule, i.e. it fails loudly and located instead of silently
   wiring something the compile never saw.
2. A loop node can be neither the barrier's source (the verb refuses a
   non-``chain_source``) nor the barrier's descendant (``loop`` takes no
   promise arguments, so a loop node has no parents at all and can never be
   reached by the post-barrier walk, an early exit's descendant set, or the
   retry closure).
3. The one expressible composition — ``loop`` -> ``chain_source`` ->
   ``chain_barrier`` -> consumer, i.e. a barrier over a chain that starts
   after a loop finishes — arms, holds through every loop iteration, releases
   once when the chain drains, and reports the honest summary. The loop's
   per-iteration terminals neither arm nor release nor re-arm the barrier.
"""

# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture; every value is $N-bound.

from __future__ import annotations

import enum
import json
from typing import Any

import asyncpg
import pytest

from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    FlowRunner,
    Promise,
    Refine,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    WorkflowBuildError,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    loop,
    sink,
    step,
)
from taskq.workflows.api._graph import BuildGraph
from taskq.workflows.api._graph import Promise as GraphPromise
from taskq.workflows.api._runner import _post_barrier_nodes

_LEAF_KEY = "leaf"
_BARRIER_KEY = "src.barrier"
_COMMIT_KEY = "commit"

#: The loop body's call log, reset per test (the ``until=`` predicate reads it).
_LOOP_CALLS: list[int] = []


class _Outcome(enum.Enum):
    OK = "ok"


async def _leaf(ctx: StepContext, item: object) -> _Outcome:
    del ctx, item
    return _Outcome.OK


async def _refine_body(ctx: StepContext, carry: int) -> Refine[int]:
    del ctx
    _LOOP_CALLS.append(carry)
    return Refine(carry + 1)


async def _two_calls() -> bool:
    """Stops the loop after two body invocations — the ``until=`` wall the
    driver awaits once per iteration."""
    return len(_LOOP_CALLS) >= 2


async def _source_after_loop(ctx: StepContext, upstream: object) -> None:
    """The streaming source downstream of the loop: it takes the loop's result
    as its wired parent (E10 counts it), then emits the chain's two records."""
    del upstream
    await ctx.emit_batch(
        [
            chain_start(
                _loop_chain(),
                {"record": index},
                map_index=index,
                trace_id=f"loop-composition-{index}",
            )
            for index in range(2)
        ],
        cursor={"page": 0},
    )


async def _commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    del ctx
    return summary.model_dump()


async def _refine_once(ctx: StepContext, carry: int) -> Refine[int]:
    del ctx
    return Refine(carry + 1)


async def _plain_source(ctx: StepContext) -> None:
    """A one-record streaming source with no wired parent."""
    await ctx.emit_batch(
        [chain_start(_loop_chain(), {"record": 0}, map_index=0, trace_id="loop-wall-0")],
        cursor={"page": 0},
    )


def _loop_wall_app(name: str) -> Any:
    """The composition where the loop is an INDEPENDENT root beside the
    barrier branch — the loop's iteration cap fires and terminalizes the run."""
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        refined = loop("refine", _refine_once, initial=0, max_iterations=1)
        sink(refined)
        src = chain_source(_loop_chain(), _plain_source, key="src")
        return build(step(_commit, chain_barrier(src), key=_COMMIT_KEY))

    return app.get(name)


def _loop_chain() -> Chain:
    return Chain(
        name="barrier-loop-composition-chain",
        start=_LEAF_KEY,
        steps={_LEAF_KEY: Step(body=_leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )


def _loop_then_barrier_app(name: str) -> Any:
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[dict[str, object]]:
        refined = loop("refine", _refine_body, initial=0, until=_two_calls)
        src = chain_source(_loop_chain(), _source_after_loop, refined, key="src")
        barrier = chain_barrier(src)
        return build(step(_commit, barrier, key=_COMMIT_KEY))

    return app.get(name)


# ── 1. the declaration is refused, loudly, from a loop body's context ──────


def test_a_barrier_declared_outside_a_build_function_is_refused_by_name() -> None:
    """A loop body executes at claim time, outside any build function, so a
    ``chain_barrier(...)`` written there is refused by the wiring door with the
    build-function rule — never silently wired into a recorder the compile
    never saw."""
    del _LOOP_CALLS[:]
    with pytest.raises(
        WorkflowBuildError, match=r"run only inside an @app\.workflow build function"
    ):
        chain_barrier(GraphPromise("src", None, BuildGraph()))


# ── 2. a loop node can be neither the barrier's source nor its descendant ──


def test_a_loop_promise_cannot_be_a_barriers_source() -> None:
    """The barrier drains emitted chain records; a loop emits none, so the verb
    refuses it at the wiring site."""
    app = WorkflowApp()

    @app.workflow("loop_as_barrier_source")
    def flow() -> Promise[ChainBarrierSummary]:
        refined = loop("refine", _refine_body, initial=0, until=_two_calls)
        return build(chain_barrier(refined))

    with pytest.raises(WorkflowBuildError, match="waits on a chain_source"):
        app.get("loop_as_barrier_source")


def test_the_loop_verb_wires_no_promise_so_a_loop_has_no_parent_edges() -> None:
    """``loop`` is the one graph verb with no promise slot: a loop node is born
    with ``parents == ()`` and nothing can wire it downstream of a producer.
    That is what makes the barrier lifecycle's parent-derived surfaces
    (``_post_barrier_nodes``, the early exit's ``_descendants_of``, the retry
    closure) structurally unable to reach a loop node."""
    del _LOOP_CALLS[:]
    compiled = _loop_then_barrier_app("loop_has_no_parents")

    assert compiled.nodes["refine"].kind == "loop"
    assert compiled.nodes["refine"].parents == ()
    # the source consumed the loop promise, so the edge exists on the SOURCE
    # side only — the loop itself stays parentless.
    assert compiled.nodes["src"].parents == ("refine",)
    assert compiled.nodes[_BARRIER_KEY].parents == ()


def test_the_post_barrier_walk_never_stamps_a_loop_node() -> None:
    """``_post_barrier_nodes`` walks parent links from every barrier. A loop is
    never behind a barrier because it has no parents, so the loop row keeps
    paying the live charge and is never exempted as a barrier wait."""
    del _LOOP_CALLS[:]
    compiled = _loop_then_barrier_app("loop_not_post_barrier")

    behind = _post_barrier_nodes(compiled.nodes)

    assert _BARRIER_KEY in behind
    assert _COMMIT_KEY in behind
    assert "refine" not in behind
    assert "src" not in behind


# ── 3. the expressible composition, driven end to end ─────────────────────


async def _rows(conn: asyncpg.Connection, schema: str, flow_id: Any) -> list[dict[str, Any]]:
    raw = await conn.fetch(
        f'SELECT id, step_key, status, deps_pending, metadata, result FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    rows: list[dict[str, Any]] = []
    for row in raw:
        record = dict(row)
        meta = record["metadata"]
        record["metadata"] = json.loads(meta) if isinstance(meta, str) else meta
        result = record["result"]
        record["result"] = json.loads(result) if isinstance(result, str) else result
        rows.append(record)
    return rows


def _one(rows: list[dict[str, Any]], step_key: str) -> dict[str, Any]:
    matches = [row for row in rows if row["step_key"] == step_key]
    assert len(matches) == 1, (step_key, [(r["step_key"], r["status"]) for r in rows])
    return matches[0]


@pytest.mark.integration
async def test_a_barrier_over_a_chain_that_starts_after_a_loop_holds_releases_once_and_reports(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The loop runs its iterations first; the barrier is armed from create and
    is still armed through every iteration (no per-iteration arm, release or
    re-arm), the source emits only after the loop succeeds, and the barrier
    then releases exactly once with the honest two-record summary."""
    del _LOOP_CALLS[:]
    compiled = _loop_then_barrier_app("loop_then_barrier_flow")
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    rows = await _rows(wf_conn, wf_schema, flow_id)
    _one(rows, "refine")
    source_row = _one(rows, "src")
    barrier_row = _one(rows, _BARRIER_KEY)

    # born armed, waiting on nothing but its own reserved counter; the source
    # waits on the loop like any ordinary join child.
    assert (barrier_row["status"], barrier_row["deps_pending"]) == ("pending", 1)
    assert barrier_row["metadata"]["blocking_reason"] == "chain_barrier"
    assert (source_row["status"], source_row["deps_pending"]) == ("pending", 1)
    assert source_row["metadata"]["blocking_reason"] == "join"

    # drive until the loop node itself has terminalized, and no further.
    for _ in range(80):
        rows = await _rows(wf_conn, wf_schema, flow_id)
        if _one(rows, "refine")["status"] == "succeeded":
            break
        await runner.tick(flow_id)
    else:
        raise AssertionError(
            "the loop node never terminalized: "
            + json.dumps([(r["step_key"], r["status"]) for r in rows])
        )

    # every iteration ran, and none of them touched the barrier.
    iterations = await wf_conn.fetch(
        f'SELECT step_key, status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND starts_with(step_key, 'refine.iter') ORDER BY step_key",
        flow_id,
    )
    assert [row["step_key"] for row in iterations] == ["refine.iter0", "refine.iter1"]
    assert all(row["status"] == "succeeded" for row in iterations)
    assert len(_LOOP_CALLS) == 2

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier_after_loop = _one(rows, _BARRIER_KEY)
    assert barrier_after_loop["status"] == "pending"
    assert barrier_after_loop["deps_pending"] == 1
    assert barrier_after_loop["metadata"]["blocking_reason"] == "chain_barrier"
    assert _one(rows, _COMMIT_KEY)["status"] == "pending"

    # now let the source run and the chain drain.
    verdict = await runner.drive(flow_id, tick=0.0, max_ticks=400)
    assert verdict == "terminal", verdict
    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "succeeded", root_status

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier_row = _one(rows, _BARRIER_KEY)
    assert barrier_row["status"] == "succeeded"
    assert barrier_row["deps_pending"] == 0
    assert "blocking_reason" not in barrier_row["metadata"]

    fires = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1',
        barrier_row["id"],
    )
    assert fires == 1
    executions = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        _BARRIER_KEY,
    )
    assert executions == 1

    commit_row = _one(rows, _COMMIT_KEY)
    assert commit_row["status"] == "succeeded"
    summary = commit_row["result"]["value"]
    assert summary["source_key"] == "src"
    assert summary["emitted_records"] == 2
    assert summary["succeeded_records"] == 2
    assert (summary["failed_records"], summary["cancelled_records"]) == (0, 0)
    assert summary["cursor"] == {"page": 0}


# ── 4. the composition's TERMINAL behaviour: the loop wall fires ──────────


@pytest.mark.integration
async def test_a_loop_wall_beside_a_barrier_branch_fails_the_run_and_fences_the_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The loop and the barrier branch are independent roots; the loop's
    iteration cap fires and terminalizes the run. The exhaustion statement
    settles the run's ordinary members but skips the armed barrier (its
    ``blocking_reason`` is a resolved representation), so the barrier reaches
    the terminal state through the settle's dead-flow fence: never released,
    never fired, and never left reporting a live wait on a dead run."""
    del _LOOP_CALLS[:]
    compiled = _loop_wall_app("loop_wall_beside_barrier_flow")
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    verdict = await runner.drive(flow_id, tick=0.0, max_ticks=400)
    assert verdict == "terminal", verdict

    root_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "failed", root_status

    rows = await _rows(wf_conn, wf_schema, flow_id)
    # The exhaust's sibling settle reached the run's ORDINARY members: the
    # source is cancelled outright (nothing was executing it).
    assert _one(rows, "src")["status"] == "cancelled"
    barrier_row = _one(rows, _BARRIER_KEY)
    # The dead-flow fence, not a release: the barrier can never be satisfied by
    # a run that has terminalized, and the record says so instead of claiming a
    # live wait.
    assert barrier_row["status"] == "pending"
    assert barrier_row["metadata"]["blocking_reason"] == "flow_dead"
    assert barrier_row["deps_pending"] == 1
    assert "failed_parent" not in barrier_row["metadata"]
    fires = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1',
        barrier_row["id"],
    )
    assert fires == 0
    executions = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        _BARRIER_KEY,
    )
    assert executions == 0
    # The barrier's consumer never runs: a failed run's tail is never reached.
    assert _one(rows, _COMMIT_KEY)["status"] == "pending"

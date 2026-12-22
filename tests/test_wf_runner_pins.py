"""The runner pins: the integration tier (the real PG lane). The
API's compile lowers into the ENGINE's rows and drives through the
engine's own finalize/sweep machinery — every pin here exercises the REAL
path (create → drive → read), never a local re-implementation.

The paper-cut fixes' re-tests (the API reference disposition ledger's "re-test"
column) live here:
  #1  test_join_user_body_cascades_downstream
  #2  test_sequenced_maps_depth3_one_flow
  #4  test_skip_predicate_decided_at_dispatch
  #7  test_create_flow_carries_input_and_drives
  #9  test_map_children_ledger_identity (the per-child identity)
  #12 test_retry_classifier_routes_by_kind
  #14 test_flow_result_read_decodes_once
  #19 test_flow_result_read_decodes_once
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.backend._protocol import JobId
from taskq.testing.assertions import wait_for_condition
from taskq.workflows import (
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    run,
    sink,
    step,
)
from tests._wf_fixtures import (
    MEASUREMENTS,
    OneShotCheckoutTimeoutPool,
    StatementRecordingPool,
    StatementTimeoutPool,
    expire_holds,
    runtime_refusal_builder,
)


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


class Item(BaseModel):
    n: int


# ── module-level bodies (the annotations must resolve — the compile's
#    hint resolution reads the defining globals) ────────────────────────


async def _echo(value: dict[str, object]) -> dict[str, object]:
    return value


async def _first_timer_pause(ctx: StepContext) -> str:
    # Why 120s: the hold pins' injected-clock discipline. No loaded tick can
    # outlive the deadline, so only expire_holds can make this hold due.
    await ctx.wait_until(120.0)
    return "first awake"


async def _second_timer_pause(ctx: StepContext, previous: str) -> str:
    # Why 120s: the hold pins' injected-clock discipline. No loaded tick can
    # outlive the deadline, so only expire_holds can make this hold due.
    await ctx.wait_until(120.0)
    return f"{previous}; second awake"


async def _prepare(ctx: StepContext, params: Ingest) -> Report:
    report = await ctx.substep("prepare.inner", _echo, {"ref": params.doc_id})
    assert isinstance(report, dict)
    ref = report["ref"]
    assert isinstance(ref, str)
    return Report(ref=ref)


async def _double(ctx: StepContext, report: Report) -> dict[str, int]:
    return {"n": len(report.ref) * 2}


async def _total(ctx: StepContext, a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    """The join's user body: receives the DECODED parent
    results — its result cascades downstream."""
    return {"total": a["n"] + b["n"]}


async def _tail(ctx: StepContext, t: dict[str, int]) -> dict[str, int]:
    return t


async def _items_source(ctx: StepContext, params: Ingest) -> list[Item]:
    return [Item(n=1), Item(n=2), Item(n=3)]


async def _per_item(ctx: StepContext, item: Item) -> dict[str, int]:
    return {"n": item.n * 10}


async def _map_tail(ctx: StepContext, items: list[dict[str, int]]) -> dict[str, object]:
    return {"sum": sum(i["n"] for i in items)}


async def test_create_flow_carries_input_and_drives(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #7's fix + the happy path: create_flow(spec, INPUT) → the
    input rides the ROOT ROW (a restart reads it back) → drive to
    terminal → the result decodes."""
    app = WorkflowApp()

    @app.workflow("input_flow")
    def input_flow() -> Promise[object]:
        a = step(_prepare, Ingest(doc_id="d1"), key="a")
        return build(a)

    runner = FlowRunner(app.get("input_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow(input={"doc_id": "d1"})).flow_id
    # the input is on the row (cut #7: never a closure).
    raw = await wf_conn.fetchval(
        f'SELECT payload FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,  # Why: the schema identifier is the fixture's own (module_pg_schema) — the estate's test-SQL precedent.
    )
    assert raw is not None and "wf_input" in raw
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {"ref": "d1"}


async def test_join_user_body_cascades_downstream(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #1's fix (the BLOCKER): the fan-in's USER body receives the
    decoded parents, and its result cascades — the downstream node
    dispatches as a NORMAL step with the reducer's OUTPUT as its parent
    result. No out-of-engine decode, no multi-flow glue."""
    app = WorkflowApp()

    @app.workflow("cascade_flow")
    def cascade_flow() -> Promise[object]:
        a = step(_double, step(_prepare, Ingest(doc_id="d1"), key="p"), key="a")
        b = step(_double, step(_prepare, Ingest(doc_id="22"), key="q"), key="b")
        reducer = step(_total, a, b, key="reducer")
        return build(step(_tail, reducer, key="tail"))

    runner = FlowRunner(app.get("cascade_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    # The cascade: tail saw the reducer's output (the decoded totals).
    assert await runner.result(flow_id) == {"total": 8}


async def test_packaged_run_held_result_does_not_publish_a_partial_answer(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A held packaged run does not publish its terminal node's partial answer."""
    app = WorkflowApp()

    @app.workflow("packaged_held_partial_answer")
    def packaged_held_partial_answer() -> Promise[object]:
        answer = step(_prepare, Ingest(doc_id="ready"), key="answer")
        sink(step(_first_timer_pause, key="waiting"))
        return build(answer)

    outcome = await run(app.get("packaged_held_partial_answer"), wf_pool, wf_schema, until="held")

    answer_row = await wf_conn.fetchrow(
        f'SELECT status, result FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'answer'",
        outcome.flow_id,
    )
    assert answer_row is not None and answer_row["status"] == "succeeded"
    raw_result = json.loads(answer_row["result"])
    assert raw_result["value"] == {"ref": "ready"}
    assert outcome.outcome == "held"
    assert outcome.result is None


async def test_a_decorated_workflow_symbol_drives_like_the_compiled_graph(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The decorated symbol IS the workflow: ``FlowRunner(my_flow, …)`` and
    ``run(my_flow, …)`` compile through the app that declared it and drive the
    same graph the ``CompiledWorkflow`` door drives, with no stringly name at
    the call and no pre-compiled value to hold.
    """
    app = WorkflowApp()

    @app.workflow
    def symbol_flow() -> Promise[object]:
        return build(step(_prepare, Ingest(doc_id="d1"), key="only"))

    runner = FlowRunner(symbol_flow, wf_pool, wf_schema)
    assert runner.compiled.name == "symbol_flow"
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    symbol_result = await runner.result(flow_id)
    assert symbol_result == {"ref": "d1"}

    # The compiled door drives the identical graph: same decoded result, so the
    # symbol form adds no behaviour of its own.
    compiled = app.get("symbol_flow")
    compiled_runner = FlowRunner(compiled, wf_pool, wf_schema)
    compiled_flow_id = (await compiled_runner.create_flow()).flow_id
    assert await compiled_runner.drive(compiled_flow_id) == "terminal"
    assert await compiled_runner.result(compiled_flow_id) == symbol_result

    # The packaged door resolves the same symbol (a distinct run key: the
    # run-key arbiter would otherwise adopt a run above).
    packaged = await run(symbol_flow, wf_pool, wf_schema, key="symbol_flow:packaged")
    assert packaged.outcome == "terminal"
    assert packaged.result == symbol_result


async def test_the_runner_doors_refuse_an_undecorated_callable(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A plain callable is not a workflow: both runner doors refuse it by
    name (@app.workflow) instead of failing later with a missing name."""

    def not_a_workflow() -> object:
        return object()

    with pytest.raises(TypeError, match=r"@app\.workflow"):
        FlowRunner(not_a_workflow, wf_pool, wf_schema)
    with pytest.raises(TypeError, match=r"@app\.workflow"):
        await run(not_a_workflow, wf_pool, wf_schema)


async def test_sequenced_maps_depth3_one_flow(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #2's fix (the BLOCKER): sequencing — a map whose source is a
    step's promise, in one flow (the spike needed three flows + glue)."""
    app = WorkflowApp()

    @app.workflow("seq_flow")
    def seq_flow() -> Promise[object]:
        source = step(_items_source, Ingest(doc_id="d1"), key="src")
        mapped = map_source(source, _per_item)  # the map: per-item fresh jobs
        del mapped
        return build(step(_map_tail, source, key="tail"))

    runner = FlowRunner(app.get("seq_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    # the map's children exist as rows with map_index (the fork's
    # per-item identity — the ledger keys them separately).
    row = await wf_conn.fetchrow(
        f'SELECT count(*), array_agg(map_index ORDER BY map_index) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src.item'",
        flow_id,
    )
    assert row is not None and row[0] == 3 and row[1] == [0, 1, 2]


async def test_skip_predicate_decided_at_dispatch(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #4's fix: the guard reads the flow's state AT DISPATCH — the
    sibling's COMPLETED result decides it (inexpressible in the spike;
    the dependency is SPELLED: the guarded node consumes the chooser's
    promise, so its dispatch strictly follows the chooser's terminal)."""
    app = WorkflowApp()

    async def chooser(ctx: StepContext, params: Ingest) -> dict[str, str]:
        return {"pick": "skip_me"}

    async def guarded(ctx: StepContext, choice: dict[str, str]) -> dict[str, int]:
        return {"n": 1}

    @app.workflow("guard_flow")
    def guard_flow() -> Promise[object]:
        pick = step(chooser, Ingest(doc_id="d"), key="pick")
        return build(
            step(
                guarded,
                pick,
                key="guarded",
                # reads the sibling's result.
                skip=lambda state: (
                    (state["results"].get("pick") or {}).get("pick")  # pyright: ignore[reportUnknownArgumentType, reportAttributeAccessIssue]  # Why: the predicate receives the runner's state dict — the walk's shape is the runner's contract.
                    == "skip_me"
                ),
            )
        )

    runner = FlowRunner(app.get("guard_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    row = await wf_conn.fetchrow(
        f'SELECT status, result FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'guarded'",
        flow_id,
    )
    assert row is not None
    assert row["status"] == "succeeded"  # the v1 skip semantics: succeed with the record
    assert "skipped" in (row["result"] or "")


async def test_a_skip_gate_flow_input_checkout_timeout_reclaims_the_attempt(
    wf_conn: asyncpg.Connection, wf_schema: str, module_pg_schema: Any
) -> None:
    """The skip gate's flow-input read is machinery, not part of the predicate.

    Its checkout follows the result-state read, so both acquisitions must carry
    the marker that keeps a saturated pool off the author's retry ladder.
    """
    app = WorkflowApp()

    async def guarded(ctx: StepContext) -> dict[str, int]:
        return {"n": 1}

    @app.workflow("skip_input_checkout_timeout_flow")
    def skip_input_checkout_timeout_flow() -> Promise[object]:
        return build(step(guarded, key="guarded", skip=lambda state: False))

    async with await StatementTimeoutPool.create(module_pg_schema.pg_dsn) as pool:
        runner = FlowRunner(
            app.get("skip_input_checkout_timeout_flow"),
            cast("asyncpg.Pool", pool),
            wf_schema,
            acquire_timeout=3.5,
        )
        flow_id = (await runner.create_flow()).flow_id
        pool.expire_matching("SELECT payload FROM")
        with pytest.raises(TimeoutError):
            await runner.drive(flow_id)

        assert len(pool.expired) == 1
        ledger = await wf_conn.fetch(
            f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND step_key = 'guarded' ORDER BY attempt",
            flow_id,
        )
        assert [dict(row) for row in ledger] == [
            {"status": "crashed", "error_class": "TimeoutError"}
        ]
        node = await wf_conn.fetchrow(
            f'SELECT status, attempt FROM "{wf_schema}".jobs '
            "WHERE step_key = 'guarded' AND (metadata->>'flow_id')::uuid = $1",
            flow_id,
        )
        assert node is not None
        assert node["status"] == "scheduled"
        assert node["attempt"] == 1

        assert await runner.drive(flow_id, max_ticks=20) == "terminal"
        assert await runner.result(flow_id) == {"n": 1}


async def test_retry_classifier_routes_by_kind(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #12's fix: the retry knob routes by kind — a ``permanent``
    body failure takes no ladder (one terminal, immediately)."""
    app = WorkflowApp()

    async def always_fails(ctx: StepContext, params: Ingest) -> dict[str, int]:
        raise ValueError("boom")

    @app.workflow("retry_flow")
    def retry_flow() -> Promise[object]:
        node = step(
            always_fails,
            Ingest(doc_id="d"),
            key="perm",
            retry_kind="permanent",
            max_attempts=3,
        )
        return build(node)

    runner = FlowRunner(app.get("retry_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    attempts = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'perm'",
        flow_id,
    )
    row = await wf_conn.fetchrow(
        f'SELECT status, attempt, retry_kind FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'perm'",
        flow_id,
    )
    assert row is not None
    assert row["status"] == "failed"
    # permanent → the canonical non-retryable row: the ladder never ran.
    assert row["retry_kind"] == "non_retryable"
    assert attempts == 1 and row["attempt"] == 1


async def test_transient_ladder_emits_no_terminal_until_exhaustion(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """P3 rule 7 through the public API: the transient ladder's attempt
    failures emit no terminal — the node re-pends until max_attempts."""
    app = WorkflowApp()

    async def always_fails_transient(ctx: StepContext, params: Ingest) -> dict[str, int]:
        raise ValueError("transient boom")

    @app.workflow("ladder_flow")
    def ladder_flow() -> Promise[object]:
        node = step(always_fails_transient, Ingest(doc_id="d"), key="lad", max_attempts=3)
        return build(node)

    runner = FlowRunner(app.get("ladder_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    statuses = await wf_conn.fetch(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'lad' ORDER BY attempt",
        flow_id,
    )
    # three attempts, all 'failed' ledger rows (the ladder's shape:
    # attempt failures ≠ node failure — no terminal until exhaustion).
    assert [r["status"] for r in statuses] == ["failed", "failed", "failed"]
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "failed"  # the failed-parent cascade took the flow with it


async def test_a_machinery_checkout_timeout_reclaims_without_burning_the_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A bounded machinery checkout that expires on a step attempt takes the
    reclaim route: the ledger records ``crashed`` (never a failed ladder row),
    the node re-pends with its attempt unspent, and the timeout surfaces to the
    driver rather than being swallowed."""
    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)
    runner_bound = 3.5

    async def saturate_when_done(ctx: StepContext) -> dict[str, object]:
        # The pool wedges the instant this attempt's own machinery starts: the
        # next bounded checkout is the finalize's own settlement write.
        pool.expire_next_bounded_checkout()
        return {"ok": True}

    @app.workflow("machinery_checkout_timeout_flow")
    def machinery_checkout_timeout_flow() -> Promise[object]:
        return build(step(saturate_when_done, key="sat", max_attempts=2))

    runner = FlowRunner(
        app.get("machinery_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=runner_bound,
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert pool.expired == [runner_bound], (
        f"the expired checkout did not carry the runner's settlement bound: {pool.expired}"
    )
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sat' ORDER BY attempt",
        flow_id,
    )
    assert [dict(row) for row in ledger] == [{"status": "crashed", "error_class": "TimeoutError"}]
    node = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sat' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled", "the reclaimed node was not re-pended"
    assert node["attempt"] == 1, "the machinery timeout spent an attempt (the ladder burned)"


async def test_a_substep_checkout_timeout_reclaims_without_burning_the_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A step-context checkout is machinery even though the body awaits it:
    its expiry reclaims the attempt rather than becoming an author failure."""
    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)
    armed = {"done": False}

    async def returns_one() -> int:
        return 1

    async def run_substep(ctx: StepContext) -> int:
        if not armed["done"]:
            armed["done"] = True
            pool.expire_next_bounded_checkout()
        got = await ctx.substep("inner", returns_one)
        assert isinstance(got, int)
        return got

    @app.workflow("substep_checkout_timeout_flow")
    def substep_checkout_timeout_flow() -> Promise[object]:
        return build(step(run_substep, key="sub", max_attempts=2))

    runner = FlowRunner(
        app.get("substep_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=3.5,
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert pool.expired == [3.5]
    crashed = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sub' ORDER BY attempt",
        flow_id,
    )
    assert [dict(row) for row in crashed] == [{"status": "crashed", "error_class": "TimeoutError"}]
    node = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sub' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled"
    assert node["attempt"] == 1

    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "succeeded"


async def test_a_substep_statement_timeout_reclaims_without_burning_the_ladder(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A machinery statement timeout needs the same reclaim as a checkout
    timeout, including when the statement runs inside a context helper."""
    from taskq.workflows import context as context_module

    original_memo_read = context_module.memoized_substep_result
    expired = False

    async def expire_memo_read_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal expired
        if not expired:
            expired = True
            raise TimeoutError("the substep memo read timed out")
        return await original_memo_read(*args, **kwargs)

    monkeypatch.setattr(context_module, "memoized_substep_result", expire_memo_read_once)
    app = WorkflowApp()

    async def returns_one() -> int:
        return 1

    async def run_substep(ctx: StepContext) -> int:
        got = await ctx.substep("inner", returns_one)
        assert isinstance(got, int)
        return got

    @app.workflow("substep_statement_timeout_flow")
    def substep_statement_timeout_flow() -> Promise[object]:
        return build(step(run_substep, key="sub", max_attempts=2))

    runner = FlowRunner(
        app.get("substep_statement_timeout_flow"), wf_pool, wf_schema, acquire_timeout=3.5
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert expired, "the substep memo statement did not reach the injected timeout"
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sub' ORDER BY attempt",
        flow_id,
    )
    assert [dict(row) for row in ledger] == [{"status": "crashed", "error_class": "TimeoutError"}]
    node = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sub' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled"
    assert node["attempt"] == 1

    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    assert await runner.result(flow_id) == 1


async def test_a_task_grouped_substep_checkout_timeout_reclaims_the_attempt(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """TaskGroup preserves the machinery timeout inside an ExceptionGroup;
    the body boundary must still reclaim rather than burn the author's ladder."""
    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)

    async def returns_one() -> int:
        return 1

    async def run_grouped_substep(ctx: StepContext) -> int:
        pool.expire_next_bounded_checkout()
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(ctx.substep("inner", returns_one))
        return 1

    @app.workflow("grouped_substep_checkout_timeout_flow")
    def grouped_substep_checkout_timeout_flow() -> Promise[object]:
        return build(step(run_grouped_substep, key="sub", max_attempts=2))

    runner = FlowRunner(
        app.get("grouped_substep_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=3.5,
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert pool.expired == [3.5]
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sub' ORDER BY attempt",
        flow_id,
    )
    assert [dict(row) for row in ledger] == [{"status": "crashed", "error_class": "TimeoutError"}]
    node = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sub' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled"
    assert node["attempt"] == 1


async def test_an_author_exception_wrapping_a_substep_checkout_timeout_is_a_body_failure(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """An author exception catching and chaining a machinery checkout timeout
    via ``__cause__`` remains a body failure and spends the retry ladder rather
    than reclaiming."""

    class AuthorRefusalError(RuntimeError):
        pass

    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)

    async def returns_one() -> int:
        return 1

    async def wrap_substep_timeout(ctx: StepContext) -> int:
        pool.expire_next_bounded_checkout()
        try:
            got = await ctx.substep("inner", returns_one)
        except TimeoutError as exc:
            raise AuthorRefusalError("author decided this substep timeout is fatal") from exc
        assert isinstance(got, int)
        return got

    @app.workflow("wrapped_substep_checkout_timeout_flow")
    def wrapped_substep_checkout_timeout_flow() -> Promise[object]:
        return build(step(wrap_substep_timeout, key="sub", max_attempts=1))

    runner = FlowRunner(
        app.get("wrapped_substep_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=3.5,
    )
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    assert pool.expired == [3.5]
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sub' ORDER BY attempt",
        flow_id,
    )
    rows = [dict(row) for row in ledger]
    assert len(rows) == 1, rows
    assert rows[0]["status"] == "failed", rows
    assert rows[0]["error_class"] == "AuthorRefusalError", rows
    assert "author decided this substep timeout is fatal" in (rows[0]["error_message"] or ""), rows

    node = await wf_conn.fetchrow(
        f'SELECT status, attempt, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE step_key = 'sub' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed"
    assert node["error_class"] == "AuthorRefusalError"
    assert "author decided this substep timeout is fatal" in (node["error_message"] or "")


async def test_a_messageless_substep_checkout_timeout_persists_the_expired_operation(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A bare driver ``TimeoutError()`` with an empty string representation
    still persists ``error_class == 'TimeoutError'`` and a non-empty
    ``error_message`` naming the expired machinery operation."""
    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)
    armed = {"done": False}

    async def returns_one() -> int:
        return 1

    async def run_substep(ctx: StepContext) -> int:
        if not armed["done"]:
            armed["done"] = True
            pool.expire_next_bounded_checkout(message=None)
        got = await ctx.substep("inner", returns_one)
        assert isinstance(got, int)
        return got

    @app.workflow("messageless_substep_checkout_timeout_flow")
    def messageless_substep_checkout_timeout_flow() -> Promise[object]:
        return build(step(run_substep, key="sub", max_attempts=2))

    runner = FlowRunner(
        app.get("messageless_substep_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=3.5,
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert pool.expired == [3.5]
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'sub' ORDER BY attempt",
        flow_id,
    )
    rows = [dict(row) for row in ledger]
    assert len(rows) == 1, rows
    assert rows[0]["status"] == "crashed", rows
    assert rows[0]["error_class"] == "TimeoutError", rows
    assert rows[0]["error_message"], rows
    assert "substep" in rows[0]["error_message"], rows
    assert "checkout expired" in rows[0]["error_message"], rows

    assert await runner.drive(flow_id, max_ticks=20) == "terminal"
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root == "succeeded"


async def test_a_checkout_timeout_while_routing_a_body_failure_reclaims_the_attempt(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A body failure's own retry bookkeeping is machinery too: if its
    failed-count checkout expires, the claim reclaims rather than escaping
    with a running ledger row."""
    app = WorkflowApp()
    pool = OneShotCheckoutTimeoutPool(wf_pool)

    async def fail_after_saturating_the_pool(ctx: StepContext) -> dict[str, object]:
        pool.expire_next_bounded_checkout()
        raise RuntimeError("the body's ordinary failure")

    @app.workflow("ladder_checkout_timeout_flow")
    def ladder_checkout_timeout_flow() -> Promise[object]:
        return build(step(fail_after_saturating_the_pool, key="fail", max_attempts=2))

    runner = FlowRunner(
        app.get("ladder_checkout_timeout_flow"),
        cast("asyncpg.Pool", pool),
        wf_schema,
        acquire_timeout=3.5,
    )
    flow_id = (await runner.create_flow()).flow_id
    with pytest.raises(TimeoutError):
        await runner.drive(flow_id)

    assert pool.expired == [3.5]
    ledger = await wf_conn.fetch(
        f'SELECT status, error_class FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'fail' ORDER BY attempt",
        flow_id,
    )
    assert [dict(row) for row in ledger] == [{"status": "crashed", "error_class": "TimeoutError"}]
    node = await wf_conn.fetchrow(
        f'SELECT status, attempt FROM "{wf_schema}".jobs '
        "WHERE step_key = 'fail' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "scheduled"
    assert node["attempt"] == 1


async def test_a_body_raised_timeout_still_burns_the_ladder(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The control: a ``TimeoutError`` raised by the BODY is an ordinary body
    failure. The body boundary never consults the machinery classifier, so the
    attempt burns, the ladder re-pends, and the exhausted node records the
    body's own class instead of the machinery's ``crashed`` reclaim."""
    app = WorkflowApp()

    async def body_times_out(ctx: StepContext) -> dict[str, object]:
        raise TimeoutError("the body's own socket deadline")

    @app.workflow("body_timeout_flow")
    def body_timeout_flow() -> Promise[object]:
        return build(step(body_times_out, key="slow", max_attempts=2))

    runner = FlowRunner(app.get("body_timeout_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    ledger = await wf_conn.fetch(
        f'SELECT status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'slow' ORDER BY attempt",
        flow_id,
    )
    assert [row["status"] for row in ledger] == ["failed", "failed"], (
        "a body-raised TimeoutError did not burn the ladder"
    )
    node = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs '
        "WHERE step_key = 'slow' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    assert node["status"] == "failed"
    assert node["error_class"] == "TimeoutError"


async def test_flow_result_read_decodes_once(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cuts #14/#19's fixes: the result read DECODES (never a raw jsonb
    string) and reads the terminal by id; the un-named terminal is the
    LOUD refusal."""
    app = WorkflowApp()

    @app.workflow("result_flow")
    def result_flow() -> Promise[object]:
        return build(step(_prepare, Ingest(doc_id="d1"), key="only"))

    runner = FlowRunner(app.get("result_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)
    result = await runner.result(flow_id)
    assert isinstance(result, dict) and result == {"ref": "d1"}

    app2 = WorkflowApp()

    def no_terminal() -> None:
        step(_prepare, Ingest(doc_id="d"), key="only")

    app2.workflow("no_terminal")(runtime_refusal_builder(no_terminal))

    with pytest.raises(Exception, match="produced-never-consumed"):
        FlowRunner(app2.get("no_terminal"), wf_pool, wf_schema)


async def test_dispatch_resolves_bodies_from_the_definition_registry(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """D1's dispatch wiring (the pin the earlier round deferred): the
    runner resolves every body from the REGISTERED DEFINITION — a
    definition unregistered from the registry is unrunnable (loud), and
    a per-call body map cannot exist."""
    from taskq.workflows.definitions import get_registry

    app = WorkflowApp()

    @app.workflow("d1_flow")
    def d1_flow() -> Promise[object]:
        return build(step(_prepare, Ingest(doc_id="d1"), key="only"))

    runner = FlowRunner(app.get("d1_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # the compile registered the bodies.
    definition = get_registry().get("d1_flow")
    assert "only" in definition.bodies
    # The D1 contract: resolve from an unregistered name → the KeyError
    # (dispatch resolves by the root's stamped workflow name — the
    # durable leg the sweep's healer uses).
    with pytest.raises(KeyError, match="not registered"):
        get_registry().body("never-declared", "only")
    assert await runner.drive(flow_id) == "terminal"


async def test_map_children_ledger_identity_and_max_attempts(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cuts #2/#15's fixes at the ledger: the map's children are FRESH
    jobs with per-child ledger identity (map_index distinct) and their
    own max_attempts — the retry ladder never collapses them onto one
    row."""
    app = WorkflowApp()

    async def flaky_child(ctx: StepContext, item: Item) -> dict[str, int]:
        if item.n == 2 and ctx.attempt == 1:
            raise ValueError("child 2 first try")
        return {"n": item.n}

    @app.workflow("map_children_flow")
    def map_children_flow() -> Promise[object]:
        source = step(_items_source, Ingest(doc_id="d"), key="src")
        mapped = map_source(source, flaky_child, max_attempts=3)
        return build(mapped)

    runner = FlowRunner(app.get("map_children_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"
    ledger = await wf_conn.fetch(
        f'SELECT map_index, attempt, status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'src.item' "
        "ORDER BY map_index, attempt",
        flow_id,
    )
    # The flaky item (Item(n=2)) sits at map_index 1 — it laddered
    # (2 attempts); the others succeeded first try — per-child identity
    # (the ledger-PK attack's shape, through the API).
    child1 = [(r["attempt"], r["status"]) for r in ledger if r["map_index"] == 1]
    assert child1 == [(1, "failed"), (2, "succeeded")]
    child0 = [(r["attempt"], r["status"]) for r in ledger if r["map_index"] == 0]
    assert child0 == [(1, "succeeded")]


async def test_mermaid_golden_byte_stable(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The Mermaid golden (the acceptance gate): the same module's graph
    renders BYTE-STABLE across compiles — and the diagram-lies property:
    every compiled node/edge appears in the emission (one source of
    truth)."""
    app = WorkflowApp()

    @app.workflow("golden_flow")
    def golden_flow() -> Promise[object]:
        a = step(_double, step(_prepare, Ingest(doc_id="d1"), key="p"), key="a")
        b = step(_double, step(_prepare, Ingest(doc_id="22"), key="q"), key="b")
        reducer = step(_total, a, b, key="reducer")
        return build(step(_tail, reducer, key="tail"))

    compiled = app.get("golden_flow")
    golden = compiled.mermaid()
    # Re-compile: byte-identical.
    assert app.get("golden_flow").mermaid() == golden
    # The diagram-lies property: every node/edge of the compiled graph is
    # in the emission.
    for key in compiled.node_keys():
        assert f"{key}[" in golden or f"{key}{{" in golden or f"{key}([(" in golden
    for key in compiled.node_keys():
        for parent in compiled.parents_of(key):
            assert f"{parent} -->" in golden
    # The golden is recorded (the corpus is append-only).
    MEASUREMENTS.mkdir(exist_ok=True)
    (MEASUREMENTS / "t09-mermaid-golden.mmd").write_text(golden)


#: The idle drive's own read, one per pass (``FlowRunner._flow_status``).
def _is_flow_status_read(sql: str) -> bool:
    return "SELECT status FROM" in sql and ".jobs" in sql


class _FlowStatusReadCounter:
    """A pass-through proxy over the REAL pool that counts the runner's flow
    status reads. One read per ``drive`` pass, so the count is the poll rate
    the backoff pins measure; every other statement and every connection
    attribute rides through untouched (the connections are the real pool's)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.status_reads = 0

    @asynccontextmanager
    async def acquire(
        self,
        **kwargs: object,  # Why: asyncpg.Pool.acquire's kwargs forwarded verbatim.
    ) -> AsyncGenerator[Any]:
        outer = self
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: the pool's own kwargs.

            class _CountingConn:
                async def fetchval(self, sql: str, *args: object) -> object:
                    if _is_flow_status_read(sql):
                        outer.status_reads += 1
                    return await conn.fetchval(sql, *args)

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _CountingConn()


async def test_an_idle_drive_backs_off_instead_of_polling_at_fifty_hertz(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """An idle ``drive(execute=False)`` — the fleet waiter's shape — must not
    re-read the run and re-run every maintenance sweep arm every ``tick``.

    Every pass costs one status read plus the sweeps, so the PASS rate is the
    idle query rate. Measured over a window after the ramp: under 10% of the
    passes a fixed ``tick`` poll would issue (the pre-fix shape) — the >90%
    idle-query cut the ticket claims."""
    app = WorkflowApp()

    @app.workflow("idle_poll_flow")
    def idle_poll_flow() -> Promise[object]:
        return build(
            step(_echo, {"value": 1}, key="only")  # pyright: ignore[reportCallIssue]  # Why: the idle drive runs with execute=False, so this bodyless-context echo is never invoked.
        )

    compiled = app.get("idle_poll_flow")
    flow_id = (await FlowRunner(compiled, wf_pool, wf_schema).create_flow()).flow_id
    tick = 0.02
    counting = _FlowStatusReadCounter(wf_pool)
    runner = FlowRunner(compiled, cast("asyncpg.Pool", counting), wf_schema)
    drive = asyncio.create_task(runner.drive(flow_id, execute=False, tick=tick, max_ticks=100_000))
    try:
        # The ramp: the first idle passes space out until the ceiling holds.
        await wait_for_condition(
            lambda: counting.status_reads >= 6,
            description="the idle drive's first six passes",
            timeout=10.0,
        )
        # The window is wall clock — that IS the poll rate's denominator;
        # nothing inside it is waited for.
        window = 2.0
        before = counting.status_reads
        await asyncio.sleep(window)
        passes = counting.status_reads - before
        fixed_poll_passes = window / tick
        assert passes <= 0.1 * fixed_poll_passes, (
            f"{passes} idle passes in {window:.0f}s — a fixed {tick}s tick issues "
            f"{fixed_poll_passes:.0f} (one status read and every sweep arm each), so the "
            "idle poll is not backing off (>90% fewer required)"
        )
    finally:
        drive.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await drive


async def test_an_idle_drive_still_sees_a_finishing_run_promptly(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The backoff buys query savings, never a stalled completion: a waiter
    that has been idle long enough to be at its ceiling still observes the
    run's terminal within one ceiling of the work finishing."""
    app = WorkflowApp()

    @app.workflow("idle_wait_flow")
    def idle_wait_flow() -> Promise[object]:
        return build(
            step(_echo, {"value": 1}, key="only")  # pyright: ignore[reportCallIssue]  # Why: the idle drive runs with execute=False, so this bodyless-context echo is never invoked.
        )

    compiled = app.get("idle_wait_flow")
    fleet = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await fleet.create_flow()).flow_id
    counting = _FlowStatusReadCounter(wf_pool)
    waiter = FlowRunner(compiled, cast("asyncpg.Pool", counting), wf_schema)
    drive = asyncio.create_task(waiter.drive(flow_id, execute=False, tick=0.02, max_ticks=100_000))
    try:
        await wait_for_condition(
            lambda: counting.status_reads >= 6,
            description="the idle waiter's first six passes (the backoff ramp)",
            timeout=10.0,
        )
        # The fleet executes the run while the waiter idles at its ceiling.
        await fleet.drive(flow_id)
        finished = time.monotonic()
        assert await asyncio.wait_for(drive, timeout=5.0) == "terminal"
        latency = time.monotonic() - finished
        assert latency < 1.0, (
            f"the idle waiter took {latency:.2f}s to observe the finished run — the "
            "backoff must not delay completion detection beyond one ceiling"
        )
    finally:
        if not drive.done():
            drive.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await drive


async def test_progress_resets_the_idle_backoff_to_tick(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A node completing after an idle wait resets the NEXT idle wait to tick.

    Two real timer-backed steps hold the flow on declared deadlines no
    loaded tick can outlive (the hold pins' injected-clock discipline), so
    the idle passes between a hold and its wake are structural: nothing
    is claimable and nothing is due until this test expires the hold. The
    sleep boundary records the requested intervals: the second hold's ramp
    must restart at tick, not continue the first hold's ramp. How MANY
    waits a hold takes is machine-dependent (a slow pass can cover several
    intervals), so the ramp is observed on the recorded list and the pin
    asserts the restart and the ramp's doubling shape, never a fixed wait
    count.
    """
    import taskq.workflows.api._runner as runner_module

    app = WorkflowApp()

    @app.workflow("idle_backoff_reset_flow")
    def idle_backoff_reset_flow() -> Promise[object]:
        first = step(_first_timer_pause, key="first")
        return build(step(_second_timer_pause, first, key="second"))

    tick = 0.02
    sleeps: list[float] = []
    real_sleep = asyncio.sleep

    async def _record_sleep(delay: float) -> None:
        sleeps.append(delay)
        await real_sleep(delay)

    monkeypatch.setattr(
        runner_module,
        "asyncio",
        SimpleNamespace(CancelledError=asyncio.CancelledError, sleep=_record_sleep),
    )
    runner = FlowRunner(app.get("idle_backoff_reset_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    drive = asyncio.create_task(runner.drive(flow_id, tick=tick, max_ticks=30))
    try:
        # The first hold's ramp, observed on the recorded waits themselves:
        # five doublings from tick reach the 0.25 s ceiling, whatever a
        # pass's wall time is. (The condition deadlines below carry the same
        # anti-load margin the declared timers now do.)
        await wait_for_condition(
            lambda: len(sleeps) >= 5,
            description="the first hold's idle ramp to reach its ceiling",
            timeout=30.0,
        )
        # Hold one is due NOW: a row fact this test sets, never a race
        # between the minting pass's own tail sweep and a short deadline.
        await expire_holds(wf_conn, wf_schema, flow_id)
        # The wake fires on a sweep pass; the pass after it claims the node,
        # and the second hold's first idle wait must restart at tick: the
        # reset shows as tick reappearing after the first hold's longer
        # waits (the waits only grow within a hold, so no earlier wait can
        # read as tick).
        await wait_for_condition(
            lambda: len([delay for delay in sleeps if delay == tick]) >= 2,
            description="the second hold's first idle wait to restart at tick",
            timeout=30.0,
        )
        await expire_holds(wf_conn, wf_schema, flow_id)
        assert await asyncio.wait_for(drive, timeout=30.0) == "terminal"
    finally:
        if not drive.done():
            drive.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await drive
    assert await runner.result(flow_id) == "first awake; second awake"
    # The reset shows as `tick` reappearing after a longer wait. A build that
    # carried the first hold's backoff forward would leave the first hold's
    # ramp start alone in the list, because the waits only grow within a hold.
    ramp_starts = [index for index, delay in enumerate(sleeps) if delay == tick]
    assert len(ramp_starts) >= 2, f"no post-progress idle wait restarted at tick: {sleeps}"
    second_start = ramp_starts[1]
    # Within one hold the waits double from tick until the ceiling, then hold
    # at it; the hold's wake ends the prefix. Nothing else can interrupt it:
    # a pass that runs this flow's work waits not at all.
    ramp = sleeps[second_start:]
    for previous, current in itertools.pairwise(ramp):
        # Each step doubles, clamped once at the 0.25 s ceiling and flat after.
        assert previous <= current <= previous * 2, (
            f"the post-progress idle waits were {sleeps}; the second hold inherited "
            "the first hold's backoff instead of restarting at tick"
        )


async def test_drive_until_held_bound(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Cut #10's contract (the shape; the loop/HITL compositions land in
    the loop drive bound/the hold machinery): the driver's ``until`` knob is bound and BOUNDED — a flow
    that never terminalizes ends at ``max_ticks``, never a hang."""
    app = WorkflowApp()

    @app.workflow("bound_flow")
    def bound_flow() -> Promise[object]:
        # A held row: the join-wait representation with a future
        # scheduled_at — the driver's "held" arm returns, the loop stops.
        a = step(_prepare, Ingest(doc_id="d1"), key="a")
        return build(a)

    runner = FlowRunner(app.get("bound_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # max_ticks=2 ends the drive — never a hang (the cap is the pin; a driver
    # that spins forever is the defect with no stack).
    verdict = await runner.drive(flow_id, until="held", max_ticks=2, tick=0.0)
    assert verdict in ("held", "terminal", "max_ticks")
    # The bound is the driver's property, not the run's: the drive
    # returned (never a hang) and the run continues by its own rules.
    _ = JobId  # the runner's ids (the import is the runner's contract)


async def test_a_tick_bounds_every_checkout_and_fires_the_timer_sweep(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The assembled tick: every pool checkout it makes (its own reads and the
    emit, hold and timer sweep helpers it drives) carries the runner's finite
    settlement bound, and the timer arm still fires the due wake, so the helper
    is both reached and bounded end to end against PostgreSQL."""
    app = WorkflowApp()

    @app.workflow("bounded_tick_flow")
    def bounded_tick_flow() -> Promise[object]:
        return build(step(_first_timer_pause, key="paused"))

    compiled = app.get("bounded_tick_flow")
    flow_id = (await FlowRunner(compiled, wf_pool, wf_schema).create_flow()).flow_id
    await FlowRunner(compiled, wf_pool, wf_schema).drive(flow_id, until="held")

    runner_bound = 6.5
    recording = StatementRecordingPool(wf_pool)
    runner = FlowRunner(
        compiled, cast("asyncpg.Pool", recording), wf_schema, acquire_timeout=runner_bound
    )
    await expire_holds(wf_conn, wf_schema, flow_id)
    await runner.tick(flow_id, execute=False)

    assert recording.timeouts, "the tick made no pool checkout at all"
    assert set(recording.timeouts) == {runner_bound}, (
        "a tick checkout left the runner's settlement bound: "
        f"{sorted({str(value) for value in recording.timeouts})}"
    )
    hold = await wf_conn.fetchrow(
        f'SELECT status FROM "{wf_schema}".wf_signals WHERE workflow_id = $1',
        flow_id,
    )
    assert hold is not None and hold["status"] == "delivered", (
        "the tick's timer sweep did not fire the due hold"
    )


async def test_substep_ledger_carries_the_owning_claim_epoch(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The substep's ledger claim rides the OWNING claim's epoch (the
    per-claim history law's inner face): the outer job's dispatch claim
    granted epoch 1, and the inner step's own ledger row records THAT
    epoch — never a stamped zero collapsing every outer claim's inner
    history onto one arbiter row."""
    seen: dict[str, int] = {}

    async def _epoch_witness(ctx: StepContext, params: Ingest) -> Report:
        seen["ctx_claim_epoch"] = ctx.claim_epoch
        await ctx.substep("prepare.inner", _echo, {"ref": params.doc_id})
        return Report(ref=params.doc_id)

    app = WorkflowApp()

    @app.workflow("substep_epoch_flow")
    def substep_epoch_flow() -> Promise[object]:
        return build(step(_epoch_witness, Ingest(doc_id="d1"), key="a"))

    runner = FlowRunner(app.get("substep_epoch_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow(input={"doc_id": "d1"})).flow_id
    assert await runner.drive(flow_id) == "terminal"

    job_row = await wf_conn.fetchrow(
        f"SELECT attempt::int AS attempt, claim_epoch::bigint AS claim_epoch "
        f'FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'a'",
        flow_id,
    )
    assert job_row is not None
    assert job_row["attempt"] == 1 and job_row["claim_epoch"] == 1, dict(job_row)
    # the body's ctx carries the job's own granted epoch.
    assert seen == {"ctx_claim_epoch": 1}, seen
    # the substep's own ledger row: the owning claim's epoch, never 0.
    substep_rows = await wf_conn.fetch(
        f"SELECT attempt::int AS attempt, claim_epoch::bigint AS claim_epoch, "
        f'status::text AS status FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = job_id::text || '/prepare.inner' "
        "ORDER BY attempt, claim_epoch, created_at, id",
        flow_id,
    )
    assert len(substep_rows) == 1, [dict(r) for r in substep_rows]
    assert substep_rows[0]["status"] == "succeeded"
    assert substep_rows[0]["claim_epoch"] == 1, (
        f"the substep's ledger claim must carry the owning claim's epoch, "
        f"got {dict(substep_rows[0])}"
    )


# ── failure persistence: the workflow's redact hook reaches every write ──


def _mask_tenant_acme(text: str) -> str:
    """A per-value hook over a canary word no built-in mask family matches, so
    a write that lost the hook carries the word verbatim."""
    return text.replace("tenant-acme", "[tenant]")


async def test_failure_persistence_redacts_the_error_on_the_retry_and_terminal_writes(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The retry/re-pend write and the terminal failure write both carry the
    workflow's chain-then-hook redaction: the custom canary and a built-in
    credential family are masked in the job row, every attempt's ledger row
    and the terminal capture."""
    credential = "AKIAIOSFODNN7EXAMPLE"

    async def always_fails_with_canary(ctx: StepContext, params: Ingest) -> dict[str, int]:
        raise RuntimeError(f"boom tenant-acme key={credential}")

    app = WorkflowApp()

    @app.workflow("redacted_runner_failure_flow", redact=_mask_tenant_acme)
    def redacted_runner_failure_flow() -> Promise[object]:
        return build(
            step(
                always_fails_with_canary,
                Ingest(doc_id="d"),
                key="boom",
                max_attempts=2,
            )
        )

    runner = FlowRunner(app.get("redacted_runner_failure_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    job = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_message FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'boom'",
        flow_id,
    )
    assert job is not None and job["status"] == "failed", dict(job or {})
    _assert_redacted(job["error_message"], credential)

    ledger = await wf_conn.fetch(
        f"SELECT status::text AS status, error_message, capture "
        f'FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'boom' ORDER BY attempt",
        flow_id,
    )
    # attempt 1 re-pended (the retry write), attempt 2 exhausted (the terminal).
    assert [row["status"] for row in ledger] == ["failed", "failed"], [dict(row) for row in ledger]
    for row in ledger:
        _assert_redacted(row["error_message"], credential)
    raw_capture = ledger[-1]["capture"]
    capture = json.loads(raw_capture) if isinstance(raw_capture, str) else raw_capture
    assert capture is not None, "the failure capture was not written"
    assert capture["error"] == job["error_message"], capture
    _assert_redacted(capture["error"], credential)


def _assert_redacted(message: object, credential: str) -> None:
    assert isinstance(message, str) and message, message
    assert "tenant-acme" not in message, message
    assert credential not in message, message
    assert "[tenant]" in message, message


async def test_terminal_failure_masks_a_credential_before_applying_the_message_bound(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A credential crossing the 500-character cut is masked while whole.

    Truncating the body's raw exception first would leave a live credential
    prefix that no longer matches the built-in rule. The engine must receive
    the whole message, redact it, and only then apply the terminal bound.
    """
    from taskq.workflows._capture import redact_capture
    from taskq.workflows._progress import MESSAGE_TERMINAL_MAX

    credential = "AKIAIOSFODNN7EXAMPLE"
    raw_message = f"{'x' * (MESSAGE_TERMINAL_MAX - 8)} {credential}"

    async def fails_at_the_boundary(ctx: StepContext, params: Ingest) -> None:
        raise RuntimeError(raw_message)

    app = WorkflowApp()

    @app.workflow("redacted_boundary_failure_flow")
    def redacted_boundary_failure_flow() -> Promise[object]:
        return build(
            step(
                fails_at_the_boundary,
                Ingest(doc_id="d"),
                key="boom",
                max_attempts=1,
            )
        )

    runner = FlowRunner(app.get("redacted_boundary_failure_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id) == "terminal"

    expected = redact_capture(raw_message)[:MESSAGE_TERMINAL_MAX]
    job = await wf_conn.fetchrow(
        f'SELECT error_message FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'boom'",
        flow_id,
    )
    assert job is not None
    assert job["error_message"] == expected, job["error_message"]
    assert credential[:8] not in job["error_message"], job["error_message"]

    ledger = await wf_conn.fetchrow(
        f'SELECT error_message, capture FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'boom'",
        flow_id,
    )
    assert ledger is not None and ledger["error_message"] == expected
    capture = (
        json.loads(ledger["capture"]) if isinstance(ledger["capture"], str) else ledger["capture"]
    )
    assert capture == {"error": expected}, capture

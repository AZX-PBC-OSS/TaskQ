# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""The chain barrier's runtime contract, proved end to end against PostgreSQL.

A ``chain_barrier`` is armed at create as a pending row whose only dependency
is its own reserved counter. This module pins the behaviour that resolves it —
never the statement text:

* the reactive release, which fires the barrier exactly once inside the same
  transaction that finished the chain's last branch, with the multi-hop
  branching, zero-record, multi-source and tight-capacity shapes;
* the concurrent last-two-leaves race (single fire row, single barrier
  execution, downstream once);
* the crash window between the two finalize transactions, healed by
  ``sweep_join_rederive``;
* the fail-closed fences — a source failure and a chain-step failure both stamp
  the barrier ``failed_parent`` and fail the run without running downstream;
* the dead-flow fence (``cancel_cascade``) and the operator retry's reopen;
* the conservation refusal, which fails the barrier instead of reporting a
  summary that does not add up;
* the access paths: the release probe and the healer are served by
  ``jobs_wf_chain_barrier_idx`` and the drain tail by
  ``jobs_wf_active_step_idx``, with no sequential scan of ``jobs``, even with a
  held ``OldestXmin``.
"""

from __future__ import annotations

import asyncio
import enum
import json
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.retry import RetryPolicy
from taskq.workflows import (
    Chain,
    ChainBarrierSummary,
    ChildOk,
    ExecutionPolicy,
    Exit,
    FlowRunner,
    Promise,
    RetrySpec,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    cancel_workflow_run,
    chain_barrier,
    chain_source,
    chain_start,
    retry_workflow_node,
    step,
)
from taskq.workflows import engine as engine_module
from taskq.workflows._barrier import sweep_chain_barriers
from taskq.workflows._sql_barrier import BLOCKING_REASON_CHAIN_BARRIER
from taskq.workflows._sql_finalize import EXIT_SKIP_SQL_TEMPLATE
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.api._hitl import HitlClient
from taskq.workflows.api._sql_runner import (
    RETRY_DESCENDANTS_SQL,
    RETRY_NODE_CAS_SQL_TEMPLATE,
    RETRY_REOPEN_CLOSURE_SQL_TEMPLATE,
    RETRY_SKIP_REARM_SQL_TEMPLATE,
    render_sql,
)
from taskq.workflows.chain import DONE
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

_BARRIER_KEY = "src.barrier"
_COMMIT_KEY = "commit"
_TAIL_KEY = "after"


class _Outcome(enum.Enum):
    OK = "ok"
    SPARSE = "sparse"


class _BranchOutcome(enum.Enum):
    DONE_OK = "done_ok"


class _Approval(BaseModel):
    verdict: str


class _ChildResult(BaseModel):
    value: int


# ── the chain step bodies (module level: the compile's hint resolution reads
#    the defining globals) ──────────────────────────────────────────────


def _two_step_chain(name: str) -> Chain:
    """The branching multi-hop chain: ``screen`` routes each record to one of
    two second hops, both terminal. Records therefore take different paths
    through the chain and a per-record conservation account must still add
    up."""

    async def screen(ctx: StepContext, item: object) -> _Outcome:
        return _Outcome.SPARSE if isinstance(item, dict) and item.get("sparse") else _Outcome.OK

    async def enrich(ctx: StepContext, item: object) -> _BranchOutcome:
        return _BranchOutcome.DONE_OK

    return Chain(
        name=name,
        start="screen",
        steps={
            "screen": Step(
                body=screen,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: "enrich", _Outcome.SPARSE: DONE}),
            ),
            "enrich": Step(
                body=enrich,
                outcomes=_BranchOutcome,
                route=Route({_BranchOutcome.DONE_OK: DONE}),
            ),
        },
    )


def _single_step_chain(
    name: str,
    *,
    step_key: str = "leaf",
    body: Callable[..., Awaitable[Any]] | None = None,
) -> Chain:
    async def leaf(ctx: StepContext, item: object) -> _Outcome:
        return _Outcome.OK

    return Chain(
        name=name,
        start=step_key,
        steps={
            step_key: Step(
                body=body if body is not None else leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
            )
        },
    )


def _record_source(chain: Chain, records: Sequence[dict[str, object]], *, page: int = 0) -> Any:
    """A one-page ``chain_source`` body emitting *records* at their own
    ``map_index`` (``index`` in each record), checkpointing a cursor."""

    async def source(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [
                chain_start(
                    chain,
                    record,
                    map_index=int(record["index"]),
                    trace_id=f"record-{int(record['index'])}",
                )
                for record in records
            ],
            cursor={"page": page},
        )

    return source


def _summary_app(
    name: str,
    chain: Chain,
    source_body: Any,
    *,
    source_actor: str = "wf",
    source_queue: str = "default",
    source_max_attempts: int = 3,
    max_in_flight: int | None = None,
) -> WorkflowApp:
    """The barrier shape: a chain source, its barrier, a downstream consumer
    that receives the summary, and a further step proving the rest of the graph
    still runs."""
    app = WorkflowApp()
    declare: dict[str, Any] = {} if max_in_flight is None else {"max_in_flight": max_in_flight}

    @app.workflow(name, **declare)
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(
            chain,
            source_body,
            key="src",
            actor=source_actor,
            queue=source_queue,
            max_attempts=source_max_attempts,
        )
        barrier = chain_barrier(src)
        committed = step(_commit, barrier, key=_COMMIT_KEY)
        return build(step(_tail, committed, key=_TAIL_KEY))

    return app


async def _commit(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    return summary.model_dump()


async def _tail(ctx: StepContext, committed: dict[str, object]) -> dict[str, object]:
    return {"committed": committed}


# ── shared assertions and drivers ──────────────────────────────────────


async def _rows(conn: asyncpg.Connection, schema: str, flow_id: Any) -> list[dict[str, Any]]:
    raw = await conn.fetch(
        f"SELECT id, step_key, map_index, status, deps_pending, metadata, result, error_class, "
        f'error_message FROM "{schema}".jobs '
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


def _by_key(rows: Sequence[dict[str, Any]], step_key: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["step_key"] == step_key]


async def _fire_count(conn: asyncpg.Connection, schema: str, barrier_id: Any) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_join_fire WHERE join_job_id = $1',
            barrier_id,
        )
    )


async def _barrier_executions(conn: asyncpg.Connection, schema: str, flow_id: Any) -> int:
    """How many claims the barrier row has taken (one ledger row per claim)."""
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
            flow_id,
            _BARRIER_KEY,
        )
    )


async def _drive(runner: FlowRunner, flow_id: JobId) -> str:
    return await runner.drive(flow_id, tick=0.0, max_ticks=400)


async def _tick_until(
    runner: FlowRunner,
    flow_id: JobId,
    predicate: Callable[[Sequence[dict[str, Any]]], bool],
    *,
    conn: asyncpg.Connection,
    schema: str,
    bound: int = 200,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for _ in range(bound):
        rows = await _rows(conn, schema, flow_id)
        if predicate(rows):
            return rows
        await runner.tick(flow_id)
    raise AssertionError(
        f"condition not reached in {bound} ticks; rows: "
        + json.dumps([(r["step_key"], r["status"], r["deps_pending"]) for r in rows])
    )


def _summary_from_row(row: dict[str, Any]) -> dict[str, Any]:
    result = row["result"]
    assert isinstance(result, dict), result
    value = result["value"]
    assert isinstance(value, dict), value
    return value


# ── the release ────────────────────────────────────────────────────────


@pytest.mark.integration
async def test_a_branching_chain_releases_the_barrier_once_and_reports_every_record(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A multi-hop branching chain with high ``map_index`` values and a
    non-default source placement: the barrier releases exactly once after the
    last branch terminalizes, executes once, and hands downstream the exact
    per-record account (the source key, the three verdict counts partitioning
    the emitted total, and the final cursor). The barrier inherits the
    placement of its source.
    """
    chain = _two_step_chain("barrier-branching-chain")
    # > 32_767: the identity rides the widened carrier, not a smallint.
    records = [
        {"index": 40_000, "sparse": False},
        {"index": 40_001, "sparse": True},
        {"index": 40_002, "sparse": False},
    ]
    app = _summary_app(
        "barrier_branching_flow",
        chain,
        _record_source(chain, records),
        source_actor="chain-src",
        source_queue="chain-q",
    )
    runner = FlowRunner(app.get("barrier_branching_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "succeeded"
    assert barrier["deps_pending"] == 0
    assert "blocking_reason" not in barrier["metadata"]
    assert (barrier["metadata"]["wf_barrier_source"], barrier["metadata"]["wf_barrier_steps"]) == (
        "src",
        ["screen", "enrich"],
    )
    placement = await wf_conn.fetchrow(
        f'SELECT actor, queue FROM "{wf_schema}".jobs WHERE id = $1', barrier["id"]
    )
    assert placement is not None
    assert (placement["actor"], placement["queue"]) == ("chain-src", "chain-q")

    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
    assert await _barrier_executions(wf_conn, wf_schema, flow_id) == 1

    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert summary == {
        "source_key": "src",
        "emitted_records": 3,
        "succeeded_records": 3,
        "failed_records": 0,
        "cancelled_records": 0,
        "cursor": {"page": 0},
    }
    assert _by_key(rows, _TAIL_KEY)[0]["status"] == "succeeded"
    assert _by_key(rows, "__flow__")[0]["status"] == "succeeded"


@pytest.mark.integration
async def test_a_zero_record_source_releases_the_barrier_with_an_empty_summary(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A source that emits nothing must still release its barrier: the
    source's own terminal is the release's trigger, and the summary reports
    zero emitted records (with the empty cursor document a never-emitted
    source carries)."""
    chain = _single_step_chain("barrier-zero-record-chain")

    async def empty_source(ctx: StepContext) -> None:
        assert await ctx.cursor() == {}

    app = _summary_app("barrier_zero_record_flow", chain, empty_source)
    runner = FlowRunner(app.get("barrier_zero_record_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "succeeded"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert summary == {
        "source_key": "src",
        "emitted_records": 0,
        "succeeded_records": 0,
        "failed_records": 0,
        "cancelled_records": 0,
        "cursor": {},
    }


@pytest.mark.integration
async def test_an_early_exit_from_the_source_skips_the_barrier_and_its_consumers(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The barrier's reserved wait is a downstream relation for an early
    exit too: a source that exits must not release into a commit the author
    explicitly cut short."""
    chain = _single_step_chain("barrier-source-exit-chain")

    async def exiting_source(ctx: StepContext) -> Exit[None]:
        return Exit(None)

    app = _summary_app("barrier_source_exit_flow", chain, exiting_source)
    runner = FlowRunner(app.get("barrier_source_exit_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    for key in (_BARRIER_KEY, _COMMIT_KEY, _TAIL_KEY):
        row = _by_key(rows, key)[0]
        assert row["status"] == "succeeded"
        assert isinstance(row["result"], dict)
        assert row["result"]["skipped"] is True
        assert row["result"]["exit_from"] == "src"
    assert _by_key(rows, "__flow__")[0]["status"] == "succeeded"


@pytest.mark.integration
async def test_an_exit_cannot_race_a_released_barrier_into_execution(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reactive release must not make the barrier claimable in the gap
    between the source's exit terminal and the exit's downstream skip write."""
    chain = _single_step_chain("barrier-source-exit-race-chain")

    async def exiting_source(ctx: StepContext) -> Exit[None]:
        return Exit(None)

    app = _summary_app("barrier_source_exit_race_flow", chain, exiting_source)
    compiled = app.get("barrier_source_exit_race_flow")
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    other = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    exit_finalized = asyncio.Event()
    finish_exit = asyncio.Event()

    async def pause_after_exit_finalize(flow_id: JobId, intent_created: bool) -> None:
        del flow_id, intent_created
        exit_finalized.set()
        await finish_exit.wait()

    monkeypatch.setattr(runner, "_drain_created_intent", pause_after_exit_finalize)
    exiting = asyncio.create_task(runner.tick(flow_id))
    try:
        await asyncio.wait_for(exit_finalized.wait(), timeout=5)
        # The source's finalize has committed. Neither the reactive seat nor
        # the independent crash healer may release into the exit's skip gap.
        healed = await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema))
        assert healed.barriers_released == 0
        # If either seat released the barrier, this independent runner can now
        # claim and execute the summary body before the exit's skip lands.
        await other.tick(flow_id)
    finally:
        finish_exit.set()
        await asyncio.wait_for(exiting, timeout=5)

    rows = await _rows(wf_conn, wf_schema, flow_id)
    for key in (_BARRIER_KEY, _COMMIT_KEY, _TAIL_KEY):
        row = _by_key(rows, key)[0]
        assert isinstance(row["result"], dict)
        assert row["result"].get("skipped") is True, (key, row)
    assert await _barrier_executions(wf_conn, wf_schema, flow_id) == 0


@pytest.mark.integration
async def test_an_exit_skip_failure_rolls_back_the_source_terminal(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The source terminal and its skip closure are one transaction: a real
    PostgreSQL refusal on the barrier's skip must leave the source running and
    the barrier armed, never a committed exit beside unskipped consumers."""
    chain = _single_step_chain("barrier-source-exit-rollback-chain")

    async def exiting_source(ctx: StepContext) -> Exit[None]:
        return Exit(None)

    app = _summary_app("barrier_source_exit_rollback_flow", chain, exiting_source)
    runner = FlowRunner(app.get("barrier_source_exit_rollback_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    suffix = new_uuid().hex[:10]
    function = f"reject_exit_skip_{suffix}"
    trigger = f"reject_exit_skip_{suffix}"
    await wf_conn.execute(
        f'CREATE FUNCTION "{wf_schema}"."{function}"() RETURNS trigger '
        "LANGUAGE plpgsql AS $$ BEGIN "
        "IF NEW.step_key = 'src.barrier' "
        "AND NEW.result @> '{\"skipped\":true}'::jsonb THEN "
        "RAISE EXCEPTION 'exit skip rejected by test trigger'; "
        "END IF; RETURN NEW; END $$"
    )
    await wf_conn.execute(
        f'CREATE TRIGGER "{trigger}" BEFORE UPDATE ON "{wf_schema}".jobs '
        f'FOR EACH ROW EXECUTE FUNCTION "{wf_schema}"."{function}"()'
    )
    try:
        with pytest.raises(asyncpg.PostgresError, match="exit skip rejected"):
            await runner.tick(flow_id)
    finally:
        await wf_conn.execute(f'DROP TRIGGER "{trigger}" ON "{wf_schema}".jobs')
        await wf_conn.execute(f'DROP FUNCTION "{wf_schema}"."{function}"()')

    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, "src")[0]["status"] == "running"
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "pending"
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    for key in (_COMMIT_KEY, _TAIL_KEY):
        row = _by_key(rows, key)[0]
        assert row["status"] == "pending"
        assert row["result"] is None
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0


@pytest.mark.integration
async def test_an_explicit_barrier_placement_override_executes_downstream(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """An explicit, fleet-valid actor+queue override is not just persisted:
    the released barrier executes there and delivers its summary downstream."""
    chain = _single_step_chain("barrier-override-runtime-chain")
    app = WorkflowApp()

    @app.workflow("barrier_override_runtime_flow")
    def flow() -> Promise[dict[str, object]]:
        src = chain_source(
            chain,
            _record_source(chain, [{"index": 0}]),
            key="src",
            actor="chain-src",
            queue="chain-q",
        )
        barrier = chain_barrier(src, actor="barrier-actor", queue="barrier-q")
        return build(step(_commit, barrier, key=_COMMIT_KEY))

    runner = FlowRunner(app.get("barrier_override_runtime_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    placement = await wf_conn.fetchrow(
        f'SELECT actor, queue FROM "{wf_schema}".jobs WHERE id = $1', barrier["id"]
    )
    assert placement is not None
    assert (placement["actor"], placement["queue"]) == ("barrier-actor", "barrier-q")
    assert _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])["emitted_records"] == 1


@pytest.mark.integration
async def test_two_chain_sources_converge_through_their_own_barriers(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A run declaring two chains: each source has its own barrier, each
    barrier waits only on its own chain, and the shared consumer receives both
    summaries once both barriers have released."""
    left_chain = _single_step_chain("barrier-left-chain", step_key="left_leaf")
    right_chain = _single_step_chain("barrier-right-chain", step_key="right_leaf")
    app = WorkflowApp()

    @app.workflow("barrier_two_sources_flow")
    def flow() -> Promise[list[dict[str, object]]]:
        left = chain_source(left_chain, _record_source(left_chain, [{"index": 0}]), key="left")
        right = chain_source(right_chain, _record_source(right_chain, [{"index": 1}]), key="right")
        return build(step(_commit_pair, chain_barrier(left), chain_barrier(right), key="pair"))

    runner = FlowRunner(app.get("barrier_two_sources_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barriers = [row for row in rows if row["metadata"].get("wf_barrier_source") is not None]
    assert sorted(row["metadata"]["wf_barrier_source"] for row in barriers) == ["left", "right"]
    assert all(row["status"] == "succeeded" for row in barriers)
    for barrier in barriers:
        assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
        assert barrier["metadata"]["wf_barrier_steps"] == [
            f"{barrier['metadata']['wf_barrier_source']}_leaf"
        ]

    pair = _by_key(rows, "pair")[0]
    assert pair["status"] == "succeeded"
    pair_result = pair["result"]
    assert isinstance(pair_result, dict)
    summaries = pair_result["value"]
    assert [(item["source_key"], item["emitted_records"]) for item in summaries] == [
        ("left", 1),
        ("right", 1),
    ]


async def _commit_pair(
    ctx: StepContext, left: ChainBarrierSummary, right: ChainBarrierSummary
) -> list[dict[str, object]]:
    return [left.model_dump(), right.model_dump()]


@pytest.mark.integration
async def test_a_full_width_page_drains_through_the_barrier_to_completion(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``max_in_flight == page_width == 1``: the armed barrier and its
    downstream must not consume the budget its own chain needs, so a paged
    source and its records drain to completion with no backpressure deadlock."""
    chain = _single_step_chain("barrier-narrow-capacity-chain")
    pages: tuple[tuple[int, ...], ...] = ((0,), (1,), (2,))

    async def paged_source(ctx: StepContext) -> None:
        cursor = await ctx.cursor()
        page = int(cursor.get("page", -1)) + 1
        for page_number in range(page, len(pages)):
            await ctx.emit_batch(
                [
                    chain_start(
                        chain,
                        {"index": index},
                        map_index=index,
                        trace_id=f"record-{index}",
                    )
                    for index in pages[page_number]
                ],
                cursor={"page": page_number},
            )

    app = _summary_app(
        "barrier_narrow_capacity_flow",
        chain,
        paged_source,
        max_in_flight=1,
    )
    runner = FlowRunner(app.get("barrier_narrow_capacity_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert sorted(row["map_index"] for row in _by_key(rows, "leaf")) == [0, 1, 2]
    assert all(row["status"] == "succeeded" for row in _by_key(rows, "leaf"))
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (3, 3)
    assert summary["cursor"] == {"page": 2}
    assert _by_key(rows, "__flow__")[0]["status"] == "succeeded"


@pytest.mark.integration
async def test_a_chain_step_wait_signal_holds_the_barrier_until_the_answer_arrives(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The barrier's wait scope includes a chain step's durable signal hold:
    source success alone must not release it, and resolving the hold lets the
    same chain row finish and release the barrier with a conserved summary.
    """

    async def waiting_leaf(ctx: StepContext, item: object) -> _Outcome:
        answer = await ctx.wait_signal(_Approval, timeout_s=120.0)
        assert isinstance(answer, _Approval)
        return _Outcome.OK

    chain = _single_step_chain("barrier-signal-wait-chain", body=waiting_leaf)
    app = _summary_app(
        "barrier_signal_wait_flow",
        chain,
        _record_source(chain, [{"index": 0}]),
    )
    runner = FlowRunner(app.get("barrier_signal_wait_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, until="held", max_ticks=50) == "held"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, "src")[0]["status"] == "succeeded"
    assert _by_key(rows, "leaf")[0]["status"] in ("pending", "scheduled", "running")
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"

    hitl = HitlClient(wf_pool, schema=wf_schema)
    holds = await hitl.list(flow_id)
    assert len(holds) == 1
    await hitl.resolve(holds[0].hold_id, {"verdict": "approve"}, principal="operator")

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, _BARRIER_KEY)[0]["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)
    assert _by_key(rows, _TAIL_KEY)[0]["status"] == "succeeded"


@pytest.mark.integration
async def test_a_chain_step_timer_holds_the_barrier_until_the_clock_wakes_it(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A chain step's durable timer is inside the wait scope: the armed
    barrier survives until the timer wake resumes and terminalizes that row."""

    async def timed_leaf(ctx: StepContext, item: object) -> _Outcome:
        await ctx.wait_until(120.0, key="chain-timer")
        return _Outcome.OK

    chain = _single_step_chain("barrier-timer-wait-chain", body=timed_leaf)
    app = _summary_app(
        "barrier_timer_wait_flow",
        chain,
        _record_source(chain, [{"index": 0}]),
    )
    runner = FlowRunner(app.get("barrier_timer_wait_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, until="held", max_ticks=50) == "held"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, "leaf")[0]["status"] == "pending"
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"

    # Move the durable deadline rather than sleeping out the timer.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".wf_signals SET expires_at = now() '
        "WHERE workflow_id = $1 AND status = 'held'",
        flow_id,
    )

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, _BARRIER_KEY)[0]["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)


@pytest.mark.integration
async def test_an_awaited_child_flow_holds_the_barrier_until_it_terminalizes(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """An awaited ``handle.wait()`` keeps its chain row live while the child
    is held; resolving the child lets the chain and barrier finish once."""
    app = WorkflowApp()
    child_name = "barrier_awaited_child"

    async def child_step(ctx: StepContext) -> _ChildResult:
        await ctx.wait_signal(_Approval, timeout_s=120.0)
        return _ChildResult(value=1)

    @app.workflow(child_name)
    def child_flow() -> Promise[_ChildResult]:
        return build(step(child_step, key="child"))

    app.get(child_name)
    spawned: list[JobId] = []

    async def joining_leaf(ctx: StepContext, item: object) -> _Outcome:
        handle = await ctx.spawn_flow(child_name, result=_ChildResult)
        spawned.append(handle.flow_id)
        outcome = await handle.wait()
        assert isinstance(outcome, ChildOk)
        return _Outcome.OK

    chain = _single_step_chain("barrier-awaited-child-chain", body=joining_leaf)

    @app.workflow("barrier_awaited_child_flow")
    def parent_flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, _record_source(chain, [{"index": 0}]), key="src")
        return build(step(_commit, chain_barrier(src), key=_COMMIT_KEY))

    runner = FlowRunner(app.get("barrier_awaited_child_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, until="held", max_ticks=100) == "held"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"
    assert len(spawned) == 1

    hitl = HitlClient(wf_pool, schema=wf_schema)
    holds = await hitl.list(spawned[0])
    assert len(holds) == 1
    await hitl.resolve(holds[0].hold_id, {"verdict": "approve"}, principal="operator")

    assert await _drive(runner, flow_id) == "terminal"
    assert len(set(spawned)) == 1
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, _BARRIER_KEY)[0]["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)
    child_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', spawned[0]
    )
    assert child_status == "succeeded"


@pytest.mark.integration
async def test_a_detached_child_flow_does_not_hold_the_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Fire-and-forget work is outside the barrier's wait scope: the chain
    row's terminal, not a detached child's lifetime, decides release."""
    app = WorkflowApp()
    child_name = "barrier_detached_child"

    async def child_step(ctx: StepContext) -> _ChildResult:
        await ctx.wait_signal(_Approval, timeout_s=120.0)
        return _ChildResult(value=1)

    @app.workflow(child_name)
    def child_flow() -> Promise[_ChildResult]:
        return build(step(child_step, key="child"))

    app.get(child_name)
    spawned: list[JobId] = []

    async def detaching_leaf(ctx: StepContext, item: object) -> _Outcome:
        handle = await ctx.spawn_flow(child_name, result=_ChildResult)
        spawned.append(handle.flow_id)
        return _Outcome.OK

    chain = _single_step_chain("barrier-detached-child-chain", body=detaching_leaf)

    @app.workflow("barrier_detached_child_flow")
    def parent_flow() -> Promise[dict[str, object]]:
        src = chain_source(chain, _record_source(chain, [{"index": 0}]), key="src")
        return build(step(_commit, chain_barrier(src), key=_COMMIT_KEY))

    runner = FlowRunner(app.get("barrier_detached_child_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    rows = await _tick_until(
        runner,
        flow_id,
        lambda current: _by_key(current, _COMMIT_KEY)[0]["status"] == "succeeded",
        conn=wf_conn,
        schema=wf_schema,
    )

    assert len(spawned) == 1
    assert _by_key(rows, _BARRIER_KEY)[0]["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)
    child_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', spawned[0]
    )
    assert child_status in ("pending", "running")


@pytest.mark.integration
async def test_the_last_two_leaves_racing_fire_the_barrier_exactly_once(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Two chain branches finalizing concurrently: both find the barrier ready,
    one wins its row lock and fires it, the other's guarded release matches
    nothing — one fire row, one barrier execution, the downstream consumer runs
    once (two workers racing, one fire)."""
    chain = _single_step_chain("barrier-race-chain")
    app = _summary_app(
        "barrier_race_flow",
        chain,
        _record_source(chain, [{"index": 0}, {"index": 1}]),
    )
    runner = FlowRunner(app.get("barrier_race_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # The source emits both records; the two leaf rows are then claimable at
    # once and their finalizes race for the barrier.
    await _tick_until(
        runner,
        flow_id,
        lambda rows: len(_by_key(rows, "leaf")) == 2,
        conn=wf_conn,
        schema=wf_schema,
    )
    leaves = [row for row in await runner._claimable(flow_id) if row["step_key"] == "leaf"]  # pyright: ignore[reportPrivateUsage]  # Why: the race must claim both branches through the runner's own claimable row shape.
    assert len(leaves) == 2
    await asyncio.gather(
        *(runner._run_node(flow_id, row, run_priority=None) for row in leaves)  # pyright: ignore[reportPrivateUsage]  # Why: the race needs two concurrent claims of one run's branches; _run_node is the runner's own claim-and-finalize seat.
    )

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "pending"
    assert barrier["deps_pending"] == 0
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
    assert await _barrier_executions(wf_conn, wf_schema, flow_id) == 1
    commit_rows = _by_key(rows, _COMMIT_KEY)
    assert len(commit_rows) == 1 and commit_rows[0]["status"] == "succeeded"
    summary = _summary_from_row(commit_rows[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (2, 2)


@pytest.mark.integration
async def test_a_crash_between_the_terminal_and_the_release_is_healed_by_the_sweep(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The crash window: the chain's last branch commits its terminal in
    ``tx1`` and the process dies before ``tx2`` released the barrier. The
    barrier stays armed with a drained chain, and ``sweep_join_rederive``
    releases it so the run still finishes."""
    chain = _single_step_chain("barrier-crash-window-chain")
    app = _summary_app(
        "barrier_crash_window_flow",
        chain,
        _record_source(chain, [{"index": 0}]),
    )
    runner = FlowRunner(app.get("barrier_crash_window_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    await _tick_until(
        runner,
        flow_id,
        lambda rows: len(_by_key(rows, "leaf")) == 1,
        conn=wf_conn,
        schema=wf_schema,
    )

    original = engine_module._run_tx2  # pyright: ignore[reportPrivateUsage]  # Why: the crash window IS the boundary between the engine's two transactions; this pin kills the process exactly there, as the shipped crash-window pins do.
    killed = False

    async def dead_tx2(*args: object, **kwargs: object) -> Any:
        nonlocal killed
        killed = True
        raise RuntimeError("worker killed between tx1 and tx2")

    monkeypatch.setattr(engine_module, "_run_tx2", dead_tx2)
    claimable = [
        row
        for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the crash must hit the runner's own claim-and-finalize seat for a genuinely claimable branch row.
        if row["step_key"] == "leaf"
    ]
    assert len(claimable) == 1
    with pytest.raises(RuntimeError, match="worker killed between tx1 and tx2"):
        await runner._run_node(flow_id, claimable[0], run_priority=None)  # pyright: ignore[reportPrivateUsage]
    assert killed
    monkeypatch.setattr(engine_module, "_run_tx2", original)

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "pending"
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert _by_key(rows, "leaf")[0]["status"] == "succeeded"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0

    healed = await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema))
    assert healed.barriers_released == 1

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["deps_pending"] == 0
    assert "blocking_reason" not in barrier["metadata"]
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, "__flow__")[0]["status"] == "succeeded"
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)


@pytest.mark.integration
async def test_sweep_healer_does_not_starve_a_ready_barrier_behind_a_draining_one(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bounded healer must make progress through undecidable candidates.

    The older barrier's leaf waits on an unresolved signal, so it cannot
    settle. The newer barrier's only leaf committed in tx1 before its worker
    died. With one candidate per pass, the second pass must reach and release
    that crash window rather than selecting the same live chain forever.
    """

    async def held_leaf(ctx: StepContext, item: object) -> _Outcome:
        await ctx.wait_signal(_Approval, timeout_s=None)
        return _Outcome.OK

    waiting_chain = _single_step_chain("barrier-healer-waiting-chain", body=held_leaf)
    waiting_app = _summary_app(
        "barrier_healer_waiting_flow",
        waiting_chain,
        _record_source(waiting_chain, [{"index": 0}]),
    )
    waiting_runner = FlowRunner(waiting_app.get("barrier_healer_waiting_flow"), wf_pool, wf_schema)
    waiting_flow = (await waiting_runner.create_flow()).flow_id
    assert await waiting_runner.drive(waiting_flow, until="held", max_ticks=50) == "held"

    ready_chain = _single_step_chain("barrier-healer-ready-chain")
    ready_app = _summary_app(
        "barrier_healer_ready_flow",
        ready_chain,
        _record_source(ready_chain, [{"index": 0}]),
    )
    ready_runner = FlowRunner(ready_app.get("barrier_healer_ready_flow"), wf_pool, wf_schema)
    ready_flow = (await ready_runner.create_flow()).flow_id
    await _tick_until(
        ready_runner,
        ready_flow,
        lambda rows: len(_by_key(rows, "leaf")) == 1,
        conn=wf_conn,
        schema=wf_schema,
    )

    waiting_barrier = _by_key(await _rows(wf_conn, wf_schema, waiting_flow), _BARRIER_KEY)[0]
    ready_barrier = _by_key(await _rows(wf_conn, wf_schema, ready_flow), _BARRIER_KEY)[0]
    assert waiting_barrier["id"] < ready_barrier["id"]

    original = engine_module._run_tx2  # pyright: ignore[reportPrivateUsage]  # Why: kill the newer run between its terminal and its reactive release.

    async def dead_tx2(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("worker killed between tx1 and tx2")

    monkeypatch.setattr(engine_module, "_run_tx2", dead_tx2)
    claimable = [
        row
        for row in await ready_runner._claimable(ready_flow)  # pyright: ignore[reportPrivateUsage]  # Why: use the real claim/finalize seat for the crash window.
        if row["step_key"] == "leaf"
    ]
    assert len(claimable) == 1
    with pytest.raises(RuntimeError, match="worker killed between tx1 and tx2"):
        await ready_runner._run_node(ready_flow, claimable[0], run_priority=None)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(engine_module, "_run_tx2", original)

    for _ in range(2):
        await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema), batch_size=1)

    waiting_barrier = _by_key(await _rows(wf_conn, wf_schema, waiting_flow), _BARRIER_KEY)[0]
    ready_barrier = _by_key(await _rows(wf_conn, wf_schema, ready_flow), _BARRIER_KEY)[0]
    assert waiting_barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert ready_barrier["deps_pending"] == 0
    assert "blocking_reason" not in ready_barrier["metadata"]
    assert await _fire_count(wf_conn, wf_schema, ready_barrier["id"]) == 1


async def _seed_barrier_disposition(
    conn: asyncpg.Connection,
    schema: str,
    *,
    root: str,
    source: str,
    leaves: Sequence[str],
) -> JobId:
    """Seed one armed barrier and the exact rows that decide its disposition."""
    flow, source_id = new_uuid(), new_uuid()
    meta = json.dumps({"flow_id": str(flow)})
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', $2, 3, 'transient', '__flow__', $3::jsonb, $4)",
        flow,
        root,
        meta,
        str(flow),
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', $2, 3, 'transient', 'src', $3::jsonb, $4)",
        source_id,
        source,
        meta,
        str(flow),
    )
    for index, status in enumerate(leaves):
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, step_key, map_index, metadata, fairness_key) VALUES "
            "($1, 'wf', 'default', '{}', $2, 3, 'transient', 'leaf', $3, $4::jsonb, $5)",
            new_uuid(),
            status,
            index,
            meta,
            str(flow),
        )
    barrier_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 'pending', 3, 'transient', "
        "'src.barrier', 1, $2::jsonb, $3)",
        barrier_id,
        json.dumps(
            {
                "flow_id": str(flow),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            }
        ),
        str(flow),
    )
    return JobId(barrier_id)


@pytest.mark.integration
async def test_the_healer_walk_reaches_every_decidable_barrier_within_one_cycle(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Fairness AND its bound, together — the two properties the walk trades
    against each other.

    A batch slot may be spent on a barrier that cannot settle yet (recognising
    one asks other tables, and asking them is exactly the unbounded read a
    filtered window pays for); what must hold is that the walk still MOVES, so
    every armed barrier is visited within ``ceil(armed / batch)`` passes, and
    each barrier that can settle settles on the pass that visits it.

    One barrier per disposition shape, seeded directly so each shape is exact:
    two undecidable (the source still streaming; the chain still draining) and
    four decidable (drained; the source failed; a chain step failed beside a
    live sibling; the run root dead).
    """
    wsql = render_workflow_sql(wf_schema)

    async def seed(*, root: str, source: str, leaves: Sequence[str]) -> JobId:
        return await _seed_barrier_disposition(
            wf_conn, wf_schema, root=root, source=source, leaves=leaves
        )

    undecidable = (
        # The source is still streaming: nothing about the chain can be known.
        await seed(root="running", source="running", leaves=["pending"]),
        # The chain is still draining: the last leaf's finalize releases it.
        await seed(root="running", source="succeeded", leaves=["running"]),
    )
    decidable = (
        await seed(root="running", source="succeeded", leaves=["succeeded"]),
        await seed(root="running", source="failed", leaves=["failed"]),
        await seed(root="running", source="succeeded", leaves=["failed", "running"]),
        await seed(root="failed", source="succeeded", leaves=["succeeded"]),
    )
    batch = 1
    armed = len(undecidable) + len(decidable)

    # ceil(armed / batch) passes visit every armed barrier; the bound is what
    # makes the loop a proof rather than a hope.
    for _ in range(-(-armed // batch)):
        await sweep_chain_barriers(wf_conn, wsql, batch_size=batch)

    still_armed = {
        JobId(row["id"])
        for row in await wf_conn.fetch(
            f'SELECT id FROM "{wf_schema}".jobs '
            'WHERE metadata @> \'{"blocking_reason": "chain_barrier"}\'::jsonb'
        )
    }
    assert not (set(decidable) & still_armed), (
        "a decidable barrier was never reached by the walk: "
        f"still_armed={sorted(still_armed, key=str)}"
    )
    assert still_armed == set(undecidable), (
        "the walk settled a barrier whose chain has not resolved: "
        f"still_armed={sorted(still_armed, key=str)}"
    )


@pytest.mark.integration
async def test_a_rolled_back_healer_does_not_advance_past_its_ready_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The cursor and settlement share one fate: a rolled-back pass must not
    persist a cursor beyond work whose release was also rolled back."""
    ready = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["succeeded"],
    )
    wsql = render_workflow_sql(wf_schema)

    tx = wf_conn.transaction()
    await tx.start()
    try:
        attempted = await sweep_chain_barriers(wf_conn, wsql, batch_size=1)
        assert attempted.released == 1
    finally:
        await tx.rollback()

    barrier = await wf_conn.fetchrow(f'SELECT * FROM "{wf_schema}".jobs WHERE id = $1', ready)
    assert barrier is not None
    assert barrier["deps_pending"] == 1
    metadata = barrier["metadata"]
    metadata = json.loads(metadata) if isinstance(metadata, str) else metadata
    assert metadata["blocking_reason"] == "chain_barrier"
    cursor = await wf_conn.fetchval(
        f'SELECT cursor_a FROM "{wf_schema}".wf_rootless_sweep_state '
        "WHERE arm = 'wf_chain_barrier'"
    )
    assert cursor is None

    healed = await sweep_chain_barriers(wf_conn, wsql, batch_size=1)
    assert healed.released == 1
    assert await _fire_count(wf_conn, wf_schema, ready) == 1


@pytest.mark.integration
async def test_the_healer_walk_serializes_on_its_persisted_cursor(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A second leader waits on the cursor row, then resumes into the SAME
    ceiling-bounded cycle instead of walking the same armed range — and closes
    that cycle once it visits the ceiling."""
    # Both barriers exist before the first pass, so the pass opens ONE cycle
    # whose ceiling is the newest armed barrier and walks it one row at a time.
    draining = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["running"],
    )
    ready = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["succeeded"],
    )
    assert draining < ready
    wsql = render_workflow_sql(wf_schema)
    assert (await sweep_chain_barriers(wf_conn, wsql, batch_size=1)).released == 0

    async with wf_pool.acquire() as holder, wf_pool.acquire() as waiter:
        holder_tx = holder.transaction()
        waiter_tx = waiter.transaction()
        await holder_tx.start()
        await waiter_tx.start()
        holder_released = False
        waiter_committed = False
        try:
            bounds = await holder.fetchrow(
                f'SELECT cursor_a, cursor_b FROM "{wf_schema}".wf_rootless_sweep_state '
                "WHERE arm = 'wf_chain_barrier' FOR UPDATE"
            )
            assert bounds is not None
            assert (bounds["cursor_a"], bounds["cursor_b"]) == (str(draining), str(ready))
            holder_xid = await holder.fetchval("SELECT pg_current_xact_id()::xid::text")
            waiter_pid = await waiter.fetchval("SELECT pg_backend_pid()")
            walk = asyncio.create_task(sweep_chain_barriers(waiter, wsql, batch_size=1))
            try:
                deadline = asyncio.get_running_loop().time() + 10.0
                while asyncio.get_running_loop().time() < deadline:
                    blocked = await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        holder_xid,
                        waiter_pid,
                    )
                    if blocked:
                        break
                    if walk.done():
                        break
                    await asyncio.sleep(0.02)
                else:
                    pytest.fail("the second healer never reached the cursor lock")
                assert blocked, "the second healer did not serialize on the held cursor row"
                assert not walk.done()

                await holder_tx.rollback()
                holder_released = True
                settled = await asyncio.wait_for(walk, timeout=10.0)
                assert settled.released == 1
            finally:
                if not walk.done():
                    walk.cancel()
                    await asyncio.gather(walk, return_exceptions=True)
            await waiter_tx.commit()
            waiter_committed = True
        finally:
            if not holder_released:
                await holder_tx.rollback()
            if not waiter_committed:
                await waiter_tx.rollback()

    assert await _fire_count(wf_conn, wf_schema, ready) == 1
    closed = await wf_conn.fetchrow(
        f'SELECT cursor_a, cursor_b FROM "{wf_schema}".wf_rootless_sweep_state '
        "WHERE arm = 'wf_chain_barrier'"
    )
    assert closed is not None
    # Visiting the ceiling ends the cycle: the next pass re-walks whatever is
    # still armed from the front, which is the liveness guarantee.
    assert (closed["cursor_a"], closed["cursor_b"]) == (None, None)


@pytest.mark.integration
async def test_the_healer_batch_bounds_the_armed_rows_it_examines(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The healer's batch must bound its transaction's read work as well as
    its returned rows. Older chains waiting on live work are a durable backlog,
    not a reason for one actionable crash window to require an estate-wide
    scan on every sweep pass."""
    for _ in range(4):
        await _seed_barrier_disposition(
            wf_conn,
            wf_schema,
            root="running",
            source="succeeded",
            leaves=["running"],
        )
    ready = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["succeeded"],
    )
    wsql = render_workflow_sql(wf_schema)

    raw_document = await wf_conn.fetchval(
        f"EXPLAIN (ANALYZE, FORMAT JSON) {wsql.chain_barrier_sweep_candidates}", 1
    )
    document = json.loads(raw_document) if isinstance(raw_document, str) else raw_document
    assert isinstance(document, list)
    nodes = [document[0]["Plan"]]
    armed_scan: dict[str, Any] | None = None
    while nodes:
        node = nodes.pop()
        assert isinstance(node, dict)
        if node.get("Relation Name") == "jobs" and node.get("Alias") == "j":
            armed_scan = node
            break
        nodes.extend(node.get("Plans", ()))
    assert armed_scan is not None, json.dumps(document, indent=2)
    examined = int(armed_scan["Actual Rows"]) + int(armed_scan.get("Rows Removed by Filter", 0))
    assert examined == 1, (
        "returning one actionable barrier examined the older undrainable backlog: "
        f"ready={ready}, examined={examined}, plan={json.dumps(document, indent=2)}"
    )


# ── the fail-closed fences ─────────────────────────────────────────────


@pytest.mark.integration
async def test_a_source_failure_fences_the_barrier_and_fails_the_run(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A source that dies after emitting part of its chain: the emitted
    branches drain on their own, the barrier is stamped ``failed_parent``
    naming the source, the run fails, and the downstream consumer never runs."""
    chain = _single_step_chain("barrier-source-failure-chain")
    emitted = _record_source(chain, [{"index": 0}, {"index": 1}])

    async def failing_source(ctx: StepContext) -> None:
        await emitted(ctx)
        raise RuntimeError("the source's upstream refused mid-stream")

    app = _summary_app(
        "barrier_source_failure_flow",
        chain,
        failing_source,
        source_max_attempts=1,
    )
    runner = FlowRunner(app.get("barrier_source_failure_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "pending"
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    source = _by_key(rows, "src")[0]
    assert barrier["metadata"]["failed_parent"] == str(source["id"])
    assert barrier["metadata"]["failed_step"] == "src"
    # The in-flight siblings drained (they are terminal), the barrier never
    # fired, and nothing downstream ran.
    assert all(row["status"] == "succeeded" for row in _by_key(rows, "leaf"))
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"
    root = _by_key(rows, "__flow__")[0]
    assert root["status"] == "failed"
    assert root["error_class"] == "UnabsorbedNodeFailure"


@pytest.mark.integration
async def test_a_chain_step_failure_fences_the_barrier_and_never_runs_downstream(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """One record's chain step fails: its siblings finish without a peer-cancel
    storm, the barrier is stamped ``failed_parent`` naming that step, the run
    fails, and the downstream consumer never executes."""
    boom = RetryPolicy(max_attempts=1)

    async def exploding_leaf(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and int(item["index"]) == 1:
            raise RuntimeError("poison record")
        return _Outcome.OK

    chain = Chain(
        name="barrier-step-failure-chain",
        start="leaf",
        steps={
            "leaf": Step(
                body=exploding_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
                policy=ExecutionPolicy(retry=RetrySpec(policy=boom)),
            )
        },
    )
    app = _summary_app(
        "barrier_step_failure_flow",
        chain,
        _record_source(chain, [{"index": 0}, {"index": 1}]),
    )
    runner = FlowRunner(app.get("barrier_step_failure_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert barrier["metadata"]["failed_step"] == "leaf"
    failed_leaf = [row for row in _by_key(rows, "leaf") if row["status"] == "failed"]
    assert len(failed_leaf) == 1
    assert barrier["metadata"]["failed_parent"] == str(failed_leaf[0]["id"])
    # The healthy record's branch is not peer-cancelled; it simply finished.
    assert sorted(row["status"] for row in _by_key(rows, "leaf")) == ["failed", "succeeded"]
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"
    assert _by_key(rows, "__flow__")[0]["status"] == "failed"


@pytest.mark.integration
async def test_a_crash_between_the_failed_terminal_and_its_fence_is_healed_by_the_sweep(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same crash window on the failure path: the chain step's `failed`
    terminal commits in ``tx1`` and the process dies before ``tx2`` stamped the
    barrier. The healer fences it ``failed_parent`` naming that step, and the
    run still fails without ever reaching downstream."""
    boom = RetryPolicy(max_attempts=1)

    async def exploding_leaf(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and int(item["index"]) == 1:
            raise RuntimeError("poison record")
        return _Outcome.OK

    chain = Chain(
        name="barrier-failure-window-chain",
        start="leaf",
        steps={
            "leaf": Step(
                body=exploding_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
                policy=ExecutionPolicy(retry=RetrySpec(policy=boom)),
            )
        },
    )
    app = _summary_app(
        "barrier_failure_window_flow",
        chain,
        _record_source(chain, [{"index": 0}, {"index": 1}]),
    )
    runner = FlowRunner(app.get("barrier_failure_window_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    await _tick_until(
        runner,
        flow_id,
        lambda rows: len(_by_key(rows, "leaf")) == 2,
        conn=wf_conn,
        schema=wf_schema,
    )
    victim = next(
        row
        for row in await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]  # Why: the crash must hit the runner's own claim-and-finalize seat for a genuinely claimable branch row.
        if row["step_key"] == "leaf" and row["map_index"] == 1
    )
    original = engine_module._run_tx2  # pyright: ignore[reportPrivateUsage]  # Why: the crash window IS the boundary between the engine's two transactions.

    async def dead_tx2(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("worker killed between tx1 and tx2")

    monkeypatch.setattr(engine_module, "_run_tx2", dead_tx2)
    with pytest.raises(RuntimeError, match="worker killed between tx1 and tx2"):
        await runner._run_node(flow_id, victim, run_priority=None)  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(engine_module, "_run_tx2", original)

    rows = await _rows(wf_conn, wf_schema, flow_id)
    failed_leaf = [row for row in _by_key(rows, "leaf") if row["status"] == "failed"]
    assert len(failed_leaf) == 1
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"

    healed = await sweep_join_rederive(wf_pool, render_workflow_sql(wf_schema))
    assert healed.barriers_fenced == 1
    assert healed.barriers_released == 0

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert barrier["metadata"]["failed_parent"] == str(failed_leaf[0]["id"])
    assert barrier["metadata"]["failed_step"] == "leaf"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "pending"
    assert _by_key(rows, "__flow__")[0]["status"] == "failed"


# ── the dead flow and the operator's retry ─────────────────────────────


@pytest.mark.integration
async def test_cancelling_the_run_fences_the_armed_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``cancel_cascade`` resolves an armed barrier with the rest of the run's
    live rows: the barrier terminalizes, never fires, and its consumer is
    cancelled with the run."""
    chain = _single_step_chain("barrier-cancel-chain")
    app = _summary_app(
        "barrier_cancel_flow",
        chain,
        _record_source(chain, [{"index": 0}, {"index": 1}]),
    )
    runner = FlowRunner(app.get("barrier_cancel_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # One pass runs the source, so its branches are live and the barrier is
    # still armed: the window an operator cancels in.
    await runner.tick(flow_id)
    rows = await _rows(wf_conn, wf_schema, flow_id)
    assert _by_key(rows, "src")[0]["status"] == "succeeded"
    assert all(row["status"] == "pending" for row in _by_key(rows, "leaf"))
    assert _by_key(rows, _BARRIER_KEY)[0]["metadata"]["blocking_reason"] == "chain_barrier"

    await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop")

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "cancelled"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "cancelled"
    assert _by_key(rows, "__flow__")[0]["status"] == "cancelled"
    # A further drive cannot resurrect the run.
    assert await _drive(runner, flow_id) == "terminal"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 0


@pytest.mark.integration
async def test_a_release_waiting_on_a_dead_flow_fence_cannot_overwrite_it(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A release's row-lock wait must re-prove that the barrier is still armed.

    The dead-flow healer terminalizes the root and fences the barrier in one
    uncommitted transaction. A reactive releaser can read the previously
    running root, then wait for the fence's barrier row lock. When the fence
    commits, the waiting write must not strip its ``flow_dead`` marker and
    fire the barrier anyway.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.workflows._barrier import settle_chain_barriers

    barrier_id = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["succeeded"],
    )
    wsql = render_workflow_sql(wf_schema)

    async with wf_pool.acquire() as fencer, wf_pool.acquire() as releaser:
        fence_tx = fencer.transaction()
        release_tx = releaser.transaction()
        await fence_tx.start()
        await release_tx.start()
        fence_committed = False
        release_committed = False
        release: asyncio.Task[Any] | None = None
        try:
            # The seed helper returns the barrier id; resolve the root through
            # the same durable flow link the production settle reads.
            flow_id = await fencer.fetchval(
                f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
                barrier_id,
            )
            await fencer.execute(
                f"UPDATE \"{wf_schema}\".jobs SET status = 'failed' WHERE id = $1",
                flow_id,
            )
            fenced = await settle_chain_barriers(fencer, wsql, [barrier_id], seat="reactive")
            assert (fenced.released, fenced.fenced) == (0, 1)

            fencer_xid = await fencer.fetchval("SELECT pg_current_xact_id()::xid::text")
            releaser_pid = await releaser.fetchval("SELECT pg_backend_pid()")
            release = asyncio.create_task(
                settle_chain_barriers(releaser, wsql, [barrier_id], seat="reactive")
            )

            async def _release_is_waiting() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        fencer_xid,
                        releaser_pid,
                    )
                )

            await wait_for_condition(
                _release_is_waiting,
                description="the reactive release waiting behind the dead-flow fence",
                timeout=10.0,
            )
            assert not release.done()

            await fence_tx.commit()
            fence_committed = True
            settled = await asyncio.wait_for(release, timeout=10.0)
            await release_tx.commit()
            release_committed = True

            assert (settled.released, settled.fenced) == (0, 0), (
                "the waiting release overwrote the committed dead-flow fence"
            )
        finally:
            if release is not None and not release.done():
                release.cancel()
                await asyncio.gather(release, return_exceptions=True)
            if not fence_committed:
                await fence_tx.rollback()
            if not release_committed:
                await release_tx.rollback()

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "pending"
    assert barrier["deps_pending"] == 1
    assert barrier["metadata"]["blocking_reason"] == "flow_dead"
    assert await _fire_count(wf_conn, wf_schema, barrier_id) == 0


@pytest.mark.integration
async def test_a_healer_cannot_fence_a_retry_from_a_stale_failed_row(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A failed-row read must serialize with that row's manual retry.

    Hold the barrier row so the healer reads the failed leaf and then waits.
    The retry either wins first (the healer must see no failed row) or waits
    for the fence and reopens it. Letting the retry commit in the gap while the
    healer still fences from its stale read leaves a live leaf behind a
    failed_parent barrier that can never release.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.workflows._barrier import settle_chain_barriers

    barrier_id = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["failed"],
    )
    wsql = render_workflow_sql(wf_schema)
    flow_id = await wf_conn.fetchval(
        f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
        barrier_id,
    )

    async with wf_pool.acquire() as blocker, wf_pool.acquire() as healer:
        blocker_tx = blocker.transaction()
        healer_tx = healer.transaction()
        await blocker_tx.start()
        await healer_tx.start()
        settle: asyncio.Task[Any] | None = None
        retry: asyncio.Task[int] | None = None
        blocker_committed = False
        healer_committed = False
        try:
            await blocker.fetchval(
                f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
                barrier_id,
            )
            blocker_xid = await blocker.fetchval("SELECT pg_current_xact_id()::xid::text")
            healer_xid = await healer.fetchval("SELECT pg_current_xact_id()::xid::text")
            healer_pid = await healer.fetchval("SELECT pg_backend_pid()")
            settle = asyncio.create_task(
                settle_chain_barriers(healer, wsql, [barrier_id], seat="healer")
            )

            async def healer_is_waiting() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        blocker_xid,
                        healer_pid,
                    )
                )

            await wait_for_condition(
                healer_is_waiting,
                description="the healer waiting on the held barrier after reading the failed leaf",
                timeout=10.0,
            )

            retry = asyncio.create_task(
                retry_workflow_node(
                    wf_pool,
                    schema=wf_schema,
                    flow_id=flow_id,
                    node_key="leaf",
                )
            )

            async def retry_finished_or_serialized() -> bool:
                if retry.done():
                    return True
                # A correct healer holds the failed leaf before fencing. The
                # retry then waits for that healer instead of committing into
                # its stale snapshot. Before the repair it completes here.
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid <> $2)",
                        healer_xid,
                        healer_pid,
                    )
                )

            await wait_for_condition(
                retry_finished_or_serialized,
                description="the retry either finishing before the fence or serializing behind it",
                timeout=10.0,
            )
            await blocker_tx.commit()
            blocker_committed = True
            await asyncio.wait_for(settle, timeout=10.0)
            await healer_tx.commit()
            healer_committed = True
            assert await asyncio.wait_for(retry, timeout=10.0) == 1
        finally:
            for task in (settle, retry):
                if task is not None and not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            if not blocker_committed:
                await blocker_tx.rollback()
            if not healer_committed:
                await healer_tx.rollback()

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    leaf = _by_key(rows, "leaf")[0]
    assert leaf["status"] == "pending", leaf
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier", (
        "the healer fenced from a failed row that the retry had already re-armed; "
        f"leaf={leaf['status']}, barrier={barrier['metadata']}"
    )


@pytest.mark.integration
async def test_healer_and_reactive_settle_do_not_deadlock_on_a_failed_chain(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Healer (candidate lock -> failed-row lock) and reactive settle (failed-row
    lock -> barrier lock) must not invert lock order into a 40P01 deadlock, and
    the barrier must be fenced exactly once across both seats."""
    from taskq.testing.assertions import wait_for_condition
    from taskq.workflows._barrier import settle_chain_barriers

    barrier_id = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="running",
        source="succeeded",
        leaves=["failed"],
    )
    wsql = render_workflow_sql(wf_schema)

    async with wf_pool.acquire() as healer, wf_pool.acquire() as reactive:
        healer_tx = healer.transaction()
        reactive_tx = reactive.transaction()
        await healer_tx.start()
        await reactive_tx.start()
        healer_committed = False
        reactive_committed = False
        reactive_task: asyncio.Task[Any] | None = None
        try:
            # Healer's first statement locks the armed barrier row FOR UPDATE SKIP LOCKED.
            cand = await healer.fetchrow(wsql.chain_barrier_sweep_candidates, 10)
            assert cand is not None and [JobId(v) for v in cand["ids"]] == [barrier_id]
            healer_xid = await healer.fetchval("SELECT pg_current_xact_id()::xid::text")
            reactive_pid = await reactive.fetchval("SELECT pg_backend_pid()")

            # Reactive settle probes the failed chain row, then attempts to
            # fence the barrier row (waiting behind the healer's barrier lock).
            reactive_task = asyncio.create_task(
                settle_chain_barriers(reactive, wsql, [barrier_id], seat="reactive")
            )

            async def reactive_waiting_on_healer() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        healer_xid,
                        reactive_pid,
                    )
                )

            await wait_for_condition(
                reactive_waiting_on_healer,
                description="reactive settle holding the failed-row lock and waiting on the barrier",
                timeout=10.0,
            )

            # Healer's second statement must acquire its read lock on the same
            # failed chain row without deadlocking with the waiting reactive settle.
            healer_settled = await asyncio.wait_for(
                settle_chain_barriers(healer, wsql, [barrier_id], seat="healer"),
                timeout=10.0,
            )
            await healer_tx.commit()
            healer_committed = True

            reactive_settled = await asyncio.wait_for(reactive_task, timeout=10.0)
            await reactive_tx.commit()
            reactive_committed = True
        finally:
            if reactive_task is not None and not reactive_task.done():
                reactive_task.cancel()
                await asyncio.gather(reactive_task, return_exceptions=True)
            if not healer_committed:
                await healer_tx.rollback()
            if not reactive_committed:
                await reactive_tx.rollback()

    assert (healer_settled.released, healer_settled.fenced_failed_parent) == (0, 1)
    assert (reactive_settled.released, reactive_settled.fenced) == (0, 0), (
        "the waiting reactive settle must not double-fence an already-fenced barrier: "
        f"{reactive_settled!r}"
    )


@pytest.mark.integration
async def test_a_racing_fence_waiting_on_a_committed_fence_does_not_overwrite_or_double_count(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """EPQ on the ``fenced`` UPDATE must re-prove the armed marker.

    When a reactive ``failed_parent`` fence commits while another settle is
    waiting on the barrier row lock, the waiting settle must see that
    the row is no longer armed — leaving the ``failed_parent`` stamp intact and
    reporting zero fences instead of overwriting it and double-counting the
    settlement counter.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.workflows._barrier import settle_chain_barriers, stamp_failed_chain_barrier

    barrier_id = await _seed_barrier_disposition(
        wf_conn,
        wf_schema,
        root="failed",
        source="succeeded",
        leaves=["failed"],
    )
    wsql = render_workflow_sql(wf_schema)
    flow_id = JobId(
        await wf_conn.fetchval(
            f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
            barrier_id,
        )
    )
    failed_leaf_id = JobId(
        await wf_conn.fetchval(
            f'SELECT id FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf'",
            flow_id,
        )
    )

    async with wf_pool.acquire() as fencer, wf_pool.acquire() as healer:
        fencer_tx = fencer.transaction()
        healer_tx = healer.transaction()
        await fencer_tx.start()
        await healer_tx.start()
        fencer_committed = False
        healer_committed = False
        healer_task: asyncio.Task[Any] | None = None
        try:
            await stamp_failed_chain_barrier(
                fencer,
                wsql,
                flow_id=flow_id,
                step_key="leaf",
                failed_node_id=failed_leaf_id,
            )
            fencer_xid = await fencer.fetchval("SELECT pg_current_xact_id()::xid::text")
            healer_pid = await healer.fetchval("SELECT pg_backend_pid()")
            healer_task = asyncio.create_task(
                settle_chain_barriers(healer, wsql, [barrier_id], seat="healer")
            )

            async def healer_waiting_on_fencer() -> bool:
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks "
                        "WHERE locktype = 'transactionid' AND NOT granted "
                        "AND transactionid::text = $1 AND pid = $2)",
                        fencer_xid,
                        healer_pid,
                    )
                )

            await wait_for_condition(
                healer_waiting_on_fencer,
                description="healer settle waiting behind committed failed_parent fence",
                timeout=10.0,
            )

            await fencer_tx.commit()
            fencer_committed = True
            healer_settled = await asyncio.wait_for(healer_task, timeout=10.0)
            await healer_tx.commit()
            healer_committed = True
        finally:
            if healer_task is not None and not healer_task.done():
                healer_task.cancel()
                await asyncio.gather(healer_task, return_exceptions=True)
            if not fencer_committed:
                await fencer_tx.rollback()
            if not healer_committed:
                await healer_tx.rollback()

    assert (healer_settled.released, healer_settled.fenced) == (0, 0), (
        f"the waiting healer overwrote or double-counted a committed fence: {healer_settled!r}"
    )
    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "failed_parent", barrier["metadata"]
    assert barrier["metadata"]["failed_parent"] == str(failed_leaf_id), barrier["metadata"]


@pytest.mark.integration
async def test_an_operator_retry_reopens_the_barrier_and_the_run_completes(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """After a chain-step failure fenced the barrier, the operator's retry of
    that step re-arms the step, reopens the barrier to its armed state (not
    join-wait), and restores every downstream waiter's ordinary join marker, so
    the retried run drains the chain and completes through the barrier."""
    poisoned = {"index": 1}
    boom = RetryPolicy(max_attempts=1)

    async def flaky_leaf(ctx: StepContext, item: object) -> _Outcome:
        if isinstance(item, dict) and item == poisoned:
            raise RuntimeError("transient upstream refusal")
        return _Outcome.OK

    chain = Chain(
        name="barrier-retry-chain",
        start="leaf",
        steps={
            "leaf": Step(
                body=flaky_leaf,
                outcomes=_Outcome,
                route=Route({_Outcome.OK: DONE, _Outcome.SPARSE: DONE}),
                policy=ExecutionPolicy(retry=RetrySpec(policy=boom)),
            )
        },
    )
    app = _summary_app(
        "barrier_retry_flow",
        chain,
        _record_source(chain, [{"index": 0}, poisoned]),
    )
    runner = FlowRunner(app.get("barrier_retry_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert _by_key(rows, "__flow__")[0]["status"] == "failed"

    poisoned.clear()  # the upstream condition is gone; the retry can succeed
    reopened = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=flow_id, node_key="leaf"
    )
    assert reopened == 1

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "chain_barrier"
    assert barrier["deps_pending"] == 1
    assert _by_key(rows, "__flow__")[0]["status"] == "running"
    for downstream_key in (_COMMIT_KEY, _TAIL_KEY):
        downstream = _by_key(rows, downstream_key)[0]
        assert downstream["metadata"]["blocking_reason"] == "join", (
            "retry must restore every post-barrier waiter's ordinary join state, "
            f"not leave the dead-flow fence on a live run: {downstream}"
        )

    assert await _drive(runner, flow_id) == "terminal"
    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "succeeded"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (2, 2)
    assert _by_key(rows, _TAIL_KEY)[0]["status"] == "succeeded"
    assert _by_key(rows, "__flow__")[0]["status"] == "succeeded"


@pytest.mark.integration
async def test_an_operator_retry_of_the_source_reopens_the_barrier_without_duplicate_records(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The source side of the key-based retry closure: a source that failed
    after emitting is retried, its prior emission replays rather than
    duplicating a record, and the re-armed barrier releases with one record."""
    chain = _single_step_chain("barrier-source-retry-chain")
    emit = _record_source(chain, [{"index": 0}])
    failing = True

    async def flaky_source(ctx: StepContext) -> None:
        if await ctx.cursor():
            return  # the first attempt's only page committed; there is no next page
        await emit(ctx)
        if failing:
            raise RuntimeError("transient source refusal")

    app = _summary_app(
        "barrier_source_retry_flow",
        chain,
        flaky_source,
        source_max_attempts=1,
    )
    runner = FlowRunner(app.get("barrier_source_retry_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["metadata"]["blocking_reason"] == "failed_parent"
    assert barrier["metadata"]["failed_step"] == "src"

    failing = False
    assert (
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="src") == 1
    )
    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert _by_key(rows, "src")[0]["status"] == "succeeded", _by_key(rows, "src")[0][
        "error_message"
    ]
    assert barrier["status"] == "succeeded"
    assert len(_by_key(rows, "leaf")) == 1
    assert _by_key(rows, "leaf")[0]["status"] == "succeeded"
    assert await _fire_count(wf_conn, wf_schema, barrier["id"]) == 1
    summary = _summary_from_row(_by_key(rows, _COMMIT_KEY)[0])
    assert (summary["emitted_records"], summary["succeeded_records"]) == (1, 1)
    assert _by_key(rows, _TAIL_KEY)[0]["status"] == "succeeded"


# ── the conservation refusal ───────────────────────────────────────────


@pytest.mark.integration
async def test_a_chain_whose_rows_do_not_reconcile_fails_the_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A record whose chain rows are gone (the retention/corruption shape) must
    not be reported as a drained chain: the barrier's body refuses with the
    conservation class, the barrier row records it, and the run fails instead
    of handing downstream an account that does not add up."""
    chain = _two_step_chain("barrier-conservation-chain")
    app = _summary_app(
        "barrier_conservation_flow",
        chain,
        _record_source(
            chain,
            [
                {"index": 0, "sparse": False},
                {"index": 1, "sparse": True},
                {"index": 2, "sparse": False},
            ],
        ),
    )
    runner = FlowRunner(app.get("barrier_conservation_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # Stop at the drain tail: every branch terminal, barrier released but not
    # yet claimed.
    await _tick_until(
        runner,
        flow_id,
        lambda rows: _by_key(rows, _BARRIER_KEY)[0]["deps_pending"] == 0,
        conn=wf_conn,
        schema=wf_schema,
    )
    # A record that reached the second hop loses its chain START row: the
    # emitted total now disagrees with the per-record groups.
    victim = await wf_conn.fetchval(
        f"SELECT id FROM \"{wf_schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key = 'screen' ORDER BY id LIMIT 1",
        flow_id,
    )
    await wf_conn.execute(f'DELETE FROM "{wf_schema}".jobs WHERE id = $1', victim)

    assert await _drive(runner, flow_id) == "terminal"

    rows = await _rows(wf_conn, wf_schema, flow_id)
    barrier = _by_key(rows, _BARRIER_KEY)[0]
    assert barrier["status"] == "failed"
    assert barrier["error_class"] == "ChainBarrierConservationError"
    assert "record group" in (barrier["error_message"] or "")
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] != "succeeded"
    assert _by_key(rows, "__flow__")[0]["status"] == "failed"


# ── the access paths ───────────────────────────────────────────────────


def _barrier_statements(schema: str) -> set[str]:
    """The exact rendered text of every statement a RUN issues for its own
    barrier, so the overhead pin compares statement IDENTITY rather than a
    substring of one statement's wording: a refactor of any probe's text
    cannot make the pin vacuous, and a statement that happens to mention a
    barrier column is not mistaken for the barrier machinery.

    The healer's candidate window is deliberately absent: it is the estate's
    maintenance arm, issued by every sweep tick whatever runs exist (over an
    empty partial index when no barrier is armed), not a cost a run pays.
    """
    wsql = render_workflow_sql(schema)
    return {
        wsql.chain_barrier_release_probe,
        wsql.chain_barrier_settle,
        wsql.chain_barrier_failed_stamp,
        wsql.chain_barrier_summary,
    }


class _RecordingPool:
    """A pass-through proxy over the real pool that records every statement a
    run issues on its connections (the shipped overhead-control pattern: count,
    never answer)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[str] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[object]:
        statements = self.statements
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: asyncpg's own kwargs forwarded verbatim.

            class _RecordingConn:
                async def fetch(self, sql: str, *args: object, **kw: object) -> Any:
                    statements.append(sql)
                    return await conn.fetch(sql, *args, **kw)  # type: ignore[arg-type]  # Why: the caller's own args forwarded verbatim.

                async def fetchval(self, sql: str, *args: object, **kw: object) -> Any:
                    statements.append(sql)
                    return await conn.fetchval(sql, *args, **kw)  # type: ignore[arg-type]  # Why: same.

                async def fetchrow(self, sql: str, *args: object, **kw: object) -> Any:
                    statements.append(sql)
                    return await conn.fetchrow(sql, *args, **kw)  # type: ignore[arg-type]  # Why: same.

                async def execute(self, sql: str, *args: object, **kw: object) -> Any:
                    statements.append(sql)
                    return await conn.execute(sql, *args, **kw)  # type: ignore[arg-type]  # Why: same.

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _RecordingConn()


@pytest.mark.integration
async def test_a_run_without_a_barrier_never_runs_a_barrier_statement(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The probe's zero-overhead contract: a workflow that declares no barrier
    never issues a barrier statement, while a barrier-declaring run does (the
    same recording, so the first half cannot pass vacuously)."""

    async def plain_flow_body(ctx: StepContext, value: int) -> dict[str, object]:
        return {"value": value}

    plain_app = WorkflowApp()

    @plain_app.workflow("barrier_free_flow")
    def plain() -> Promise[dict[str, object]]:
        first = step(plain_flow_body, 1, key="first")
        return build(step(plain_flow_body, first, key="second"))

    plain_recorder = _RecordingPool(wf_pool)
    plain_runner = FlowRunner(plain_app.get("barrier_free_flow"), plain_recorder, wf_schema)  # type: ignore[arg-type]  # Why: the recording proxy IS the pool a run sees; it forwards every call.
    plain_flow = (await plain_runner.create_flow()).flow_id
    assert await _drive(plain_runner, plain_flow) == "terminal"
    barrier_statements = _barrier_statements(wf_schema)
    assert not (set(plain_recorder.statements) & barrier_statements)

    chain = _single_step_chain("barrier-overhead-chain")
    barrier_app = _summary_app(
        "barrier_overhead_flow", chain, _record_source(chain, [{"index": 0}])
    )
    barrier_recorder = _RecordingPool(wf_pool)
    barrier_runner = FlowRunner(
        barrier_app.get("barrier_overhead_flow"), barrier_recorder, wf_schema
    )  # type: ignore[arg-type]  # Why: same proxy.
    barrier_flow = (await barrier_runner.create_flow()).flow_id
    assert await _drive(barrier_runner, barrier_flow) == "terminal"
    assert set(barrier_recorder.statements) & barrier_statements
    # And the barrier run still completed through the barrier's own summary.
    rows = await _rows(wf_conn, wf_schema, barrier_flow)
    assert _by_key(rows, _BARRIER_KEY)[0]["status"] == "succeeded"
    assert _by_key(rows, _COMMIT_KEY)[0]["status"] == "succeeded"


def _plan(rows: Sequence[asyncpg.Record]) -> str:
    return "\n".join(row["QUERY PLAN"] for row in rows)


@pytest.mark.integration
async def test_the_release_probe_and_healer_are_index_served_under_held_oldest_xmin(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    pg_dsn: str,
) -> None:
    """``EXPLAIN (ANALYZE, BUFFERS, VERBOSE)`` on the barrier's own statements,
    with a long-held snapshot pinning ``OldestXmin`` behind the chain's dead
    rows: the release probe and the healer ride
    ``jobs_wf_chain_barrier_idx``, the drain tail rides
    ``jobs_wf_active_step_idx``, and no plan walks ``jobs`` sequentially.

    The settle is pinned to the ARMED population rather than to one of its two
    indexes: ``jobs_wf_chain_barrier_idx`` (flow-scoped) and
    ``jobs_wf_chain_barrier_walk_idx`` (id-ordered) hold the same rows, so which
    one the planner prices first is cost, never coverage — the property that
    keeps the settle off a sequential walk (and off the dead live-step
    entries) is the armed predicate itself.

    VERBOSE is load-bearing: a plain EXPLAIN prints the relation UNQUALIFIED
    (``Seq Scan on jobs``, whatever the search_path), so the qualified
    ``{schema}.jobs`` assertions below could never fail without it."""
    wsql = render_workflow_sql(wf_schema)
    flow = new_uuid()
    source_id = new_uuid()
    barrier_id = new_uuid()
    dead_rows = 200
    flow_meta = json.dumps({"flow_id": str(flow)})
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'running', 3, 'transient', '__flow__', $2::jsonb, $3)",
        flow,
        flow_meta,
        str(flow),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'succeeded', 3, 'transient', 'src', $2::jsonb, $3)",
        source_id,
        flow_meta,
        str(flow),
    )
    # The chain's rows are born LIVE. Half of them terminalize AFTER the
    # snapshot below is taken, so their live-step index entries stay dead and
    # un-killable for as long as the snapshot holds OldestXmin; the other half
    # stay live at the index's right edge — the shape a draining chain has.
    await wf_conn.executemany(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, map_index, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'running', 3, 'transient', 'leaf', $2, $3::jsonb, $4)",
        [(new_uuid(), index, flow_meta, str(flow)) for index in range(2 * dead_rows)],
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, deps_pending, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'pending', 3, 'transient', 'src.barrier', 1, $2::jsonb, $3)",
        barrier_id,
        json.dumps(
            {
                "flow_id": str(flow),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            }
        ),
        str(flow),
    )
    # The steady-state estate shape: a large population of ordinary join-wait
    # rows beside the tiny armed-barrier set. At this volume the planner can
    # price the two candidate indexes honestly, which is what makes the pin
    # below a statement about the access path rather than about a 4-row table.
    other_flow = new_uuid()
    other_meta = json.dumps({"flow_id": str(other_flow), "blocking_reason": "join"})
    await wf_conn.executemany(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, deps_pending, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'pending', 3, 'transient', 'waiting', 1, $2::jsonb, $3)",
        [(new_uuid(), other_meta, str(other_flow)) for _ in range(5_000)],
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    holder = await asyncpg.connect(pg_dsn)
    holder_tx = holder.transaction(isolation="repeatable_read")
    await holder_tx.start()
    try:
        await holder.fetchval("SELECT 1")
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET status = $2 '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'leaf' AND map_index < $3",
            flow,
            "succeeded",
            dead_rows,
        )

        probe_plan = _plan(
            await wf_conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, VERBOSE) {wsql.chain_barrier_release_probe}",
                flow,
            )
        )
        assert "jobs_wf_chain_barrier_idx" in probe_plan, probe_plan
        candidates_plan = _plan(
            await wf_conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, VERBOSE) {wsql.chain_barrier_sweep_candidates}",
                50,
            )
        )
        assert "jobs_wf_chain_barrier_walk_idx" in candidates_plan, candidates_plan

        # The settle's plan is taken by EXECUTING it (ANALYZE) inside a
        # transaction this test rolls back: the seeded armed barrier and its
        # fire row never survive the planning read.
        settle_tx = wf_conn.transaction()
        await settle_tx.start()
        try:
            settle_plan = _plan(
                await wf_conn.fetch(
                    f"EXPLAIN (ANALYZE, BUFFERS, VERBOSE) {wsql.chain_barrier_settle}",
                    [barrier_id],
                )
            )
        finally:
            await settle_tx.rollback()

        for name, plan in (
            ("probe", probe_plan),
            ("candidates", candidates_plan),
            ("settle", settle_plan),
        ):
            assert f"Seq Scan on {wf_schema}.jobs" not in plan, f"{name} plan walks jobs: {plan}"
        assert (
            "jobs_wf_chain_barrier_idx" in settle_plan
            or "jobs_wf_chain_barrier_walk_idx" in settle_plan
        ), (
            "the settle must probe jobs through an armed partial index (the "
            "flow-scoped idx or the id-ordered walk index: the same population, "
            "and which one the planner prices first is cost, never coverage): "
            f"{settle_plan}"
        )
        assert "Index Scan Backward using jobs_wf_active_step_idx" in settle_plan, (
            "the drain tail must seek from the newest row of each chain step key "
            "(the backward scan), not walk the run's dead history first:\n" + settle_plan
        )
    finally:
        await holder_tx.rollback()
        await holder.close()


@pytest.mark.integration
async def test_the_operator_retry_and_exit_verbs_are_flow_scoped_not_estate_scoped(
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``EXPLAIN`` over the operator verbs' flow-led ``jobs`` statements: every
    leg rides ``jobs_wf_flow_nodes_idx``, no plan walks the estate sequentially,
    and the closure still reaches the barrier and its downstream consumer.

    ``jobs_wf_flow_nodes_idx`` is partial (``WHERE step_key IS NOT NULL AND
    metadata ? 'flow_id'``) and predicate provability is syntactic: a statement
    filtering on ``(metadata->>'flow_id')::uuid = $1`` alone cannot use it,
    however selective that filter is, because the planner will not infer the
    key's existence from a cast. The only remaining path is a sequential scan of
    the whole ``jobs`` table — the ESTATE, not the run.

    The closure read is the worst shape: a recursive union re-evaluates its arms
    per level, and its barrier arms filter on ``metadata ? 'wf_barrier_source'``,
    a predicate no index's partial clause implies on its own. Measured on a
    240k-row estate holding one 20k-record chain, a single operator retry paid
    349ms / 668k buffer hits across four ``Parallel Seq Scan on jobs`` nodes
    before the legs and 52ms / 162k after. The three writes in the same
    transaction and the early-exit's downstream mark carried the same omission
    (planner costs 10,051 / 11,551 / 10,051 / 10,351 for a full-table scan each),
    all of it inside the transaction that already holds the root's ``FOR
    UPDATE`` — the CLI's and the admin UI's retry verb.
    """
    flow = new_uuid()
    source_id = new_uuid()
    barrier_id = new_uuid()
    commit_id = new_uuid()
    leaf_ids = [new_uuid() for _ in range(40)]
    flow_meta = json.dumps({"flow_id": str(flow)})

    await wf_conn.executemany(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', $2, 3, 'transient', $3, $4::jsonb, $5)",
        [
            (new_uuid(), "running", "__flow__", flow_meta, str(flow)),
            (source_id, "succeeded", "src", flow_meta, str(flow)),
            (commit_id, "pending", "commit", flow_meta, str(flow)),
            *[(leaf, "succeeded", "leaf", flow_meta, str(flow)) for leaf in leaf_ids],
        ],
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, deps_pending, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', 'pending', 3, 'transient', $2, 1, $3::jsonb, $4)",
        barrier_id,
        _BARRIER_KEY,
        json.dumps(
            {
                "flow_id": str(flow),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            }
        ),
        str(flow),
    )
    await wf_conn.executemany(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        [(leaf, source_id, flow) for leaf in leaf_ids],
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        commit_id,
        barrier_id,
        flow,
    )
    # The steady-state estate shape the sibling access-path pin uses: a large
    # population of other runs' rows beside the one run being retried, so a
    # sequential scan of ``jobs`` is a statement about the estate rather than
    # about a 40-row table. The population is TERMINAL WITH RESULTS and split
    # across the two verdicts, because that is what prices the flow index's
    # estate-led competitors honestly: ``jobs_finished_at_idx`` is status-led
    # and ``jobs_result_expires_at_idx`` is partial on ``result IS NOT NULL``,
    # so an estate of result-less rows makes both look nearly free and the
    # planner picks them for a reason production would not reproduce.
    other_flow = new_uuid()
    other_meta = json.dumps({"flow_id": str(other_flow)})
    await wf_conn.executemany(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, result, metadata, fairness_key) VALUES "
        "($1, 'wf', 'default', '{}', $2, 3, 'transient', 'other', '{\"ok\": true}'::jsonb, "
        "$3::jsonb, $4)",
        [
            (new_uuid(), "failed" if index % 4 == 0 else "succeeded", other_meta, str(other_flow))
            for index in range(5_000)
        ],
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    sql = render_sql(RETRY_DESCENDANTS_SQL, wf_schema)
    # VERBOSE, as in the sibling access-path pin: a plain EXPLAIN prints the
    # relation unqualified, so the ``{schema}.jobs`` assertion could never fail.
    plan = _plan(await wf_conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, VERBOSE) {sql}", flow, ["src"]))
    assert "jobs_wf_flow_nodes_idx" in plan, plan
    assert f"Seq Scan on {wf_schema}.jobs" not in plan, (
        "the retry closure walks the whole estate instead of the run:\n" + plan
    )

    # The legs are index-provability, not a narrower relation: the closure
    # still reaches every ordinary descendant, the armed barrier's own key and
    # the consumer downstream of it.
    reached = {row["step_key"] for row in await wf_conn.fetch(sql, flow, ["src"])}
    assert reached == {"leaf", _BARRIER_KEY, _COMMIT_KEY}, reached

    # THE REST OF THE VERB FAMILY. The closure is one read in a transaction
    # whose three writes — the node CAS, the closure reopen and the skip
    # re-arm — are flow-led over the same table, and the early-exit's
    # downstream mark is the same shape on its own path. A write set bounded by
    # one run (the bounded-writes audit's claim) is still an ESTATE-WIDE scan
    # when the predicate cannot prove the partial index, so each is EXPLAINed
    # too — never ANALYZEd: these are UPDATEs, and which index serves a
    # predicate is a planning-time fact.
    writes = (
        ("retry_node_cas", RETRY_NODE_CAS_SQL_TEMPLATE, (flow, "src")),
        (
            "retry_reopen_closure",
            RETRY_REOPEN_CLOSURE_SQL_TEMPLATE,
            (flow, ["leaf"], BLOCKING_REASON_CHAIN_BARRIER),
        ),
        ("retry_skip_rearm", RETRY_SKIP_REARM_SQL_TEMPLATE, (flow,)),
        (
            "exit_skip",
            EXIT_SKIP_SQL_TEMPLATE,
            (flow, json.dumps({"skipped": True}), ["leaf"]),
        ),
    )
    for name, template, binds in writes:
        write_plan = _plan(
            await wf_conn.fetch(f"EXPLAIN (VERBOSE) {render_sql(template, wf_schema)}", *binds)
        )
        assert "jobs_wf_flow_nodes_idx" in write_plan, f"{name} left the flow index:\n{write_plan}"
        assert f"Seq Scan on {wf_schema}.jobs" not in write_plan, (
            f"{name} walks the whole estate instead of the run:\n" + write_plan
        )


# ── the settlement signal: one counter, split by outcome and seat ──────────


@pytest.fixture
def barrier_metric_reader(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Per-test OTel isolation for the barrier-settlement counter."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    reader = InMemoryMetricReader()
    new_meter = MeterProvider(metric_readers=[reader]).get_meter(
        obs_mod.INSTRUMENTATION_NAME,
        otel_mod._version(),  # pyright: ignore[reportPrivateUsage]  # Why: the instrumentation version is the module's own, not a public surface.
    )
    monkeypatch.setattr(
        otel_mod,
        "_chain_barrier_settled",
        new_meter.create_counter("taskq.workflows.chain_barrier.settled"),
    )
    return reader


async def test_every_settle_outcome_is_counted_apart_by_outcome_and_seat(
    barrier_metric_reader: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """The four ways a barrier settles are four distinct operator stories, so
    the counter must distinguish them — and must say which seat settled.

    A single folded ``fenced`` integer hid whether a chain failed (a real
    failure to investigate) or a run died with its barrier armed (a cancel or a
    dead releasing transaction), and hid whether the healer was doing the work
    the reactive seat should have done.
    """
    import structlog

    from taskq.testing.otel import counter_data_points
    from taskq.workflows._barrier import (
        BarrierSettle,
        record_chain_barrier_settlements,
        release_ready_chain_barriers,
        stamp_failed_chain_barrier,
        sweep_chain_barriers,
    )

    wsql = render_workflow_sql(wf_schema)

    def _publish(settle: BarrierSettle) -> None:
        # The settle itself only reports; its counter and log line are published
        # by the seat's post-commit boundary. There is no transaction to commit
        # here, so this test plays that boundary explicitly.
        record_chain_barrier_settlements(settle, schema=wf_schema)

    async def _flow_of(barrier_id: JobId) -> JobId:
        return JobId(
            await wf_conn.fetchval(
                f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
                barrier_id,
            )
        )

    with structlog.testing.capture_logs() as logs:
        # 1. reactive release: the chain drained and the finalize settled it.
        ready = await _seed_barrier_disposition(
            wf_conn, wf_schema, root="running", source="succeeded", leaves=["succeeded"]
        )
        released = await release_ready_chain_barriers(wf_conn, wsql, flow_id=await _flow_of(ready))
        assert released.released == 1
        _publish(released)

        # 2. healer release: the same shape, healed by the sweep arm.
        ready_healed = await _seed_barrier_disposition(
            wf_conn, wf_schema, root="running", source="succeeded", leaves=["succeeded"]
        )
        healed = await sweep_chain_barriers(wf_conn, wsql, batch_size=50)
        assert healed.released == 1
        _publish(healed)

        # 3. failed_parent fence, reactive seat: the chain's source failed and
        #    the finalize that recorded it stamped the barrier.
        failing = await _seed_barrier_disposition(
            wf_conn, wf_schema, root="running", source="failed", leaves=["pending"]
        )
        failing_flow = await _flow_of(failing)
        failed_source_id = JobId(
            await wf_conn.fetchval(
                f'SELECT id FROM "{wf_schema}".jobs '
                "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'src'",
                failing_flow,
            )
        )
        fenced = await stamp_failed_chain_barrier(
            wf_conn,
            wsql,
            flow_id=failing_flow,
            step_key="src",
            failed_node_id=failed_source_id,
        )
        _publish(fenced)

        # 4. flow_dead fence, healer seat: the run terminalized underneath an
        #    armed barrier and only the sweep is left to notice.
        dead = await _seed_barrier_disposition(
            wf_conn, wf_schema, root="failed", source="succeeded", leaves=["running"]
        )
        _publish(await sweep_chain_barriers(wf_conn, wsql, batch_size=50))
    _ = dead, ready_healed

    counted = {
        (attributes["outcome"], attributes["seat"]): point.value
        for point in counter_data_points(
            barrier_metric_reader, "taskq.workflows.chain_barrier.settled"
        )
        for attributes in (point.attributes or {},)
    }
    assert counted == {
        ("released", "reactive"): 1,
        ("released", "healer"): 1,
        ("failed_parent", "reactive"): 1,
        ("flow_dead", "healer"): 1,
    }, counted
    logged = {
        (entry["outcome"], entry["seat"])
        for entry in logs
        if entry["event"] == "wf.chain_barrier_settled"
    }
    assert logged == {
        ("released", "reactive"),
        ("released", "healer"),
        ("failed_parent", "reactive"),
        ("flow_dead", "healer"),
    }, logged


@pytest.mark.integration
async def test_barrier_settlement_logs_identify_schema_run_and_barrier(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``wf.chain_barrier_settled`` logs must carry the schema and bounded
    barrier/run identifiers so operators can correlate a release or fence to
    its estate and run."""
    import structlog.testing

    from taskq.workflows._sweep import sweep_join_rederive

    wsql = render_workflow_sql(wf_schema)

    async def _flow_of(barrier_id: JobId) -> JobId:
        return JobId(
            await wf_conn.fetchval(
                f"SELECT (metadata->>'flow_id')::uuid FROM \"{wf_schema}\".jobs WHERE id = $1",
                barrier_id,
            )
        )

    ready_barrier = await _seed_barrier_disposition(
        wf_conn, wf_schema, root="running", source="succeeded", leaves=["succeeded"]
    )
    ready_flow = await _flow_of(ready_barrier)

    dead_barrier = await _seed_barrier_disposition(
        wf_conn, wf_schema, root="failed", source="succeeded", leaves=["running"]
    )
    dead_flow = await _flow_of(dead_barrier)

    with structlog.testing.capture_logs() as logs:
        await sweep_join_rederive(wf_pool, wsql, batch_size=50)

    by_outcome = {
        entry["outcome"]: entry for entry in logs if entry["event"] == "wf.chain_barrier_settled"
    }
    assert "released" in by_outcome and "flow_dead" in by_outcome, by_outcome

    for outcome, expected_barrier, expected_flow in (
        ("released", str(ready_barrier), str(ready_flow)),
        ("flow_dead", str(dead_barrier), str(dead_flow)),
    ):
        entry = by_outcome[outcome]
        assert entry.get("schema") == wf_schema, (
            f"wf.chain_barrier_settled ({outcome}) omitted schema={wf_schema!r}: {entry}"
        )
        serialized = repr(entry)
        assert expected_barrier in serialized, (
            f"wf.chain_barrier_settled ({outcome}) omitted barrier id {expected_barrier}: {entry}"
        )
        assert expected_flow in serialized, (
            f"wf.chain_barrier_settled ({outcome}) omitted run id {expected_flow}: {entry}"
        )


def test_flow_status_does_not_claim_terminal_root_for_flow_dead_row_on_running_run() -> None:
    """When a run's root is ``running`` (not terminal), ``format_flow_status``
    must not emit the false claim that the root is ALREADY TERMINAL for a
    retained ``flow_dead`` row."""
    from taskq.workflows._cli import FlowNodeRow, format_flow_status

    rendered = "\n".join(
        format_flow_status(
            run_id="run-1",
            workflow="import_flow",
            root_status="running",
            nodes=[
                FlowNodeRow(
                    step_key="src.barrier",
                    status="pending",
                    deps_pending=1,
                    blocking_reason="flow_dead",
                )
            ],
        )
    )
    assert "flow_dead" in rendered, rendered
    assert "ALREADY TERMINAL" not in rendered, (
        "format_flow_status falsely claimed the root is ALREADY TERMINAL even "
        f"though status='running':\n{rendered}"
    )

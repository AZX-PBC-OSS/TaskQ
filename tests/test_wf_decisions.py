# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema; every value is $-bound.
"""Behavioural contract for workflow engine decision metadata and records.

Covers the authoritative compact ``jobs.metadata`` keys written inside the
existing finalize/exit/loop/skip transitions (``wf_route``, ``wf_skip``,
``wf_exit``, ``wf_loop_outcome``, ``wf_result_hash``), the best-effort
post-commit ``job_events(kind='decision', origin='engine')`` records, and
``StepContext.record_decision`` (workflow coordinate stamping, built-in plus
workflow-hook redaction, the 64-per-attempt actor cap, and honest receipts on
sink failure) against real PostgreSQL runs.
"""

from __future__ import annotations

import asyncio
import enum
from datetime import timedelta
from math import ceil
from typing import Any, cast

import asyncpg
import pytest
from pydantic import BaseModel
from structlog.testing import capture_logs
from tors import content_hash

from taskq import DecisionReceipt, DecisionRecord
from taskq._json import dumps_str
from taskq._json import loads as _json_loads
from taskq.backend._protocol import EVENT_KIND_DECISION, JobId
from taskq.client._taskq import TaskQ
from taskq.constants import DEFAULT_EVENT_WRITER_BATCH_SIZE
from taskq.testing.fixtures import ModulePgSchema
from taskq.workflows import (
    Chain,
    Done,
    Exit,
    FlowRunner,
    Promise,
    Refine,
    Route,
    RouteArm,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    loop,
    map_source,
    route,
    step,
)
from taskq.workflows.api._graph import route_child_key
from taskq.workflows.chain import DONE, type_tag
from taskq.workflows.engine import render_workflow_sql
from tests._wf_fixtures import StatementFaultPool, StatementRecordingPool

pytestmark = pytest.mark.integration

_HASH_ALGORITHM = "tors-content-hash-v1"


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    n: int
    note: str | None = None


class ImageItem(BaseModel):
    doc_id: str


class AudioItem(BaseModel):
    doc_id: str


class ImageResult(BaseModel):
    doc_id: str
    ocr: str


class AudioResult(BaseModel):
    doc_id: str
    transcript: str


class ChainOutcome(enum.Enum):
    OK = "ok"
    SPARSE = "sparse"


# ── Module-level bodies (their annotations and sources must resolve) ────


async def _media_source(ctx: StepContext) -> list[ImageItem | AudioItem]:
    return [ImageItem(doc_id="i1"), ImageItem(doc_id="i2")]


async def _process_image(ctx: StepContext, item: ImageItem) -> ImageResult:
    return ImageResult(doc_id=item.doc_id, ocr=f"ocr:{item.doc_id}")


async def _process_audio(ctx: StepContext, item: AudioItem) -> AudioResult:
    return AudioResult(doc_id=item.doc_id, transcript=f"tr:{item.doc_id}")


_CACHE_CALLS: dict[str, int] = {}


async def _cached_body(ctx: StepContext, doc: Ingest) -> Report:
    _CACHE_CALLS["cached"] = _CACHE_CALLS.get("cached", 0) + 1
    return Report(n=11)


async def _map_seeds(ctx: StepContext) -> list[str]:
    return ["a", "b", "c", "d"]


async def _map_item(ctx: StepContext, item: str) -> str:
    return item.upper()


_WIDE_EXIT_TAIL_WIDTH = DEFAULT_EVENT_WRITER_BATCH_SIZE * 2 + 5


async def _wide_exit_head(ctx: StepContext, doc: Ingest) -> Report:
    return Report(n=1)


async def _wide_exit_stop(ctx: StepContext, report: Report) -> Exit[Report]:
    return Exit(report)


async def _wide_exit_tail(ctx: StepContext, report: Report) -> Report:
    raise AssertionError("an exit-skipped tail must not run")


def _wide_exit_workflow(name: str) -> Any:
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        current = step(_wide_exit_head, Ingest(doc_id="d1"), key="head")
        exited = step(_wide_exit_stop, current, key="stop")
        for index in range(_WIDE_EXIT_TAIL_WIDTH):
            exited = step(_wide_exit_tail, exited, key=f"tail-{index:03d}")
        return build(exited)

    return app.get(name)


async def _map_tail(ctx: StepContext, items: list[str]) -> dict[str, object]:
    return {"count": len(items)}


async def _chain_screen(ctx: StepContext, item: object) -> ChainOutcome:
    payload = cast("dict[str, object]", item) if isinstance(item, dict) else {}
    return ChainOutcome.SPARSE if payload.get("outcome") == "sparse" else ChainOutcome.OK


async def _chain_follow(ctx: StepContext, item: object) -> ChainOutcome:
    return ChainOutcome.OK


_CHAIN = Chain(
    name="wf-decisions-chain",
    start="screen",
    steps={
        "screen": Step(
            body=_chain_screen,
            outcomes=ChainOutcome,
            route=Route({ChainOutcome.OK: "follow", ChainOutcome.SPARSE: DONE}),
        ),
        "follow": Step(body=_chain_follow, outcomes=ChainOutcome),
    },
)


async def _chain_emit_once(ctx: StepContext) -> None:
    await ctx.emit_batch(
        [
            chain_start(_CHAIN, {"record": 0, "outcome": "ok"}, map_index=0, trace_id="chain-0"),
            chain_start(
                _CHAIN, {"record": 1, "outcome": "sparse"}, map_index=1, trace_id="chain-1"
            ),
        ],
        cursor={"page": 0},
    )


@pytest.fixture(autouse=True)
def _reset_module_state() -> None:
    _CACHE_CALLS.clear()


# ── Read helpers ────────────────────────────────────────────────────────


def _decode(value: object) -> Any:
    return _json_loads(value) if isinstance(value, str) else value


def _meta(row: asyncpg.Record) -> dict[str, object]:
    decoded = _decode(row["metadata"])
    assert isinstance(decoded, dict), decoded
    return decoded


async def _node_row(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    step_key: str,
    *,
    map_index: int | None = None,
) -> asyncpg.Record:
    if map_index is None:
        row = await conn.fetchrow(
            f"SELECT id, step_key, map_index, status, result, metadata, attempt, claim_epoch "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2 AND map_index IS NULL",
            flow_id,
            step_key,
        )
    else:
        row = await conn.fetchrow(
            f"SELECT id, step_key, map_index, status, result, metadata, attempt, claim_epoch "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2 AND map_index = $3",
            flow_id,
            step_key,
            map_index,
        )
    assert row is not None, f"no {step_key!r} node row (map_index={map_index}) for run {flow_id}"
    return row


async def _decision_events(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"SELECT e.id AS event_id, e.job_id, e.detail, j.step_key, j.map_index "
        f'FROM "{schema}".job_events e JOIN "{schema}".jobs j ON j.id = e.job_id '
        "WHERE e.kind = 'decision' AND (j.metadata->>'flow_id')::uuid = $1 ORDER BY e.id",
        flow_id,
    )
    events: list[dict[str, Any]] = []
    for row in rows:
        detail = _decode(row["detail"])
        assert isinstance(detail, dict), detail
        events.append(
            {
                "event_id": int(row["event_id"]),
                "job_id": JobId(row["job_id"]),
                "step_key": str(row["step_key"]),
                "map_index": row["map_index"],
                "detail": detail,
            }
        )
    return events


async def _start_and_drive(
    app: WorkflowApp,
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    *,
    flow_input: object = None,
) -> tuple[JobId, FlowRunner, Any]:
    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id, runner, app.get(name)


def _assert_result_hash(metadata: dict[str, object], result: object) -> None:
    assert metadata["wf_result_hash"] == {
        "algorithm": _HASH_ALGORITHM,
        "value": content_hash(result),
    }


# ── Step / skip transition metadata and events ──────────────────────────


async def test_step_and_predicate_skip_persist_hash_skip_metadata_and_event(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A completed step records its canonical result hash; a predicate-skipped
    node records its cause/source, the skipped result's hash, and one
    post-commit ``step.skipped`` engine decision event."""
    ran: list[str] = []

    async def produce(ctx: StepContext, doc: Ingest) -> Report:
        return Report(n=7)

    async def never(ctx: StepContext, report: Report) -> str:
        ran.append("never")
        raise AssertionError("a predicate-skipped body must not run")

    def always_skip(_state: object) -> bool:
        return True

    app = WorkflowApp()

    @app.workflow("wf_decisions_skip")
    def _flow() -> Promise[object]:
        first = step(produce, Ingest(doc_id="d1"), key="produce")
        return build(step(never, first, key="maybe", skip=always_skip))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_skip", wf_pool, wf_schema)
    assert ran == []

    produced = await _node_row(wf_conn, wf_schema, flow_id, "produce")
    assert produced["status"] == "succeeded"
    produced_meta = _meta(produced)
    _assert_result_hash(produced_meta, _decode(produced["result"]))
    assert "wf_skip" not in produced_meta

    skipped = await _node_row(wf_conn, wf_schema, flow_id, "maybe")
    assert skipped["status"] == "succeeded"
    skipped_meta = _meta(skipped)
    assert skipped_meta["wf_skip"] == {"cause": "predicate", "source": "maybe"}
    skipped_result = _decode(skipped["result"])
    assert skipped_result == {"skipped": True}
    _assert_result_hash(skipped_meta, skipped_result)

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    assert len(events) == 1
    event = events[0]
    detail = event["detail"]
    assert detail["origin"] == "engine"
    assert detail["name"] == "step.skipped"
    assert detail["outcome"] == "predicate"
    assert detail["data"] == {"source": "maybe"}
    assert detail["step_key"] == "maybe"
    assert detail["map_index"] is None
    assert detail["attempt"] == skipped["attempt"]
    assert detail["claim_epoch"] == skipped["claim_epoch"]
    assert event["step_key"] == "maybe"


async def test_null_result_carries_no_result_hash(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Only a completed non-NULL step result is hashed."""

    async def nothing(ctx: StepContext, doc: Ingest) -> None:
        return None

    app = WorkflowApp()

    @app.workflow("wf_decisions_null_result")
    def _flow() -> Promise[object]:
        return build(step(nothing, Ingest(doc_id="d1"), key="nothing"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_null_result", wf_pool, wf_schema)
    row = await _node_row(wf_conn, wf_schema, flow_id, "nothing")
    assert row["status"] == "succeeded"
    assert "wf_result_hash" not in _meta(row)


# ── Typed graph route metadata and events ──────────────────────────────


async def test_typed_route_persists_route_metadata_and_route_decisions(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A typed route records the chosen arm/target pair and the rejected arm
    tags on the source row, hashes every completed result, and emits exactly
    ``route.selected`` plus ``route.rejected`` (no per-element churn)."""
    app = WorkflowApp()

    @app.workflow("wf_decisions_route")
    def _flow() -> Promise[object]:
        source = step(_media_source, key="media")
        routed = route(
            source,
            {
                ImageItem: RouteArm(body=_process_image),
                AudioItem: RouteArm(body=_process_audio),
            },
        )
        return build(routed)

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_route", wf_pool, wf_schema)
    image_tag = type_tag(ImageItem)
    audio_tag = type_tag(AudioItem)
    target = route_child_key("media", image_tag)

    source_row = await _node_row(wf_conn, wf_schema, flow_id, "media")
    assert source_row["status"] == "succeeded"
    source_meta = _meta(source_row)
    assert source_meta["wf_route"] == {
        "chosen": [{"arm": image_tag, "target": target}],
        "skipped": [audio_tag],
    }
    _assert_result_hash(source_meta, _decode(source_row["result"]))

    for child_index in (0, 1):
        child = await _node_row(wf_conn, wf_schema, flow_id, target, map_index=child_index)
        assert child["status"] == "succeeded"
        _assert_result_hash(_meta(child), _decode(child["result"]))

    join_row = await _node_row(wf_conn, wf_schema, flow_id, "media.join")
    _assert_result_hash(_meta(join_row), _decode(join_row["result"]))

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    assert [event["detail"]["name"] for event in events] == [
        "route.selected",
        "route.rejected",
    ]
    selected, rejected = (event["detail"] for event in events)
    assert selected["origin"] == "engine"
    assert selected["outcome"] == "selected"
    assert selected["step_key"] == "media"
    assert selected["attempt"] == source_row["attempt"]
    assert selected["claim_epoch"] == source_row["claim_epoch"]
    assert selected["data"] == {
        "source": "media",
        "chosen": [{"arm": image_tag, "target": target}],
        "skipped": [audio_tag],
    }
    assert rejected["origin"] == "engine"
    assert rejected["outcome"] == "rejected"
    assert rejected["data"] == {"source": "media", "arms": [audio_tag]}
    assert all(event["step_key"] == "media" for event in events)


# ── Chain route metadata and events ────────────────────────────────────


async def test_chain_route_persists_wf_route_and_route_decisions(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A chain ``Route`` records its chosen target and rejected outcome tags on
    the routing step row and emits the same engine route decisions."""
    app = WorkflowApp()

    @app.workflow("wf_decisions_chain_route")
    def _flow() -> Promise[object]:
        return build(chain_source(_CHAIN, _chain_emit_once, key="source"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_chain_route", wf_pool, wf_schema)

    routed = await _node_row(wf_conn, wf_schema, flow_id, "screen", map_index=0)
    assert routed["status"] == "succeeded"
    assert _meta(routed)["wf_route"] == {
        "chosen": [{"arm": "ok", "target": "follow"}],
        "skipped": ["sparse"],
    }
    follow = await _node_row(wf_conn, wf_schema, flow_id, "follow", map_index=0)
    assert "wf_route" not in _meta(follow)
    _assert_result_hash(_meta(routed), _decode(routed["result"]))
    _assert_result_hash(_meta(follow), _decode(follow["result"]))

    terminal = await _node_row(wf_conn, wf_schema, flow_id, "screen", map_index=1)
    assert terminal["status"] == "succeeded"
    _assert_result_hash(_meta(terminal), _decode(terminal["result"]))
    assert _meta(terminal)["wf_route"] == {
        "chosen": [{"arm": "sparse", "target": None}],
        "skipped": ["ok"],
    }
    follow_rows = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'follow'",
        flow_id,
    )
    assert follow_rows == 1

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    route_events = [event for event in events if event["detail"]["name"].startswith("route.")]
    assert len(route_events) == 4
    by_job: dict[str, list[dict[str, Any]]] = {}
    for event in route_events:
        by_job.setdefault(str(event["job_id"]), []).append(event)
    routed_events = by_job[str(routed["id"])]
    assert [event["detail"]["name"] for event in routed_events] == [
        "route.selected",
        "route.rejected",
    ]
    assert routed_events[0]["detail"]["data"] == {
        "source": "screen",
        "chosen": [{"arm": "ok", "target": "follow"}],
        "skipped": ["sparse"],
    }
    assert routed_events[1]["detail"]["data"] == {"source": "screen", "arms": ["sparse"]}
    terminal_events = by_job[str(terminal["id"])]
    assert terminal_events[0]["detail"]["data"] == {
        "source": "screen",
        "chosen": [{"arm": "sparse", "target": None}],
        "skipped": ["ok"],
    }
    assert terminal_events[1]["detail"]["data"] == {"source": "screen", "arms": ["ok"]}


# ── Exit metadata, exit skips, and events ──────────────────────────────


async def test_exit_persists_exit_metadata_and_skip_records_and_events(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """An early exit records the exit trigger on the exited row, marks every
    downstream row skipped with cause ``exit`` and its result hash, and emits
    ``exit.selected`` plus one ``step.skipped`` event per skipped row."""
    ran: list[str] = []

    async def head(ctx: StepContext, doc: Ingest) -> Report:
        return Report(n=1)

    async def early_exit(ctx: StepContext, report: Report) -> Exit[Report]:
        return Exit(Report(n=42, note="CUSTOM_TOKEN"))

    async def tail(ctx: StepContext, report: Report) -> Report:
        ran.append("tail")
        return report

    app = WorkflowApp()

    @app.workflow("wf_decisions_exit", redact=_mask_custom)
    def _flow() -> Promise[object]:
        first = step(head, Ingest(doc_id="d1"), key="head")
        exited = step(early_exit, first, key="b")
        return build(step(tail, exited, key="tail"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_exit", wf_pool, wf_schema)
    assert ran == []

    exited_row = await _node_row(wf_conn, wf_schema, flow_id, "b")
    assert exited_row["status"] == "succeeded"
    exited_meta = _meta(exited_row)
    exit_meta = exited_meta["wf_exit"]
    assert isinstance(exit_meta, dict)
    assert exit_meta["exit_from"] == "b"
    assert exit_meta["tag"] == type_tag(Report)
    assert isinstance(exit_meta["summary"], str)
    assert "42" in exit_meta["summary"]
    assert "CUSTOM_TOKEN" not in exit_meta["summary"]
    assert "[custom]" in exit_meta["summary"]
    _assert_result_hash(exited_meta, _decode(exited_row["result"]))

    skipped_row = await _node_row(wf_conn, wf_schema, flow_id, "tail")
    assert skipped_row["status"] == "succeeded"
    skipped_meta = _meta(skipped_row)
    assert skipped_meta["wf_skip"] == {"cause": "exit", "source": "b"}
    skipped_result = _decode(skipped_row["result"])
    assert skipped_result == {"skipped": True, "exit_from": "b"}
    _assert_result_hash(skipped_meta, skipped_result)

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    names = [event["detail"]["name"] for event in events]
    assert names == ["exit.selected", "step.skipped"]
    exit_event, skip_event = events
    assert exit_event["job_id"] == exited_row["id"]
    assert exit_event["detail"]["origin"] == "engine"
    assert exit_event["detail"]["outcome"] == "exit"
    assert exit_event["detail"]["data"] == {
        "exit_from": "b",
        "tag": type_tag(Report),
        "skipped": ["tail"],
    }
    assert skip_event["job_id"] == skipped_row["id"]
    assert skip_event["detail"]["origin"] == "engine"
    assert skip_event["detail"]["outcome"] == "exit"
    assert skip_event["detail"]["step_key"] == "tail"
    assert skip_event["detail"]["data"] == {"source": "b"}


async def test_wide_exit_batches_skipped_decision_events(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A wide early exit persists one ``step.skipped`` event per skipped
    descendant in bounded batch inserts rather than one transaction per row."""
    compiled = _wide_exit_workflow("wf_decisions_wide_exit")
    recording = StatementRecordingPool(wf_pool)
    runner = FlowRunner(compiled, cast("asyncpg.Pool", recording), wf_schema)
    claim = await runner.create_flow()
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"

    events = await _decision_events(wf_conn, wf_schema, claim.flow_id)
    assert events[0]["detail"]["name"] == "exit.selected"
    skipped_events = events[1:]
    assert len(skipped_events) == _WIDE_EXIT_TAIL_WIDTH
    assert {event["detail"]["name"] for event in skipped_events} == {"step.skipped"}
    assert {event["detail"]["outcome"] for event in skipped_events} == {"exit"}
    assert {event["step_key"] for event in skipped_events} == {
        f"tail-{index:03d}" for index in range(_WIDE_EXIT_TAIL_WIDTH)
    }
    assert len({event["job_id"] for event in skipped_events}) == _WIDE_EXIT_TAIL_WIDTH

    wsql = render_workflow_sql(wf_schema)
    batch_rows = [
        len(cast("list[object]", args[0]))
        for sql, args in recording.statements
        if sql == wsql.decision_event_batch_insert
    ]
    assert len(batch_rows) == ceil(_WIDE_EXIT_TAIL_WIDTH / DEFAULT_EVENT_WRITER_BATCH_SIZE)
    assert sum(batch_rows) == _WIDE_EXIT_TAIL_WIDTH
    assert max(batch_rows) <= DEFAULT_EVENT_WRITER_BATCH_SIZE


async def test_wide_exit_stops_skipped_events_after_first_batch_failure(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A post-commit decision write failure stops the remaining batches
    promptly, logs one warning, and leaves the committed run untouched."""
    compiled = _wide_exit_workflow("wf_decisions_wide_exit_fault")
    wsql = render_workflow_sql(wf_schema)
    faulting = StatementFaultPool(wf_pool, fault_statement=wsql.decision_event_batch_insert)
    runner = FlowRunner(compiled, cast("asyncpg.Pool", faulting), wf_schema)
    claim = await runner.create_flow()
    assert claim.created

    with capture_logs() as logs:
        assert await runner.drive(claim.flow_id) == "terminal"

    assert faulting.faulted
    assert faulting.observed.count(wsql.decision_event_batch_insert) == 1
    failures = [entry for entry in logs if entry["event"] == "decision-persist-failed"]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "warning"
    assert failures[0]["decision_name"] == "step.skipped"
    assert failures[0]["error_class"] == "InterfaceError"

    events = await _decision_events(wf_conn, wf_schema, claim.flow_id)
    assert [event["detail"]["name"] for event in events] == ["exit.selected"]
    root = await wf_conn.fetchrow(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', claim.flow_id
    )
    assert root is not None and root["status"] == "succeeded"
    skipped_rows = await wf_conn.fetch(
        f'SELECT id, status, result FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key LIKE 'tail-%'",
        claim.flow_id,
    )
    assert len(skipped_rows) == _WIDE_EXIT_TAIL_WIDTH
    assert all(row["status"] == "succeeded" for row in skipped_rows)
    assert all(_decode(row["result"])["skipped"] is True for row in skipped_rows)
    assert failures[0]["job_id"] in {str(row["id"]) for row in skipped_rows}


# ── Loop outcome metadata and events ───────────────────────────────────


async def test_loop_refine_and_done_persist_loop_outcome_and_events(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Each loop iteration records its outcome and index: the advance write
    stamps ``refine`` in the same statement, the final finalize stamps
    ``done``, and both emit post-commit ``loop.completed`` events."""

    refine_observations: list[object] = []

    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        if carry == 0:
            return Refine(1)
        row = await wf_conn.fetchrow(
            f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', ctx.job_id
        )
        assert row is not None
        refine_observations.append(_meta(row)["wf_loop_outcome"])
        return Done(2)

    app = WorkflowApp()

    @app.workflow("wf_decisions_loop")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    flow_id, runner, _ = await _start_and_drive(app, "wf_decisions_loop", wf_pool, wf_schema)
    assert await runner.result(flow_id) == 2
    assert refine_observations == [{"outcome": "refine", "iteration": 0}]

    loop_row = await _node_row(wf_conn, wf_schema, flow_id, "counter")
    assert loop_row["status"] == "succeeded"
    loop_meta = _meta(loop_row)
    assert loop_meta["wf_loop_outcome"] == {"outcome": "done", "iteration": 1}
    _assert_result_hash(loop_meta, _decode(loop_row["result"]))

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    assert [event["detail"]["name"] for event in events] == [
        "loop.completed",
        "loop.completed",
    ]
    refine_event, done_event = events
    assert refine_event["detail"]["origin"] == "engine"
    assert refine_event["detail"]["outcome"] == "refine"
    assert refine_event["detail"]["iteration"] == 0
    assert refine_event["detail"]["step_key"] == "counter"
    assert done_event["detail"]["outcome"] == "done"
    assert done_event["detail"]["iteration"] == 1
    assert done_event["detail"]["attempt"] == loop_row["attempt"]
    assert done_event["detail"]["claim_epoch"] == loop_row["claim_epoch"]


# ── Cache hit metadata and events ──────────────────────────────────────


async def test_cache_hit_stamps_result_hash_and_emits_cache_hit_event(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A cache hit keeps the existing ``wf_cache_hit`` receipt, records the
    result hash of the served envelope, and emits one ``cache.hit`` decision."""
    app = WorkflowApp()

    @app.workflow("wf_decisions_cache")
    def _flow() -> Promise[object]:
        return build(step(_cached_body, Ingest(doc_id="d1"), key="cached", cache=True))

    first_id, _, _ = await _start_and_drive(app, "wf_decisions_cache", wf_pool, wf_schema)
    first_row = await _node_row(wf_conn, wf_schema, first_id, "cached")
    assert _CACHE_CALLS == {"cached": 1}
    assert "wf_cache_hit" not in _meta(first_row)
    _assert_result_hash(_meta(first_row), _decode(first_row["result"]))
    assert await _decision_events(wf_conn, wf_schema, first_id) == []

    second_id, _, _ = await _start_and_drive(app, "wf_decisions_cache", wf_pool, wf_schema)
    assert _CACHE_CALLS == {"cached": 1}, "the second run must be served from the cache"
    second_row = await _node_row(wf_conn, wf_schema, second_id, "cached")
    second_meta = _meta(second_row)
    receipt = second_meta["wf_cache_hit"]
    assert isinstance(receipt, dict)
    assert receipt["run_id"] == str(first_id)
    _assert_result_hash(second_meta, _decode(second_row["result"]))

    events = await _decision_events(wf_conn, wf_schema, second_id)
    assert len(events) == 1
    detail = events[0]["detail"]
    assert detail["origin"] == "engine"
    assert detail["name"] == "cache.hit"
    assert detail["outcome"] == "hit"
    assert detail["step_key"] == "cached"
    assert detail["data"]["address"] == receipt["address"]
    assert detail["data"]["source_run_id"] == str(first_id)
    assert detail["data"]["stored_at"] == receipt["stored_at"]


# ── Map fan-out emits no per-child churn ───────────────────────────────


async def test_map_fan_out_emits_no_engine_decision_churn(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """Map children finalize with hashes but emit no dependency decision
    events (large fan-outs must not flood ``job_events``)."""
    app = WorkflowApp()

    @app.workflow("wf_decisions_map")
    def _flow() -> Promise[object]:
        seeds = step(_map_seeds, key="seeds")
        mapped = map_source(seeds, _map_item)
        return build(step(_map_tail, mapped, key="tail"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_map", wf_pool, wf_schema)
    assert await _decision_events(wf_conn, wf_schema, flow_id) == []

    for child_index in range(4):
        child = await _node_row(wf_conn, wf_schema, flow_id, "seeds.item", map_index=child_index)
        assert child["status"] == "succeeded"
        _assert_result_hash(_meta(child), _decode(child["result"]))


# ── StepContext.record_decision: coordinates, redaction, cap, sink ──────


def _mask_custom(text: str) -> str:
    return text.replace("CUSTOM_TOKEN", "[custom]")


async def test_step_record_decision_stamps_coordinates_and_composes_redaction(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A step's ``record_decision`` persists actor-origin records stamped with
    its workflow coordinates, masking built-in secrets and post-composing the
    workflow's ``redact=`` hook."""
    receipts: list[DecisionReceipt] = []

    async def annotate(ctx: StepContext, doc: Ingest) -> Report:
        receipts.append(
            await ctx.record_decision(
                "route.choose",
                "primary",
                reason="password=hunter2 CUSTOM_TOKEN",
                alternatives=["password=hunter2", "CUSTOM_TOKEN"],
                correlation_key="CUSTOM_TOKEN",
                data={
                    "password": "password=hunter2 CUSTOM_TOKEN",
                    "custom": "CUSTOM_TOKEN",
                    "count": 3,
                },
            )
        )
        receipts.append(
            await ctx.record_decision("route.fallback", "secondary", data={"note": "plain"})
        )
        return Report(n=1)

    app = WorkflowApp()

    @app.workflow("wf_decisions_step_record", redact=_mask_custom)
    def _flow() -> Promise[object]:
        return build(step(annotate, Ingest(doc_id="d1"), key="annotate"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_step_record", wf_pool, wf_schema)
    assert [receipt.persisted for receipt in receipts] == [True, True]
    assert all(receipt.event_id is not None for receipt in receipts)

    row = await _node_row(wf_conn, wf_schema, flow_id, "annotate")
    events = await _decision_events(wf_conn, wf_schema, flow_id)
    assert [event["detail"]["name"] for event in events] == [
        "route.choose",
        "route.fallback",
    ]
    first = events[0]["detail"]
    assert first["origin"] == "actor"
    assert first["name"] == "route.choose"
    assert first["outcome"] == "primary"
    assert first["step_key"] == "annotate"
    assert first["map_index"] is None
    assert first["attempt"] == row["attempt"]
    assert first["claim_epoch"] == row["claim_epoch"]
    assert first["iteration"] is None
    assert isinstance(first["reason"], str)
    assert "hunter2" not in first["reason"]
    assert "CUSTOM_TOKEN" not in first["reason"]
    assert "[custom]" in first["reason"]
    assert first["correlation_key"] == "[custom]"
    assert first["alternatives"] == ["password=***", "[custom]"]
    assert first["data"] == {
        "password": "password=*** [custom]",
        "custom": "[custom]",
        "count": 3,
    }
    assert "hunter2" not in dumps_str(first)
    assert "CUSTOM_TOKEN" not in dumps_str(first)


async def test_loop_body_record_decision_stamps_iteration_coordinate(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A loop body's decisions carry the loop's ``iteration`` coordinate and
    node key on each iteration's persisted record."""
    receipts: list[DecisionReceipt] = []

    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        receipts.append(await ctx.record_decision("loop.tick", "ok", data={"carry": carry}))
        return Done(carry) if carry >= 1 else Refine(carry + 1)

    app = WorkflowApp()

    @app.workflow("wf_decisions_loop_record")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_loop_record", wf_pool, wf_schema)
    assert [receipt.persisted for receipt in receipts] == [True, True]

    row = await _node_row(wf_conn, wf_schema, flow_id, "counter")
    events = [
        event
        for event in await _decision_events(wf_conn, wf_schema, flow_id)
        if event["detail"]["origin"] == "actor"
    ]
    assert [event["detail"]["iteration"] for event in events] == [0, 1]
    for event in events:
        detail = event["detail"]
        assert detail["step_key"] == "counter"
        assert detail["map_index"] is None
        assert detail["attempt"] == row["attempt"]
        assert detail["claim_epoch"] == row["claim_epoch"]


async def test_actor_decision_cap_is_per_attempt_and_engine_decisions_ignore_it(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The 65th actor decision on one attempt is dropped with the documented
    receipt and one warning, while the same transition's engine events still
    persist (engine decisions never consume the actor cap)."""
    receipts: list[DecisionReceipt] = []

    async def spam(ctx: StepContext, doc: Ingest) -> Exit[dict[str, object]]:
        for index in range(65):
            receipts.append(await ctx.record_decision("spam.decision", f"call-{index}"))
        return Exit({"done": True})

    async def tail(ctx: StepContext, report: dict[str, object]) -> str:
        raise AssertionError("the tail must be skipped by the exit")

    app = WorkflowApp()

    @app.workflow("wf_decisions_cap")
    def _flow() -> Promise[object]:
        exited = step(spam, Ingest(doc_id="d1"), key="spam")
        return build(step(tail, exited, key="tail"))

    with capture_logs() as logs:
        flow_id, _, _ = await _start_and_drive(app, "wf_decisions_cap", wf_pool, wf_schema)

    assert len(receipts) == 65
    assert all(receipt.persisted for receipt in receipts[:64])
    over_cap = receipts[64]
    assert over_cap.persisted is False
    assert over_cap.dropped_reason == "attempt_limit_exceeded"
    assert over_cap.event_id is None
    assert over_cap.error_class is None

    cap_logs = [entry for entry in logs if entry["event"] == "decision-attempt-limit-exceeded"]
    assert len(cap_logs) == 1
    assert cap_logs[0]["log_level"] == "warning"

    events = await _decision_events(wf_conn, wf_schema, flow_id)
    actor_events = [event for event in events if event["detail"]["origin"] == "actor"]
    engine_events = [event for event in events if event["detail"]["origin"] == "engine"]
    assert len(actor_events) == 64
    assert [event["detail"]["name"] for event in engine_events] == [
        "exit.selected",
        "step.skipped",
    ]


async def test_loop_actor_decision_cap_spans_iterations_in_one_attempt(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A loop's fresh iteration contexts share the node attempt's actor cap."""
    receipts: list[DecisionReceipt] = []

    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        if carry == 0:
            for index in range(64):
                receipts.append(await ctx.record_decision("loop.tick", f"first-{index}"))
            return Refine(1)
        receipts.append(await ctx.record_decision("loop.tick", "second-0"))
        return Done(carry)

    app = WorkflowApp()

    @app.workflow("wf_decisions_loop_cap")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_loop_cap", wf_pool, wf_schema)

    assert len(receipts) == 65
    assert all(receipt.persisted for receipt in receipts[:64])
    assert receipts[64] == DecisionReceipt(persisted=False, dropped_reason="attempt_limit_exceeded")
    events = await _decision_events(wf_conn, wf_schema, flow_id)
    actor_events = [event for event in events if event["detail"]["origin"] == "actor"]
    assert len(actor_events) == 64
    assert all(event["detail"]["iteration"] == 0 for event in actor_events)


async def test_step_decision_sink_failure_returns_honest_receipt_without_failing_step(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A decision persistence failure logs the classified warning, returns
    ``DecisionReceipt(persisted=False, error_class=...)``, and never fails the
    step that recorded it."""
    from taskq.workflows._decision_events import PoolDecisionSink

    async def failing_append(
        self: PoolDecisionSink, job_id: JobId, envelope: dict[str, object]
    ) -> int:
        raise RuntimeError("decision store unavailable")

    monkeypatch.setattr(PoolDecisionSink, "append_decision_event", failing_append)
    receipts: list[DecisionReceipt] = []

    async def annotate(ctx: StepContext, doc: Ingest) -> Report:
        receipts.append(await ctx.record_decision("will.fail", "ok"))
        return Report(n=1)

    app = WorkflowApp()

    @app.workflow("wf_decisions_sink_failure")
    def _flow() -> Promise[object]:
        return build(step(annotate, Ingest(doc_id="d1"), key="annotate"))

    with capture_logs() as logs:
        flow_id, _, _ = await _start_and_drive(app, "wf_decisions_sink_failure", wf_pool, wf_schema)

    row = await _node_row(wf_conn, wf_schema, flow_id, "annotate")
    assert row["status"] == "succeeded"
    assert receipts == [DecisionReceipt(persisted=False, error_class="RuntimeError")]
    assert await _decision_events(wf_conn, wf_schema, flow_id) == []

    failures = [entry for entry in logs if entry["event"] == "decision-persist-failed"]
    assert len(failures) == 1
    assert failures[0]["log_level"] == "warning"
    assert failures[0]["error_class"] == "RuntimeError"


async def test_step_decision_write_uses_runner_statement_deadline(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A blocked decision insert reaches the runner's database deadline and
    returns an error receipt instead of parking the step behind the lock."""
    receipts: list[DecisionReceipt] = []
    decision_returned = asyncio.Event()

    async def annotate(ctx: StepContext, doc: Ingest) -> Report:
        try:
            receipts.append(await ctx.record_decision("bounded.write", "degraded"))
        finally:
            decision_returned.set()
        return Report(n=1)

    app = WorkflowApp()

    @app.workflow("wf_decisions_bounded_write")
    def _flow() -> Promise[object]:
        return build(step(annotate, Ingest(doc_id="d1"), key="annotate"))

    # The short checkout bound must measure the blocked statement, not TCP
    # connection setup. Establish both connections before one is held for the lock.
    async with wf_pool.acquire() as _warm_lock, wf_pool.acquire() as _warm_drive:
        pass
    runner = FlowRunner(
        app.get("wf_decisions_bounded_write"), wf_pool, wf_schema, acquire_timeout=0.05
    )
    claim = await runner.create_flow()
    assert claim.created
    lock_conn = await wf_pool.acquire()
    drive_task: asyncio.Task[str] | None = None
    timed_out = False
    try:
        await lock_conn.execute("BEGIN")
        await lock_conn.execute(f'LOCK TABLE "{wf_schema}".job_events IN ACCESS EXCLUSIVE MODE')
        drive_task = asyncio.create_task(runner.drive(claim.flow_id))
        try:
            await asyncio.wait_for(decision_returned.wait(), timeout=1.0)
        except TimeoutError:
            timed_out = True
    finally:
        await lock_conn.execute("ROLLBACK")
        await wf_pool.release(lock_conn)

    assert drive_task is not None
    assert await asyncio.wait_for(drive_task, timeout=2.0) == "terminal"
    assert not timed_out, "the decision insert outlived the runner's statement deadline"
    assert receipts == [DecisionReceipt(persisted=False, error_class="QueryCanceledError")]


# ── watch_events visibility ────────────────────────────────────────────


async def test_workflow_decisions_are_observable_through_watch_events(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Actor and engine decision records are both visible on the public
    ``watch_events(kinds=[EVENT_KIND_DECISION])`` feed and decode through the
    shared :class:`DecisionRecord` reader."""
    receipts: list[DecisionReceipt] = []

    async def body(ctx: StepContext, doc: Ingest) -> Exit[dict[str, object]]:
        receipts.append(await ctx.record_decision("audit.marked", "ok"))
        return Exit({"finished": True})

    async def tail(ctx: StepContext, payload: dict[str, object]) -> str:
        raise AssertionError("the tail must be skipped by the exit")

    app = WorkflowApp()

    @app.workflow("wf_decisions_watch")
    def _flow() -> Promise[object]:
        exited = step(body, Ingest(doc_id="d1"), key="body")
        return build(step(tail, exited, key="tail"))

    flow_id, _, _ = await _start_and_drive(app, "wf_decisions_watch", wf_pool, wf_schema)
    assert receipts[0].persisted is True

    events = []
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=wf_schema) as tq:
        async with asyncio.timeout(10):
            async for event in tq.watch_events(
                after_id=0,
                kinds=[EVENT_KIND_DECISION],
                poll_interval=0.01,
                visibility_delay=timedelta(0),
            ):
                events.append(event)
                if len(events) == 3:
                    break

    assert all(event.kind == EVENT_KIND_DECISION for event in events)
    records = [DecisionRecord.from_event(event) for event in events]
    assert {record.name for record in records} == {
        "audit.marked",
        "exit.selected",
        "step.skipped",
    }
    assert {record.origin for record in records} == {"actor", "engine"}
    marked = next(record for record in records if record.name == "audit.marked")
    assert marked.step_key == "body"
    body_row = await _node_row(wf_conn, wf_schema, flow_id, "body")
    assert str(marked.job_id) == str(body_row["id"])

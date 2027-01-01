"""Behavioural contract for workflow run review: StepTarget and RunReviewer.

Covers target parsing, metadata-only run/step/trace/decision reads, raw versus
always-redacted presentation I/O, two-tier bounded parent hydration with honest
``UpstreamInput`` stubs, batched parent streaming without held transactions or
N+1 queries, and zero-TOAST summary/trace queries against real PostgreSQL.
"""

# ruff: noqa: S608  # Why: the test schema identifier is fixture-derived and validated; every caller value is $N-bound.
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel
from tors import content_hash

from taskq import BoundedValueView, Page, WalkBudget
from taskq._ids import new_job_id
from taskq._json import dumps_jsonb_str
from taskq._query import InvalidQueryError
from taskq.backend._protocol import JobId
from taskq.backend.postgres import PostgresBackend
from taskq.connections import CheckoutPool
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter
from taskq.workflows import (
    ChildOk,
    Done,
    Exit,
    Expired,
    FlowRunner,
    Promise,
    Refine,
    RouteArm,
    RunReviewer,
    StepContext,
    StepIOView,
    StepTarget,
    TracePage,
    UpstreamInput,
    WorkflowApp,
    build,
    loop,
    map_source,
    route,
    sink,
    step,
)
from taskq.workflows.api._graph import route_child_key
from taskq.workflows.chain import type_tag
from tests._dispatch_explain import plan_tree
from tests._wf_fixtures import seed_flow

_CANARY_SECRET = "sk-reviewcanary12345"
_CUSTOM_TOKEN = "CUSTOM_TOKEN"


# ── StepTarget parsing ──────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("raw", "iteration", "expected"),
    [
        pytest.param("ingest", None, StepTarget("ingest"), id="string"),
        pytest.param("ingest", 2, StepTarget("ingest", iteration=2), id="string-iteration"),
        pytest.param(("items", 3), None, StepTarget("items", map_index=3), id="tuple"),
        pytest.param(
            StepTarget("loop", iteration=1), None, StepTarget("loop", iteration=1), id="target"
        ),
        pytest.param(
            StepTarget("ingest"),
            4,
            StepTarget("ingest", iteration=4),
            id="target-iteration",
        ),
        pytest.param(
            "media.item:app.ImageItem",
            None,
            StepTarget("media.item:app.ImageItem"),
            id="derived-key",
        ),
        pytest.param(("items", 0), None, StepTarget("items", map_index=0), id="zero-index"),
    ],
)
def test_step_target_parse_accepts_valid_forms(
    raw: str | tuple[str, int] | StepTarget,
    iteration: int | None,
    expected: StepTarget,
) -> None:
    assert StepTarget.parse(raw, iteration=iteration) == expected


@pytest.mark.parametrize(
    ("raw", "iteration", "expected_exc"),
    [
        pytest.param("", None, ValueError, id="empty"),
        pytest.param("   ", None, ValueError, id="whitespace"),
        pytest.param("__flow__", None, ValueError, id="reserved-root"),
        pytest.param("bad\x00key", None, ValueError, id="nul"),
        pytest.param("bad/key", None, ValueError, id="forbidden-slash"),
        pytest.param(" bad", None, ValueError, id="leading-space"),
        pytest.param(("items", -1), None, ValueError, id="negative-map-index"),
        pytest.param(("items", 1), 2, ValueError, id="map-and-iteration"),
        pytest.param(("items", True), None, TypeError, id="bool-map-index"),
        pytest.param(("items", 1.5), None, TypeError, id="float-map-index"),
        pytest.param(("items",), None, ValueError, id="short-tuple"),
        pytest.param(("items", 1, 2), None, ValueError, id="long-tuple"),
        pytest.param("loop", -1, ValueError, id="negative-iteration"),
        pytest.param("loop", True, TypeError, id="bool-iteration"),
        pytest.param(["items", 0], None, TypeError, id="list-not-tuple"),
        pytest.param(42, None, TypeError, id="non-target"),
    ],
)
def test_step_target_parse_rejects_invalid_forms(
    raw: object,
    iteration: int | None,
    expected_exc: type[Exception],
) -> None:
    with pytest.raises(expected_exc):
        StepTarget.parse(cast("Any", raw), iteration=iteration)


def test_step_target_rejects_duplicate_iteration_and_direct_conflict() -> None:
    with pytest.raises(ValueError, match="iteration"):
        StepTarget.parse(StepTarget("loop", iteration=1), iteration=2)
    with pytest.raises(ValueError, match="map_index and iteration"):
        StepTarget("step", map_index=0, iteration=1)


def _reviewer_without_database() -> RunReviewer:
    return RunReviewer(cast("CheckoutPool", object()), "trace_unit")


@pytest.mark.parametrize(
    "overflow_timestamp",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
async def test_get_trace_rejects_cursor_offset_overflowing_utc(
    overflow_timestamp: str,
) -> None:
    """A trace cursor whose UTC normalization overflows is refused before any
    database read instead of failing in asyncpg's timestamptz encoder."""
    reviewer = _reviewer_without_database()
    with pytest.raises(InvalidQueryError, match="trace cursor"):
        await reviewer.get_trace(new_job_id(), cursor=f"{overflow_timestamp}|event")


async def test_get_trace_rejects_naive_cursor_before_reading() -> None:
    reviewer = _reviewer_without_database()

    with pytest.raises(InvalidQueryError, match="trace cursor"):
        await reviewer.get_trace(new_job_id(), cursor="2026-01-01T00:00:00|event")


async def test_get_trace_rejects_nul_byte_in_cursor_sort_key_before_reading() -> None:
    """A NUL byte in the trace cursor sort key is refused at parse time before
    reaching asyncpg's text parameter bind."""
    reviewer = _reviewer_without_database()

    with pytest.raises(InvalidQueryError, match=r"trace cursor.*NUL"):
        await reviewer.get_trace(new_job_id(), cursor="2026-01-01T00:00:00+00:00|a\x00b")


@pytest.mark.parametrize(
    "nul_timestamp",
    [
        "2026-01-01T00:00:00+00:00\x00",
        "2026-01-01T00:00:00Z\x00",
        "2026-01-01T00:00:00\x00+00:00",
        "2026-01-01\x0000:00:00+00:00",
    ],
    ids=["trailing-offset", "trailing-z", "before-offset", "separator"],
)
async def test_get_trace_rejects_nul_byte_in_cursor_timestamp_before_reading(
    nul_timestamp: str,
) -> None:
    """A NUL byte in a trace cursor's timestamp half is refused before any
    database read rather than normalized by datetime.fromisoformat."""
    reviewer = _reviewer_without_database()

    with pytest.raises(InvalidQueryError, match="trace cursor"):
        await reviewer.get_trace(new_job_id(), cursor=f"{nul_timestamp}|event")


@pytest.mark.parametrize(
    "nul_timestamp",
    [
        "2026-01-01T00:00:00+00:00\x00",
        "2026-01-01T00:00:00Z\x00",
        "2026-01-01T00:00:00\x00+00:00",
        "2026-01-01\x0000:00:00+00:00",
    ],
    ids=["trailing-offset", "trailing-z", "before-offset", "separator"],
)
async def test_list_forks_rejects_nul_byte_in_cursor_timestamp_before_reading(
    nul_timestamp: str,
) -> None:
    """A NUL byte in a fork cursor's timestamp half is refused before any
    database read rather than normalized by datetime.fromisoformat."""
    reviewer = _reviewer_without_database()

    with pytest.raises(InvalidQueryError, match="fork cursor"):
        await reviewer.list_forks(new_job_id(), cursor=f"{nul_timestamp}|{new_job_id()}")


# ── Integration workflow bodies ─────────────────────────────────────────


class Ingest(BaseModel):
    doc_id: str
    secret: str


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


class Report(BaseModel):
    n: int
    note: str | None = None


def _mask_custom(text: str) -> str:
    return text.replace(_CUSTOM_TOKEN, "[custom]")


async def _media_source(ctx: StepContext, doc: Ingest) -> list[ImageItem | AudioItem]:
    await ctx.record_decision(
        "source.intake",
        "accepted",
        reason=f"doc {doc.doc_id} {_CUSTOM_TOKEN}",
        alternatives=["accept", "reject"],
        data={"secret": doc.secret, "marker": _CUSTOM_TOKEN},
    )
    return [ImageItem(doc_id=doc.doc_id)]


async def _process_image(ctx: StepContext, item: ImageItem) -> ImageResult:
    return ImageResult(doc_id=item.doc_id, ocr=f"{_CUSTOM_TOKEN}:{item.doc_id}")


async def _process_audio(ctx: StepContext, item: AudioItem) -> AudioResult:
    return AudioResult(doc_id=item.doc_id, transcript=item.doc_id)


async def _combine(ctx: StepContext, items: list[object]) -> Report:
    return Report(n=len(items), note=_CUSTOM_TOKEN)


async def _never_runs(ctx: StepContext, report: Report) -> Report:
    raise AssertionError("a skipped step body must never run")


async def _early_exit(ctx: StepContext, report: Report) -> Exit[Report]:
    return Exit(Report(n=report.n + 40, note="exit"))


async def _tail_never_runs(ctx: StepContext, report: Report) -> Report:
    raise AssertionError("an exit-skipped downstream step must never run")


def _always_skip(_state: object) -> bool:
    return True


def _large_blob() -> str:
    """512 KiB of deterministic low-compressibility text."""
    digest = b"review-blob-seed"
    chunks: list[str] = []
    for _ in range(4_096):
        digest = hashlib.sha512(digest).digest()
        chunks.append(digest.hex())
    return "".join(chunks)


async def _fan_seeds(ctx: StepContext) -> list[str]:
    return [f"item-{index}" for index in range(60)]


async def _fan_item(ctx: StepContext, item: str) -> str:
    return item.upper()


async def _large_tail(ctx: StepContext, items: list[str]) -> dict[str, object]:
    return {"count": len(items), "blob": _large_blob()}


async def _seed_review_node(
    conn: asyncpg.Connection,
    schema: str,
    run_id: JobId,
    step_key: str,
    status: str,
    *,
    job_id: JobId | None = None,
    deps_pending: int = 0,
    blocking_reason: str | None = None,
) -> JobId:
    node_id = job_id or new_job_id()
    metadata: dict[str, object] = {"flow_id": str(run_id)}
    if blocking_reason is not None:
        metadata["blocking_reason"] = blocking_reason
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, "
        "step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', $2, $3, $4, "
        "$5::jsonb, $6)",
        node_id,
        status,
        step_key,
        deps_pending,
        dumps_jsonb_str(metadata),
        str(run_id),
    )
    return node_id


@pytest.mark.integration
async def test_get_run_derives_status_and_counts_for_every_job_status(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    cases = (
        ((), "pending"),
        (("pending",), "pending"),
        (("scheduled",), "pending"),
        (("running", "failed"), "running"),
        (("failed",), "failed"),
        (("crashed",), "failed"),
        (("abandoned",), "failed"),
        (("cancelled",), "cancelled"),
        (("succeeded", "succeeded"), "complete"),
    )
    reviewer = RunReviewer(wf_pool, wf_schema)

    for statuses, expected_status in cases:
        run_id = await seed_flow(wf_conn, wf_schema)
        for index, status in enumerate(statuses):
            await _seed_review_node(wf_conn, wf_schema, run_id, f"node-{index}", status)

        run = await reviewer.get_run(run_id)
        assert run is not None
        assert run.derived_status == expected_status
        assert run.step_count == len(statuses)
        assert run.steps_by_status == {
            status: statuses.count(status) for status in sorted(set(statuses))
        }


@pytest.mark.integration
async def test_get_run_derives_blocked_for_a_dead_hold_stamp(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A pending node carrying metadata.hold derives blocked even when its
    signal row is already delivered, matching the dispatch fence."""
    run_id = await seed_flow(wf_conn, wf_schema, status="running")
    node_id = new_job_id()
    hold_id = new_job_id()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'pending', "
        "'waiting', $2::jsonb, $3)",
        node_id,
        dumps_jsonb_str({"flow_id": str(run_id), "hold": str(hold_id)}),
        str(run_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_signals (id, workflow_id, node_key, signal_name, '
        "hold_epoch, map_index, call_id, status, resolved_at) "
        "VALUES ($1, $2, 'waiting', 'Report', 1, NULL, 'call-1', 'delivered', now())",
        hold_id,
        run_id,
    )

    run = await RunReviewer(wf_pool, wf_schema).get_run(run_id)
    assert run is not None
    assert run.derived_status == "blocked"


@pytest.mark.integration
async def test_get_run_derives_absorbed_failure_through_parent_outcome(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    run_id = await seed_flow(wf_conn, wf_schema)
    parent_id = new_job_id()
    child_id = new_job_id()
    for job_id, step_key, status in (
        (parent_id, "parent", "failed"),
        (child_id, "child", "succeeded"),
    ):
        await _seed_review_node(wf_conn, wf_schema, run_id, step_key, status, job_id=job_id)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge '
        "(child_id, parent_id, flow_id, failure_policy) "
        "VALUES ($1, $2, $3, 'collect')",
        child_id,
        parent_id,
        run_id,
    )

    run = await RunReviewer(wf_pool, wf_schema).get_run(run_id)
    assert run is not None
    assert run.derived_status == "complete"
    assert run.steps_by_status == {"failed": 1, "succeeded": 1}


@pytest.mark.integration
async def test_get_run_distinguishes_join_wait_from_claimable_join(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    blocked_run = await seed_flow(wf_conn, wf_schema)
    await _seed_review_node(
        wf_conn,
        wf_schema,
        blocked_run,
        "join",
        "pending",
        deps_pending=1,
        blocking_reason="join",
    )
    claimable_run = await seed_flow(wf_conn, wf_schema)
    await _seed_review_node(
        wf_conn,
        wf_schema,
        claimable_run,
        "join",
        "pending",
        blocking_reason="join",
    )
    reviewer = RunReviewer(wf_pool, wf_schema)

    blocked = await reviewer.get_run(blocked_run)
    claimable = await reviewer.get_run(claimable_run)
    assert blocked is not None and blocked.derived_status == "blocked"
    assert claimable is not None and claimable.derived_status == "pending"


# ── Test pool instrumentation ───────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _Statement:
    method: str
    sql: str
    args: tuple[object, ...]


class _RecordingConnection:
    def __init__(self, inner: Any, owner: _RecordingPool) -> None:
        self._inner = inner
        self._owner = owner

    def transaction(self, *args: object, **kwargs: object) -> Any:
        return self._inner.transaction(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._inner, name)
        if name not in ("fetch", "fetchrow", "fetchval"):
            return attr

        async def _recorded(*args: object, **kwargs: object) -> Any:
            sql = str(args[0]) if args else ""
            self._owner.statements.append(_Statement(name, sql, tuple(args[1:])))
            return await attr(*args, **kwargs)

        return _recorded


class _RecordingAcquire:
    def __init__(self, pool: _RecordingPool, inner: Any) -> None:
        self._pool = pool
        self._inner = inner

    async def __aenter__(self) -> _RecordingConnection:
        conn = await self._inner.__aenter__()
        self._pool.active += 1
        return _RecordingConnection(conn, self._pool)

    async def __aexit__(self, *exc_info: object) -> bool:
        try:
            return bool(await self._inner.__aexit__(*exc_info))
        finally:
            self._pool.active -= 1


class _RecordingPool:
    """Pool proxy recording every row-fetch statement and active checkout count."""

    def __init__(self, inner: asyncpg.Pool) -> None:
        self._inner = inner
        self.statements: list[_Statement] = []
        self.active = 0

    def acquire(self, *, timeout: float | None = None) -> _RecordingAcquire:
        return _RecordingAcquire(self, self._inner.acquire(timeout=timeout))


# ── Multi-step workflow review ──────────────────────────────────────────


@pytest.mark.integration
async def test_run_reviewer_reads_multi_step_workflow(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    @app.workflow("wf_review_main", redact=_mask_custom)
    def _flow() -> Promise[object]:
        source = step(
            _media_source,
            Ingest(doc_id="doc-1", secret=_CANARY_SECRET),
            key="media",
        )
        routed = route(
            source,
            {
                ImageItem: RouteArm(body=_process_image),
                AudioItem: RouteArm(body=_process_audio),
            },
        )
        joined = step(_combine, routed, key="combine")
        skipped = step(_never_runs, joined, key="optional", skip=_always_skip)
        exited = step(_early_exit, joined, key="finish")
        tail = step(_tail_never_runs, exited, key="tail")
        sink(skipped, tail)
        return build(exited)

    runner = FlowRunner(app.get("wf_review_main"), wf_pool, wf_schema)
    claim = await runner.create_flow(input=Ingest(doc_id="doc-1", secret=_CANARY_SECRET))
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    run_id = claim.flow_id

    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)

    runs = await reviewer.list_runs(workflow="wf_review_main")
    assert [summary.run_id for summary in runs.items] == [run_id]
    summary = runs.items[0]
    assert summary.workflow == "wf_review_main"
    assert summary.root_status == "succeeded"
    assert isinstance(reviewer.cursor_for_run(summary), str)

    run = await reviewer.get_run(run_id)
    assert run is not None
    assert run.run_id == run_id
    assert run.workflow == "wf_review_main"
    assert run.root_status == "succeeded"
    assert run.derived_status == "complete"
    assert run.parent_flow_id is None
    assert run.child_flow_ids == ()
    assert run.step_count > 0
    assert sum(run.steps_by_status.values()) == run.step_count
    assert run.holds == ()
    assert await reviewer.get_run(JobId(UUID(int=0))) is None

    image_tag = type_tag(ImageItem)
    audio_tag = type_tag(AudioItem)
    route_target = route_child_key("media", image_tag)
    steps = await reviewer.list_steps(run_id)
    by_key = {(item.step_key, item.map_index): item for item in steps.items}
    media = by_key[("media", None)]
    assert media.wf_route == {
        "chosen": [{"arm": image_tag, "target": route_target}],
        "skipped": [audio_tag],
    }
    assert media.has_result is True
    assert media.result_size_bytes is not None and media.result_size_bytes > 0
    assert media.wf_result_hash is not None
    assert media.wf_result_hash["algorithm"] == "tors-content-hash-v1"
    assert ("media.join", None) in by_key
    assert by_key[("optional", None)].wf_skip == {
        "cause": "predicate",
        "source": "optional",
    }
    finish = by_key[("finish", None)]
    assert finish.wf_exit is not None
    assert finish.wf_exit["exit_from"] == "finish"
    assert by_key[("tail", None)].wf_skip == {"cause": "exit", "source": "finish"}

    trace = await reviewer.get_trace(run_id)
    assert trace.items
    assert all(
        earlier.occurred_at <= later.occurred_at
        for earlier, later in zip(trace.items, trace.items[1:], strict=False)
    )
    kinds = {event.kind for event in trace.items}
    assert {"step.created", "step.started", "step.finished", "decision"} <= kinds
    decision_names = {event.name for event in trace.items if event.kind == "decision"}
    assert {"source.intake", "route.selected", "route.rejected", "exit.selected"} <= decision_names
    actor_event = next(
        event for event in trace.items if event.kind == "decision" and event.name == "source.intake"
    )
    assert actor_event.decision is not None
    assert actor_event.origin == "actor"
    assert actor_event.reason is not None and "[custom]" in actor_event.reason
    assert _CUSTOM_TOKEN not in actor_event.reason
    assert _CANARY_SECRET not in str(actor_event.data)

    # Trace pagination walks the complete timeline without duplicates.
    traced: list[tuple[Any, str]] = []
    cursor: str | None = None
    while True:
        page = await reviewer.get_trace(run_id, cursor=cursor, limit=5)
        traced.extend((event.occurred_at, event.name) for event in page.items)
        cursor = page.next_cursor
        if cursor is None:
            break
    assert len(traced) == len(trace.items)
    assert traced == [(event.occurred_at, event.name) for event in trace.items]

    decisions = await reviewer.list_decisions(run_id)
    assert decisions.decisions_possibly_pruned is False
    assert decisions.next_cursor is None
    assert {decision.name for decision in decisions.items} >= {
        "source.intake",
        "route.selected",
        "route.rejected",
        "exit.selected",
        "step.skipped",
    }
    actor_decision = next(d for d in decisions.items if d.name == "source.intake")
    assert actor_decision.reason is not None and "[custom]" in actor_decision.reason
    assert _CANARY_SECRET not in str(actor_decision.data)
    media_decisions = await reviewer.list_decisions(run_id, target=StepTarget.parse("media"))
    assert media_decisions.items
    assert all(decision.step_key == "media" for decision in media_decisions.items)
    skip_decisions = await reviewer.list_decisions(run_id, target=StepTarget.parse("optional"))
    assert [decision.name for decision in skip_decisions.items] == ["step.skipped"]

    # Decision pagination preserves order and anchors the next page on the last row.
    first_page = await reviewer.list_decisions(run_id, limit=2)
    assert len(first_page.items) == 2 and first_page.next_cursor is not None
    second_page = await reviewer.list_decisions(run_id, cursor=first_page.next_cursor, limit=2)
    assert second_page.items
    assert (second_page.items[0].occurred_at, second_page.items[0].event_id) > (
        first_page.items[-1].occurred_at,
        first_page.items[-1].event_id,
    )

    raw_input = await reviewer.get_run_input(run_id)
    assert raw_input == {"doc_id": "doc-1", "secret": _CANARY_SECRET}
    input_view = await reviewer.get_run_input_view(run_id)
    assert isinstance(input_view, BoundedValueView)
    assert isinstance(input_view.value, dict)
    assert input_view.value["doc_id"] == "doc-1"
    assert _CANARY_SECRET not in json.dumps(input_view.value)

    raw_source = await reviewer.get_step_io(run_id, "media")
    assert raw_source is not None
    assert raw_source.input == {
        "wf_input": {"doc_id": "doc-1", "secret": _CANARY_SECRET},
        "wf_args": [{"doc_id": "doc-1", "secret": _CANARY_SECRET}],
    }
    assert raw_source.result == [{"doc_id": "doc-1"}]

    source_view = await reviewer.get_step_io_view(run_id, "media")
    assert source_view is not None
    assert source_view.input is not None
    assert _CANARY_SECRET not in json.dumps(source_view.input.value)

    raw_combine = await reviewer.get_step_io(run_id, StepTarget.parse("combine"))
    assert raw_combine is not None
    assert raw_combine.result == {"n": 1, "note": _CUSTOM_TOKEN}
    assert raw_combine.upstream
    assert raw_combine.upstream[0].step_key == "media.join"
    assert _CUSTOM_TOKEN in json.dumps(raw_combine.upstream[0].value)

    combine_view = await reviewer.get_step_io_view(run_id, StepTarget.parse("combine"))
    assert combine_view is not None
    assert combine_view.result is not None
    assert combine_view.result.value == {"n": 1, "note": "[custom]"}
    assert combine_view.upstream
    assert combine_view.upstream[0].value is not None
    assert _CUSTOM_TOKEN not in json.dumps(combine_view.upstream[0].value.value)
    assert "[custom]" in json.dumps(combine_view.upstream[0].value.value)

    assert await reviewer.get_step_io(run_id, "missing") is None
    assert await reviewer.get_step_io_view(run_id, "missing") is None

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".job_events '
        "SET occurred_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        actor_decision.event_id,
    )
    deleted = await PostgresBackend.sweep_expired_events(
        wf_conn,
        schema=wf_schema,
        retention=timedelta(hours=1),
        batch_size=100,
    )
    assert deleted == 1
    pruned = await reviewer.list_decisions(run_id)
    assert pruned.decisions_possibly_pruned is True
    assert "source.intake" not in {item.name for item in pruned.items}


@pytest.mark.integration
async def test_step_io_view_preserves_a_persisted_json_null_result(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    async def return_nothing(ctx: StepContext) -> None:
        return None

    @app.workflow("wf_review_json_null_result")
    def _flow() -> Promise[object]:
        return build(step(return_nothing, key="empty"))

    runner = FlowRunner(app.get("wf_review_json_null_result"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    # Legacy or foreign rows can carry JSON null; it is distinct from SQL NULL.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET result = 'null'::jsonb, result_size_bytes = 4 "
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'empty'",
        claim.flow_id,
    )
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)

    raw = await reviewer.get_step_io(claim.flow_id, "empty")
    assert raw is not None and raw.has_result is True and raw.result is None
    view = await reviewer.get_step_io_view(claim.flow_id, "empty")

    assert view is not None and view.has_result is True
    assert view.result is not None and view.result.value is None


@pytest.mark.integration
async def test_step_io_view_does_not_reapply_workflow_hook_to_capture(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    def _prefix_hook(text: str) -> str:
        return f"hook:{text}"

    app = WorkflowApp()

    async def fail_body(ctx: StepContext, doc: Ingest) -> None:
        raise RuntimeError(f"boom {_CUSTOM_TOKEN} {doc.secret}")

    @app.workflow("wf_review_capture", capture_policy="errors-only", redact=_prefix_hook)
    def _flow() -> Promise[object]:
        return build(
            step(
                fail_body,
                Ingest(doc_id="doc-1", secret=_CANARY_SECRET),
                key="boom",
                max_attempts=1,
            )
        )

    runner = FlowRunner(app.get("wf_review_capture"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)

    raw = await reviewer.get_step_io(claim.flow_id, "boom")
    assert raw is not None and raw.capture is not None
    raw_error = raw.capture["error"]
    assert isinstance(raw_error, str) and raw_error.startswith("hook:")
    assert not raw_error.startswith("hook:hook:")

    view = await reviewer.get_step_io_view(claim.flow_id, "boom")
    assert view is not None and view.capture is not None
    capture = view.capture.value
    assert isinstance(capture, dict)
    error = capture["error"]
    assert isinstance(error, str) and error.startswith("hook:")
    assert not error.startswith("hook:hook:")
    assert _CANARY_SECRET not in json.dumps(capture)


@pytest.mark.integration
async def test_get_run_reports_hold_summary_and_pending_upstream_stub(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    async def review_body(ctx: StepContext) -> Report:
        outcome = await ctx.wait_signal((Report,), timeout_s=120.0)
        if isinstance(outcome, Expired):
            raise AssertionError("the hold expired before the review assertions ran")
        return outcome

    async def tail_body(ctx: StepContext, report: Report) -> Report:
        return report

    @app.workflow("wf_review_hold")
    def _flow() -> Promise[object]:
        review = step(review_body, key="review")
        return build(step(tail_body, review, key="tail"))

    runner = FlowRunner(app.get("wf_review_hold"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    await runner.drive(claim.flow_id, until="held")
    reviewer = RunReviewer(wf_pool, wf_schema)

    run = await reviewer.get_run(claim.flow_id)
    assert run is not None
    assert run.derived_status == "blocked"
    assert len(run.holds) == 1
    hold = run.holds[0]
    assert hold.node_key == "review"
    assert hold.signal_name == "Report"
    assert hold.hold_epoch == 1
    assert hold.map_index is None
    assert hold.status == "held"
    assert hold.expires_at is not None
    assert hold.resolved_at is None

    tail = await reviewer.get_step_io_view(claim.flow_id, "tail")
    assert tail is not None
    assert len(tail.upstream) == 1
    assert tail.upstream[0].step_key == "review"
    assert tail.upstream[0].value is None
    assert tail.upstream[0].omitted_reason == "not_succeeded"


@pytest.mark.integration
async def test_get_run_bounds_holds_and_child_links_without_losing_derived_status(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    run_id = await seed_flow(wf_conn, wf_schema, status="running", workflow="wf_bounded_review")
    held_node = new_job_id()
    held_hold_id = UUID(int=101)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'pending', 'waiting', "
        "$2::jsonb, $3)",
        held_node,
        dumps_jsonb_str({"flow_id": str(run_id), "hold": str(held_hold_id)}),
        str(run_id),
    )
    await wf_conn.execute(
        f'''INSERT INTO "{wf_schema}".wf_signals
                (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id,
                 status, created_at, resolved_at)
            SELECT u.id, $1::uuid, 'earlier', 'Report', 1, NULL,
                   'call-' || u.ord::text, 'delivered', now(), now()
            FROM unnest($2::uuid[]) WITH ORDINALITY AS u(id, ord)''',
        run_id,
        [UUID(int=index) for index in range(1, 101)],
    )
    await wf_conn.execute(
        f'''INSERT INTO "{wf_schema}".wf_signals
                (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id, status)
            VALUES ($1, $2, 'waiting', 'Report', 1, NULL, 'call-held', 'held')''',
        held_hold_id,
        run_id,
    )
    await wf_conn.execute(
        f'''WITH children AS (
                SELECT uuidv7() AS id FROM generate_series(1, 101)
            )
            INSERT INTO "{wf_schema}".jobs
                (id, actor, queue, payload, max_attempts, retry_kind, status, step_key,
                 metadata, idempotency_scope, idempotency_key)
            SELECT id, 'flow', 'default', '{{}}'::jsonb, 3, 'transient', 'pending', '__flow__',
                   jsonb_build_object('flow_id', id::text, 'workflow', 'wf_bounded_child',
                                      'parent_flow_id', $1::text),
                   'workflow-run', 'flow:' || id::text
            FROM children''',
        str(run_id),
    )

    run = await RunReviewer(wf_pool, wf_schema).get_run(run_id)
    assert run is not None
    assert run.holds_truncated is True
    assert len(run.holds) == 100
    assert run.holds[0].hold_id == held_hold_id
    assert run.holds[0].status == "held"
    assert sum(1 for hold in run.holds if hold.status == "held") == 1
    assert sum(1 for hold in run.holds if hold.status == "delivered") == 99
    assert run.derived_status == "blocked"
    assert run.step_count == 1
    assert run.steps_by_status == {"pending": 1}
    assert run.child_flow_ids_truncated is True
    assert len(run.child_flow_ids) == 100


@pytest.mark.integration
async def test_run_review_links_parent_and_child_flows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    async def child_body(ctx: StepContext) -> Report:
        return Report(n=1)

    @app.workflow("wf_review_child")
    def _child_flow() -> Promise[object]:
        return build(step(child_body, key="child_step"))

    async def parent_body(ctx: StepContext) -> Report:
        handle = await ctx.spawn_flow("wf_review_child", result=Report)
        outcome = await handle.wait()
        match outcome:
            case ChildOk(result=result):
                return result
            case _:
                raise AssertionError(f"child flow did not succeed: {outcome!r}")

    @app.workflow("wf_review_parent")
    def _parent_flow() -> Promise[object]:
        return build(step(parent_body, key="spawn"))

    app.get("wf_review_child")
    runner = FlowRunner(app.get("wf_review_parent"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema)

    parent = await reviewer.get_run(claim.flow_id)
    assert parent is not None
    assert len(parent.child_flow_ids) == 1
    child_id = parent.child_flow_ids[0]
    child = await reviewer.get_run(child_id)
    assert child is not None
    assert child.parent_flow_id == claim.flow_id
    assert child.parent_step_key == "spawn"
    spawn = next(
        item
        for item in (await reviewer.list_steps(claim.flow_id)).items
        if item.step_key == "spawn"
    )
    assert child.parent_node_id == spawn.job_id
    assert child.child_flow_ids == ()

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET metadata = metadata - 'child_flows' WHERE id = $1",
        spawn.job_id,
    )
    without_receipt = await reviewer.get_run(claim.flow_id)
    assert without_receipt is not None
    assert without_receipt.child_flow_ids == (child_id,)


@pytest.mark.integration
async def test_iteration_targets_read_ledger_results_and_filter_decisions(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        await ctx.record_decision("loop.tick", "ok", data={"carry": carry})
        return Done(carry) if carry >= 1 else Refine(carry + 1)

    app = WorkflowApp()

    @app.workflow("wf_review_iterations")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    runner = FlowRunner(app.get("wf_review_iterations"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema)

    final_io = await reviewer.get_step_io(claim.flow_id, "counter")
    refine_io = await reviewer.get_step_io(claim.flow_id, StepTarget("counter", iteration=0))
    done_io = await reviewer.get_step_io(claim.flow_id, StepTarget("counter", iteration=1))
    assert final_io is not None and final_io.result == 1
    assert refine_io is not None and refine_io.result == {"done": False, "feedback": 1}
    assert refine_io.wf_loop_outcome == {"outcome": "refine", "iteration": 0}
    assert refine_io.result_size_bytes == len(dumps_jsonb_str(refine_io.result).encode())
    assert refine_io.wf_result_hash == {
        "algorithm": "tors-content-hash-v1",
        "value": content_hash(refine_io.result),
    }
    assert done_io is not None and done_io.result == {"done": True, "payload": 1}
    assert done_io.wf_loop_outcome == {"outcome": "done", "iteration": 1}
    assert done_io.result_size_bytes == len(dumps_jsonb_str(done_io.result).encode())
    assert done_io.wf_result_hash == {
        "algorithm": "tors-content-hash-v1",
        "value": content_hash(done_io.result),
    }

    refine_view = await reviewer.get_step_io_view(claim.flow_id, StepTarget("counter", iteration=0))
    assert refine_view is not None and refine_view.result is not None
    assert refine_view.result.value == {"done": False, "feedback": 1}
    assert refine_view.wf_loop_outcome == {"outcome": "refine", "iteration": 0}
    assert await reviewer.get_step_io(claim.flow_id, StepTarget("counter", iteration=99)) is None
    assert (
        await reviewer.get_step_io_view(claim.flow_id, StepTarget("counter", iteration=99)) is None
    )

    refine_decisions = await reviewer.list_decisions(
        claim.flow_id, target=StepTarget("counter", iteration=0)
    )
    done_decisions = await reviewer.list_decisions(
        claim.flow_id, target=StepTarget("counter", iteration=1)
    )
    assert {(item.name, item.outcome) for item in refine_decisions.items} == {
        ("loop.tick", "ok"),
        ("loop.completed", "refine"),
    }
    assert {(item.name, item.outcome) for item in done_decisions.items} == {
        ("loop.tick", "ok"),
        ("loop.completed", "done"),
    }

    steps = await reviewer.list_steps(claim.flow_id)
    assert [item.wf_loop_outcome for item in steps.items if item.step_key == "counter"] == [
        {"outcome": "done", "iteration": 1}
    ]


@pytest.mark.integration
async def test_iteration_target_reads_scalar_result_through_jsonb_codec(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        return Done(carry) if carry >= 1 else Refine(carry + 1)

    app = WorkflowApp()

    @app.workflow("wf_review_iteration_scalar_codec")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    runner = FlowRunner(app.get("wf_review_iteration_scalar_codec"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema)
    counter = next(
        item
        for item in (await reviewer.list_steps(claim.flow_id)).items
        if item.step_key == "counter"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".wf_step_ledger SET result = $2::jsonb '
        "WHERE job_id = $1 AND step_key = 'counter.iter0'",
        counter.job_id,
        json.dumps("iteration result"),
    )

    async def _register_jsonb_codec(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "jsonb", schema="pg_catalog", encoder=json.dumps, decoder=json.loads
        )

    codec_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, setup=_register_jsonb_codec)
    try:
        codec_reviewer = RunReviewer(codec_pool, wf_schema)
        iteration = await codec_reviewer.get_step_io(
            claim.flow_id, StepTarget("counter", iteration=0)
        )
        assert iteration is not None
        assert iteration.result == "iteration result"
    finally:
        await codec_pool.close()


@pytest.mark.integration
async def test_failed_iteration_preserves_payload_without_success_outcome_or_hash(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    async def body(ctx: StepContext, carry: int) -> Done[int] | Refine[int]:
        if carry == 0:
            return Refine(1)
        return cast("Done[int]", {"shape": "not-a-loop-result"})

    app = WorkflowApp()

    @app.workflow("wf_review_failed_iteration")
    def _flow() -> Promise[object]:
        return build(loop("counter", body, initial=0, max_iterations=4))

    runner = FlowRunner(app.get("wf_review_failed_iteration"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema)

    failed = await reviewer.get_step_io(claim.flow_id, StepTarget("counter", iteration=1))
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error_class == "LoopBodyShapeError"
    assert failed.result == {"shape": {"shape": "not-a-loop-result"}}
    assert failed.has_result is True
    assert failed.result_size_bytes == len(dumps_jsonb_str(failed.result).encode())
    assert failed.wf_result_hash is None
    assert failed.wf_loop_outcome is None
    assert failed.capture_suppressed is False
    assert failed.capture_pruned is False

    refined = await reviewer.get_step_io(claim.flow_id, StepTarget("counter", iteration=0))
    assert refined is not None
    assert refined.status == "succeeded"
    assert refined.error_class is None
    assert refined.error_message is None
    assert refined.capture_suppressed is False
    assert refined.started_at is not None
    assert refined.finished_at is not None
    assert refined.result == {"done": False, "feedback": 1}
    assert refined.wf_loop_outcome == {"outcome": "refine", "iteration": 0}


@pytest.mark.integration
async def test_get_trace_reports_decisions_possibly_pruned(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    async def step_body(ctx: StepContext) -> Report:
        await ctx.record_decision("trace.choice", "primary")
        return Report(n=7)

    @app.workflow("wf_trace_pruned")
    def _flow() -> Promise[object]:
        return build(step(step_body, key="work"))

    runner = FlowRunner(app.get("wf_trace_pruned"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    reviewer = RunReviewer(wf_pool, wf_schema)

    clean_trace = await reviewer.get_trace(claim.flow_id)
    assert isinstance(clean_trace, TracePage)
    assert isinstance(clean_trace, Page)
    assert clean_trace.decisions_possibly_pruned is False
    assert any(event.kind == "decision" for event in clean_trace.items)

    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".job_events_prune_state '
        "(singleton, pruned_through_id, updated_at) "
        "VALUES (true, 1, now() + interval '1 minute') "
        "ON CONFLICT (singleton) DO UPDATE "
        "SET pruned_through_id = EXCLUDED.pruned_through_id, "
        "    updated_at = EXCLUDED.updated_at"
    )
    pruned_trace = await reviewer.get_trace(claim.flow_id)
    assert pruned_trace.decisions_possibly_pruned is True


@pytest.mark.integration
async def test_list_runs_pages_in_creation_order_and_anchors_on_returned_summary(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    seeded = [
        await seed_flow(wf_conn, wf_schema, status="pending", workflow="wf_paged") for _ in range(3)
    ]
    reviewer = RunReviewer(wf_pool, wf_schema)

    first = await reviewer.list_runs(workflow="wf_paged", limit=2)
    assert len(first.items) == 2
    assert first.next_cursor == reviewer.cursor_for_run(first.items[-1])
    second = await reviewer.list_runs(workflow="wf_paged", cursor=first.next_cursor, limit=2)
    assert len(second.items) == 1
    assert second.next_cursor is None
    assert [item.run_id for item in (*first.items, *second.items)] == list(reversed(seeded))
    assert (await reviewer.list_runs(workflow="wf_paged", status="failed")).items == []
    assert (await reviewer.list_runs(workflow="wf_paged", status="nonexistent_status")).items == []


@pytest.mark.integration
async def test_run_listing_and_child_flow_queries_avoid_sequential_jobs_scans(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    run_id = await seed_flow(wf_conn, wf_schema, status="pending", workflow="wf_indexed")
    # Interleave 3,000 vanilla jobs with 30 workflow roots (1 root per 100
    # vanilla jobs) so a backward primary-key scan cannot win by luck.
    await wf_conn.execute(
        f"""\
WITH seq AS (
    SELECT gs, uuidv7() AS id FROM generate_series(1, 3030) AS gs
)
INSERT INTO "{wf_schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status, priority,
    scheduled_at, schedule_to_close, step_key, metadata,
    idempotency_scope, idempotency_key
)
SELECT id,
       CASE WHEN gs % 101 = 0 THEN 'flow' ELSE 'test_actor' END,
       'default', '{{}}'::jsonb, 3, 'transient',
       CASE WHEN gs % 101 = 0 AND (gs / 101) <= 5
            THEN 'failed'::"{wf_schema}".job_status
            ELSE 'pending'::"{wf_schema}".job_status END,
       0, now(), now() + interval '1 hour',
       CASE WHEN gs % 101 = 0 THEN '__flow__' ELSE NULL END,
       CASE WHEN gs % 101 = 0 THEN
           jsonb_build_object(
               'flow_id', id::text,
               'workflow', CASE WHEN (gs / 101) <= 10 THEN 'wf_target' ELSE 'wf_indexed' END
           )
       ELSE '{{}}'::jsonb END,
       CASE WHEN gs % 101 = 0 THEN 'workflow-run' ELSE '' END,
       CASE WHEN gs % 101 = 0 THEN 'flow:' || id::text ELSE NULL END
FROM seq"""
    )
    # Seed a 2,000-child map on a dedicated run to verify map-target lookups
    # stay O(1) through the existing idempotency and step-ledger unique indexes.
    map_run_id = await seed_flow(wf_conn, wf_schema, status="running", workflow="wf_wide_map")
    await wf_conn.execute(
        f"""\
WITH seq AS (
    SELECT gs, uuidv7() AS id FROM generate_series(0, 1999) AS gs
)
INSERT INTO "{wf_schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status,
    step_key, map_index, metadata, fairness_key, idempotency_scope, idempotency_key
)
SELECT id, 'wf', 'default', '{{}}'::jsonb, 3, 'transient', 'pending',
       'fan.item', gs,
       jsonb_build_object('flow_id', $1::text),
       $1::text,
       'workflow:' || $1::text,
       'wf:' || $1::text || ':fan:fan.item:' || gs::text
FROM seq""",
        str(map_run_id),
    )
    ledger_child_id = new_job_id()
    await wf_conn.execute(
        f"""\
INSERT INTO "{wf_schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status,
    step_key, map_index, metadata, fairness_key
)
VALUES ($1, 'wf', 'default', '{{}}'::jsonb, 3, 'transient', 'succeeded',
        'custom.child', 1234, jsonb_build_object('flow_id', $2::text), $2::text)""",
        ledger_child_id,
        str(map_run_id),
    )
    await wf_conn.execute(
        f"""\
INSERT INTO "{wf_schema}".wf_step_ledger (
    id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status
)
VALUES ($1, $2, $3, 'custom.child', 1234, 1, 1, 'succeeded')""",
        new_job_id(),
        map_run_id,
        ledger_child_id,
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')
    await wf_conn.execute(f'ANALYZE "{wf_schema}".wf_step_ledger')
    from taskq.workflows._sql_diff import (  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must audit the production statements.
        diff_sql,
    )
    from taskq.workflows._sql_review import (  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must audit the production statements.
        review_sql,
    )

    sql = review_sql(wf_schema)
    dsql = diff_sql(wf_schema)
    target_wf_json = dumps_jsonb_str({"workflow": "wf_target"})
    checks = (
        ("runs_page", sql.runs_page, (None, 51)),
        ("runs_page_status", sql.runs_page, ("failed", 51)),
        ("runs_page_after", sql.runs_page_after, (None, run_id, 51)),
        ("runs_page_metadata", sql.runs_page_metadata, (target_wf_json, None, 51)),
        (
            "runs_page_metadata_after",
            sql.runs_page_metadata_after,
            (target_wf_json, None, run_id, 51),
        ),
        (
            "step_target_map_by_key",
            sql.step_target_map_by_key,
            (
                map_run_id,
                "fan.item",
                1234,
                f"workflow:{map_run_id}",
                [f"wf:{map_run_id}:fan:fan.item:1234"],
            ),
        ),
        (
            "step_target_map_by_ledger",
            sql.step_target_map_by_ledger,
            (map_run_id, "custom.child", 1234),
        ),
        ("run_node_summary", sql.run_node_summary, (run_id,)),
        ("run_holds", sql.run_holds, (run_id, 101)),
        ("run_child_flows", sql.run_child_flows, (run_id, 101)),
        # The bounded run-diff pairing: both per-run CTEs must serve from the
        # workflow-node index over this hostile, interleaved jobs table, not
        # degenerate into sequential scans now that the shape is a CTE pair
        # with a FULL OUTER JOIN and LIMIT.
        (
            "diff_run_steps_bounded",
            dsql.run_steps,
            (run_id, map_run_id, 2000),
        ),
    )
    for name, statement, args in checks:
        async with wf_conn.transaction():
            await wf_conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
            record = await wf_conn.fetchrow(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}", *args
            )
        assert record is not None, f"{name}: EXPLAIN returned no row"
        raw = record[0]
        entry = raw[0] if isinstance(raw, list) else json.loads(raw)[0]
        nodes = list(plan_tree(entry["Plan"]))
        sequential_scans = [
            node
            for node in nodes
            if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
        ]
        assert not sequential_scans, (
            f"{name} performed a sequential scan on jobs: {json.dumps(nodes, default=str)[:800]}"
        )

    await install_row_visit_counter(wf_conn, wf_schema, table="jobs")
    try:
        counter = RowVisitCounter(wf_pool, wf_schema, method="fetch", force_read_write=True)
        reviewer = RunReviewer(counter, wf_schema)

        unfiltered = await reviewer.list_runs(limit=10)
        assert len(unfiltered.items) == 10
        assert counter.per_statement[-1] < 100, (
            f"unfiltered list_runs visited {counter.per_statement[-1]} rows "
            "against 3,000 interleaved vanilla jobs"
        )

        page_two = await reviewer.list_runs(cursor=unfiltered.next_cursor, limit=10)
        assert len(page_two.items) == 10
        assert counter.per_statement[-1] < 100, (
            f"paged unfiltered list_runs visited {counter.per_statement[-1]} rows"
        )

        by_workflow = await reviewer.list_runs(workflow="wf_target", limit=20)
        assert len(by_workflow.items) == 10
        assert counter.per_statement[-1] < 100, (
            f"workflow-filtered list_runs visited {counter.per_statement[-1]} rows"
        )

        by_status = await reviewer.list_runs(status="failed", limit=20)
        assert len(by_status.items) == 5
        assert counter.per_statement[-1] < 100, (
            f"status-filtered list_runs visited {counter.per_statement[-1]} rows"
        )

        row_counter = RowVisitCounter(wf_pool, wf_schema, method="fetchrow", force_read_write=True)
        row_reviewer = RunReviewer(row_counter, wf_schema)

        map_io = await row_reviewer.get_step_io_view(
            map_run_id, ("fan.item", 1234), include_upstream=False
        )
        assert map_io is not None
        assert map_io.map_index == 1234
        assert max(row_counter.per_statement) <= 5, (
            f"wide-map key lookup visited {row_counter.per_statement} rows across 2,000 map children"
        )

        before_ledger = len(row_counter.per_statement)
        ledger_io = await row_reviewer.get_step_io_view(
            map_run_id, ("custom.child", 1234), include_upstream=False
        )
        assert ledger_io is not None
        assert ledger_io.job_id == ledger_child_id
        assert max(row_counter.per_statement[before_ledger:]) <= 5, (
            f"wide-map ledger lookup visited {row_counter.per_statement[before_ledger:]} rows"
        )
    finally:
        await wf_conn.execute(f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{wf_schema}".jobs')
        await wf_conn.execute(f'ALTER TABLE "{wf_schema}".jobs DISABLE ROW LEVEL SECURITY')


# ── Large payload and large fan-in ──────────────────────────────────────


@pytest.mark.integration
async def test_large_payload_fan_in_zero_toast_bounded_view_and_batched_stream(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app = WorkflowApp()

    @app.workflow("wf_review_large")
    def _flow() -> Promise[object]:
        seeds = step(_fan_seeds, key="seeds")
        mapped = map_source(seeds, _fan_item)
        return build(step(_large_tail, mapped, key="tail"))

    runner = FlowRunner(app.get("wf_review_large"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    run_id = claim.flow_id
    join_key = "seeds.join"

    # The large result row is genuinely TOASTed and incompressible enough to
    # make a direct detoast read measurably larger in buffers.
    big_job = await wf_conn.fetchrow(
        f'SELECT id, result_size_bytes FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'tail'",
        run_id,
    )
    assert big_job is not None
    assert int(big_job["result_size_bytes"]) >= 512 * 1024

    recording_pool = _RecordingPool(wf_pool)
    reviewer = RunReviewer(recording_pool, wf_schema)
    steps = await reviewer.list_steps(run_id)
    assert any(item.step_key == "tail" and item.has_result for item in steps.items)
    trace = await reviewer.get_trace(run_id)
    assert trace.items

    async def _explain_blocks(sql: str, args: tuple[object, ...]) -> tuple[int, str]:
        rows = await wf_conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}",
            *args,
        )
        plan_json = json.loads(rows[0][0])
        plan = plan_json[0]["Plan"]
        blocks = int(plan["Shared Hit Blocks"]) + int(plan["Shared Read Blocks"])
        return blocks, json.dumps(plan_json)

    target_stream_pool = _RecordingPool(wf_pool)
    async for _ in RunReviewer(target_stream_pool, wf_schema).iter_step_inputs(
        run_id, StepTarget.parse("tail")
    ):
        pass
    target_statement = target_stream_pool.statements[0]
    prepared_target = await wf_conn.prepare(target_statement.sql)
    projected_columns = {attribute.name for attribute in prepared_target.get_attributes()}
    assert {"payload", "result"}.isdisjoint(projected_columns), (
        "streaming parent inputs must not detoast the target's payload or result"
    )

    captured = list(recording_pool.statements)
    assert len(captured) == 3

    # Clear drive-time dead tuples and refresh stats before measuring buffers
    # so autovacuum cannot prune jobs/job_events between the two passes.
    await wf_conn.execute(f'VACUUM ANALYZE "{wf_schema}".jobs')
    await wf_conn.execute(f'VACUUM ANALYZE "{wf_schema}".job_events')

    # Measure both passes inside one rolled-back transaction while holding
    # SHARE ROW EXCLUSIVE locks on jobs and job_events so autovacuum cannot
    # interfere mid-comparison, after warming each statement's catalog caches.
    tx = wf_conn.transaction()
    await tx.start()
    try:
        await wf_conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
        await wf_conn.execute(f'LOCK TABLE "{wf_schema}".jobs IN SHARE ROW EXCLUSIVE MODE')
        await wf_conn.execute(f'LOCK TABLE "{wf_schema}".job_events IN SHARE ROW EXCLUSIVE MODE')
        for statement in captured:
            await _explain_blocks(statement.sql, statement.args)

        large_plans: list[tuple[_Statement, int, str]] = []
        for statement in captured:
            blocks, plan_dump = await _explain_blocks(statement.sql, statement.args)
            large_plans.append((statement, blocks, plan_dump))
        direct_blocks, _ = await _explain_blocks(
            f'SELECT length(result::text) FROM "{wf_schema}".jobs WHERE id = $1',
            (big_job["id"],),
        )
        assert direct_blocks > 20, "the large result must be stored out of line in TOAST"

        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET result = NULL WHERE id = $1',
            big_job["id"],
        )
        for statement, blocks, plan_dump in large_plans:
            baseline_blocks, _ = await _explain_blocks(statement.sql, statement.args)
            assert blocks <= baseline_blocks + 16, (
                f"{statement.method} touched {blocks} buffers with the large result "
                f"present vs {baseline_blocks} without it (direct detoast: "
                f"{direct_blocks}); the summary query must not detoast result; "
                f"plan={plan_dump[:3000]}"
            )
    finally:
        await tx.rollback()

    view = await reviewer.get_step_io_view(run_id, StepTarget.parse(join_key))
    assert isinstance(view, StepIOView)
    assert view is not None
    assert len(view.upstream) == 60
    hydrated = [item for item in view.upstream if item.omitted_reason is None]
    stubbed = [item for item in view.upstream if item.omitted_reason is not None]
    assert len(hydrated) == 50
    assert len(stubbed) == 10
    assert all(isinstance(item, UpstreamInput) for item in view.upstream)
    assert all(item.omitted_reason == "parent_limit" for item in stubbed)
    assert all(item.value is None for item in stubbed)
    assert all(item.value is not None for item in hydrated)

    budgeted_view = await reviewer.get_step_io_view(
        run_id,
        StepTarget.parse(join_key),
        max_parents=60,
        max_parent_bytes=1,
    )
    assert budgeted_view is not None
    assert all(item.omitted_reason == "budget_exceeded" for item in budgeted_view.upstream)

    per_parent_cap = max(item.result_size_bytes or 0 for item in view.upstream)
    assert per_parent_cap > 0
    individually_eligible = await reviewer.get_step_io_view(
        run_id,
        StepTarget.parse(join_key),
        max_parents=60,
        max_parent_bytes=per_parent_cap,
    )
    assert individually_eligible is not None
    assert all(item.omitted_reason is None for item in individually_eligible.upstream), (
        "max_parent_bytes caps each parent, not the sum of all parent results"
    )

    raw_limited = await reviewer.get_step_io(
        run_id,
        StepTarget.parse(join_key),
        max_total_bytes=1,
    )
    assert raw_limited is not None
    assert all(item.omitted_reason == "budget_exceeded" for item in raw_limited.upstream)

    raw_aggregate = await reviewer.get_step_io(
        run_id,
        StepTarget.parse(join_key),
        max_total_bytes=per_parent_cap,
    )
    assert raw_aggregate is not None
    assert any(item.omitted_reason is None for item in raw_aggregate.upstream)
    assert any(item.omitted_reason == "budget_exceeded" for item in raw_aggregate.upstream)

    paginated_step_ids = []
    step_cursor: str | None = None
    while True:
        step_page = await reviewer.list_steps(run_id, cursor=step_cursor, limit=7)
        paginated_step_ids.extend(item.job_id for item in step_page.items)
        step_cursor = step_page.next_cursor
        if step_cursor is None:
            break
    assert paginated_step_ids == [item.job_id for item in steps.items]

    large_view = await reviewer.get_step_io_view(
        run_id,
        StepTarget.parse("tail"),
        budget=WalkBudget(max_chars=1_000),
    )
    assert large_view is not None
    assert large_view.result is not None
    assert large_view.result.truncated is True
    assert large_view.result.chars_served <= 1_000

    # Stream all parent inputs in batches; each batch releases its checkout
    # before any item is yielded and never issues one query per parent.
    stream_pool = _RecordingPool(wf_pool)
    stream_reviewer = RunReviewer(stream_pool, wf_schema)
    streamed: list[tuple[JobId, object, str | None]] = []
    async for item in stream_reviewer.iter_step_inputs(run_id, StepTarget.parse(join_key)):
        assert stream_pool.active == 0, (
            "iter_step_inputs must release its connection before yielding"
        )
        streamed.append((item.parent_id, item.value, item.omitted_reason))
    assert len(streamed) == 60
    assert {value for _, value, _ in streamed} == {f"ITEM-{i}" for i in range(60)}
    assert all(reason is None for _, _, reason in streamed)
    assert len({parent_id for parent_id, _, _ in streamed}) == 60
    assert len(stream_pool.statements) <= 6, (
        "60 parents must stream in ordered batches of 16 (one target + one manifest "
        f"+ four hydration queries), not one query per parent: moved {len(stream_pool.statements)}"
    )
    assert all(stream_pool.statements)

    expired_parent_id = view.upstream[0].parent_id
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET result_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
        expired_parent_id,
    )
    assert await PostgresBackend.sweep_expired_results(wf_conn, schema=wf_schema) == 1
    expired_view = await reviewer.get_step_io_view(
        run_id,
        StepTarget.parse(join_key),
        max_parents=60,
        max_parent_bytes=per_parent_cap,
    )
    assert expired_view is not None
    expired_by_id = {item.parent_id: item for item in expired_view.upstream}
    assert expired_by_id[expired_parent_id].omitted_reason == "result_expired"
    assert expired_by_id[expired_parent_id].value is None
    assert all(
        item.omitted_reason is None
        for parent_id, item in expired_by_id.items()
        if parent_id != expired_parent_id
    )


# ── Unit: redaction tracking and bounded parent hydration ────────────────


def test_bounded_value_view_reports_whether_redaction_changed_anything() -> None:
    from taskq._io_redact import bounded_value_view

    clean = bounded_value_view({"note": "ordinary text"})
    assert clean.redacted is False
    assert clean.truncated is False

    masked_value = bounded_value_view({"token": "sk-live-0123456789abcdef"})
    assert masked_value.redacted is True

    masked_key = bounded_value_view({"sk-live-0123456789abcdef": "value"})
    assert masked_key.redacted is True

    # Container normalization alone (a tuple becoming its JSON list) is not
    # redaction and must not set the flag.
    normalized = bounded_value_view({"items": (1, 2, 3)})
    assert normalized.redacted is False


def test_bounded_value_view_positional_census_fields_keep_their_meaning() -> None:
    view = BoundedValueView({"note": "cut"}, True, "truncated", 17, 23)

    assert view.nodes_walked == 17
    assert view.chars_served == 23
    assert view.redacted is False


def test_parent_hydration_fails_closed_on_unknown_result_size_under_a_budget() -> None:
    from taskq.workflows.review import _ParentManifestRow, _plan_parent_hydration

    known = _ParentManifestRow(
        parent_id=new_job_id(),
        step_key="small",
        map_index=None,
        status="succeeded",
        result_size_bytes=10,
        result_missing=False,
    )
    unknown = _ParentManifestRow(
        parent_id=new_job_id(),
        step_key="legacy",
        map_index=None,
        status="succeeded",
        result_size_bytes=None,
        result_missing=False,
    )

    # A bounded plan refuses an unknown size (it cannot be charged honestly)
    # instead of treating it as free.
    plan, selected = _plan_parent_hydration(
        [known, unknown],
        max_parents=50,
        max_parent_bytes=512 * 1024,
        max_total_bytes=2 * 1024 * 1024,
    )
    reasons = {row.step_key: reason for row, reason in plan}
    assert reasons["small"] is None
    assert reasons["legacy"] == "budget_exceeded"
    assert [row.step_key for row in selected] == ["small"]

    # An unbounded plan has no budget to defeat, so the unknown size is
    # simply hydrated.
    unbounded_plan, unbounded_selected = _plan_parent_hydration(
        [known, unknown],
        max_parents=50,
        max_parent_bytes=None,
        max_total_bytes=None,
    )
    assert all(reason is None for _row, reason in unbounded_plan)
    assert [row.step_key for row in unbounded_selected] == ["small", "legacy"]


@pytest.mark.integration
async def test_step_io_view_hydrates_legacy_null_size_parents_within_the_byte_budget(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    class Plain(BaseModel):
        n: int = 1

    async def _plain_base(ctx: StepContext) -> Plain:
        return Plain(n=2)

    async def _plain_tail(ctx: StepContext, previous: Plain) -> Plain:
        return Plain(n=previous.n + 1)

    app = WorkflowApp()

    @app.workflow("wf_review_legacy_sizes")
    def _flow() -> Promise[object]:
        base = step(_plain_base, key="base")
        return build(step(_plain_tail, base, key="tail"))

    runner = FlowRunner(app.get("wf_review_legacy_sizes"), wf_pool, wf_schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"

    # Legacy rows predate the size stamp; the manifest must fill the exact
    # uncompressed length so the byte budget still bounds them.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result_size_bytes = NULL '
        "WHERE (metadata->>'flow_id')::uuid = $1",
        claim.flow_id,
    )
    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=app)
    view = await reviewer.get_step_io_view(
        claim.flow_id,
        StepTarget.parse("tail"),
        max_parent_bytes=512 * 1024,
        max_total_bytes=2 * 1024 * 1024,
    )
    assert view is not None
    assert [item.step_key for item in view.upstream] == ["base"]
    assert all(item.omitted_reason is None for item in view.upstream)
    assert view.upstream[0].value is not None


@pytest.mark.integration
async def test_parent_manifest_does_not_detoast_legacy_null_size_parent_results(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    from taskq._ids import new_uuid
    from taskq.workflows._sql_review import review_sql

    def _incompressible_blob(chars: int) -> str:
        parts: list[str] = []
        index = 0
        while sum(len(part) for part in parts) < chars:
            parts.append(hashlib.sha256(f"seed-{index}".encode()).hexdigest())
            index += 1
        return "".join(parts)[:chars]

    async def _insert_job(
        *,
        job_id: JobId,
        flow_id: UUID,
        step_key: str,
        result_json: str | None,
        size: int | None,
    ) -> None:
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs '
            "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
            "deps_pending, metadata, fairness_key, result, result_size_bytes) "
            "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', $2, 0, "
            "$3::jsonb, $4, $5::jsonb, $6)",
            job_id,
            step_key,
            dumps_jsonb_str({"flow_id": str(flow_id)}),
            str(flow_id),
            result_json,
            size,
        )

    flow_id = new_uuid()
    child_id = new_job_id()
    await _insert_job(
        job_id=child_id,
        flow_id=flow_id,
        step_key="join",
        result_json=None,
        size=0,
    )
    blob = _incompressible_blob(256 * 1024)
    parent_ids: list[JobId] = []
    for index in range(40):
        parent_id = new_job_id()
        parent_ids.append(parent_id)
        await _insert_job(
            job_id=parent_id,
            flow_id=flow_id,
            step_key=f"item{index}",
            result_json=dumps_jsonb_str({"value": blob}),
            size=None,
        )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
            child_id,
            parent_id,
            flow_id,
        )

    manifest_sql = review_sql(wf_schema).parent_manifest

    async def _explain() -> tuple[int, float]:
        async with wf_conn.transaction():
            await wf_conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
            row = await wf_conn.fetchrow(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {manifest_sql}", child_id
            )
        assert row is not None
        raw = row[0]
        entry = raw[0] if isinstance(raw, list) else json.loads(raw)[0]
        plan = entry["Plan"]
        blocks = int(plan["Shared Hit Blocks"]) + int(plan["Shared Read Blocks"])
        return blocks, float(entry["Execution Time"])

    legacy_blocks, legacy_ms = await _explain()

    tx = wf_conn.transaction()
    await tx.start()
    try:
        await wf_conn.execute(
            f'UPDATE "{wf_schema}".jobs SET result_size_bytes = octet_length(result::text) '
            "WHERE id = ANY($1::uuid[]) AND result IS NOT NULL",
            parent_ids,
        )
        sized_blocks, sized_ms = await _explain()
    finally:
        await tx.rollback()

    assert legacy_blocks <= sized_blocks + 16, (
        f"legacy manifest touched {legacy_blocks} blocks ({legacy_ms:.1f} ms) vs "
        f"{sized_blocks} blocks ({sized_ms:.1f} ms) for sized rows"
    )


@pytest.mark.integration
async def test_step_io_view_marks_persistence_truncated_collect_even_without_receipt(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    from taskq._ids import new_uuid
    from taskq.workflows import has_truncated_value

    flow_id = new_uuid()
    root_id = JobId(flow_id)
    join_id = new_job_id()
    child_id = new_job_id()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', '__flow__', "
        "0, $2::jsonb, $3)",
        root_id,
        dumps_jsonb_str({"flow_id": str(flow_id), "workflow": "wf_truncated_collect"}),
        str(flow_id),
    )
    # Bounded collect row whose kept prefix fits the walk budget cleanly and
    # whose best-effort wf_collect_truncated metadata receipt is absent.
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "deps_pending, metadata, fairness_key, result, result_size_bytes) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', 'fan.join', "
        "0, $2::jsonb, $3, $4::jsonb, 64)",
        join_id,
        dumps_jsonb_str({"flow_id": str(flow_id)}),
        str(flow_id),
        dumps_jsonb_str({"value": ["prefix-only"], "__truncated__": 4, "detail_home": "children"}),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "deps_pending, metadata, fairness_key, result, result_size_bytes) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', 'downstream', "
        "0, $2::jsonb, $3, $4::jsonb, 16)",
        child_id,
        dumps_jsonb_str({"flow_id": str(flow_id)}),
        str(flow_id),
        dumps_jsonb_str({"value": "ok"}),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        child_id,
        join_id,
        flow_id,
    )

    reviewer = RunReviewer(wf_pool, wf_schema)
    join_view = await reviewer.get_step_io_view(root_id, StepTarget.parse("fan.join"))
    assert join_view is not None
    assert join_view.result is not None
    assert join_view.result.value == ["prefix-only"]
    assert join_view.result.truncated is True
    assert join_view.result.note is not None
    assert "persistence cap" in join_view.result.note
    assert has_truncated_value(join_view) is True

    child_view = await reviewer.get_step_io_view(root_id, StepTarget.parse("downstream"))
    assert child_view is not None
    assert len(child_view.upstream) == 1
    assert child_view.upstream[0].value is not None
    assert child_view.upstream[0].value.truncated is True
    assert has_truncated_value(child_view) is True

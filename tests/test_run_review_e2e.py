"""Assembled end-to-end proof for run review, decisions, and actor lineage.

One real actor fan-out and three real multi-step workflow runs through the
production execution path against PostgreSQL. The test then exercises every
consumer over the same rows: the event feed, ``RunReviewer``, ``JobInspector``,
``JobsClient``, the standalone ``taskq.web.runs`` JSON router, and the Admin UI
HTML pages. A negative authorization pass proves denied runs, ancestors, and
children stay out of bodies and pagination cursors, and a fresh interpreter
proves the core import discipline.
"""

from __future__ import annotations

import asyncio
import json
import re
import subprocess
import sys
import textwrap
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
pytest.importorskip("jinja2")

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

from taskq import DecisionRecord, JobInspector, TaskQ
from taskq._ids import new_uuid
from taskq.actor import actor
from taskq.backend._protocol import EVENT_KIND_DECISION, JobRow
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.client._jobs import JobsClient
from taskq.context import JobContext
from taskq.events import watch_events
from taskq.settings import TaskQSettings
from taskq.testing.actor import default_actor_config
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import create_worker
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state
from taskq.web.runs import create_router as create_runs_router
from taskq.worker._consumer import consume_one_job
from taskq.workflows import (
    Exit,
    FlowRunner,
    Promise,
    RouteArm,
    RunReviewer,
    StepContext,
    StepTarget,
    WorkflowApp,
    build,
    route,
    sink,
    step,
)
from taskq.workflows.api._graph import route_child_key
from taskq.workflows.chain import type_tag

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_CANARY_SECRET = "sk-live-canary-1234567890"
_CUSTOM_TOKEN = "E2E_CUSTOM_TOKEN"
_WORKFLOW_NAME = "wf_run_review_e2e"
_E2E_AUTH_HEADER = "X-E2E-Principal"
_E2E_PRINCIPAL = "e2e-operator"


class _ParentPayload(BaseModel):
    doc_id: str


class _ParentResult(BaseModel):
    child_ids: list[str]
    persisted: bool


class _ChildPayload(BaseModel):
    doc_id: str
    index: int


class _ChildResult(BaseModel):
    index: int
    persisted: bool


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


async def _child_actor_body(payload: _ChildPayload, ctx: JobContext[_ChildPayload]) -> _ChildResult:
    receipt = await ctx.record_decision(
        "child.finished",
        f"item-{payload.index}",
        reason=f"finished {payload.doc_id} with {_CANARY_SECRET}",
        data={"secret": _CANARY_SECRET, "index": payload.index},
    )
    return _ChildResult(index=payload.index, persisted=receipt.persisted)


_CHILD_ACTOR = actor(name="actor_a", queue="default")(_child_actor_body)


async def _parent_actor_body(
    payload: _ParentPayload, ctx: JobContext[_ParentPayload]
) -> _ParentResult:
    receipt = await ctx.record_decision(
        "parent.plan",
        "spawn_children",
        reason=f"spawning children for {payload.doc_id} password=hunter2 {_CANARY_SECRET}",
        alternatives=["spawn_children", "noop"],
        data={"doc_id": payload.doc_id, "secret": _CANARY_SECRET},
        correlation_key=f"key-{_CANARY_SECRET}",
    )
    child_ids: list[str] = []
    for index in range(3):
        handle = await ctx.jobs.enqueue(
            _CHILD_ACTOR, _ChildPayload(doc_id=payload.doc_id, index=index)
        )
        child_ids.append(str(handle.job_id))
    return _ParentResult(child_ids=child_ids, persisted=receipt.persisted)


_PARENT_ACTOR = actor(name="test_actor", queue="default")(_parent_actor_body)


async def _source(ctx: StepContext, doc: Ingest) -> list[ImageItem | AudioItem]:
    await ctx.record_decision(
        "source.intake",
        "accepted",
        reason=f"doc {doc.doc_id} {_CUSTOM_TOKEN} {_CANARY_SECRET}",
        alternatives=["accept", "reject"],
        data={"secret": doc.secret, "marker": _CUSTOM_TOKEN},
    )
    return [ImageItem(doc_id=doc.doc_id)]


async def _process_image(ctx: StepContext, item: ImageItem) -> ImageResult:
    await ctx.record_decision(
        "branch.image",
        "processed",
        reason=f"image branch {_CUSTOM_TOKEN} {_CANARY_SECRET}",
        data={"secret": _CANARY_SECRET, "doc_id": item.doc_id},
    )
    return ImageResult(doc_id=item.doc_id, ocr=f"{_CUSTOM_TOKEN}:{item.doc_id}:{_CANARY_SECRET}")


async def _process_audio(ctx: StepContext, item: AudioItem) -> AudioResult:
    return AudioResult(doc_id=item.doc_id, transcript=item.doc_id)


async def _combine(ctx: StepContext, items: list[object]) -> Report:
    return Report(n=len(items), note=f"{_CUSTOM_TOKEN}:{_CANARY_SECRET}")


async def _never_runs(ctx: StepContext, report: Report) -> Report:
    raise AssertionError("a skipped step body must never run")


def _always_skip(_state: object) -> bool:
    return True


async def _early_exit(ctx: StepContext, report: Report) -> Exit[Report]:
    return Exit(Report(n=report.n + 40, note=f"exit {_CUSTOM_TOKEN}"))


async def _tail_never_runs(ctx: StepContext, report: Report) -> Report:
    raise AssertionError("an exit-skipped downstream step must never run")


def _build_workflow_app() -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(_WORKFLOW_NAME, redact=_mask_custom)
    def _flow() -> Promise[object]:
        source = step(
            _source,
            Ingest(doc_id="doc", secret=_CANARY_SECRET),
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

    return app


@dataclass(frozen=True, slots=True)
class AssembledWorld:
    """The rows one real actor fan-out and three real workflow runs produced."""

    schema: str
    pg_dsn: str
    pool: asyncpg.Pool
    backend: Any
    settings: TaskQSettings
    workflow_app: WorkflowApp
    parent_job_id: UUID
    child_job_ids: tuple[UUID, ...]
    run_ids: tuple[UUID, ...]


async def _consume_actor_job(
    jobs_app: JobsApp,
    worker_id: UUID,
    job_row: JobRow,
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    payload_type: type[BaseModel],
) -> str:
    deps = jobs_app.deps
    backend = jobs_app.backend
    async with deps.worker_pool.acquire() as transaction_conn:
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved={asyncpg.Connection: transaction_conn},
            worker_pool=deps.worker_pool,
            backend=backend,
        )
        outcome = await consume_one_job(
            backend,
            job_row,
            worker_id,
            deps=deps,
            run_actor=run_actor,
            actor_config=default_actor_config(),
            payload_type=payload_type,
            clock=SystemClock(),
            enqueuer=enqueuer,
            transaction_conn=transaction_conn,
        )
    return outcome


async def _run_parent_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
    return await _PARENT_ACTOR(
        cast("_ParentPayload", ctx.payload),
        cast("JobContext[_ParentPayload]", ctx),
    )


async def _run_child_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
    return await _CHILD_ACTOR(
        cast("_ChildPayload", ctx.payload),
        cast("JobContext[_ChildPayload]", ctx),
    )


@pytest_asyncio.fixture(scope="module")
async def assembled_world(
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> AssembledWorld:
    """Seed one actor fan-out and three workflow runs through production paths."""
    deps = module_jobs_app.deps
    backend = module_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)

    jobs_client = JobsClient(backend, settings=deps.settings)
    try:
        parent_handle = await jobs_client.enqueue(_PARENT_ACTOR, _ParentPayload(doc_id="actor-doc"))
    finally:
        await jobs_client.close()
    parent_job_id = parent_handle.job_id

    claimed_parent = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    parent_rows = [row for row in claimed_parent if row.id == parent_job_id]
    assert len(parent_rows) == 1
    assert (
        await _consume_actor_job(
            module_jobs_app,
            worker_id,
            parent_rows[0],
            _run_parent_actor,
            _ParentPayload,
        )
        == "succeeded"
    )

    claimed_children = await backend.dispatch_batch(
        worker_id, ["default"], 10, timedelta(seconds=60)
    )
    assert len(claimed_children) == 3
    for child_row in claimed_children:
        assert (
            await _consume_actor_job(
                module_jobs_app,
                worker_id,
                child_row,
                _run_child_actor,
                _ChildPayload,
            )
            == "succeeded"
        )
    child_job_ids = tuple(sorted(row.id for row in claimed_children))

    workflow_app = _build_workflow_app()
    run_ids: list[UUID] = []
    for index in range(3):
        runner = FlowRunner(workflow_app.get(_WORKFLOW_NAME), deps.worker_pool, schema)
        claim = await runner.create_flow(
            input=Ingest(doc_id=f"doc-{index + 1}", secret=_CANARY_SECRET)
        )
        assert claim.created
        assert await runner.drive(claim.flow_id) == "terminal"
        run_ids.append(claim.flow_id)

    return AssembledWorld(
        schema=schema,
        pg_dsn=module_pg_schema.pg_dsn,
        pool=deps.worker_pool,
        backend=backend,
        settings=deps.settings,
        workflow_app=workflow_app,
        parent_job_id=parent_job_id,
        child_job_ids=child_job_ids,
        run_ids=tuple(run_ids),
    )


async def _require_operator(request: Request) -> None:
    if request.headers.get(_E2E_AUTH_HEADER) != _E2E_PRINCIPAL:
        raise HTTPException(status_code=401, detail="unauthenticated")


async def _verify_session(request: Request) -> bool:
    return request.headers.get(_E2E_AUTH_HEADER) == _E2E_PRINCIPAL


def _build_app(
    world: AssembledWorld,
    *,
    authorize_list_runs: Callable[[Request], Awaitable[bool]] | None,
    authorize_run: Callable[[Request, UUID, Any], Awaitable[bool]] | None,
    authorize_job: Callable[[Request, UUID, Any], Awaitable[bool]] | None,
    with_admin: bool = False,
) -> FastAPI:
    settings = TaskQSettings.load_from_dict({"environment": "dev", "schema_name": world.schema})
    app = FastAPI()
    if with_admin:
        bundle = create_admin_router(
            world.pool,
            schema=world.schema,
            settings=settings,
            workflow_app=world.workflow_app,
            auth_dependency=_require_operator,
            session_verifier=_verify_session,
        )
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
    app.include_router(
        create_runs_router(
            world.pool,
            schema=world.schema,
            settings=settings,
            workflow_app=world.workflow_app,
            auth_dependency=_require_operator,
            authorize_list_runs=authorize_list_runs,
            authorize_run=authorize_run,
            authorize_job=authorize_job,
        )
    )
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    return httpx.AsyncClient(
        transport=transport,
        base_url="http://e2e.test",
        headers={_E2E_AUTH_HEADER: _E2E_PRINCIPAL},
    )


def _assert_no_secrets(payload: object) -> None:
    rendered = payload if isinstance(payload, str) else json.dumps(payload, default=str)
    assert _CANARY_SECRET not in rendered
    assert _CUSTOM_TOKEN not in rendered


def _boot_state(html: str) -> dict[str, Any]:
    marker = '<script id="wf-boot" type="application/json">'
    raw = html.split(marker, 1)[1].split("</script>", 1)[0]
    return cast("dict[str, Any]", json.loads(raw))


@pytest.mark.integration
async def test_services_and_event_feed_prove_redacted_review_and_lineage(
    assembled_world: AssembledWorld,
) -> None:
    world = assembled_world
    inspector = JobInspector(world.pool, world.schema)
    jobs_client = JobsClient(world.backend, settings=world.settings)
    try:
        tree = await inspector.get_job_tree(world.parent_job_id)
        client_tree = await jobs_client.get_job_tree(world.parent_job_id)
        children_page = await jobs_client.list_children(world.parent_job_id)
        parent_decisions = await inspector.list_decisions(world.parent_job_id)
        client_parent_decisions = await jobs_client.list_decisions(world.parent_job_id)
        child_decisions = await inspector.list_decisions(world.child_job_ids[0])
    finally:
        await jobs_client.close()

    expected_job_ids = {world.parent_job_id, *world.child_job_ids}
    assert tree is not None and client_tree is not None
    assert tree.root_job_id == world.parent_job_id
    assert {node.job_id for node in tree.nodes} == expected_job_ids
    assert {node.job_id for node in client_tree.nodes} == expected_job_ids
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None
    for node in tree.nodes:
        if node.job_id != world.parent_job_id:
            assert node.parent_id == world.parent_job_id
            assert node.root_job_id == world.parent_job_id
            assert node.status == "succeeded"
    assert [node.job_id for node in children_page.items] == list(world.child_job_ids)
    assert [record.event_id for record in parent_decisions.items] == [
        record.event_id for record in client_parent_decisions.items
    ]
    assert [record.name for record in parent_decisions.items] == ["parent.plan"]
    assert [record.name for record in child_decisions.items] == ["child.finished"]
    _assert_no_secrets(
        [record.reason for record in parent_decisions.items]
        + [record.data for record in parent_decisions.items]
        + [record.correlation_key for record in parent_decisions.items]
        + [record.reason for record in child_decisions.items]
        + [record.data for record in child_decisions.items]
    )
    assert "***" in (parent_decisions.items[0].reason or "")

    primary_run = world.run_ids[0]
    reviewer = RunReviewer(world.pool, world.schema, workflow_app=world.workflow_app)
    summaries = await reviewer.list_runs(workflow=_WORKFLOW_NAME)
    assert {summary.run_id for summary in summaries.items} == set(world.run_ids)
    run_review = await reviewer.get_run(primary_run)
    assert run_review is not None
    assert run_review.workflow == _WORKFLOW_NAME
    assert run_review.root_status == "succeeded"
    assert run_review.derived_status == "complete"

    steps = await reviewer.list_steps(primary_run)
    by_key = {(item.step_key, item.map_index): item for item in steps.items}
    image_tag = type_tag(ImageItem)
    audio_tag = type_tag(AudioItem)
    assert by_key[("media", None)].wf_route == {
        "chosen": [{"arm": image_tag, "target": route_child_key("media", image_tag)}],
        "skipped": [audio_tag],
    }
    assert by_key[("optional", None)].wf_skip == {
        "cause": "predicate",
        "source": "optional",
    }
    assert by_key[("finish", None)].wf_exit is not None
    assert by_key[("tail", None)].wf_skip == {"cause": "exit", "source": "finish"}

    trace = await reviewer.get_trace(primary_run)
    assert trace.items
    assert all(
        earlier.occurred_at <= later.occurred_at
        for earlier, later in zip(trace.items, trace.items[1:], strict=False)
    )
    trace_names = {event.name for event in trace.items if event.kind == "decision"}
    assert {
        "source.intake",
        "branch.image",
        "route.selected",
        "route.rejected",
        "exit.selected",
        "step.skipped",
    } <= trace_names
    actor_event = next(event for event in trace.items if event.name == "source.intake")
    assert actor_event.decision is not None
    assert actor_event.origin == "actor"
    assert "[custom]" in (actor_event.reason or "")
    _assert_no_secrets(actor_event.reason)
    _assert_no_secrets(actor_event.data)

    decisions = await reviewer.list_decisions(primary_run)
    assert decisions.decisions_possibly_pruned is False
    assert {decision.name for decision in decisions.items} >= {
        "source.intake",
        "branch.image",
        "route.selected",
        "route.rejected",
        "exit.selected",
        "step.skipped",
    }
    _assert_no_secrets([(decision.reason, decision.data) for decision in decisions.items])
    optional_decisions = await reviewer.list_decisions(
        primary_run, target=StepTarget.parse("optional")
    )
    assert [decision.name for decision in optional_decisions.items] == ["step.skipped"]

    raw_input = await reviewer.get_run_input(primary_run)
    assert raw_input == {"doc_id": "doc-1", "secret": _CANARY_SECRET}
    input_view = await reviewer.get_run_input_view(primary_run)
    assert isinstance(input_view.value, dict)
    assert input_view.value["doc_id"] == "doc-1"
    assert input_view.value["secret"] != _CANARY_SECRET
    assert input_view.truncated is False
    _assert_no_secrets(input_view.value)

    combine_view = await reviewer.get_step_io_view(primary_run, "combine")
    assert combine_view is not None
    assert combine_view.result is not None
    assert "[custom]" in json.dumps(combine_view.result.value)
    assert combine_view.upstream
    assert combine_view.upstream[0].step_key == "media.join"
    assert combine_view.upstream[0].value is not None
    _assert_no_secrets(combine_view.result.value)
    _assert_no_secrets(combine_view.upstream[0].value.value)
    assert "[custom]" in json.dumps(combine_view.upstream[0].value.value)

    # The public event feed observes both origins from the durable rows.
    seen: list[DecisionRecord] = []
    async with TaskQ(dsn=world.pg_dsn, schema=world.schema) as tq:
        async with asyncio.timeout(10):
            async for event in watch_events(
                tq,
                after_id=0,
                kinds=[EVENT_KIND_DECISION],
                poll_interval=0.01,
                visibility_delay=timedelta(0),
            ):
                seam_record = DecisionRecord.from_event(event)
                seen.append(seam_record)
                names = {record.name for record in seen}
                origins = {record.origin for record in seen}
                if {
                    "parent.plan",
                    "child.finished",
                    "source.intake",
                    "branch.image",
                    "route.selected",
                    "route.rejected",
                    "exit.selected",
                    "step.skipped",
                } <= names and {"actor", "engine"} <= origins:
                    break
    assert any(
        record.name == "parent.plan"
        and record.job_id == world.parent_job_id
        and record.origin == "actor"
        for record in seen
    )
    assert any(
        record.name == "child.finished"
        and record.job_id in world.child_job_ids
        and record.origin == "actor"
        for record in seen
    )
    assert any(
        record.name == "route.selected" and record.origin == "engine" and record.step_key == "media"
        for record in seen
    )
    assert any(
        record.name == "source.intake" and record.origin == "actor" and record.step_key == "media"
        for record in seen
    )
    _assert_no_secrets([(record.reason, record.data) for record in seen])


@pytest.mark.integration
async def test_json_router_and_admin_pages_agree_on_review_surface(
    assembled_world: AssembledWorld,
) -> None:
    world = assembled_world
    expected_job_ids = {world.parent_job_id, *world.child_job_ids}
    primary_run = world.run_ids[0]
    reviewer = RunReviewer(world.pool, world.schema, workflow_app=world.workflow_app)
    run_review = await reviewer.get_run(primary_run)
    assert run_review is not None
    steps = await reviewer.list_steps(primary_run)

    list_calls: list[str] = []
    run_calls: list[tuple[UUID, str]] = []
    job_calls: list[tuple[UUID, str]] = []

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        list_calls.append("list")
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        run_calls.append((run_id, action))
        return True

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = request
        job_calls.append((job_id, action))
        return True

    app = _build_app(
        world,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
        authorize_job=_authorize_job,
        with_admin=True,
    )
    async with _client(app) as client:
        unauthenticated = await client.get(
            f"/runs/{primary_run}", headers={_E2E_AUTH_HEADER: "wrong"}
        )
        assert unauthenticated.status_code == 401

        runs_response = await client.get("/runs", params={"workflow": _WORKFLOW_NAME})
        assert runs_response.status_code == 200
        assert runs_response.headers["cache-control"] == "no-store"
        assert {item["run_id"] for item in runs_response.json()["items"]} == {
            str(run_id) for run_id in world.run_ids
        }
        assert list_calls == ["list"]

        run_response = await client.get(f"/runs/{primary_run}")
        assert run_response.status_code == 200
        assert run_response.headers["cache-control"] == "no-store"
        run_body = run_response.json()
        assert run_body["derived_status"] == run_review.derived_status
        assert run_body["workflow"] == _WORKFLOW_NAME
        _assert_no_secrets(run_body)

        input_response = await client.get(f"/runs/{primary_run}/input")
        assert input_response.status_code == 200
        assert input_response.headers["cache-control"] == "no-store"
        input_value = input_response.json()["value"]
        assert input_value["doc_id"] == "doc-1"
        assert input_value["secret"] != _CANARY_SECRET
        _assert_no_secrets(input_response.json())

        steps_response = await client.get(f"/runs/{primary_run}/steps")
        assert steps_response.status_code == 200
        assert steps_response.headers["cache-control"] == "no-store"
        step_items = steps_response.json()["items"]
        assert len(step_items) == len(steps.items)
        _assert_no_secrets(step_items)

        trace_response = await client.get(f"/runs/{primary_run}/trace")
        assert trace_response.status_code == 200
        assert trace_response.headers["cache-control"] == "no-store"
        trace_items = trace_response.json()["items"]
        _assert_no_secrets(trace_items)

        decisions_response = await client.get(f"/runs/{primary_run}/decisions")
        assert decisions_response.status_code == 200
        assert decisions_response.headers["cache-control"] == "no-store"
        decision_items = decisions_response.json()["items"]
        _assert_no_secrets(decision_items)

        io_response = await client.get(f"/runs/{primary_run}/steps/combine/io")
        assert io_response.status_code == 200
        assert io_response.headers["cache-control"] == "no-store"
        io_body = io_response.json()
        _assert_no_secrets(io_body)
        assert io_body["upstream"][0]["step_key"] == "media.join"
        assert "[custom]" in json.dumps(io_body["result"]["value"])

        tree_response = await client.get(f"/jobs/{world.parent_job_id}/tree")
        assert tree_response.status_code == 200
        assert tree_response.headers["cache-control"] == "no-store"
        tree_body = tree_response.json()
        assert tree_body["root_job_id"] == str(world.parent_job_id)
        assert {node["job_id"] for node in tree_body["nodes"]} == {
            str(job_id) for job_id in expected_job_ids
        }
        assert tree_body["lineage_complete"] is True

        children_response = await client.get(f"/jobs/{world.parent_job_id}/children")
        assert children_response.status_code == 200
        assert children_response.headers["cache-control"] == "no-store"
        assert [item["job_id"] for item in children_response.json()["items"]] == [
            str(job_id) for job_id in world.child_job_ids
        ]

        job_decisions_response = await client.get(f"/jobs/{world.parent_job_id}/decisions")
        assert job_decisions_response.status_code == 200
        assert job_decisions_response.headers["cache-control"] == "no-store"
        job_decision_items = job_decisions_response.json()["items"]
        assert [item["name"] for item in job_decision_items] == ["parent.plan"]
        _assert_no_secrets(job_decision_items)

        workflow_page = await client.get(f"/workflows/{primary_run}")
        assert workflow_page.status_code == 200, workflow_page.text
        html = workflow_page.text
        _assert_no_secrets(html)
        boot = _boot_state(html)
        assert boot["runId"] == str(primary_run)
        assert boot["state"]["status"] == run_body["derived_status"]
        assert boot["state"]["run_id"] == str(primary_run)
        steps_by_key: dict[str, dict[str, Any]] = {}
        for item in step_items:
            steps_by_key.setdefault(item["step_key"], item)
        for node in boot["state"]["nodes"]:
            matching = steps_by_key[node["key"]]
            assert node["status"] == matching["status"]
            assert node["wf_route"] == matching["wf_route"]
            assert node["wf_skip"] == matching["wf_skip"]
            assert node["wf_exit"] == matching["wf_exit"]
        media_step = next(item for item in step_items if item["step_key"] == "media")
        assert f'href="/jobs/{media_step["job_id"]}"' in html
        trace_rows = re.findall(r'data-wf-trace-kind="([^"]+)" data-wf-trace-name="([^"]+)"', html)
        assert trace_rows == [
            (
                item["kind"],
                item["decision"]["name"] if item["decision"] is not None else item["kind"],
            )
            for item in trace_items
        ]

        combine_panel = await client.get(f"/api/runs/{primary_run}/nodes/combine")
        assert combine_panel.status_code == 200
        combine_panel_body = combine_panel.json()
        _assert_no_secrets(combine_panel_body)
        assert combine_panel_body["job_id"] == io_body["job_id"]
        if combine_panel_body["upstream"]:
            for panel_parent, json_parent in zip(
                combine_panel_body["upstream"], io_body["upstream"], strict=True
            ):
                assert panel_parent["parent_id"] == json_parent["parent_id"]
                assert panel_parent["step_key"] == json_parent["step_key"]
                assert panel_parent["status"] == json_parent["status"]
                assert panel_parent["omitted_reason"] == json_parent["omitted_reason"]
                expected_value = (
                    None if json_parent["value"] is None else json_parent["value"]["value"]
                )
                assert panel_parent["value"] == expected_value
        else:
            raise AssertionError("combine node panel resolved no upstream parent")

        media_panel = await client.get(f"/api/runs/{primary_run}/nodes/media")
        assert media_panel.status_code == 200
        media_panel_body = media_panel.json()
        _assert_no_secrets(media_panel_body)
        media_decisions = await client.get(
            f"/runs/{primary_run}/decisions", params={"step_key": "media"}
        )
        assert media_decisions.status_code == 200
        media_decision_items = media_decisions.json()["items"]
        assert [
            (item["event_id"], item["name"], item["outcome"])
            for item in media_panel_body["decisions"]
        ] == [(item["event_id"], item["name"], item["outcome"]) for item in media_decision_items]

        parent_page = await client.get(f"/jobs/{world.parent_job_id}")
        assert parent_page.status_code == 200, parent_page.text
        parent_html = parent_page.text
        _assert_no_secrets(parent_html)
        assert 'data-job-lineage-complete="true"' in parent_html
        for child_id in world.child_job_ids:
            assert f'href="/jobs/{child_id}"' in parent_html
        assert 'data-job-decision="parent.plan" data-job-decision-origin="actor"' in parent_html
        assert [item["name"] for item in job_decision_items] == ["parent.plan"]

        child_id = world.child_job_ids[0]
        child_page = await client.get(f"/jobs/{child_id}")
        assert child_page.status_code == 200, child_page.text
        child_html = child_page.text
        _assert_no_secrets(child_html)
        assert f'href="/jobs/{world.parent_job_id}"' in child_html
        assert 'data-job-decision="child.finished" data-job-decision-origin="actor"' in child_html
        child_json_decisions = await client.get(f"/jobs/{child_id}/decisions")
        assert child_json_decisions.status_code == 200
        assert [item["name"] for item in child_json_decisions.json()["items"]] == ["child.finished"]

        assert any(action == "read_io" for _, action in run_calls)
        assert any(run_id == primary_run and action == "read" for run_id, action in run_calls)
        assert any(job_id == world.parent_job_id for job_id, _ in job_calls)


@pytest.mark.integration
async def test_denied_runs_ancestors_and_children_stay_out_of_bodies_and_cursors(
    assembled_world: AssembledWorld,
) -> None:
    world = assembled_world
    denied_runs: set[UUID] = set()
    denied_jobs: set[UUID] = set()
    authorize_run_calls: list[UUID] = []
    authorize_job_calls: list[UUID] = []

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        authorize_run_calls.append(run_id)
        return run_id not in denied_runs

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        authorize_job_calls.append(job_id)
        return job_id not in denied_jobs

    app = _build_app(
        world,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
        authorize_job=_authorize_job,
    )
    reviewer = RunReviewer(world.pool, world.schema, workflow_app=world.workflow_app)
    ordered = await reviewer.list_runs(workflow=_WORKFLOW_NAME)
    assert len(ordered.items) == 3
    denied_run = ordered.items[1].run_id
    expected_runs = [ordered.items[0].run_id, ordered.items[2].run_id]
    denied_runs.add(denied_run)

    async with _client(app) as client:
        seen_runs: list[str] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"workflow": _WORKFLOW_NAME, "limit": 1}
            if cursor is not None:
                params["cursor"] = cursor
            response = await client.get("/runs", params=params)
            assert response.status_code == 200
            assert response.headers["cache-control"] == "no-store"
            assert str(denied_run) not in response.text
            body = response.json()
            seen_runs.extend(item["run_id"] for item in body["items"])
            assert body["next_cursor"] != str(denied_run)
            cursor = body["next_cursor"]
            if cursor is None:
                break
        assert seen_runs == [str(run_id) for run_id in expected_runs]
        assert set(authorize_run_calls) == set(world.run_ids)

        # A denied ancestor is stripped and no denied UUID survives in any field.
        denied_jobs.add(world.parent_job_id)
        child_id = world.child_job_ids[0]
        ancestor_response = await client.get(f"/jobs/{child_id}/tree")
        assert ancestor_response.status_code == 200
        ancestor_body = ancestor_response.json()
        assert [node["job_id"] for node in ancestor_body["nodes"]] == [str(child_id)]
        assert ancestor_body["root_job_id"] == str(child_id)
        assert ancestor_body["nodes"][0]["parent_id"] is None
        assert ancestor_body["nodes"][0]["root_job_id"] == str(child_id)
        assert ancestor_body["lineage_complete"] is False
        assert ancestor_body["truncated"] is True
        assert ancestor_body["incomplete_reason"] == "unauthorized"
        assert str(world.parent_job_id) not in ancestor_response.text
        for sibling_id in world.child_job_ids[1:]:
            assert str(sibling_id) not in ancestor_response.text

        # A denied child is stripped from the parent's tree.
        denied_jobs.clear()
        denied_child = world.child_job_ids[1]
        denied_jobs.add(denied_child)
        parent_tree = await client.get(f"/jobs/{world.parent_job_id}/tree")
        assert parent_tree.status_code == 200
        parent_tree_body = parent_tree.json()
        assert str(denied_child) not in parent_tree.text
        assert {node["job_id"] for node in parent_tree_body["nodes"]} == {
            str(world.parent_job_id),
            str(world.child_job_ids[0]),
            str(world.child_job_ids[2]),
        }
        assert parent_tree_body["lineage_complete"] is False
        assert parent_tree_body["truncated"] is True
        assert parent_tree_body["incomplete_reason"] == "unauthorized"

        # Denied children are withheld from pages and from pagination cursors.
        seen_children: list[str] = []
        cursor = None
        while True:
            params = {"limit": 1}
            if cursor is not None:
                params["cursor"] = cursor
            child_response = await client.get(
                f"/jobs/{world.parent_job_id}/children", params=params
            )
            assert child_response.status_code == 200
            assert str(denied_child) not in child_response.text
            child_body = child_response.json()
            seen_children.extend(item["job_id"] for item in child_body["items"])
            assert child_body["next_cursor"] != str(denied_child)
            cursor = child_body["next_cursor"]
            if cursor is None:
                break
        assert seen_children == [
            str(world.child_job_ids[0]),
            str(world.child_job_ids[2]),
        ]
        assert len(seen_children) == len(set(seen_children))

        # An entirely denied window answers empty with no cursor and no leak.
        denied_jobs.update(world.child_job_ids)
        empty_children = await client.get(
            f"/jobs/{world.parent_job_id}/children", params={"limit": 1}
        )
        assert empty_children.status_code == 200
        empty_body = empty_children.json()
        assert empty_body["items"] == []
        assert empty_body["next_cursor"] is None
        assert empty_body["truncated"] is False
        for child in world.child_job_ids:
            assert str(child) not in empty_children.text
        assert world.parent_job_id in authorize_job_calls

    fail_closed_app = _build_app(
        world,
        authorize_list_runs=None,
        authorize_run=_authorize_run,
        authorize_job=None,
    )
    async with _client(fail_closed_app) as client:
        fail_closed = await client.get("/runs")
    assert fail_closed.status_code == 403
    assert fail_closed.headers["cache-control"] == "no-store"
    assert "collection authorization" in fail_closed.text


_FRESH_IMPORT_SCRIPT = textwrap.dedent(
    """
    import sys

    import taskq

    leaked = sorted(
        name
        for name in sys.modules
        if name == "taskq.workflows" or name.startswith("taskq.workflows.")
    )
    assert leaked == [], leaked
    """
)


def test_fresh_interpreter_import_taskq_does_not_load_workflows() -> None:
    """Importing ``taskq`` alone never pulls in the workflow engine."""
    completed = subprocess.run(  # noqa: S603  # Why: fixed interpreter argv runs this file's own literal import check; no shell and no untrusted input.
        [sys.executable, "-c", _FRESH_IMPORT_SCRIPT],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        cwd=Path(__file__).resolve().parents[1] / "src",
    )
    assert completed.returncode == 0, completed.stderr

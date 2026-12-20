"""Positive end-to-end ASGI tests for ``taskq.web.runs`` over real PostgreSQL."""

from __future__ import annotations

import itertools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import asyncpg
import httpx
import structlog.testing
from pydantic import BaseModel

from taskq._ids import new_job_id
from taskq.client._taskq import TaskQ
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.runs import create_router
from taskq.workflows import (
    Exit,
    FlowRunner,
    Promise,
    RouteArm,
    StepContext,
    WorkflowApp,
    build,
    cancel_workflow_run,
    map_source,
    route,
    sink,
    step,
)
from tests.web_runs._fixtures import asgi_client as _client
from tests.web_runs._fixtures import seed_decision, seed_job

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_CANARY_SECRET = "sk-runsrouter12345"
_CUSTOM_TOKEN = "CUSTOM_RUNS_TOKEN"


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


async def _source(ctx: StepContext, doc: Ingest) -> list[ImageItem | AudioItem]:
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


async def _map_seeds(ctx: StepContext) -> list[str]:
    return ["one", "two"]


async def _map_item(ctx: StepContext, item: str) -> str:
    await ctx.record_decision("map.item", "done", reason=f"item {item}")
    return item.upper()


async def _map_tail(ctx: StepContext, items: list[str]) -> dict[str, int]:
    return {"count": len(items)}


def _review_workflow_app() -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow("wf_runs_router", redact=_mask_custom)
    def _flow() -> Promise[object]:
        source = step(
            _source,
            Ingest(doc_id="doc-1", secret=_CANARY_SECRET),
            key="source",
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


async def _run_review_workflow(runs_pool: asyncpg.Pool, schema: str) -> tuple[WorkflowApp, UUID]:
    workflow_app = _review_workflow_app()
    runner = FlowRunner(workflow_app.get("wf_runs_router"), runs_pool, schema)
    claim = await runner.create_flow(input=Ingest(doc_id="doc-1", secret=_CANARY_SECRET))
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return workflow_app, claim.flow_id


def _assert_redacted_and_uncached(response: httpx.Response) -> None:
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert _CANARY_SECRET not in response.text
    assert _CUSTOM_TOKEN not in response.text


@pytest.mark.integration
async def test_run_detail_redacts_the_cancellation_reason(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        status="running",
        metadata={"flow_id": str(run_id), "workflow": "wf_cancelled"},
    )
    await cancel_workflow_run(
        runs_pool,
        schema=schema,
        flow_id=run_id,
        reason=f"operator reason {_CANARY_SECRET}",
    )
    router = create_router(runs_pool, schema=schema)

    async with _client(router) as client:
        response = await client.get(f"/runs/{run_id}")

    _assert_redacted_and_uncached(response)
    error_message = response.json()["error_message"]
    assert "operator reason" in error_message
    assert "***" in error_message


@pytest.mark.integration
async def test_step_page_does_not_load_the_unpaginated_run_summary(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    workflow_app, run_id = await _run_review_workflow(runs_pool, schema)
    statements: list[str] = []

    @asynccontextmanager
    async def _recording_acquire(*args: Any, **kwargs: Any) -> AsyncGenerator[Any]:
        async with runs_pool.acquire(*args, **kwargs) as conn:

            def _record(query: Any) -> None:
                statements.append(query.query)

            conn.add_query_logger(_record)
            try:
                yield conn
            finally:
                conn.remove_query_logger(_record)

    class _RecordingPool:
        def acquire(self, *args: Any, **kwargs: Any) -> Any:
            return _recording_acquire(*args, **kwargs)

    router = create_router(
        _RecordingPool(),  # pyright: ignore[reportArgumentType]  # Why: query-recording pool wrapper implements the acquire seam.
        schema=schema,
        workflow_app=workflow_app,
    )
    async with _client(router) as client:
        response = await client.get(f"/runs/{run_id}/steps", params={"limit": 1})

    _assert_redacted_and_uncached(response)
    assert len(response.json()["items"]) == 1
    queries = [
        statement
        for statement in statements
        if not statement.startswith(("BEGIN", "COMMIT", "SELECT set_config"))
    ]
    assert len(queries) <= 2, queries


@pytest.mark.integration
async def test_run_review_and_input_endpoints_are_redacted_and_paginated(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    workflow_app, run_id = await _run_review_workflow(runs_pool, schema)
    router = create_router(runs_pool, schema=schema, workflow_app=workflow_app)
    async with _client(router) as client:
        runs = await client.get("/runs", params={"workflow": "wf_runs_router"})
        _assert_redacted_and_uncached(runs)
        assert [item["run_id"] for item in runs.json()["items"]] == [str(run_id)]
        assert "payload" not in runs.text and "result" not in runs.text

        run = await client.get(f"/runs/{run_id}")
        _assert_redacted_and_uncached(run)
        run_body = run.json()
        assert run_body["workflow"] == "wf_runs_router"
        assert run_body["derived_status"] == "complete"
        assert run_body["step_count"] > 0

        steps_by_key: dict[str, dict[str, Any]] = {}
        step_ids: list[str] = []
        cursor: str | None = None
        while True:
            page = await client.get(
                f"/runs/{run_id}/steps",
                params={"limit": 2, **({"cursor": cursor} if cursor else {})},
            )
            _assert_redacted_and_uncached(page)
            body = page.json()
            for item in body["items"]:
                steps_by_key[item["step_key"]] = item
                step_ids.append(item["job_id"])
            cursor = body["next_cursor"]
            if cursor is None:
                break
        assert len(step_ids) == len(set(step_ids)) == run_body["step_count"]
        assert {"source", "combine", "optional", "finish", "tail"} <= set(steps_by_key)
        assert steps_by_key["source"]["wf_route"] is not None
        assert steps_by_key["optional"]["wf_skip"] is not None
        assert steps_by_key["finish"]["wf_exit"] is not None
        assert steps_by_key["tail"]["wf_skip"] is not None
        assert steps_by_key["combine"]["wf_result_hash"]["algorithm"] == "tors-content-hash-v1"
        assert steps_by_key["combine"]["has_result"] is True

        trace_events: list[dict[str, Any]] = []
        trace_cursor: str | None = None
        while True:
            trace_page = await client.get(
                f"/runs/{run_id}/trace",
                params={"limit": 5, **({"cursor": trace_cursor} if trace_cursor else {})},
            )
            _assert_redacted_and_uncached(trace_page)
            trace_body = trace_page.json()
            trace_events.extend(trace_body["items"])
            trace_cursor = trace_body["next_cursor"]
            if trace_cursor is None:
                break
        assert {"step.created", "step.started", "step.finished", "decision"} <= {
            event["kind"] for event in trace_events
        }
        decision_events = [event for event in trace_events if event["kind"] == "decision"]
        assert any(
            event["decision"]["name"] == "source.intake"
            and event["decision"]["origin"] == "actor"
            and "[custom]" in (event["decision"]["reason"] or "")
            for event in decision_events
        )
        assert any(
            event["decision"]["name"] == "route.selected"
            and event["decision"]["origin"] == "engine"
            for event in decision_events
        )
        assert all(
            earlier["occurred_at"] <= later["occurred_at"]
            for earlier, later in itertools.pairwise(trace_events)
        )

        run_input = await client.get(f"/runs/{run_id}/input")
        _assert_redacted_and_uncached(run_input)
        input_body = run_input.json()
        assert input_body["value"]["doc_id"] == "doc-1"
        assert input_body["value"]["secret"] != _CANARY_SECRET
        assert input_body["truncated"] is False
        assert input_body["nodes_walked"] > 0

        for missing_path in (f"/runs/{new_job_id()}", f"/runs/{new_job_id()}/input"):
            missing = await client.get(missing_path)
            assert missing.status_code == 404
            assert missing.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_step_io_and_decision_endpoints_resolve_redacted_upstream_and_filter(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    workflow_app, run_id = await _run_review_workflow(runs_pool, schema)
    router = create_router(runs_pool, schema=schema, workflow_app=workflow_app)
    async with _client(router) as client:
        source_io = await client.get(f"/runs/{run_id}/steps/source/io")
        _assert_redacted_and_uncached(source_io)
        assert source_io.json()["input"]["value"]["wf_input"]["doc_id"] == "doc-1"

        combine_io = await client.get(f"/runs/{run_id}/steps/combine/io")
        _assert_redacted_and_uncached(combine_io)
        combine_body = combine_io.json()
        assert combine_body["result"]["value"]["note"] == "[custom]"
        assert combine_body["upstream"]
        assert all(
            upstream["omitted_reason"] is None and upstream["value"] is not None
            for upstream in combine_body["upstream"]
        )
        assert any(
            "[custom]" in str(upstream["value"]["value"]) for upstream in combine_body["upstream"]
        )

        decisions: list[dict[str, Any]] = []
        decision_cursor: str | None = None
        while True:
            decision_page = await client.get(
                f"/runs/{run_id}/decisions",
                params={"limit": 2, **({"cursor": decision_cursor} if decision_cursor else {})},
            )
            _assert_redacted_and_uncached(decision_page)
            decision_body = decision_page.json()
            assert decision_body["decisions_possibly_pruned"] is False
            decisions.extend(decision_body["items"])
            decision_cursor = decision_body["next_cursor"]
            if decision_cursor is None:
                break
        assert {
            "source.intake",
            "route.selected",
            "route.rejected",
            "exit.selected",
            "step.skipped",
        } <= {item["name"] for item in decisions}
        intake = next(item for item in decisions if item["name"] == "source.intake")
        assert "[custom]" in (intake["reason"] or "")
        filtered = await client.get(f"/runs/{run_id}/decisions", params={"step_key": "optional"})
        _assert_redacted_and_uncached(filtered)
        assert [item["name"] for item in filtered.json()["items"]] == ["step.skipped"]

        missing_step = await client.get(f"/runs/{run_id}/steps/missing/io")
        assert missing_step.status_code == 404
        assert missing_step.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_job_lineage_and_decision_endpoints_paginate_over_real_postgres(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    root, child, grandchild, sibling = (new_job_id() for _ in range(4))
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn,
        schema,
        child,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        sibling,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        grandchild,
        parent_id=child,
        metadata={"root_job_id": str(root)},
    )
    workflow_step_child = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        workflow_step_child,
        parent_id=root,
        step_key="internal_step",
        metadata={"flow_id": str(new_job_id()), "root_job_id": str(root)},
    )
    await seed_decision(clean_pg_conn, schema, root, name="root.one")
    await seed_decision(clean_pg_conn, schema, root, name="root.two")
    await seed_decision(clean_pg_conn, schema, root, name="root.three")

    router = create_router(runs_pool, schema=schema)
    async with _client(router) as client:
        tree = await client.get(f"/jobs/{root}/tree")
        _assert_redacted_and_uncached(tree)
        tree_body = tree.json()
        assert tree_body["requested_job_id"] == str(root)
        assert tree_body["root_job_id"] == str(root)
        assert tree_body["lineage_complete"] is True
        assert {node["job_id"] for node in tree_body["nodes"]} == {
            str(root),
            str(child),
            str(sibling),
            str(grandchild),
        }
        assert all(node["is_workflow_node"] is False for node in tree_body["nodes"])

        wf_tree = await client.get(f"/jobs/{workflow_step_child}/tree")
        assert wf_tree.status_code == 404
        assert wf_tree.headers["cache-control"] == "no-store"

        children_seen: list[str] = []
        children_by_id: dict[str, dict[str, Any]] = {}
        child_cursor: str | None = None
        while True:
            children_page = await client.get(
                f"/jobs/{root}/children",
                params={"limit": 1, **({"cursor": child_cursor} if child_cursor else {})},
            )
            _assert_redacted_and_uncached(children_page)
            children_body = children_page.json()
            for item in children_body["items"]:
                children_seen.append(item["job_id"])
                children_by_id[item["job_id"]] = item
            child_cursor = children_body["next_cursor"]
            if child_cursor is None:
                break
        assert children_seen == sorted([str(child), str(sibling), str(workflow_step_child)])
        assert len(children_seen) == len(set(children_seen))
        assert children_by_id[str(workflow_step_child)]["is_workflow_node"] is True
        assert children_by_id[str(child)]["is_workflow_node"] is False
        assert children_by_id[str(sibling)]["is_workflow_node"] is False

        job_decisions: list[str] = []
        job_cursor: str | None = None
        while True:
            job_page = await client.get(
                f"/jobs/{root}/decisions",
                params={"limit": 2, **({"cursor": job_cursor} if job_cursor else {})},
            )
            _assert_redacted_and_uncached(job_page)
            job_body = job_page.json()
            assert job_body["decisions_possibly_pruned"] is False
            job_decisions.extend(item["name"] for item in job_body["items"])
            job_cursor = job_body["next_cursor"]
            if job_cursor is None:
                break
        assert job_decisions == ["root.one", "root.two", "root.three"]

        missing_tree = await client.get(f"/jobs/{new_job_id()}/tree")
        assert missing_tree.status_code == 404
        assert missing_tree.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_map_index_addresses_step_io_and_filtered_decisions(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app = WorkflowApp()

    @app.workflow("wf_map_router")
    def _flow() -> Promise[object]:
        seeds = step(_map_seeds, key="seeds")
        mapped = map_source(seeds, _map_item)
        return build(step(_map_tail, mapped, key="tail"))

    runner = FlowRunner(app.get("wf_map_router"), runs_pool, schema)
    claim = await runner.create_flow()
    assert await runner.drive(claim.flow_id) == "terminal"
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        steps = await client.get(f"/runs/{claim.flow_id}/steps")
        assert steps.status_code == 200
        map_children = [item for item in steps.json()["items"] if item["map_index"] is not None]
        assert len(map_children) == 2
        step_key = map_children[0]["step_key"]
        for row in map_children:
            io = await client.get(
                f"/runs/{claim.flow_id}/steps/{step_key}/io",
                params={"map_index": row["map_index"]},
            )
            assert io.status_code == 200
            assert io.headers["cache-control"] == "no-store"
            assert io.json()["map_index"] == row["map_index"]
            decisions = await client.get(
                f"/runs/{claim.flow_id}/decisions",
                params={"step_key": step_key, "map_index": row["map_index"]},
            )
            assert decisions.status_code == 200
            assert decisions.headers["cache-control"] == "no-store"
            items = decisions.json()["items"]
            assert items
            assert all(
                item["map_index"] == row["map_index"] and item["name"] == "map.item"
                for item in items
            )


@pytest.mark.integration
@pytest.mark.parametrize("route_kind", ["job-decisions", "run-decisions", "run-trace"])
async def test_unsupported_stored_decision_version_is_not_a_client_error(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    route_kind: str,
) -> None:
    schema = module_pg_schema.schema_name
    workflow_app: WorkflowApp | None = None
    if route_kind == "job-decisions":
        job_id = new_job_id()
        await seed_job(clean_pg_conn, schema, job_id)
        await seed_decision(clean_pg_conn, schema, job_id, detail_extra={"version": 2})
        path = f"/jobs/{job_id}/decisions"
    else:
        workflow_app, run_id = await _run_review_workflow(runs_pool, schema)
        step_job_id = await clean_pg_conn.fetchval(
            f"SELECT id FROM \"{schema}\".jobs WHERE metadata->>'flow_id' = $1 "  # noqa: S608  # Why: schema is a fixture identifier; the flow id is $1-bound.
            "AND step_key = 'source' LIMIT 1",
            str(run_id),
        )
        assert step_job_id is not None
        await seed_decision(clean_pg_conn, schema, step_job_id, detail_extra={"version": 2})
        suffix = "decisions" if route_kind == "run-decisions" else "trace"
        path = f"/runs/{run_id}/{suffix}"

    router = create_router(runs_pool, schema=schema, workflow_app=workflow_app)
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 500
    assert response.json() == {"detail": "internal server error"}
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_malformed_cursor_is_a_client_error_on_every_paged_route(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        metadata={"flow_id": str(run_id), "workflow": "wf_cursor"},
    )
    router = create_router(runs_pool, schema=schema)
    paths = (
        "/runs?cursor=not-a-cursor",
        f"/runs/{run_id}/steps?cursor=not-a-cursor",
        f"/runs/{run_id}/trace?cursor=not-a-cursor",
        f"/runs/{run_id}/decisions?cursor=not-a-cursor",
        f"/jobs/{run_id}/children?cursor=not-a-cursor",
        f"/jobs/{run_id}/decisions?cursor=not-a-cursor",
    )
    async with _client(router) as client:
        for path in paths:
            response = await client.get(path)
            assert response.status_code == 400, (path, response.text)
            assert "cursor" in str(response.json()["detail"])
            assert response.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_oversized_decision_cursor_is_a_client_error(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        metadata={"flow_id": str(run_id), "workflow": "wf_cursor"},
    )
    cursor = "1970-01-01T00:00:00+00:00|" + "9" * 5000
    router = create_router(runs_pool, schema=schema)
    async with _client(router) as client:
        for path in (
            f"/runs/{run_id}/decisions",
            f"/jobs/{run_id}/decisions",
        ):
            response = await client.get(path, params={"cursor": cursor})
            assert response.status_code == 400, (path, response.text)
            assert "cursor" in str(response.json()["detail"])
            assert response.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_utc_overflow_cursor_is_a_client_error_on_every_timestamp_paged_route(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    run_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        metadata={"flow_id": str(run_id), "workflow": "wf_cursor"},
    )
    overflow = "9999-12-31T23:59:59-05:00"
    router = create_router(runs_pool, schema=schema)
    async with _client(router) as client:
        for path, cursor in (
            (f"/runs/{run_id}/trace", f"{overflow}|event"),
            (f"/runs/{run_id}/decisions", f"{overflow}|1"),
            (f"/runs/{run_id}/forks", f"{overflow}|{run_id}"),
            (f"/jobs/{run_id}/decisions", f"{overflow}|1"),
        ):
            response = await client.get(path, params={"cursor": cursor})
            assert response.status_code == 400, (path, response.text)
            assert "cursor" in str(response.json()["detail"])
            assert response.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_nul_byte_trace_cursor_is_a_client_error(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A trace cursor whose sort key carries a NUL byte answers 400 instead of
    reaching asyncpg's text parameter bind and returning 500."""
    schema = module_pg_schema.schema_name
    run_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        metadata={"flow_id": str(run_id), "workflow": "wf_cursor"},
    )
    router = create_router(runs_pool, schema=schema)
    async with _client(router) as client:
        response = await client.get(
            f"/runs/{run_id}/trace",
            params={"cursor": "2026-01-01T00:00:00+00:00|a\x00b"},
        )
    assert response.status_code == 400, (response.status_code, response.text)
    assert "cursor" in str(response.json()["detail"])
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.integration
async def test_closed_taskq_client_degrades_to_503(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    client = TaskQ(
        dsn=module_pg_schema.pg_dsn,
        schema=schema,
        enable_redis=False,
    )
    await client.open()
    try:
        router = create_router(client=client)
        async with _client(router) as http:
            first = await http.get("/runs")
            assert first.status_code == 200
            await client.close()
            for path in ("/runs", f"/jobs/{new_job_id()}/tree"):
                with structlog.testing.capture_logs() as logs:
                    response = await http.get(path)
                assert response.status_code == 503
                assert response.json() == {"detail": "postgres_unavailable"}
                assert response.headers["retry-after"] == "2"
                assert response.headers["cache-control"] == "no-store"
                outage_logs = [
                    entry for entry in logs if entry.get("event") == "runs-postgres-unavailable"
                ]
                assert outage_logs, logs
                assert outage_logs[0]["log_level"] == "warning"
                assert outage_logs[0]["reason"] == "client_closed"
                assert outage_logs[0]["error_type"] == "AdminPoolUnavailableError"
    finally:
        await client.close()


@pytest.mark.integration
async def test_resolve_pg_pool_serves_live_requests_with_no_store(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    router = create_router(resolve_pg_pool=lambda: runs_pool, schema=schema)
    async with _client(router) as client:
        response = await client.get("/runs")

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"items": [], "next_cursor": None, "truncated": False}


@pytest.mark.integration
async def test_trace_and_decision_routes_expose_decisions_possibly_pruned(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    workflow_app, run_id = await _run_review_workflow(runs_pool, schema)
    router = create_router(runs_pool, schema=schema, workflow_app=workflow_app)
    async with _client(router) as client:
        steps_resp = await client.get(f"/runs/{run_id}/steps")
        assert steps_resp.status_code == 200, steps_resp.text
        node_job_id = steps_resp.json()["items"][0]["job_id"]

        for path in (
            f"/runs/{run_id}/trace",
            f"/runs/{run_id}/decisions",
            f"/jobs/{node_job_id}/decisions",
        ):
            before = await client.get(path)
            assert before.status_code == 200, (path, before.text)
            assert before.json()["decisions_possibly_pruned"] is False, path

        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".job_events_prune_state '  # noqa: S608  # Why: schema is fixture-derived.
            "(singleton, pruned_through_id, updated_at) "
            "VALUES (true, 1, now() + interval '1 minute') "
            "ON CONFLICT (singleton) DO UPDATE "
            "SET pruned_through_id = EXCLUDED.pruned_through_id, "
            "    updated_at = EXCLUDED.updated_at"
        )
        for path in (
            f"/runs/{run_id}/trace",
            f"/runs/{run_id}/decisions",
            f"/jobs/{node_job_id}/decisions",
        ):
            after = await client.get(path)
            assert after.status_code == 200, (path, after.text)
            assert after.json()["decisions_possibly_pruned"] is True, path

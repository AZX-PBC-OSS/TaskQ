"""HTTP run-diff and step-diff route tests over real PostgreSQL."""

from __future__ import annotations

from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import asyncpg
from fastapi import Request
from pydantic import BaseModel

from taskq._ids import new_job_id, new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.runs import create_router
from taskq.workflows import (
    FlowRunner,
    Promise,
    RunReviewer,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    step,
)
from tests.web_runs._fixtures import asgi_client as _client
from tests.web_runs._fixtures import seed_job

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_CANARY_SECRET = "sk-httpdiffcanary12345"
_CUSTOM_TOKEN = "HTTP_DIFF_TOKEN"


class DiffStage(BaseModel):
    n: int
    note: str = ""


def _suffix() -> str:
    return new_uuid().hex[-12:]


def _mask_custom(text: str) -> str:
    return text.replace(_CUSTOM_TOKEN, "[custom]")


async def _diff_entry(ctx: StepContext) -> DiffStage:
    raw = ctx.input
    payload: dict[str, object] = raw if isinstance(raw, dict) else {}
    return DiffStage(
        n=int(payload.get("factor", 2)),
        note=f"{payload.get('doc_id', 'missing')}:{_CUSTOM_TOKEN}:{payload.get('secret', '')}",
    )


async def _diff_middle(ctx: StepContext, previous: DiffStage) -> DiffStage:
    _ = ctx
    return DiffStage(n=previous.n + 1, note=previous.note)


async def _diff_tail(ctx: StepContext, previous: DiffStage) -> DiffStage:
    _ = ctx
    return DiffStage(n=previous.n * 2, note=previous.note)


async def _map_source(ctx: StepContext) -> list[DiffStage]:
    raw = ctx.input
    payload: dict[str, object] = raw if isinstance(raw, dict) else {}
    factor = int(payload.get("factor", 2))
    return [
        DiffStage(n=factor, note=f"item-0:{factor}"),
        DiffStage(n=factor + 1, note=f"item-1:{factor}"),
    ]


async def _map_item(ctx: StepContext, item: DiffStage) -> DiffStage:
    _ = ctx
    return DiffStage(n=item.n + 1, note=item.note)


async def _map_total(ctx: StepContext, items: list[DiffStage]) -> DiffStage:
    _ = ctx
    return DiffStage(n=sum(item.n for item in items), note="total")


def _diff_app() -> tuple[WorkflowApp, str, str]:
    app = WorkflowApp()
    pipeline_name = f"wf_http_diff_{_suffix()}"
    map_name = f"wf_http_diff_map_{_suffix()}"

    @app.workflow(pipeline_name, redact=_mask_custom)
    def _pipeline() -> Promise[DiffStage]:
        entry = step(_diff_entry, key="entry")
        middle = step(_diff_middle, entry, key="middle")
        return build(step(_diff_tail, middle, key="tail"))

    @app.workflow(map_name, redact=_mask_custom)
    def _mapped() -> Promise[DiffStage]:
        media = step(_map_source, key="media")
        mapped = map_source(media, _map_item)
        return build(step(_map_total, mapped, key="total"))

    return app, pipeline_name, map_name


async def _run_terminal(
    app: WorkflowApp,
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    *,
    flow_input: object,
) -> UUID:
    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id


async def test_diff_runs_and_step_diff_are_redacted_and_authorized(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    source_id = await _run_terminal(
        app,
        pipeline_name,
        runs_pool,
        schema,
        flow_input={
            "doc_id": "doc-a",
            "factor": 2,
            "secret": _CANARY_SECRET,
        },
    )
    runner = FlowRunner(app.get(pipeline_name), runs_pool, schema)
    fork = await runner.fork_run(
        source_id,
        overrides={"middle": DiffStage(n=10, note="override")},
    )
    assert fork.claim.created
    assert await runner.drive(fork.claim.flow_id) == "terminal"
    fork_id = fork.claim.flow_id

    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        calls.append((run_id, action))
        return True

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        diff = await client.get(
            f"/runs/{source_id}/diff/{fork_id}",
            params=[("value_target", "entry"), ("value_target", "middle")],
        )
        step_diff = await client.get(f"/runs/{source_id}/diff/{fork_id}/steps/tail")

    assert diff.status_code == 200, diff.text
    assert diff.headers["cache-control"] == "no-store"
    steps = {item["step_key"]: item for item in diff.json()["steps"]}
    assert steps["entry"]["structural_status"] == "unchanged_seeded"
    assert steps["entry"]["value_status"] == "seeded_identical"
    assert steps["middle"]["structural_status"] == "overridden"
    assert steps["middle"]["value_status"] == "different"
    # The step-diff route serves the same redacted I/O views as the step I/O
    # route, so it authorizes "read_io" alongside "diff" on both runs.
    assert set(calls) == {
        (source_id, "diff"),
        (fork_id, "diff"),
        (source_id, "read_io"),
        (fork_id, "read_io"),
    }

    assert step_diff.status_code == 200, step_diff.text
    assert step_diff.headers["cache-control"] == "no-store"
    step_body = step_diff.json()
    assert step_body["target"] == {
        "step_key": "tail",
        "map_index": None,
        "iteration": None,
    }
    assert step_body["a"] is not None and step_body["b"] is not None
    assert step_body["ops"]
    assert step_body["truncated"] is False
    assert _CANARY_SECRET not in step_diff.text
    assert _CUSTOM_TOKEN not in step_diff.text
    assert "[custom]" in step_diff.text


async def test_diff_step_redacts_error_messages_in_views_and_operations(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app = WorkflowApp()

    def _append_custom_marker(text: str) -> str:
        return text + " [custom]"

    @app.workflow("wf_diff_error", redact=_append_custom_marker)
    def _failing_flow() -> Promise[DiffStage]:
        return build(step(_diff_entry, key="entry"))

    run_a, run_b = new_job_id(), new_job_id()
    for run_id, note in ((run_a, "left"), (run_b, "right")):
        await seed_job(
            clean_pg_conn,
            schema,
            run_id,
            step_key="__flow__",
            status="failed",
            metadata={"flow_id": str(run_id), "workflow": "wf_diff_error"},
        )
        step_id = new_job_id()
        await seed_job(
            clean_pg_conn,
            schema,
            step_id,
            step_key="boom",
            status="failed",
            metadata={"flow_id": str(run_id)},
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET error_class = $1, error_message = $2 WHERE id = $3',  # noqa: S608  # Why: the schema is fixture-validated; every caller value is bound.
            "RuntimeError",
            f"{note} failed with password=hunter2 [custom]",
            step_id,
        )

    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        response = await client.get(f"/runs/{run_a}/diff/{run_b}/steps/boom")

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert "hunter2" not in response.text
    body = response.json()
    assert body["a"]["error_message"].count("[custom]") == 1
    assert body["b"]["error_message"].count("[custom]") == 1
    error_ops = [op for op in body["ops"] if op["path"] == "$.error_message"]
    assert len(error_ops) == 1
    assert "***" in error_ops[0]["a_value"]
    assert "***" in error_ops[0]["b_value"]
    assert error_ops[0]["a_value"].count("[custom]") == 1
    assert error_ops[0]["b_value"].count("[custom]") == 1


async def test_diff_step_withholds_denied_cache_provenance(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source_run, run_a, run_b = (new_job_id() for _ in range(3))
    await seed_job(
        clean_pg_conn,
        schema,
        source_run,
        step_key="__flow__",
        metadata={"flow_id": str(source_run), "workflow": "wf_diff_cache"},
    )
    for run_id in (run_a, run_b):
        await seed_job(
            clean_pg_conn,
            schema,
            run_id,
            step_key="__flow__",
            metadata={"flow_id": str(run_id), "workflow": "wf_diff_cache"},
        )
        await seed_job(
            clean_pg_conn,
            schema,
            new_job_id(),
            step_key="cached",
            metadata={
                "flow_id": str(run_id),
                "wf_cache_hit": {
                    "address": "cache-address",
                    "run_id": str(source_run),
                    "stored_at": "2026-01-01T00:00:00+00:00",
                },
            },
        )

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != source_run

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(f"/runs/{run_a}/diff/{run_b}/steps/cached")

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert str(source_run) not in response.text
    body = response.json()
    assert body["a"]["cache_provenance_incomplete"] is True
    assert body["b"]["cache_provenance_incomplete"] is True


async def test_diff_step_addresses_map_children_by_index(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, _, map_name = _diff_app()
    run_a = await _run_terminal(app, map_name, runs_pool, schema, flow_input={"factor": 2})
    run_b = await _run_terminal(app, map_name, runs_pool, schema, flow_input={"factor": 5})
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        response = await client.get(
            f"/runs/{run_a}/diff/{run_b}/steps/media.item",
            params={"map_index": 1},
        )

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert body["target"] == {
        "step_key": "media.item",
        "map_index": 1,
        "iteration": None,
    }
    assert body["a"] is not None and body["b"] is not None
    assert body["a"]["map_index"] == 1
    assert body["b"]["map_index"] == 1


@pytest.mark.parametrize(
    ("path_kind", "denied_side"),
    [
        pytest.param("diff", "a", id="diff-a"),
        pytest.param("diff", "b", id="diff-b"),
        pytest.param("step", "a", id="step-a"),
        pytest.param("step", "b", id="step-b"),
    ],
)
async def test_diff_routes_fail_closed_when_either_run_is_denied(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    path_kind: str,
    denied_side: str,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_a = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )
    run_b = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-b", "factor": 3}
    )
    denied_id = run_a if denied_side == "a" else run_b
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        calls.append((run_id, action))
        return run_id != denied_id

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        authorize_run=_authorize_run,
    )
    path = (
        f"/runs/{run_a}/diff/{run_b}"
        if path_kind == "diff"
        else f"/runs/{run_a}/diff/{run_b}/steps/tail"
    )
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 403, response.text
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"detail": "not authorized"}
    assert str(denied_id) not in response.text
    expected_actions = {"diff", "read_io"} if path_kind == "step" else {"diff"}
    assert set(calls) == {
        (run_id, action) for run_id in (run_a, run_b) for action in expected_actions
    }


async def test_diff_routes_return_404_for_missing_runs_or_steps(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_id = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )
    missing_run = new_job_id()
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        missing_diff = await client.get(f"/runs/{run_id}/diff/{missing_run}")
        missing_step = await client.get(f"/runs/{run_id}/diff/{run_id}/steps/does-not-exist")

    assert missing_diff.status_code == 404
    assert missing_diff.headers["cache-control"] == "no-store"
    assert missing_step.status_code == 404
    assert missing_step.headers["cache-control"] == "no-store"


async def test_step_diff_stays_denied_for_legacy_read_io_denying_hooks(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A legacy default-allow hook that denied ``read_io`` keeps denying it.

    Hosts wrote ``return action != "read_io"`` against the old action set;
    upgrading must not silently expose the redacted step I/O the hook was
    written to withhold, so the step-diff route requires both ``diff`` and
    ``read_io`` on both runs.
    """
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_id = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )

    async def _legacy_default_allow(request: Request, run_id: UUID, action: str) -> bool:
        _ = request, run_id
        return action != "read_io"

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        authorize_run=_legacy_default_allow,
    )
    async with _client(router) as client:
        metadata_diff = await client.get(f"/runs/{run_id}/diff/{run_id}")
        step_diff = await client.get(f"/runs/{run_id}/diff/{run_id}/steps/tail")

    assert metadata_diff.status_code == 200, metadata_diff.text
    assert step_diff.status_code == 403, step_diff.text
    assert step_diff.json() == {"detail": "not authorized"}


async def test_diff_runs_reports_exact_total_and_truncation_at_the_service_cap(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_id = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        full = await client.get(f"/runs/{run_id}/diff/{run_id}")
        assert full.status_code == 200, full.text
        full_body = full.json()
        # The route serves the service default: an untruncated page with the
        # exact total.
        assert full_body["total_steps"] == len(full_body["steps"])
        assert full_body["truncated"] is False

    reviewer = RunReviewer(runs_pool, schema, workflow_app=app)
    capped = await reviewer.diff_runs(run_id, run_id, max_steps=1)
    assert capped.truncated is True
    assert capped.total_steps == full_body["total_steps"]
    assert len(capped.steps) == 1
    assert capped.steps[0].step_key == full_body["steps"][0]["step_key"]


async def test_step_diff_hydrates_small_upstream_parents_within_total_byte_budget(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_id = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        # The route's aggregate upstream budget (2 MiB) hydrates both parents
        # of "tail" (a tiny pipeline), so the default view is complete.
        bounded = await client.get(f"/runs/{run_id}/diff/{run_id}/steps/tail")
        assert bounded.status_code == 200, bounded.text
        side = bounded.json()["a"]
        hydrated = [
            item for item in side["upstream"] if item.get("omitted_reason") == "budget_exceeded"
        ]
        assert hydrated == [], bounded.text
        assert side["upstream"], "the tiny pipeline must hydrate its parents inline"


async def test_step_diff_omits_upstream_parents_over_a_low_total_byte_budget(
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    app, pipeline_name, _ = _diff_app()
    run_id = await _run_terminal(
        app, pipeline_name, runs_pool, schema, flow_input={"doc_id": "doc-a", "factor": 2}
    )
    # No route knob exists for the aggregate upstream budget, so the low
    # budget is targeted at the route's own module constant — the exact
    # value production forwards to RunReviewer.diff_step.
    from taskq.web import runs as runs_module

    monkeypatch.setattr(runs_module, "_DIFF_UPSTREAM_TOTAL_BYTES", 1)
    router = create_router(runs_pool, schema=schema, workflow_app=app)
    async with _client(router) as client:
        starved = await client.get(f"/runs/{run_id}/diff/{run_id}/steps/tail")
        assert starved.status_code == 200, starved.text
        body = starved.json()
        omitted = [
            item
            for item in body["a"]["upstream"]
            if item.get("omitted_reason") == "budget_exceeded"
        ]
        assert omitted, "a 1-byte budget must omit the upstream parents"
        assert body["truncated"] is True, body
        assert all(item.get("value") is None for item in omitted)

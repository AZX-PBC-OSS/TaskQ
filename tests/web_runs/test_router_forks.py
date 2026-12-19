"""HTTP fork mutation, fork lineage, and idempotency tests over real PostgreSQL."""

# ruff: noqa: S608  # Why: the test schema identifier is fixture-derived and validated; every caller value is $N-bound.

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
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
    StepContext,
    WorkflowApp,
    build,
    map_source,
    step,
)
from taskq.workflows import fork as fork_module
from tests._wf_fixtures import StatementFaultPool
from tests.web_runs._fixtures import asgi_client as _client
from tests.web_runs._fixtures import seed_job

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]


class ForkStage(BaseModel):
    n: int
    note: str = ""


@dataclass(frozen=True)
class _Principal:
    subject: str


def _suffix() -> str:
    return new_uuid().hex[-12:]


def _metadata_of(raw: object) -> dict[str, Any]:
    decoded: object = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


async def _entry(ctx: StepContext) -> ForkStage:
    raw = ctx.input
    payload: dict[str, object] = raw if isinstance(raw, dict) else {}
    return ForkStage(
        n=int(payload.get("factor", 2)),
        note=f"entry:{payload.get('doc_id', 'missing')}",
    )


async def _middle(ctx: StepContext, previous: ForkStage) -> ForkStage:
    _ = ctx
    return ForkStage(n=previous.n + 1, note=previous.note)


async def _tail(ctx: StepContext, previous: ForkStage) -> ForkStage:
    _ = ctx
    return ForkStage(n=previous.n * 2, note=previous.note)


async def _media_items(ctx: StepContext, previous: ForkStage) -> list[ForkStage]:
    _ = ctx
    return [previous, ForkStage(n=previous.n + 10, note="media")]


async def _media_item(ctx: StepContext, item: ForkStage) -> ForkStage:
    _ = ctx
    return ForkStage(n=item.n + 1, note=item.note)


async def _media_total(ctx: StepContext, items: list[ForkStage]) -> ForkStage:
    _ = ctx
    return ForkStage(n=sum(item.n for item in items), note="total")


def _fork_app() -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    name = f"wf_http_fork_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkStage]:
        entry = step(_entry, key="entry")
        middle = step(_middle, entry, key="middle")
        return build(step(_tail, middle, key="tail"))

    return app, name


def _map_app() -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    name = f"wf_http_fork_map_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[ForkStage]:
        entry = step(_entry, key="entry")
        media = step(_media_items, entry, key="media")
        mapped = map_source(media, _media_item)
        return build(step(_media_total, mapped, key="total"))

    return app, name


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


def _principal_auth():
    async def _auth(request: Request) -> object:
        return _Principal(request.headers.get("x-test-principal", "alice"))

    return _auth


def _fork_router(
    pool: asyncpg.Pool,
    schema: str,
    app: WorkflowApp,
    *,
    authorize_run: Any = None,
) -> Any:
    return create_router(
        pool,
        schema=schema,
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_principal_auth(),
        authorize_run=authorize_run,
    )


async def test_http_fork_creation_is_principal_scoped_and_idempotent(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app,
        name,
        runs_pool,
        schema,
        flow_input={"doc_id": "doc-1", "factor": 2},
    )
    router = _fork_router(runs_pool, schema, app)
    raw_key = "http-fork-idempotency-key"
    body = {"overrides": {"middle": {"n": 10, "note": "corrected"}}}
    headers = {"Idempotency-Key": raw_key, "x-test-principal": "alice"}

    async with _client(router) as client:
        created = await client.post(f"/runs/{source_id}/forks", headers=headers, json=body)
        assert created.status_code == 201, created.text
        assert created.headers["cache-control"] == "no-store"
        created_body = created.json()
        fork_id = UUID(created_body["run_id"])
        assert created.headers["location"] == f"/runs/{fork_id}"
        assert created_body["source_run_id"] == str(source_id)
        assert created_body["created"] is True
        assert created_body["overridden_steps"] == ["middle"]
        assert "entry" in created_body["seeded_steps"]
        assert created_body["pending_steps"] == ["tail"]

        retried = await client.post(f"/runs/{source_id}/forks", headers=headers, json=body)
        assert retried.status_code == 200, retried.text
        assert retried.headers["cache-control"] == "no-store"
        assert retried.json()["run_id"] == str(fork_id)
        assert retried.json()["created"] is False

        conflict = await client.post(
            f"/runs/{source_id}/forks",
            headers=headers,
            json={"overrides": {"middle": {"n": 99, "note": "different"}}},
        )
        assert conflict.status_code == 409, conflict.text
        assert conflict.headers["content-type"].startswith("application/problem+json")
        assert conflict.headers["cache-control"] == "no-store"
        problem = conflict.json()
        assert problem["status"] == 409
        assert problem["title"]
        assert problem["detail"]

        bob_created = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": raw_key, "x-test-principal": "bob"},
            json=body,
        )
        assert bob_created.status_code == 201, bob_created.text
        bob_fork_id = UUID(bob_created.json()["run_id"])
        assert bob_fork_id != fork_id

        bob_retried = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": raw_key, "x-test-principal": "bob"},
            json=body,
        )
        assert bob_retried.status_code == 200, bob_retried.text
        assert bob_retried.json()["run_id"] == str(bob_fork_id)

        rejected_principal = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "another-key", "x-test-principal": "alice"},
            json={**body, "principal": "client-supplied"},
        )
        assert rejected_principal.status_code == 422
        assert rejected_principal.headers["cache-control"] == "no-store"

    rows = await clean_pg_conn.fetch(
        f'SELECT id, idempotency_key, metadata::text AS metadata_text FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [fork_id, bob_fork_id],
    )
    assert {row["id"] for row in rows} == {fork_id, bob_fork_id}
    stored_keys = {str(row["idempotency_key"]) for row in rows}
    assert len(stored_keys) == 2
    assert raw_key not in stored_keys
    assert all(raw_key not in str(row["idempotency_key"]) for row in rows)
    assert all(raw_key not in str(row["metadata_text"]) for row in rows)
    metadata_by_id = {row["id"]: _metadata_of(row["metadata_text"]) for row in rows}
    assert metadata_by_id[fork_id]["wf_fork"]["principal"] == "alice"
    assert metadata_by_id[bob_fork_id]["wf_fork"]["principal"] == "bob"
    audit_rows = await clean_pg_conn.fetch(
        f'SELECT principal_subject, action, target_id, detail FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1",
        str(source_id),
    )
    audit_by_fork = {
        str(_metadata_of(row["detail"])["fork_run_id"]): row["principal_subject"]
        for row in audit_rows
    }
    assert audit_by_fork == {str(fork_id): "alice", str(bob_fork_id): "bob"}


async def test_http_fork_idempotency_distinguishes_long_principal_subjects(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app,
        name,
        runs_pool,
        schema,
        flow_input={"doc_id": "doc-1", "factor": 2},
    )
    router = _fork_router(runs_pool, schema, app)
    shared_prefix = "tenant-" + "x" * 600
    body = {"overrides": {"middle": {"n": 10, "note": "corrected"}}}

    async with _client(router) as client:
        first = await client.post(
            f"/runs/{source_id}/forks",
            headers={
                "Idempotency-Key": "shared-key",
                "x-test-principal": f"{shared_prefix}-alice",
            },
            json=body,
        )
        second = await client.post(
            f"/runs/{source_id}/forks",
            headers={
                "Idempotency-Key": "shared-key",
                "x-test-principal": f"{shared_prefix}-bob",
            },
            json=body,
        )

    assert first.status_code == 201, first.text
    assert second.status_code == 201, second.text
    assert second.json()["run_id"] != first.json()["run_id"]


async def test_http_fork_concurrent_identical_requests_create_one_run(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app,
        name,
        runs_pool,
        schema,
        flow_input={"doc_id": "doc-1", "factor": 2},
    )
    router = _fork_router(runs_pool, schema, app)
    headers = {"Idempotency-Key": "concurrent-retry", "x-test-principal": "alice"}
    body = {"overrides": {"middle": {"n": 10, "note": "corrected"}}}

    async with _client(router) as client:
        responses = await asyncio.gather(
            *(client.post(f"/runs/{source_id}/forks", headers=headers, json=body) for _ in range(2))
        )

    assert sorted(response.status_code for response in responses) == [200, 201]
    assert len({response.json()["run_id"] for response in responses}) == 1
    fork_count = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__' "
            "AND metadata->'wf_fork'->>'forked_from_run_id' = $1",
            str(source_id),
        )
    )
    assert fork_count == 1


@pytest.mark.parametrize(
    ("changed_field", "changed_value"),
    [
        pytest.param("reason", "different reason", id="reason"),
        pytest.param("max_active_runs", 2, id="max-active-runs"),
    ],
)
async def test_http_fork_rejects_key_reuse_with_changed_request_options(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    changed_field: str,
    changed_value: object,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app,
        name,
        runs_pool,
        schema,
        flow_input={"doc_id": "doc-1", "factor": 2},
    )
    router = _fork_router(runs_pool, schema, app)
    body = {
        "overrides": {"middle": {"n": 10, "note": "corrected"}},
        "reason": "original reason",
        "max_active_runs": 1,
    }
    headers = {"Idempotency-Key": "changed-request-options", "x-test-principal": "alice"}

    async with _client(router) as client:
        created = await client.post(f"/runs/{source_id}/forks", headers=headers, json=body)
        assert created.status_code == 201, created.text
        conflict = await client.post(
            f"/runs/{source_id}/forks",
            headers=headers,
            json={**body, changed_field: changed_value},
        )

    assert conflict.status_code == 409, conflict.text
    assert conflict.headers["content-type"].startswith("application/problem+json")
    assert conflict.headers["cache-control"] == "no-store"
    assert conflict.json()["status"] == 409


@pytest.mark.parametrize(
    ("replacement_input", "expected_result"),
    [
        pytest.param(
            {"doc_id": "doc-b", "factor": 5},
            {"n": 12, "note": "entry:doc-b"},
            id="object",
        ),
        pytest.param(None, {"n": 6, "note": "entry:missing"}, id="explicit-null"),
    ],
)
async def test_http_fork_input_replacement_drives_to_terminal(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    replacement_input: object,
    expected_result: dict[str, object],
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app,
        name,
        runs_pool,
        schema,
        flow_input={"doc_id": "doc-a", "factor": 2},
    )
    router = _fork_router(runs_pool, schema, app)
    async with _client(router) as client:
        created = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "input-replacement", "x-test-principal": "alice"},
            json={"input": replacement_input},
        )
    assert created.status_code == 201, created.text
    fork_id = UUID(created.json()["run_id"])
    runner = FlowRunner(app.get(name), runs_pool, schema)
    assert await runner.drive(fork_id) == "terminal"
    assert await runner.result(fork_id) == expected_result
    source_result = await clean_pg_conn.fetchval(
        f'SELECT result FROM "{schema}".jobs WHERE id = $1', source_id
    )
    assert source_result is None
    source_tail = await clean_pg_conn.fetchval(
        f"SELECT result FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key = 'tail'",
        source_id,
    )
    assert _metadata_of(source_tail).get("value") == {"n": 6, "note": "entry:doc-a"}


@pytest.mark.parametrize(
    ("case", "expected_status", "expected_text"),
    [
        pytest.param("missing-source", 404, "not found"),
        pytest.param("non-terminal", 409, "terminal status"),
        pytest.param("workflow-mismatch", 422, "cannot be resolved"),
        pytest.param("override-validation", 422, "declared return type"),
        pytest.param("source-state", 409, "prerequisites"),
        pytest.param("unsupported-target", 422, "unsupported fork target"),
    ],
)
async def test_http_fork_maps_typed_engine_errors(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    case: str,
    expected_status: int,
    expected_text: str,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    router_app = app
    body: dict[str, object] = {"overrides": {"middle": {"n": 4, "note": "ok"}}}
    run_id: UUID | None = None

    if case == "missing-source":
        run_id = new_job_id()
    elif case == "non-terminal":
        runner = FlowRunner(app.get(name), runs_pool, schema)
        claim = await runner.create_flow(input={"doc_id": "doc-1", "factor": 2})
        run_id = claim.flow_id
    elif case == "workflow-mismatch":
        run_id = await _run_terminal(
            app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
        )
        router_app = WorkflowApp()
    elif case == "override-validation":
        run_id = await _run_terminal(
            app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
        )
        body = {"overrides": {"middle": {"n": "not-an-int"}}}
    elif case == "source-state":
        run_id = await _run_terminal(
            app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET result = NULL '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'entry'",
            run_id,
        )
        body = {"from_steps": ["middle"]}
    elif case == "unsupported-target":
        app, name = _map_app()
        router_app = app
        run_id = await _run_terminal(
            app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
        )
        body = {"from_steps": ["media.join"]}
    assert run_id is not None

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=router_app,
        allow_forks=True,
        auth_dependency=_principal_auth(),
    )
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{run_id}/forks",
            headers={"Idempotency-Key": f"error-{case}", "x-test-principal": "alice"},
            json=body,
        )

    assert response.status_code == expected_status, response.text
    assert response.headers["cache-control"] == "no-store"
    assert expected_text in response.json()["detail"]
    if expected_status == 409:
        assert response.headers["content-type"].startswith("application/problem+json")
        assert response.json()["status"] == 409
    roots_after = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots_after == roots_before


async def test_http_fork_rejects_cap_above_the_declared_limit_as_a_client_error(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app = WorkflowApp()
    name = f"wf_http_fork_capped_{_suffix()}"

    @app.workflow(name, max_active_runs=1)
    def _flow() -> Promise[ForkStage]:
        entry = step(_entry, key="entry")
        middle = step(_middle, entry, key="middle")
        return build(step(_tail, middle, key="tail"))

    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    router = _fork_router(runs_pool, schema, app)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "cap-above-declared", "x-test-principal": "alice"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}, "max_active_runs": 2},
        )

    assert response.status_code == 422, response.text
    assert "only tighten" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("field", ["priority", "max_active_runs"])
async def test_http_fork_rejects_boolean_run_options_as_client_errors(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    field: str,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    router = _fork_router(runs_pool, schema, app)
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )

    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "boolean-run-option", "x-test-principal": "alice"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}, field: True},
        )

    assert response.status_code == 422, response.text
    assert response.headers["cache-control"] == "no-store"
    roots_after = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots_after == roots_before


async def test_http_fork_workflow_builder_value_error_is_not_a_client_refusal(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )

    class BrokenWorkflowApp:
        def has(self, workflow_name: str) -> bool:
            return workflow_name == name

        def get(self, workflow_name: str) -> Any:
            raise ValueError(f"workflow compilation failed for tenant-acme: {workflow_name}")

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=BrokenWorkflowApp(),  # type: ignore[arg-type]  # Why: duck-typed app verifies host builder failures cross the server-error boundary.
        allow_forks=True,
        auth_dependency=_principal_auth(),
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "builder-failure", "x-test-principal": "alice"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}},
        )

    assert response.status_code == 500, response.text
    assert response.json() == {"detail": "internal server error"}
    assert "tenant-acme" not in response.text
    refusal_count = await clean_pg_conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".admin_audit '
        "WHERE action = 'workflow.fork' AND target_id = $1",
        str(source_id),
    )
    assert refusal_count == 0


async def test_http_fork_maps_plan_budget_error(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    monkeypatch.setattr(fork_module, "FORK_PLAN_MAX_ROWS", 1)
    router = _fork_router(runs_pool, schema, app)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "plan-budget", "x-test-principal": "alice"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}},
        )

    assert response.status_code == 422, response.text
    assert response.headers["cache-control"] == "no-store"
    assert "budget" in response.json()["detail"]


async def test_http_fork_maps_active_run_backpressure_to_retryable_problem(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    router = _fork_router(runs_pool, schema, app)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "backpressure-key", "x-test-principal": "alice"},
            json={
                "overrides": {"middle": {"n": 4, "note": "ok"}},
                "max_active_runs": 0,
            },
        )

    assert response.status_code == 429, response.text
    assert response.headers["content-type"].startswith("application/problem+json")
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["status"] == 429
    roots_after = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    assert roots_after == roots_before


async def test_http_fork_source_lock_timeout_is_retryable(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    router = create_router(
        runs_pool,
        schema=schema,
        settings={"admin_acquire_timeout": 0.05},
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_principal_auth(),
    )
    async with clean_pg_conn.transaction():
        await clean_pg_conn.fetchval(
            f'SELECT id FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',
            source_id,
        )
        async with _client(router) as client:
            response = await client.post(
                f"/runs/{source_id}/forks",
                headers={"Idempotency-Key": "source-lock-timeout", "x-test-principal": "alice"},
                json={"overrides": {"middle": {"n": 4, "note": "ok"}}},
            )

    # Routine source-row lock contention is the engine's typed, retryable
    # lock refusal served as 504 Problem Details — never a 503 outage.
    assert response.status_code == 504, response.text
    assert response.headers["content-type"].startswith("application/problem+json")
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    problem = response.json()
    assert problem["status"] == 504
    assert "lock timeout" in problem["detail"], problem["detail"]


async def test_http_fork_fails_closed_when_auth_dependency_yields_no_principal_identity(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    roots_before = int(
        await clean_pg_conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    )

    async def _raise_only_auth() -> None:
        # A supported raise-only dependency: it authenticated the caller
        # (no raise) but returns no identity to hash into the run key.
        return None

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_raise_only_auth,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "raise-only-auth"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}},
        )

    assert response.status_code == 403, response.text
    assert "principal identity" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"
    assert (
        int(
            await clean_pg_conn.fetchval(
                f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    ), "a refused fork must create zero rows"


async def test_http_fork_fails_closed_on_a_blank_principal_subject(
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )

    async def _blank_subject_auth() -> object:
        return _Principal("   ")

    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_blank_subject_auth,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "blank-subject"},
            json={"overrides": {"middle": {"n": 4, "note": "ok"}}},
        )

    assert response.status_code == 403, response.text
    assert "principal identity" in response.json()["detail"]


async def test_http_fork_invalid_keyed_admission_input_is_a_client_refusal(
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _KeyedInput(BaseModel):
        tenant: str

    schema = module_pg_schema.schema_name
    suffix = _suffix()
    step_rl = KeyedRateLimitRef.typed(
        _KeyedInput,
        base_name=f"http-step-rl-{suffix}",
        key_fn=lambda payload: payload.tenant,
        capacity=10,
        refill_per_second=10.0,
    )
    app = WorkflowApp()
    name = f"wf_http_fork_keyed_{suffix}"

    @app.workflow(name)
    def _flow() -> Promise[ForkStage]:
        entry = step(_entry, key="entry", rate_limits=(step_rl,))
        middle = step(_middle, entry, key="middle")
        return build(step(_tail, middle, key="tail"))

    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"tenant": "acme", "factor": 2}
    )
    router = _fork_router(runs_pool, schema, app)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "keyed-invalid-input", "x-test-principal": "alice"},
            json={"input": {"unexpected": "missing-tenant"}},
        )

    # An operator payload the keyed refs cannot validate is a 422 client
    # refusal before any write, never an untyped 500 after one.
    assert response.status_code == 422, response.text
    assert "keyed admission" in response.json()["detail"]
    assert "missing-tenant" not in response.text


async def test_forks_listing_paginates_and_omits_denied_children(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source_id = new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        source_id,
        step_key="__flow__",
        metadata={"flow_id": str(source_id), "workflow": "wf_http_forks"},
    )
    child_ids = [new_job_id() for _ in range(5)]
    for index, child_id in enumerate(child_ids):
        await seed_job(
            clean_pg_conn,
            schema,
            child_id,
            step_key="__flow__",
            metadata={
                "flow_id": str(child_id),
                "workflow": "wf_http_forks",
                "wf_fork": {
                    "forked_from_run_id": str(source_id),
                    "overridden_steps": [f"step-{index}"],
                    "from_steps": [],
                    "input_replaced": False,
                    "reason": f"fork {index}",
                },
            },
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET created_at = $2 WHERE id = $1',
            child_id,
            datetime(2026, 1, 1, 0, 0, index, tzinfo=UTC),
        )
    expected_order = list(reversed(child_ids))
    denied = {child_ids[1], child_ids[3]}

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id not in denied

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        first = await client.get(
            f"/runs/{source_id}/forks",
            params={"limit": 2},
        )
        assert first.status_code == 200, first.text
        assert first.headers["cache-control"] == "no-store"
        assert all(str(denied_id) not in first.text for denied_id in denied)
        first_body = first.json()
        cursor = first_body["next_cursor"]
        assert cursor is not None
        assert all(str(denied_id) not in cursor for denied_id in denied)

        second = await client.get(
            f"/runs/{source_id}/forks",
            params={"limit": 2, "cursor": cursor},
        )
        assert second.status_code == 200, second.text
        assert all(str(denied_id) not in second.text for denied_id in denied)

        bad_cursor = await client.get(f"/runs/{source_id}/forks", params={"cursor": "bad-cursor"})
        assert bad_cursor.status_code == 400
        assert bad_cursor.headers["cache-control"] == "no-store"

    seen = [item["run_id"] for item in first_body["items"]] + [
        item["run_id"] for item in second.json()["items"]
    ]
    assert seen == [str(child_id) for child_id in expected_order if child_id not in denied]
    assert first_body["items"][0]["overridden_steps"] == ["step-4"]
    assert first_body["items"][0]["reason"] == "fork 4"


@pytest.mark.parametrize("denied_relation", ["child", "source"])
async def test_runs_collection_filters_fork_lineage_and_withholds_denied_source(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    denied_relation: str,
) -> None:
    schema = module_pg_schema.schema_name
    source_id, allowed_fork, denied_fork = new_job_id(), new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        source_id,
        step_key="__flow__",
        metadata={"flow_id": str(source_id), "workflow": "wf_lineage_filter"},
    )
    for fork_id in (allowed_fork, denied_fork):
        await seed_job(
            clean_pg_conn,
            schema,
            fork_id,
            step_key="__flow__",
            metadata={
                "flow_id": str(fork_id),
                "workflow": "wf_lineage_filter",
                "wf_fork": {"forked_from_run_id": str(source_id)},
            },
        )
    denied_id = denied_fork if denied_relation == "child" else source_id

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != denied_id

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        collection = await client.get("/runs", params={"forked_from_run_id": str(source_id)})
        detail = await client.get(f"/runs/{allowed_fork}")

    assert collection.status_code == 200, collection.text
    assert collection.headers["cache-control"] == "no-store"
    items = collection.json()["items"]
    if denied_relation == "child":
        assert [item["run_id"] for item in items] == [str(allowed_fork)]
        assert str(denied_fork) not in collection.text
        assert items[0]["forked_from_run_id"] == str(source_id)
        assert items[0]["family_links_incomplete"] is False
        assert detail.status_code == 200, detail.text
        assert detail.json()["forked_from_run_id"] == str(source_id)
        assert detail.json()["family_links_incomplete"] is False
    else:
        assert {item["run_id"] for item in items} == {
            str(allowed_fork),
            str(denied_fork),
        }
        assert str(source_id) not in collection.text
        assert all(item["forked_from_run_id"] is None for item in items)
        assert all(item["family_links_incomplete"] is True for item in items)
        assert detail.status_code == 200, detail.text
        assert str(source_id) not in detail.text
        assert detail.json()["forked_from_run_id"] is None
        assert detail.json()["family_links_incomplete"] is True


async def test_fork_post_reads_body_only_after_gates_and_bounds_it(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The fork POST body is read after the gates and inside the byte limit.

    Authentication and the fork gate pass first; the body is then refused
    with 415 for a non-JSON Content-Type, 413 past the configured byte
    limit, and a sanitized 422 for malformed JSON — none of which echo the
    rejected input or reach the database.
    """
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    router = create_router(
        runs_pool,
        schema=schema,
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_principal_auth(),
        max_fork_body_bytes=64,
    )
    headers = {"Idempotency-Key": "body-boundary-key", "x-test-principal": "alice"}
    async with _client(router) as client:
        wrong_type = await client.post(
            f"/runs/{source_id}/forks",
            headers={**headers, "Content-Type": "text/plain"},
            content=b"not json",
        )
        assert wrong_type.status_code == 415, wrong_type.text
        assert wrong_type.headers["cache-control"] == "no-store"

        oversized = await client.post(
            f"/runs/{source_id}/forks",
            headers={**headers, "Content-Type": "application/json"},
            content=b'{"overrides": {"middle": "' + b"x" * 128 + b'"}}',
        )
        assert oversized.status_code == 413, oversized.text
        # The runs envelope is a plain string detail; the shared helper's
        # structured form (with the byte figure) is the enqueue surface's
        # envelope, not this one's.
        assert oversized.json()["detail"] == "request body exceeds the configured limit"

        malformed = await client.post(
            f"/runs/{source_id}/forks",
            headers={**headers, "Content-Type": "application/json"},
            content=b"{malformed-json",
        )
        assert malformed.status_code == 422, malformed.text
        assert malformed.headers["cache-control"] == "no-store"
        assert "input" not in malformed.text
        assert "malformed-json" not in malformed.text

        non_object = await client.post(
            f"/runs/{source_id}/forks",
            headers={**headers, "Content-Type": "application/json"},
            content=b"[1, 2, 3]",
        )
        assert non_object.status_code == 422, non_object.text
        assert "input" not in non_object.text


async def test_fork_post_answers_504_when_the_write_transaction_times_out(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    _ = clean_pg_conn
    schema = module_pg_schema.schema_name
    app, name = _fork_app()
    source_id = await _run_terminal(
        app, name, runs_pool, schema, flow_input={"doc_id": "doc-1", "factor": 2}
    )
    from taskq.workflows._sql_fork import fork_sql

    fault_pool = StatementFaultPool(
        runs_pool,
        fault_statement=fork_sql(schema).source_root_lock,
        fault=asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
    )
    router = create_router(
        fault_pool,
        schema=schema,
        workflow_app=app,
        allow_forks=True,
        auth_dependency=_principal_auth(),
    )
    async with _client(router) as client:
        timed_out = await client.post(
            f"/runs/{source_id}/forks",
            headers={"Idempotency-Key": "timeout-key", "x-test-principal": "alice"},
            json={"overrides": {"middle": {"n": 10, "note": "corrected"}}},
        )

    assert timed_out.status_code == 504, timed_out.text
    assert timed_out.headers["content-type"].startswith("application/problem+json")
    assert timed_out.headers["retry-after"] == "2"
    assert timed_out.headers["cache-control"] == "no-store"
    problem = timed_out.json()
    assert problem["status"] == 504
    assert problem["title"]
    assert problem["detail"]
    roots = await clean_pg_conn.fetchval(
        f"SELECT count(*) FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
    )
    assert roots == 1, "the timed-out fork must leave zero committed rows"

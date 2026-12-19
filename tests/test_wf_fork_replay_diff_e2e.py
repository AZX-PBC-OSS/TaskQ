# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""Assembled end-to-end proof for workflow fork, replay, lineage, and run diff.

One real multi-step workflow exercises fan-out/join, ``route()``, a warm
step-cache entry, decision redaction, and a canary secret across the built-in
redaction chain and a workflow ``redact=`` hook. HTTP fork creation, principal
scoped idempotency, RFC 9457 conflicts, CSRF-protected Admin fork creation,
real ``FlowRunner`` worker replay, ``RunReviewer`` lineage and diff reads, the
standalone runs JSON router, and the Admin UI all run over the same PostgreSQL
rows.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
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

from taskq.migrate import apply_pending
from taskq.settings import TaskQSettings
from taskq.testing.pg import seed_actors
from taskq.web.admin import create_router as create_admin_router
from taskq.web.admin import setup_admin_state
from taskq.web.runs import create_router as create_runs_router
from taskq.workflows import (
    FlowRunner,
    Promise,
    RouteArm,
    RunReviewer,
    StepContext,
    StepTarget,
    WorkflowApp,
    build,
    map_source,
    route,
    step,
)

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_CANARY_SECRET = "sk-live-canary-1234567890"
_CUSTOM_TOKEN = "E2E_CUSTOM_TOKEN"
_WORKFLOW_NAME = "wf_fork_replay_diff_e2e"
_E2E_AUTH_HEADER = "X-E2E-Principal"
_OPERATOR = "e2e-operator"
_BOB = "e2e-bob"
_INTRUDER = "e2e-intruder"
_HTTP_FORK_KEY = "e2e-http-fork-key"
_HTTP_REASON = "replay with the recorded score"
_ADMIN_REASON = "operator correction"

_CALLS: dict[str, int] = {}


class Ingest(BaseModel):
    doc_id: str
    secret: str


class Stage(BaseModel):
    doc_id: str
    note: str


class ImageItem(BaseModel):
    doc_id: str


class AudioItem(BaseModel):
    doc_id: str


class BatchItem(BaseModel):
    value: str


class ImageResult(BaseModel):
    doc_id: str
    ocr: str


class AudioResult(BaseModel):
    doc_id: str
    transcript: str


class BatchResult(BaseModel):
    value: str
    note: str


class Score(BaseModel):
    n: int
    note: str


class Summary(BaseModel):
    total: int
    note: str


def _mask_custom(text: str) -> str:
    return text.replace(_CUSTOM_TOKEN, "[custom]")


def _bump(name: str) -> None:
    _CALLS[name] = _CALLS.get(name, 0) + 1


async def _ingest(ctx: StepContext) -> Stage:
    _bump("ingest")
    raw = ctx.input
    payload: dict[str, object] = raw if isinstance(raw, dict) else {}
    doc_id = str(payload.get("doc_id", "missing"))
    secret = str(payload.get("secret", ""))
    await ctx.record_decision(
        "ingest.accepted",
        "accepted",
        reason=f"intake {doc_id} {_CUSTOM_TOKEN} {_CANARY_SECRET}",
        alternatives=["accepted", "rejected"],
        data={"secret": secret, "marker": _CUSTOM_TOKEN},
        correlation_key=f"ingest-{doc_id}",
    )
    return Stage(doc_id=doc_id, note=f"{_CUSTOM_TOKEN}:{doc_id}:{_CANARY_SECRET}")


async def _route_source(ctx: StepContext, stage: Stage) -> list[ImageItem | AudioItem]:
    _bump("route_source")
    _ = ctx
    return [ImageItem(doc_id=stage.doc_id), AudioItem(doc_id=stage.doc_id)]


async def _route_image(ctx: StepContext, item: ImageItem) -> ImageResult:
    _bump("route_image")
    await ctx.record_decision(
        "media.image",
        "processed",
        reason=f"image {item.doc_id} {_CUSTOM_TOKEN} {_CANARY_SECRET}",
        data={"secret": _CANARY_SECRET, "doc_id": item.doc_id},
    )
    return ImageResult(doc_id=item.doc_id, ocr=f"{_CUSTOM_TOKEN}:{item.doc_id}:{_CANARY_SECRET}")


async def _route_audio(ctx: StepContext, item: AudioItem) -> AudioResult:
    _bump("route_audio")
    _ = ctx
    return AudioResult(
        doc_id=item.doc_id,
        transcript=f"{_CUSTOM_TOKEN}:{item.doc_id}:{_CANARY_SECRET}",
    )


async def _map_source(ctx: StepContext, stage: Stage) -> list[BatchItem]:
    _bump("map_source")
    _ = ctx
    return [BatchItem(value=f"{stage.doc_id}-a"), BatchItem(value=f"{stage.doc_id}-b")]


async def _map_item(ctx: StepContext, item: BatchItem) -> BatchResult:
    _bump("map_item")
    _ = ctx
    return BatchResult(value=item.value, note=f"{_CUSTOM_TOKEN}:{item.value}:{_CANARY_SECRET}")


async def _score(ctx: StepContext, routed: list[object], mapped: list[object]) -> Score:
    _bump("score")
    _ = ctx
    return Score(
        n=len(routed) * 10 + len(mapped),
        note=f"score {_CUSTOM_TOKEN} {_CANARY_SECRET}",
    )


async def _cached(ctx: StepContext, score: Score) -> Summary:
    _bump("cached")
    await ctx.record_decision(
        "summary.cached",
        "computed",
        reason=f"summary {score.n} {_CUSTOM_TOKEN} {_CANARY_SECRET}",
        data={"n": score.n, "secret": _CANARY_SECRET},
    )
    return Summary(total=score.n + 10, note=f"summary {_CUSTOM_TOKEN} {_CANARY_SECRET}")


async def _final(ctx: StepContext, summary: Summary) -> Summary:
    _bump("final")
    _ = ctx
    return Summary(total=summary.total + 1, note=f"final {_CUSTOM_TOKEN} {_CANARY_SECRET}")


def _build_workflow_app() -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(_WORKFLOW_NAME, redact=_mask_custom)
    def _flow() -> Promise[object]:
        ingest = step(_ingest, key="ingest")
        media = step(_route_source, ingest, key="media")
        routed = route(
            media,
            {
                ImageItem: RouteArm(body=_route_image),
                AudioItem: RouteArm(body=_route_audio),
            },
        )
        batch_source = step(_map_source, ingest, key="batch")
        mapped = map_source(batch_source, _map_item)
        score = step(_score, routed, mapped, key="score")
        cached = step(_cached, score, key="cached", cache=True, cache_ttl=3600.0)
        return build(step(_final, cached, key="final"))

    return app


@dataclass(frozen=True, slots=True)
class RecordedResponse:
    status_code: int
    headers: dict[str, str]
    text: str
    body: object


@dataclass(frozen=True, slots=True)
class AssembledForkWorld:
    schema: str
    pool: asyncpg.Pool
    workflow_app: WorkflowApp
    app: FastAPI
    source_run_id: UUID
    score_override: dict[str, object]
    http_fork_id: UUID
    bob_fork_id: UUID
    admin_fork_id: UUID
    http_created: RecordedResponse
    http_retried: RecordedResponse
    http_conflict: RecordedResponse
    bob_created: RecordedResponse
    bob_retried: RecordedResponse
    admin_created: RecordedResponse
    calls_after_source: dict[str, int]
    calls_after_http_fork: dict[str, int]
    calls_after_bob_fork: dict[str, int]
    calls_after_admin_fork: dict[str, int]
    cache_count_after_source: int
    source_snapshot_before: tuple[tuple[object, ...], ...]
    source_snapshot_after: tuple[tuple[object, ...], ...]
    authorize_calls: tuple[tuple[UUID, str], ...]
    admin_reason: str
    http_reason: str


async def _authenticate(request: Request) -> str:
    principal = request.headers.get(_E2E_AUTH_HEADER)
    if not principal:
        raise HTTPException(status_code=401, detail="unauthenticated")
    return principal


async def _authorize_list_runs(request: Request) -> bool:
    return request.headers.get(_E2E_AUTH_HEADER) != _INTRUDER


def _build_app(
    pool: asyncpg.Pool,
    schema: str,
    workflow_app: WorkflowApp,
    authorize_calls: list[tuple[UUID, str]],
) -> FastAPI:
    settings = TaskQSettings.load_from_dict(
        {
            "environment": "dev",
            "schema_name": schema,
            "admin_actions_enabled": True,
            "admin_ui_secure_cookies": False,
        }
    )

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        authorize_calls.append((run_id, action))
        return request.headers.get(_E2E_AUTH_HEADER) != _INTRUDER

    app = FastAPI()
    bundle = create_admin_router(
        pool,
        schema=schema,
        settings=settings,
        workflow_app=workflow_app,
        auth_dependency=_authenticate,
    )
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    app.include_router(
        create_runs_router(
            pool,
            schema=schema,
            settings=settings,
            workflow_app=workflow_app,
            allow_forks=True,
            auth_dependency=_authenticate,
            authorize_list_runs=_authorize_list_runs,
            authorize_run=_authorize_run,
        )
    )
    return app


def _client(app: FastAPI, *, principal: str = _OPERATOR) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    return httpx.AsyncClient(
        transport=transport,
        base_url="http://e2e.test",
        headers={_E2E_AUTH_HEADER: principal},
    )


def _record_response(response: httpx.Response) -> RecordedResponse:
    body: object = None
    if response.content:
        try:
            body = response.json()
        except json.JSONDecodeError:
            body = None
    return RecordedResponse(
        status_code=response.status_code,
        headers={key.lower(): value for key, value in response.headers.items()},
        text=response.text,
        body=body,
    )


def _body_dict(response: RecordedResponse) -> dict[str, Any]:
    assert isinstance(response.body, dict), response.text
    return response.body


def _json_object(raw: object) -> dict[str, Any]:
    decoded: object = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


def _assert_no_secrets(payload: object) -> None:
    rendered = payload if isinstance(payload, str) else json.dumps(payload, default=str)
    assert _CANARY_SECRET not in rendered
    assert _CUSTOM_TOKEN not in rendered


async def _snapshot_run(
    pool: asyncpg.Pool, schema: str, flow_id: UUID
) -> tuple[tuple[object, ...], ...]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT id, step_key, map_index, status::text AS status_text, attempt, "
            f"started_at, finished_at, result::text AS result_text, "
            f"metadata::text AS metadata_text, error_class "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
            flow_id,
        )
    return tuple(tuple(row) for row in rows)


async def _step_rows(
    pool: asyncpg.Pool, schema: str, flow_id: UUID
) -> dict[tuple[str, int | None], asyncpg.Record]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT id, step_key, map_index, status::text AS status, attempt, "
            f"started_at, finished_at, result, metadata "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
            "ORDER BY step_key, map_index",
            flow_id,
        )
    return {(str(row["step_key"]), row["map_index"]): row for row in rows}


async def _ledger_keys(pool: asyncpg.Pool, schema: str, flow_id: UUID) -> set[str]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT DISTINCT step_key FROM "{schema}".wf_step_ledger WHERE flow_id = $1',
            flow_id,
        )
    return {str(row["step_key"]) for row in rows}


async def _root_count(pool: asyncpg.Pool, schema: str) -> int:
    async with pool.acquire() as conn:
        value = await conn.fetchval(
            f"SELECT count(*)::int FROM \"{schema}\".jobs WHERE step_key = '__flow__'"
        )
    return int(value)


@pytest_asyncio.fixture(scope="module")
async def assembled_fork_world(pg_dsn: str) -> AsyncIterator[AssembledForkWorld]:
    """Build one completed source run and its forks through production paths.

    The fixture owns its module-private database schema instead of
    ``module_pg_schema`` because the ``test_wf_`` collection hook attaches a
    per-test truncating verifier to that fixture, which would wipe the
    module-scoped assembled rows between tests.
    """
    schema = "taskq"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema)
        await seed_actors(conn, schema)
    finally:
        await conn.close()
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
    try:
        _CALLS.clear()
        workflow_app = _build_workflow_app()
        runner = FlowRunner(workflow_app.get(_WORKFLOW_NAME), pool, schema)
        source_claim = await runner.create_flow(input=Ingest(doc_id="doc-1", secret=_CANARY_SECRET))
        assert source_claim.created
        assert await runner.drive(source_claim.flow_id) == "terminal"
        source_run_id = source_claim.flow_id
        calls_after_source = dict(_CALLS)
        assert calls_after_source["cached"] == 1
        async with pool.acquire() as conn:
            cache_count_after_source = int(
                await conn.fetchval(f'SELECT count(*)::int FROM "{schema}".wf_step_cache')
            )
            score_row = await conn.fetchrow(
                f'SELECT result FROM "{schema}".jobs '
                "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'score'",
                source_run_id,
            )
        assert score_row is not None and isinstance(score_row["result"], str)
        score_raw = _json_object(score_row["result"])
        score_value = score_raw.get("value", score_raw)
        assert isinstance(score_value, dict)
        score_override = dict(score_value)

        source_snapshot_before = await _snapshot_run(pool, schema, source_run_id)
        authorize_calls: list[tuple[UUID, str]] = []
        app = _build_app(pool, schema, workflow_app, authorize_calls)

        async with _client(app) as client:
            created = await client.post(
                f"/runs/{source_run_id}/forks",
                headers={"Idempotency-Key": _HTTP_FORK_KEY},
                json={"overrides": {"score": score_override}, "reason": _HTTP_REASON},
            )
            http_created = _record_response(created)
            if created.status_code != 201:
                raise AssertionError(
                    f"HTTP fork creation failed: {created.status_code} {created.text}"
                )
            http_fork_id = UUID(_body_dict(http_created)["run_id"])

            retried = await client.post(
                f"/runs/{source_run_id}/forks",
                headers={"Idempotency-Key": _HTTP_FORK_KEY},
                json={"overrides": {"score": score_override}, "reason": _HTTP_REASON},
            )
            http_retried = _record_response(retried)

            conflict = await client.post(
                f"/runs/{source_run_id}/forks",
                headers={"Idempotency-Key": _HTTP_FORK_KEY},
                json={
                    "overrides": {"score": {**score_override, "n": int(score_override["n"]) + 1}},
                    "reason": _HTTP_REASON,
                },
            )
            http_conflict = _record_response(conflict)

            bob_created_response = await client.post(
                f"/runs/{source_run_id}/forks",
                headers={"Idempotency-Key": _HTTP_FORK_KEY, _E2E_AUTH_HEADER: _BOB},
                json={"overrides": {"score": score_override}, "reason": _HTTP_REASON},
            )
            bob_created = _record_response(bob_created_response)
            if bob_created_response.status_code != 201:
                raise AssertionError(
                    f"cross-principal HTTP fork failed: {bob_created_response.status_code} "
                    f"{bob_created_response.text}"
                )
            bob_fork_id = UUID(_body_dict(bob_created)["run_id"])

            bob_retried_response = await client.post(
                f"/runs/{source_run_id}/forks",
                headers={"Idempotency-Key": _HTTP_FORK_KEY, _E2E_AUTH_HEADER: _BOB},
                json={"overrides": {"score": score_override}, "reason": _HTTP_REASON},
            )
            bob_retried = _record_response(bob_retried_response)

            source_page = await client.get(f"/workflows/{source_run_id}")
            if source_page.status_code != 200:
                raise AssertionError(f"admin source page failed: {source_page.text[:500]}")
            csrf_token = client.cookies.get("taskq_csrf_token")
            assert csrf_token
            admin_override = {
                "n": int(score_override["n"]) + 500,
                "note": f"admin override {_CUSTOM_TOKEN} {_CANARY_SECRET}",
            }
            admin_response = await client.post(
                f"/api/runs/{source_run_id}/nodes/score/fork",
                data={
                    "csrf_token": csrf_token,
                    "override": json.dumps(admin_override),
                    "reason": _ADMIN_REASON,
                },
            )
            admin_created = _record_response(admin_response)
            if admin_response.status_code != 200:
                raise AssertionError(
                    f"admin fork creation failed: {admin_response.status_code} {admin_response.text}"
                )
            admin_fork_id = UUID(_body_dict(admin_created)["run_id"])

        assert await runner.drive(http_fork_id) == "terminal"
        calls_after_http_fork = dict(_CALLS)
        assert await runner.drive(bob_fork_id) == "terminal"
        calls_after_bob_fork = dict(_CALLS)
        assert await runner.drive(admin_fork_id) == "terminal"
        calls_after_admin_fork = dict(_CALLS)
        source_snapshot_after = await _snapshot_run(pool, schema, source_run_id)
        assert await _root_count(pool, schema) == 4
        assert len(source_snapshot_after) > 0

        yield AssembledForkWorld(
            schema=schema,
            pool=pool,
            workflow_app=workflow_app,
            app=app,
            source_run_id=source_run_id,
            score_override=score_override,
            http_fork_id=http_fork_id,
            bob_fork_id=bob_fork_id,
            admin_fork_id=admin_fork_id,
            http_created=http_created,
            http_retried=http_retried,
            http_conflict=http_conflict,
            bob_created=bob_created,
            bob_retried=bob_retried,
            admin_created=admin_created,
            calls_after_source=calls_after_source,
            calls_after_http_fork=calls_after_http_fork,
            calls_after_bob_fork=calls_after_bob_fork,
            calls_after_admin_fork=calls_after_admin_fork,
            cache_count_after_source=cache_count_after_source,
            source_snapshot_before=source_snapshot_before,
            source_snapshot_after=source_snapshot_after,
            authorize_calls=tuple(authorize_calls),
            admin_reason=_ADMIN_REASON,
            http_reason=_HTTP_REASON,
        )
    finally:
        await pool.close()


@pytest.mark.integration
async def test_http_fork_contract_enforces_idempotency_conflict_isolation_and_bola(
    assembled_fork_world: AssembledForkWorld,
) -> None:
    world = assembled_fork_world
    created = world.http_created
    assert created.status_code == 201
    assert created.headers["cache-control"] == "no-store"
    assert created.headers["location"] == f"/runs/{world.http_fork_id}"
    created_body = _body_dict(created)
    assert created_body["run_id"] == str(world.http_fork_id)
    assert created_body["source_run_id"] == str(world.source_run_id)
    assert created_body["status"] == "running"
    assert created_body["created"] is True
    assert created_body["overridden_steps"] == ["score"]
    assert set(created_body["pending_steps"]) == {"cached", "final"}
    assert {"ingest", "media", "media.join", "batch", "batch.join", "score"} <= set(
        created_body["seeded_steps"]
    )

    retried = world.http_retried
    assert retried.status_code == 200
    assert retried.headers["cache-control"] == "no-store"
    retried_body = _body_dict(retried)
    assert retried_body["run_id"] == str(world.http_fork_id)
    assert retried_body["created"] is False

    conflict = world.http_conflict
    assert conflict.status_code == 409
    assert conflict.headers["cache-control"] == "no-store"
    assert conflict.headers["content-type"].startswith("application/problem+json")
    problem = _body_dict(conflict)
    assert problem["status"] == 409
    assert problem["title"]
    assert problem["detail"]
    assert "type" in problem

    bob_created = world.bob_created
    assert bob_created.status_code == 201
    assert bob_created.headers["cache-control"] == "no-store"
    bob_fork_id = UUID(_body_dict(bob_created)["run_id"])
    assert bob_fork_id == world.bob_fork_id
    assert bob_fork_id != world.http_fork_id
    bob_retried = world.bob_retried
    assert bob_retried.status_code == 200
    assert _body_dict(bob_retried)["run_id"] == str(bob_fork_id)

    async with world.pool.acquire() as conn:
        fork_rows = await conn.fetch(
            f"SELECT id, idempotency_key, metadata::text AS metadata_text "
            f'FROM "{world.schema}".jobs WHERE id = ANY($1::uuid[])',
            [world.http_fork_id, world.bob_fork_id, world.admin_fork_id],
        )
    stored_keys = {str(row["idempotency_key"]) for row in fork_rows if row["idempotency_key"]}
    assert len(stored_keys) == 3
    for row in fork_rows:
        assert _HTTP_FORK_KEY not in str(row["idempotency_key"])
        assert _HTTP_FORK_KEY not in str(row["metadata_text"])

    roots_before = await _root_count(world.pool, world.schema)
    async with _client(world.app, principal=_INTRUDER) as intruder_client:
        bola_fork = await intruder_client.post(
            f"/runs/{world.source_run_id}/forks",
            headers={"Idempotency-Key": "intruder-fork-key"},
            json={"overrides": {"score": world.score_override}},
        )
        bola_forks = await intruder_client.get(f"/runs/{world.source_run_id}/forks")
        bola_diff = await intruder_client.get(
            f"/runs/{world.source_run_id}/diff/{world.http_fork_id}"
        )
    for response in (bola_fork, bola_forks, bola_diff):
        assert response.status_code == 403, response.text
        assert response.headers["cache-control"] == "no-store"
    assert await _root_count(world.pool, world.schema) == roots_before
    assert {(world.source_run_id, "fork")} <= set(world.authorize_calls)


@pytest.mark.integration
async def test_worker_replay_preserves_seeded_prefix_bypasses_warm_cache_and_leaves_source_untouched(
    assembled_fork_world: AssembledForkWorld,
) -> None:
    world = assembled_fork_world
    assert world.cache_count_after_source == 1
    assert world.source_snapshot_before == world.source_snapshot_after

    upstream_bodies = (
        "ingest",
        "route_source",
        "route_image",
        "route_audio",
        "map_source",
        "map_item",
        "score",
    )
    for name in upstream_bodies:
        assert world.calls_after_http_fork[name] == world.calls_after_source[name], name
        assert world.calls_after_bob_fork[name] == world.calls_after_source[name], name
        assert world.calls_after_admin_fork[name] == world.calls_after_source[name], name
    assert world.calls_after_http_fork["cached"] == world.calls_after_source["cached"] + 1
    assert world.calls_after_http_fork["final"] == world.calls_after_source["final"] + 1
    assert world.calls_after_bob_fork["cached"] == world.calls_after_http_fork["cached"] + 1
    assert world.calls_after_bob_fork["final"] == world.calls_after_http_fork["final"] + 1
    assert world.calls_after_admin_fork["cached"] == world.calls_after_bob_fork["cached"] + 1
    assert world.calls_after_admin_fork["final"] == world.calls_after_bob_fork["final"] + 1

    rows = await _step_rows(world.pool, world.schema, world.http_fork_id)
    seeded = ("ingest", "media", "media.join", "batch", "batch.join", "score")
    for step_key in seeded:
        row = rows[(step_key, None)]
        metadata = _json_object(row["metadata"])
        seed = metadata["wf_fork_seed"]
        assert row["status"] == "succeeded", step_key
        assert row["attempt"] == 0, step_key
        assert row["started_at"] is None, step_key
        assert seed["mode"] == ("overridden" if step_key == "score" else "copied"), step_key
        assert "wf_cache_hit" not in metadata, step_key

    async with world.pool.acquire() as conn:
        for step_key in seeded:
            job_id = rows[(step_key, None)]["id"]
            ledger_count = int(
                await conn.fetchval(
                    f'SELECT count(*)::int FROM "{world.schema}".wf_step_ledger WHERE job_id = $1',
                    job_id,
                )
            )
            attempt_count = int(
                await conn.fetchval(
                    f'SELECT count(*)::int FROM "{world.schema}".job_attempts WHERE job_id = $1',
                    job_id,
                )
            )
            assert ledger_count == 0, step_key
            assert attempt_count == 0, step_key
    assert await _ledger_keys(world.pool, world.schema, world.http_fork_id) == {"cached", "final"}

    cached_metadata = _json_object(rows[("cached", None)]["metadata"])
    assert cached_metadata["wf_bypass_cache"] is True
    assert "wf_cache_hit" not in cached_metadata
    assert rows[("cached", None)]["status"] == "succeeded"
    assert rows[("cached", None)]["attempt"] >= 1
    assert _json_object(rows[("final", None)]["metadata"])["wf_bypass_cache"] is True

    admin_rows = await _step_rows(world.pool, world.schema, world.admin_fork_id)
    admin_score = admin_rows[("score", None)]
    assert admin_score["status"] == "succeeded"
    assert admin_score["attempt"] == 0
    assert _json_object(admin_score["metadata"])["wf_fork_seed"]["mode"] == "overridden"
    assert _json_object(admin_rows[("cached", None)]["metadata"])["wf_bypass_cache"] is True
    assert await _ledger_keys(world.pool, world.schema, world.admin_fork_id) == {"cached", "final"}


@pytest.mark.integration
async def test_reviewer_http_and_admin_agree_on_fork_lineage_and_diff_over_same_rows(
    assembled_fork_world: AssembledForkWorld,
) -> None:
    world = assembled_fork_world
    reviewer = RunReviewer(world.pool, world.schema, workflow_app=world.workflow_app)
    expected_ids = {world.http_fork_id, world.bob_fork_id, world.admin_fork_id}

    python_forks = await reviewer.list_forks(world.source_run_id, limit=50)
    assert {link.run_id for link in python_forks.items} == expected_ids
    assert python_forks.next_cursor is None
    for link in python_forks.items:
        assert link.forked_from_run_id == world.source_run_id
        assert link.workflow == _WORKFLOW_NAME
        assert link.status == "succeeded"
        assert link.overridden_steps == ("score",)
        assert link.from_steps == ()
        assert link.input_replaced is False
    reasons = {link.run_id: link.reason for link in python_forks.items}
    assert reasons[world.admin_fork_id] == world.admin_reason
    assert reasons[world.http_fork_id] == world.http_reason
    assert reasons[world.bob_fork_id] == world.http_reason

    filtered_runs = await reviewer.list_runs(
        workflow=_WORKFLOW_NAME, forked_from_run_id=world.source_run_id
    )
    assert {summary.run_id for summary in filtered_runs.items} == expected_ids
    for summary in filtered_runs.items:
        assert summary.forked_from_run_id == world.source_run_id

    async with _client(world.app) as client:
        forks_response = await client.get(f"/runs/{world.source_run_id}/forks")
        assert forks_response.status_code == 200, forks_response.text
        assert forks_response.headers["cache-control"] == "no-store"
        http_forks = forks_response.json()["items"]
        assert {UUID(item["run_id"]) for item in http_forks} == expected_ids
        assert all(
            item["forked_from_run_id"] == str(world.source_run_id)
            and item["status"] == "succeeded"
            and item["overridden_steps"] == ["score"]
            for item in http_forks
        )

        diff_response = await client.get(f"/runs/{world.source_run_id}/diff/{world.admin_fork_id}")
        assert diff_response.status_code == 200, diff_response.text
        assert diff_response.headers["cache-control"] == "no-store"
        diff_body = diff_response.json()

        step_diff_response = await client.get(
            f"/runs/{world.source_run_id}/diff/{world.admin_fork_id}/steps/score"
        )
        assert step_diff_response.status_code == 200, step_diff_response.text
        assert step_diff_response.headers["cache-control"] == "no-store"
        step_diff_body = step_diff_response.json()

        same_value_diff = await client.get(f"/runs/{world.source_run_id}/diff/{world.http_fork_id}")
        assert same_value_diff.status_code == 200, same_value_diff.text

        fork_page = await client.get(f"/workflows/{world.admin_fork_id}")
        assert fork_page.status_code == 200, fork_page.text[:500]
        source_page = await client.get(f"/workflows/{world.source_run_id}")
        assert source_page.status_code == 200, source_page.text[:500]
        admin_diff_page = await client.get(
            f"/workflows/{world.source_run_id}/diff/{world.admin_fork_id}"
        )
        assert admin_diff_page.status_code == 200, admin_diff_page.text[:500]
        admin_step_diff_page = await client.get(
            f"/workflows/{world.source_run_id}/diff/{world.admin_fork_id}",
            params={"step": "score"},
        )
        assert admin_step_diff_page.status_code == 200, admin_step_diff_page.text[:500]

    python_diff = await reviewer.diff_runs(world.source_run_id, world.admin_fork_id)
    assert [(step.step_key, step.map_index) for step in python_diff.steps] == [
        (item["step_key"], item["map_index"]) for item in diff_body["steps"]
    ]
    assert [(step.structural_status, step.value_status) for step in python_diff.steps] == [
        (item["structural_status"], item["value_status"]) for item in diff_body["steps"]
    ]
    diff_by_key = {(item["step_key"], item["map_index"]): item for item in diff_body["steps"]}
    assert diff_by_key[("ingest", None)]["structural_status"] == "unchanged_seeded"
    assert diff_by_key[("ingest", None)]["value_status"] == "seeded_identical"
    assert diff_by_key[("score", None)]["structural_status"] == "overridden"
    assert diff_by_key[("score", None)]["value_status"] == "different"

    same_value_by_key = {
        (item["step_key"], item["map_index"]): item for item in same_value_diff.json()["steps"]
    }
    assert same_value_by_key[("score", None)]["structural_status"] == "overridden"
    assert same_value_by_key[("score", None)]["value_status"] == "equal"

    python_step_diff = await reviewer.diff_step(
        world.source_run_id, world.admin_fork_id, StepTarget.parse("score")
    )
    assert step_diff_body["target"]["step_key"] == "score"
    assert step_diff_body["a"] is not None and step_diff_body["b"] is not None
    assert step_diff_body["truncated"] == python_step_diff.truncated
    assert len(step_diff_body["ops"]) == len(python_step_diff.ops)
    assert [op["path"] for op in step_diff_body["ops"]] == [op.path for op in python_step_diff.ops]
    assert "$.result.n" in [op["path"] for op in step_diff_body["ops"]]
    assert "[custom]" in step_diff_response.text
    _assert_no_secrets(diff_response.text)
    _assert_no_secrets(step_diff_response.text)
    _assert_no_secrets(fork_page.text)
    _assert_no_secrets(source_page.text)
    _assert_no_secrets(admin_diff_page.text)
    _assert_no_secrets(admin_step_diff_page.text)

    source_html = source_page.text
    assert 'data-wf="child-forks"' in source_html
    for fork_id in expected_ids:
        assert f'data-wf-child-fork="{fork_id}"' in source_html
        assert f'href="/workflows/{fork_id}"' in source_html
        assert f'href="/workflows/{world.source_run_id}/diff/{fork_id}"' in source_html

    fork_html = fork_page.text
    assert f"Forked from {world.source_run_id}" in fork_html
    assert f'href="/workflows/{world.source_run_id}"' in fork_html
    assert f'href="/workflows/{world.source_run_id}/diff/{world.admin_fork_id}"' in fork_html
    assert "overridden steps" in fork_html
    assert world.admin_reason in fork_html

    diff_html = admin_diff_page.text
    assert 'data-wf="run-diff-table"' in diff_html
    assert 'data-wf-diff-step="score"' in diff_html
    assert 'data-wf-diff-structural="overridden"' in diff_html
    assert 'data-wf-diff-value="different"' in diff_html
    assert (
        f'href="/workflows/{world.source_run_id}/diff/{world.admin_fork_id}?step=score#step-diff"'
        in diff_html
    )

    step_diff_html = admin_step_diff_page.text
    assert 'data-wf="step-diff"' in step_diff_html
    assert 'id="step-diff"' in step_diff_html
    assert 'data-wf="step-diff-ops"' in step_diff_html
    assert "$.result.n" in step_diff_html
    assert "[custom]" in step_diff_html


@pytest.mark.integration
async def test_admin_fork_action_enforces_csrf_is_audited_and_records_run_forked_decision(
    assembled_fork_world: AssembledForkWorld,
) -> None:
    world = assembled_fork_world
    reviewer = RunReviewer(world.pool, world.schema, workflow_app=world.workflow_app)
    async with world.pool.acquire() as conn:
        audit_rows = await conn.fetch(
            f"SELECT principal_subject, action, target_id, reason, detail "
            f'FROM "{world.schema}".admin_audit '
            "WHERE action = 'workflow.fork' AND target_id = $1 "
            "AND detail->>'fork_run_id' = $2",
            str(world.source_run_id),
            str(world.admin_fork_id),
        )
    assert len(audit_rows) == 1
    audit = audit_rows[0]
    assert audit["principal_subject"] == _OPERATOR
    assert audit["reason"] == world.admin_reason
    audit_detail = _json_object(audit["detail"])
    assert audit_detail["overridden_steps"] == ["score"]
    assert "refused" not in audit_detail

    async with world.pool.acquire() as conn:
        principal_rows = await conn.fetch(
            f"SELECT detail->>'fork_run_id' AS fork_run_id, principal_subject "
            f'FROM "{world.schema}".admin_audit '
            "WHERE action = 'workflow.fork' AND target_id = $1",
            str(world.source_run_id),
        )
    principals = {row["fork_run_id"]: row["principal_subject"] for row in principal_rows}
    assert principals[str(world.http_fork_id)] == _OPERATOR
    assert principals[str(world.bob_fork_id)] == _BOB
    assert principals[str(world.admin_fork_id)] == _OPERATOR

    decisions = await reviewer.list_decisions(world.admin_fork_id)
    forked_events = [item for item in decisions.items if item.name == "run.forked"]
    assert len(forked_events) == 1
    forked = forked_events[0]
    assert forked.origin == "engine"
    assert forked.outcome == "forked"
    assert forked.job_id == world.admin_fork_id
    decision_data = _json_object(forked.data)
    assert decision_data["source_run_id"] == str(world.source_run_id)
    assert decision_data["overridden_steps"] == ["score"]
    assert set(decision_data["pending_steps"]) == {"cached", "final"}
    assert {"ingest", "media", "media.join", "batch", "batch.join", "score"} <= set(
        decision_data["seeded_steps"]
    )

    roots_before = await _root_count(world.pool, world.schema)
    async with world.pool.acquire() as conn:
        audit_before = int(
            await conn.fetchval(
                f'SELECT count(*)::int FROM "{world.schema}".admin_audit '
                "WHERE action = 'workflow.fork'"
            )
        )
    async with _client(world.app) as client:
        page = await client.get(f"/workflows/{world.source_run_id}")
        assert page.status_code == 200
        refused = await client.post(
            f"/api/runs/{world.source_run_id}/nodes/score/fork",
            data={
                "csrf_token": "not-the-csrf-token",
                "override": json.dumps(world.score_override),
                "reason": "csrf refusal",
            },
        )
    assert refused.status_code == 403
    assert "CSRF" in refused.text
    assert await _root_count(world.pool, world.schema) == roots_before
    async with world.pool.acquire() as conn:
        audit_after = int(
            await conn.fetchval(
                f'SELECT count(*)::int FROM "{world.schema}".admin_audit '
                "WHERE action = 'workflow.fork'"
            )
        )
    assert audit_after == audit_before

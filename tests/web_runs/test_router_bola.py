"""Negative BOLA isolation tests for ``taskq.web.runs`` over real PostgreSQL."""

# ruff: noqa: S608  # Why: the test schema identifier is fixture-derived and validated; every caller value is $N-bound.
from __future__ import annotations

import asyncio
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import asyncpg
import structlog.testing
from fastapi import HTTPException, Request

import taskq.web.runs as runs_mod
from taskq._ids import new_job_id
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.runs import create_router
from taskq.workflows import cancel_workflow_run
from tests._wf_fixtures import seed_flow
from tests.web_runs._fixtures import asgi_client as _client
from tests.web_runs._fixtures import seed_decision, seed_job

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]


async def _seed_parent_child_flows(
    conn: asyncpg.Connection, schema: str
) -> tuple[UUID, UUID, UUID]:
    parent, child, parent_node = new_job_id(), new_job_id(), new_job_id()
    await seed_job(
        conn,
        schema,
        parent,
        step_key="__flow__",
        metadata={"flow_id": str(parent), "workflow": "wf_family"},
    )
    await seed_job(
        conn,
        schema,
        child,
        step_key="__flow__",
        metadata={
            "flow_id": str(child),
            "workflow": "wf_family",
            "parent_flow_id": str(parent),
            "parent_node_id": str(parent_node),
            "parent_step_key": "spawn",
        },
    )
    return parent, child, parent_node


@pytest.mark.integration
async def test_runs_collection_hides_denied_runs_and_anchors_on_authorized_item(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    created = [
        await seed_flow(clean_pg_conn, schema, status="pending", workflow="wf_bola")
        for _ in range(5)
    ]
    denied = {created[1], created[3]}
    list_calls: list[str] = []
    run_checks: list[UUID] = []

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        list_calls.append("called")
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> object:
        _ = request
        assert action == "read"
        run_checks.append(run_id)
        if run_id == created[1]:
            return 1
        return run_id != created[3]

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,  # pyright: ignore[reportArgumentType]  # Why: collection filtering must reject truthy non-boolean results.
    )
    async with _client(router) as client:
        seen: list[str] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"workflow": "wf_bola", "limit": 2}
            if cursor is not None:
                params["cursor"] = cursor
            response = await client.get("/runs", params=params)
            assert response.status_code == 200
            assert response.headers["cache-control"] == "no-store"
            for denied_id in denied:
                assert str(denied_id) not in response.text
            body = response.json()
            seen.extend(item["run_id"] for item in body["items"])
            cursor = body["next_cursor"]
            if cursor is None:
                break
            assert cursor not in {str(denied_id) for denied_id in denied}

    expected_order = [str(run_id) for run_id in reversed(created) if run_id not in denied]
    assert seen == expected_order
    assert len(list_calls) == 2
    assert set(run_checks) == set(created)


@pytest.mark.integration
@pytest.mark.parametrize("denied_relation", ["parent", "child"])
async def test_denied_related_flow_id_does_not_leak_through_authorized_run_links(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    denied_relation: str,
) -> None:
    schema = module_pg_schema.schema_name
    parent, child, parent_node = await _seed_parent_child_flows(clean_pg_conn, schema)
    denied = parent if denied_relation == "parent" else child
    allowed = child if denied_relation == "parent" else parent

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != denied

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        detail = await client.get(f"/runs/{allowed}")
        collection = None
        if denied_relation == "parent":
            collection = await client.get("/runs", params={"workflow": "wf_family"})

    assert detail.status_code == 200
    assert detail.headers["cache-control"] == "no-store"
    assert str(allowed) in detail.text
    assert str(denied) not in detail.text
    detail_body = detail.json()
    if denied_relation == "parent":
        assert detail_body["parent_flow_id"] is None
        assert detail_body["parent_node_id"] is None
        assert detail_body["parent_step_key"] is None
        assert str(parent_node) not in detail.text
    else:
        assert detail_body["child_flow_ids"] == []
    assert detail_body["family_links_incomplete"] is True

    if collection is not None:
        assert collection.status_code == 200
        assert collection.headers["cache-control"] == "no-store"
        assert str(allowed) in collection.text
        assert str(denied) not in collection.text
        items = collection.json()["items"]
        item = next(entry for entry in items if entry["run_id"] == str(allowed))
        assert item["parent_flow_id"] is None
        assert item["family_links_incomplete"] is True


@pytest.mark.integration
async def test_denied_cache_source_run_id_does_not_leak_through_step_review(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source_run, current_run, cached_node = (new_job_id() for _ in range(3))
    await seed_job(
        clean_pg_conn,
        schema,
        source_run,
        step_key="__flow__",
        metadata={"flow_id": str(source_run), "workflow": "wf_cached"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        current_run,
        step_key="__flow__",
        metadata={"flow_id": str(current_run), "workflow": "wf_cached"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        cached_node,
        step_key="cached",
        metadata={
            "flow_id": str(current_run),
            "wf_cache_hit": {
                "address": "cache-address",
                "run_id": str(source_run),
                "stored_at": "2026-01-01T00:00:00+00:00",
            },
        },
    )
    await seed_decision(
        clean_pg_conn,
        schema,
        cached_node,
        name="cache.hit",
        outcome="hit",
        origin="engine",
        detail_extra={
            "step_key": "cached",
            "data": {
                "step_key": "cached",
                "address": "cache-address",
                "source_run_id": str(source_run),
                "stored_at": "2026-01-01T00:00:00+00:00",
            },
        },
    )

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != source_run

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    paths = (
        f"/runs/{current_run}/steps",
        f"/runs/{current_run}/steps/cached/io",
        f"/runs/{current_run}/trace",
        f"/runs/{current_run}/decisions",
        f"/jobs/{cached_node}/decisions",
    )
    async with _client(router) as client:
        responses = {path: await client.get(path) for path in paths}

    for response in responses.values():
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "no-store"
    leaks = [path for path, response in responses.items() if str(source_run) in response.text]
    assert leaks == []
    assert responses[paths[0]].json()["items"][0]["cache_provenance_incomplete"] is True
    assert responses[paths[1]].json()["cache_provenance_incomplete"] is True
    trace_decisions = [
        item["decision"]
        for item in responses[paths[2]].json()["items"]
        if item["decision"] is not None
    ]
    assert [item["cache_provenance_incomplete"] for item in trace_decisions] == [True]
    decision_items = responses[paths[3]].json()["items"]
    assert [item["cache_provenance_incomplete"] for item in decision_items] == [True]
    job_decision_items = responses[paths[4]].json()["items"]
    assert [item["cache_provenance_incomplete"] for item in job_decision_items] == [True]

    async def _allow_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        return True

    allowed_router = create_router(runs_pool, schema=schema, authorize_run=_allow_run)
    async with _client(allowed_router) as client:
        allowed_responses = {path: await client.get(path) for path in paths}
    for response in allowed_responses.values():
        assert response.status_code == 200, response.text
        assert str(source_run) in response.text
    assert allowed_responses[paths[0]].json()["items"][0]["cache_provenance_incomplete"] is False
    assert allowed_responses[paths[1]].json()["cache_provenance_incomplete"] is False


@pytest.mark.integration
async def test_denied_fork_source_run_id_does_not_leak_through_fork_decisions(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source_run, forked_run = new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        source_run,
        step_key="__flow__",
        metadata={"flow_id": str(source_run), "workflow": "wf_forked"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        forked_run,
        step_key="__flow__",
        metadata={
            "flow_id": str(forked_run),
            "workflow": "wf_forked",
            "wf_fork": {"forked_from_run_id": str(source_run)},
        },
    )
    await seed_decision(
        clean_pg_conn,
        schema,
        forked_run,
        name="run.forked",
        outcome="forked",
        origin="engine",
        detail_extra={
            "data": {
                "source_run_id": str(source_run),
                "overridden_steps": ["score"],
                "from_steps": [],
                "seeded_steps": ["score"],
                "pending_steps": ["done"],
                "input_replaced": False,
            }
        },
    )

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != source_run

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    paths = (
        f"/runs/{forked_run}/trace",
        f"/runs/{forked_run}/decisions",
        f"/jobs/{forked_run}/decisions",
    )
    async with _client(router) as client:
        responses = {path: await client.get(path) for path in paths}

    for path, response in responses.items():
        assert response.status_code == 200, response.text
        assert str(source_run) not in response.text, path
    trace_decision = responses[paths[0]].json()["items"][0]["decision"]
    run_decision = responses[paths[1]].json()["items"][0]
    job_decision = responses[paths[2]].json()["items"][0]
    for item in (trace_decision, run_decision, job_decision):
        assert item["name"] == "run.forked"
        assert "source_run_id" not in item["data"]
        assert item["family_links_incomplete"] is True

    async def _allow_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        return True

    allowed_router = create_router(runs_pool, schema=schema, authorize_run=_allow_run)
    async with _client(allowed_router) as client:
        allowed = await client.get(paths[1])
    assert allowed.status_code == 200, allowed.text
    allowed_item = allowed.json()["items"][0]
    assert allowed_item["data"]["source_run_id"] == str(source_run)
    assert allowed_item["family_links_incomplete"] is False


@pytest.mark.integration
@pytest.mark.parametrize("decision_name", ["actor.link", "cache.hit"])
async def test_actor_decision_data_is_not_mistaken_for_cache_provenance(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    decision_name: str,
) -> None:
    schema = module_pg_schema.schema_name
    job_id, referenced_run = new_job_id(), new_job_id()
    await seed_job(clean_pg_conn, schema, job_id)
    await seed_decision(
        clean_pg_conn,
        schema,
        job_id,
        name=decision_name,
        detail_extra={"data": {"source_run_id": str(referenced_run)}},
    )
    auth_calls: list[UUID] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        auth_calls.append(run_id)
        return run_id != referenced_run

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{job_id}/decisions")

    assert response.status_code == 200, response.text
    assert auth_calls == []
    item = response.json()["items"][0]
    assert item["name"] == decision_name
    assert item["data"] == {"source_run_id": str(referenced_run)}
    assert item["cache_provenance_incomplete"] is False


@pytest.mark.integration
async def test_allowed_related_flow_links_are_retained_and_marked_complete(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    parent, child, parent_node = await _seed_parent_child_flows(clean_pg_conn, schema)
    calls: list[tuple[UUID, str]] = []

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        calls.append((run_id, action))
        return True

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        parent_detail = await client.get(f"/runs/{parent}")
        child_detail = await client.get(f"/runs/{child}")
        collection = await client.get("/runs", params={"workflow": "wf_family"})

    assert parent_detail.status_code == 200
    parent_body = parent_detail.json()
    assert parent_body["child_flow_ids"] == [str(child)]
    assert parent_body["family_links_incomplete"] is False

    assert child_detail.status_code == 200
    child_body = child_detail.json()
    assert child_body["parent_flow_id"] == str(parent)
    assert child_body["parent_node_id"] == str(parent_node)
    assert child_body["parent_step_key"] == "spawn"
    assert child_body["family_links_incomplete"] is False

    assert collection.status_code == 200
    items = {item["run_id"]: item for item in collection.json()["items"]}
    assert items[str(child)]["parent_flow_id"] == str(parent)
    assert items[str(child)]["family_links_incomplete"] is False
    assert items[str(parent)]["parent_flow_id"] is None
    assert items[str(parent)]["family_links_incomplete"] is False
    assert (parent, "read") in calls
    assert (child, "read") in calls


@pytest.mark.integration
async def test_run_review_bounds_related_child_link_authorization(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    parent = new_job_id()
    children = [new_job_id() for _ in range(101)]
    await seed_job(
        clean_pg_conn,
        schema,
        parent,
        step_key="__flow__",
        metadata={"flow_id": str(parent), "workflow": "wf_family"},
    )
    for child in children:
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            step_key="__flow__",
            metadata={
                "flow_id": str(child),
                "workflow": "wf_family",
                "parent_flow_id": str(parent),
            },
        )
    calls: list[UUID] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        calls.append(run_id)
        return True

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(f"/runs/{parent}")

    assert response.status_code == 200
    body = response.json()
    assert len(body["child_flow_ids"]) == 100
    assert set(body["child_flow_ids"]) <= {str(child) for child in children}
    assert body["family_links_incomplete"] is True
    assert len(calls) == 101


@pytest.mark.integration
@pytest.mark.parametrize("with_authorize_run", [False, True], ids=["no-hook", "hook"])
async def test_run_review_bounds_holds_and_child_links_in_every_hook_mode(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    with_authorize_run: bool,
) -> None:
    schema = module_pg_schema.schema_name
    parent = new_job_id()
    children = [new_job_id() for _ in range(101)]
    await seed_job(
        clean_pg_conn,
        schema,
        parent,
        step_key="__flow__",
        status="pending",
        metadata={"flow_id": str(parent), "workflow": "wf_bounded_http"},
    )
    for child in children:
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            step_key="__flow__",
            status="pending",
            metadata={
                "flow_id": str(child),
                "workflow": "wf_bounded_http",
                "parent_flow_id": str(parent),
            },
        )
    held_node = new_job_id()
    held_hold_id = UUID(int=101)
    await seed_job(
        clean_pg_conn,
        schema,
        held_node,
        step_key="waiting",
        status="pending",
        metadata={"flow_id": str(parent), "hold": str(held_hold_id)},
    )
    await clean_pg_conn.execute(
        f'''INSERT INTO "{schema}".wf_signals
                (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id,
                 status, created_at, resolved_at)
            SELECT u.id, $1::uuid, 'earlier', 'Report', 1, NULL,
                   'call-' || u.ord::text, 'delivered', now(), now()
            FROM unnest($2::uuid[]) WITH ORDINALITY AS u(id, ord)''',
        parent,
        [UUID(int=index) for index in range(1, 101)],
    )
    await clean_pg_conn.execute(
        f'''INSERT INTO "{schema}".wf_signals
                (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id, status)
            VALUES ($1, $2, 'waiting', 'Report', 1, NULL, 'call-held', 'held')''',
        held_hold_id,
        parent,
    )
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        calls.append((run_id, action))
        return True

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_run=_authorize_run if with_authorize_run else None,
    )
    async with _client(router) as client:
        response = await client.get(f"/runs/{parent}")

    assert response.status_code == 200
    body = response.json()
    assert body["derived_status"] == "blocked"
    assert body["holds_truncated"] is True
    assert len(body["holds"]) == 100
    assert body["holds"][0]["hold_id"] == str(held_hold_id)
    assert body["holds"][0]["status"] == "held"
    assert sum(1 for hold in body["holds"] if hold["status"] == "held") == 1
    assert sum(1 for hold in body["holds"] if hold["status"] == "delivered") == 99
    assert body["child_flow_ids_truncated"] is True
    assert body["family_links_incomplete"] is True
    assert len(body["child_flow_ids"]) == 100
    assert set(body["child_flow_ids"]) <= {str(child) for child in children}
    if with_authorize_run:
        assert len(calls) == 101
        assert calls[0] == (parent, "read")
        assert {run_id for run_id, _ in calls[1:]} <= set(children)
    else:
        assert calls == []


@pytest.mark.integration
async def test_runs_collection_all_denied_window_returns_empty_truncated_no_cursor(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    created = [
        await seed_flow(clean_pg_conn, schema, status="pending", workflow="wf_window")
        for _ in range(33)
    ]
    denied = set(created[1:])

    async def _authorize_list_runs(request: Request) -> bool:
        _ = request
        return True

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id not in denied

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_list_runs=_authorize_list_runs,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        response = await client.get("/runs", params={"workflow": "wf_window", "limit": 1})

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"items": [], "next_cursor": None, "truncated": True}
    for denied_id in denied:
        assert str(denied_id) not in response.text


@pytest.mark.integration
async def test_tree_strips_denied_ancestor_sibling_and_descendant_without_uuid_leaks(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    root, mid_denied, requested, sibling_denied, child_allowed, child_denied, grandchild = (
        new_job_id() for _ in range(7)
    )
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn, schema, mid_denied, parent_id=root, metadata={"root_job_id": str(root)}
    )
    await seed_job(
        clean_pg_conn,
        schema,
        requested,
        parent_id=mid_denied,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        sibling_denied,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        child_allowed,
        parent_id=requested,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        child_denied,
        parent_id=requested,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        grandchild,
        parent_id=child_denied,
        metadata={"root_job_id": str(root)},
    )
    denied_false = {mid_denied, sibling_denied}
    calls: list[tuple[UUID, str]] = []

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = request
        calls.append((job_id, action))
        if job_id in denied_false:
            return False
        if job_id == child_denied:
            raise HTTPException(status_code=404, detail="no such job")
        return True

    router = create_router(
        runs_pool,
        schema=schema,
        authorize_job=_authorize_job,
    )
    async with _client(router) as client:
        response = await client.get(f"/jobs/{requested}/tree")

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    node_ids = {node["job_id"] for node in body["nodes"]}
    assert node_ids == {str(requested), str(child_allowed)}
    by_id = {node["job_id"]: node for node in body["nodes"]}
    assert by_id[str(requested)]["parent_id"] is None
    assert by_id[str(requested)]["root_job_id"] == str(requested)
    assert by_id[str(child_allowed)]["parent_id"] == str(requested)
    assert by_id[str(child_allowed)]["root_job_id"] == str(requested)
    assert body["root_job_id"] == str(requested)
    assert body["lineage_complete"] is False
    assert body["truncated"] is True
    assert body["incomplete_reason"] == "unauthorized"
    for stripped in (root, mid_denied, sibling_denied, child_denied, grandchild):
        assert str(stripped) not in response.text
    assert all(action == "read" for _, action in calls)
    called_ids = [job_id for job_id, _ in calls]
    assert called_ids.count(requested) == 1
    for related in (root, mid_denied, sibling_denied, child_allowed, child_denied, grandchild):
        assert called_ids.count(related) == 1


@pytest.mark.integration
async def test_tree_truncation_clears_references_to_omitted_ancestors(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    root, requested = new_job_id(), new_job_id()
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn,
        schema,
        requested,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    calls: list[UUID] = []

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        calls.append(job_id)
        return job_id != root

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{requested}/tree", params={"max_nodes": 1})

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert [node["job_id"] for node in body["nodes"]] == [str(requested)]
    assert body["nodes"][0]["parent_id"] is None
    assert body["nodes"][0]["root_job_id"] == str(requested)
    assert body["root_job_id"] == str(requested)
    assert body["lineage_complete"] is False
    assert body["truncated"] is True
    assert body["incomplete_reason"] == "node_limit"
    assert str(root) not in response.text
    assert calls == [requested]


@pytest.mark.integration
async def test_tree_keeps_authorized_ancestors_across_hidden_connectors(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    root, authorized_parent, connector, requested = (new_job_id() for _ in range(4))
    flow_id = new_job_id()
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn,
        schema,
        authorized_parent,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        connector,
        parent_id=authorized_parent,
        metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
        step_key="internal_step",
    )
    await seed_job(
        clean_pg_conn,
        schema,
        requested,
        parent_id=connector,
        metadata={"root_job_id": str(root)},
    )

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        return job_id != root

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{requested}/tree")

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert {node["job_id"] for node in body["nodes"]} == {
        str(authorized_parent),
        str(requested),
    }
    assert body["root_job_id"] == str(authorized_parent)
    by_id = {node["job_id"]: node for node in body["nodes"]}
    assert by_id[str(authorized_parent)]["parent_id"] is None
    assert by_id[str(authorized_parent)]["root_job_id"] == str(authorized_parent)
    assert by_id[str(requested)]["parent_id"] is None
    assert by_id[str(requested)]["root_job_id"] == str(authorized_parent)
    assert body["lineage_complete"] is False
    assert body["truncated"] is True
    assert body["incomplete_reason"] == "unauthorized"
    assert str(root) not in response.text
    assert str(connector) not in response.text


@pytest.mark.integration
async def test_tree_authorization_runs_with_bounded_concurrency(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    root = new_job_id()
    await seed_job(clean_pg_conn, schema, root)
    children = [new_job_id() for _ in range(12)]
    for child in children:
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            parent_id=root,
            metadata={"root_job_id": str(root)},
        )
    active = 0
    max_active = 0

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        nonlocal active, max_active
        _ = (request, job_id, action)
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0)
        active -= 1
        return True

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{root}/tree")

    assert response.status_code == 200
    body = response.json()
    assert {node["job_id"] for node in body["nodes"]} == {
        str(root),
        *(str(child) for child in children),
    }
    assert body["lineage_complete"] is True
    assert 1 <= max_active <= 8


@pytest.mark.integration
async def test_tree_related_node_authorization_timeout_is_503(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    root, child = new_job_id(), new_job_id()
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn, schema, child, parent_id=root, metadata={"root_job_id": str(root)}
    )

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        if job_id == child:
            await asyncio.Event().wait()
        return True

    monkeypatch.setattr(runs_mod, "_AUTHORIZATION_TIMEOUT_SECS", 0.02)
    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get(f"/jobs/{root}/tree")

    assert response.status_code == 503
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"detail": "authorization unavailable"}
    timeout_logs = [entry for entry in logs if entry.get("event") == "runs-authorization-timeout"]
    assert timeout_logs, logs
    assert timeout_logs[0]["log_level"] == "warning"
    assert timeout_logs[0]["operation"] == "job_tree"


@pytest.mark.integration
async def test_children_pagination_hides_denied_children_without_cursor_leak(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    parent = new_job_id()
    children = [new_job_id() for _ in range(7)]
    await seed_job(clean_pg_conn, schema, parent)
    for child in children:
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            parent_id=parent,
            metadata={"root_job_id": str(parent)},
        )
    denied = {children[1], children[3]}

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        if job_id == children[1]:
            return False
        if job_id == children[3]:
            raise HTTPException(status_code=403, detail="denied")
        return True

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        seen: list[str] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"limit": 2}
            if cursor is not None:
                params["cursor"] = cursor
            response = await client.get(f"/jobs/{parent}/children", params=params)
            assert response.status_code == 200
            assert response.headers["cache-control"] == "no-store"
            for denied_id in denied:
                assert str(denied_id) not in response.text
            body = response.json()
            seen.extend(item["job_id"] for item in body["items"])
            cursor = body["next_cursor"]
            if cursor is None:
                break
            assert cursor not in {str(denied_id) for denied_id in denied}

    expected = [str(child) for child in children if child not in denied]
    assert seen == expected


@pytest.mark.integration
@pytest.mark.parametrize("deny_root", [False, True])
async def test_children_root_reference_respects_authorization(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    deny_root: bool,
) -> None:
    schema = module_pg_schema.schema_name
    root, parent, child = (new_job_id() for _ in range(3))
    await seed_job(clean_pg_conn, schema, root)
    await seed_job(
        clean_pg_conn,
        schema,
        parent,
        parent_id=root,
        metadata={"root_job_id": str(root)},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        child,
        parent_id=parent,
        metadata={"root_job_id": str(root)},
    )

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        return not (deny_root and job_id == root)

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{parent}/children")

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    if deny_root:
        assert str(root) not in response.text
    body = response.json()
    assert [item["job_id"] for item in body["items"]] == [str(child)]
    assert body["items"][0]["parent_id"] == str(parent)
    assert body["items"][0]["root_job_id"] == str(parent if deny_root else root)
    assert body["next_cursor"] is None
    assert body["truncated"] is deny_root


@pytest.mark.integration
async def test_children_all_denied_window_returns_empty_truncated_no_cursor(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    parent = new_job_id()
    children = [new_job_id() for _ in range(33)]
    await seed_job(clean_pg_conn, schema, parent)
    for child in children:
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            parent_id=parent,
            metadata={"root_job_id": str(parent)},
        )
    denied = set(children[:32])

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        return job_id not in denied

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{parent}/children", params={"limit": 1})

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"items": [], "next_cursor": None, "truncated": True}
    for denied_id in denied:
        assert str(denied_id) not in response.text


@pytest.mark.integration
async def test_cascaded_cancel_error_message_scrubs_denied_ancestor_and_preserves_allowed(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    grandparent, parent, child = new_job_id(), new_job_id(), new_job_id()
    gp_node, parent_node = new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        grandparent,
        step_key="__flow__",
        status="pending",
        metadata={"flow_id": str(grandparent), "workflow": "wf_family"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        parent,
        step_key="__flow__",
        status="pending",
        metadata={
            "flow_id": str(parent),
            "workflow": "wf_family",
            "parent_flow_id": str(grandparent),
            "parent_node_id": str(gp_node),
            "parent_step_key": "spawn_parent",
        },
    )
    await seed_job(
        clean_pg_conn,
        schema,
        child,
        step_key="__flow__",
        status="pending",
        metadata={
            "flow_id": str(child),
            "workflow": "wf_family",
            "parent_flow_id": str(parent),
            "parent_node_id": str(parent_node),
            "parent_step_key": "spawn_child",
        },
    )
    await cancel_workflow_run(
        runs_pool,
        schema=schema,
        flow_id=grandparent,
        reason="sensitive operator note password=hunter2",
    )

    # PostgreSQL keeps the full cascade audit text intact for trusted readers.
    persisted_child_error = await clean_pg_conn.fetchval(
        f'SELECT error_message FROM "{schema}".jobs WHERE id = $1', child
    )
    assert isinstance(persisted_child_error, str)
    assert str(grandparent) in persisted_child_error
    assert "sensitive operator note" in persisted_child_error

    # Direct denied parent: parent link and cascaded ancestor text are scrubbed.
    async def _deny_grandparent_and_parent(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id not in {grandparent, parent}

    router_both_denied = create_router(
        runs_pool, schema=schema, authorize_run=_deny_grandparent_and_parent
    )
    async with _client(router_both_denied) as client:
        denied_parent_resp = await client.get(f"/runs/{parent}")
        denied_child_resp = await client.get(f"/runs/{child}")
    assert denied_parent_resp.status_code == 403
    assert denied_child_resp.status_code == 200, denied_child_resp.text
    assert denied_child_resp.headers["cache-control"] == "no-store"
    denied_child_body = denied_child_resp.json()
    assert denied_child_body["parent_flow_id"] is None
    assert denied_child_body["family_links_incomplete"] is True
    assert denied_child_body["error_message"] == "cancelled by ancestor workflow"
    assert str(grandparent) not in denied_child_resp.text
    assert str(parent) not in denied_child_resp.text
    assert "sensitive operator note" not in denied_child_resp.text

    # Multi-level cascade: immediate parent is allowed, grandparent is denied.
    async def _deny_grandparent_only(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != grandparent

    router_gp_denied = create_router(runs_pool, schema=schema, authorize_run=_deny_grandparent_only)
    async with _client(router_gp_denied) as client:
        gp_denied_resp = await client.get(f"/runs/{child}")
    assert gp_denied_resp.status_code == 200, gp_denied_resp.text
    gp_denied_body = gp_denied_resp.json()
    assert gp_denied_body["parent_flow_id"] == str(parent)
    assert gp_denied_body["family_links_incomplete"] is True
    assert gp_denied_body["error_message"] == "cancelled by ancestor workflow"
    assert str(grandparent) not in gp_denied_resp.text
    assert "sensitive operator note" not in gp_denied_resp.text

    # Allowed ancestor: cascade text is preserved with secrets redacted.
    async def _allow_all(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        return True

    router_allowed = create_router(runs_pool, schema=schema, authorize_run=_allow_all)
    async with _client(router_allowed) as client:
        allowed_resp = await client.get(f"/runs/{child}")
    assert allowed_resp.status_code == 200, allowed_resp.text
    allowed_body = allowed_resp.json()
    assert allowed_body["parent_flow_id"] == str(parent)
    assert allowed_body["family_links_incomplete"] is False
    assert str(grandparent) in allowed_body["error_message"]
    assert "sensitive operator note" in allowed_body["error_message"]
    assert "hunter2" not in allowed_resp.text
    assert "***" in allowed_body["error_message"]


@pytest.mark.integration
async def test_denied_child_join_hold_signal_name_is_scrubbed(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    parent, denied_child, allowed_child = new_job_id(), new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        parent,
        step_key="__flow__",
        status="running",
        metadata={"flow_id": str(parent), "workflow": "wf_family"},
    )
    for child in (denied_child, allowed_child):
        await seed_job(
            clean_pg_conn,
            schema,
            child,
            step_key="__flow__",
            status="running",
            metadata={
                "flow_id": str(child),
                "workflow": "wf_family",
                "parent_flow_id": str(parent),
            },
        )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".wf_signals
                (id, workflow_id, node_key, signal_name, hold_epoch, map_index, call_id, status)
            VALUES
                (uuidv7(), $1, 'spawn_a', $2, 1, NULL, 'call-1', 'held'),
                (uuidv7(), $1, 'spawn_b', $3, 1, NULL, 'call-2', 'held'),
                (uuidv7(), $1, 'gate', 'Report', 1, NULL, 'call-3', 'held')""",
        parent,
        f"__child__:{denied_child}",
        f"__child__:{allowed_child}",
    )

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, action)
        return run_id != denied_child

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(f"/runs/{parent}")

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert str(denied_child) not in response.text
    body = response.json()
    assert body["child_flow_ids"] == [str(allowed_child)]
    assert body["family_links_incomplete"] is True
    by_node = {hold["node_key"]: hold["signal_name"] for hold in body["holds"]}
    assert by_node == {
        "spawn_a": "__child__:[withheld]",
        "spawn_b": f"__child__:{allowed_child}",
        "gate": "Report",
    }


@pytest.mark.integration
async def test_step_error_messages_are_redacted_at_http_boundary(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    run_id, step_id = new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        run_id,
        step_key="__flow__",
        status="failed",
        metadata={"flow_id": str(run_id), "workflow": "wf_step_redact"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        step_id,
        step_key="boom",
        status="failed",
        metadata={"flow_id": str(run_id)},
    )
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET error_class = $1, error_message = $2 WHERE id = $3',
        "RuntimeError",
        "failed with password=hunter2 against postgresql://u:hunter2@db.internal/taskq",
        step_id,
    )

    router = create_router(runs_pool, schema=schema)
    async with _client(router) as client:
        steps_resp = await client.get(f"/runs/{run_id}/steps")
        io_resp = await client.get(f"/runs/{run_id}/steps/boom/io")

    for resp in (steps_resp, io_resp):
        assert resp.status_code == 200, resp.text
        assert resp.headers["cache-control"] == "no-store"
        assert "hunter2" not in resp.text
    assert "***" in steps_resp.json()["items"][0]["error_message"]
    assert "***" in io_resp.json()["error_message"]


@pytest.mark.integration
async def test_authorize_job_only_still_withholds_denied_cache_provenance(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    source_run, cached_node = new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        source_run,
        step_key="__flow__",
        metadata={"flow_id": str(source_run), "workflow": "wf_cached"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        cached_node,
        step_key="cached",
        metadata={"flow_id": str(source_run)},
    )
    await seed_decision(
        clean_pg_conn,
        schema,
        cached_node,
        name="cache.hit",
        outcome="hit",
        origin="engine",
        detail_extra={
            "step_key": "cached",
            "data": {
                "step_key": "cached",
                "address": "cache-address",
                "source_run_id": str(source_run),
                "stored_at": "2026-01-01T00:00:00+00:00",
            },
        },
    )

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, action)
        return job_id != source_run

    router = create_router(runs_pool, schema=schema, authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{cached_node}/decisions")

    assert response.status_code == 200, response.text
    assert str(source_run) not in response.text
    assert response.json()["items"][0]["cache_provenance_incomplete"] is True


@pytest.mark.integration
async def test_multi_phase_authorization_shares_one_request_deadline(
    clean_pg_conn: asyncpg.Connection,
    runs_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    parent_run, child_run = new_job_id(), new_job_id()
    await seed_job(
        clean_pg_conn,
        schema,
        parent_run,
        step_key="__flow__",
        metadata={"flow_id": str(parent_run), "workflow": "wf_deadline"},
    )
    await seed_job(
        clean_pg_conn,
        schema,
        child_run,
        step_key="__flow__",
        metadata={
            "flow_id": str(child_run),
            "workflow": "wf_deadline",
            "parent_flow_id": str(parent_run),
        },
    )

    monkeypatch.setattr(runs_mod, "_AUTHORIZATION_TIMEOUT_SECS", 0.08)

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        # Each phase takes 60 ms: well within an 80 ms budget alone, but two
        # sequential phases exceed one shared 80 ms request deadline.
        await asyncio.sleep(0.06)
        return True

    router = create_router(runs_pool, schema=schema, authorize_run=_authorize_run)
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get(f"/runs/{child_run}")

    assert response.status_code == 503, response.text
    assert response.json() == {"detail": "authorization unavailable"}
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    timeout_logs = [entry for entry in logs if entry.get("event") == "runs-authorization-timeout"]
    assert timeout_logs, logs
    assert timeout_logs[0]["operation"] == "run_links"

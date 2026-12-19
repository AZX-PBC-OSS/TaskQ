# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier; every value is $-bound.
"""Behavioural contract for dynamic fan-out, typed route, and join forks.

Unit cases cover pre-transaction validation of dynamic overrides, DAG cut
classification for fan-out sources and derived joins, copied truncated join
refusal, and plan-budget accounting for spawned children. Real-PostgreSQL
cases cover end-to-end worker execution through ``FlowRunner.fork_run`` for
map and route source overrides (including empty lists and born-zero joins),
direct ``<source>.join`` overrides with immediate consumer edges, cache-bypass
propagation to spawned children and downstream consumers, and fail-closed
refusal of truncated copied joins with no forked rows committed.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq.backend._protocol import JobId
from taskq.workflows import (
    FlowRunner,
    ForkOverrideValidationError,
    Promise,
    RouteArm,
    StepContext,
    UnsupportedForkTargetError,
    WorkflowApp,
    build,
    gather,
    map_source,
    read_map_aggregate,
    route,
    step,
)
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError
from taskq.workflows.chain import type_tag
from taskq.workflows.fork import (
    ForkCut,
    ForkSourceRow,
    fork_plan_sizes,
    plan_fork,
    validate_fork_source_rows,
)


def _suffix() -> str:
    return new_uuid().hex[-12:]


def _meta(row: asyncpg.Record) -> dict[str, Any]:
    raw = row["metadata"]
    decoded: Any = _json_loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


class DynamicEntry(BaseModel):
    doc_id: str = "doc-1"
    factor: int = 2


class DynamicItem(BaseModel):
    value: str


class DynamicAudio(BaseModel):
    doc_id: str


class DynamicAlternate(BaseModel):
    value: str


class DynamicResult(BaseModel):
    n: int
    note: str = ""


class DynamicFatItem(BaseModel):
    idx: int
    pad: str


_CALLS: dict[str, int] = {}


def _bump(name: str) -> None:
    _CALLS[name] = _CALLS.get(name, 0) + 1


async def _map_source(ctx: StepContext, entry: DynamicEntry) -> list[DynamicItem]:
    _bump("map_source")
    return [DynamicItem(value=entry.doc_id), DynamicItem(value="second")]


async def _map_item(ctx: StepContext, item: DynamicItem) -> DynamicResult:
    _bump("map_item")
    return DynamicResult(n=len(item.value), note=item.value)


async def _nested_map_item(ctx: StepContext, item: DynamicResult) -> DynamicResult:
    _bump("nested_map_item")
    return DynamicResult(n=item.n * 2, note=item.note)


async def _route_source(ctx: StepContext, entry: DynamicEntry) -> list[DynamicItem | DynamicAudio]:
    _bump("route_source")
    return [DynamicItem(value=entry.doc_id)]


async def _route_item(ctx: StepContext, item: DynamicItem) -> DynamicResult:
    _bump("route_item")
    return DynamicResult(n=len(item.value), note=item.value)


async def _alternate_route_source(
    ctx: StepContext, entry: DynamicEntry
) -> list[DynamicItem | DynamicAlternate]:
    return [DynamicItem(value=entry.doc_id)]


async def _route_alternate(ctx: StepContext, item: DynamicAlternate) -> DynamicResult:
    return DynamicResult(n=100, note=item.value)


async def _route_audio(ctx: StepContext, item: DynamicAudio) -> DynamicResult:
    _bump("route_audio")
    return DynamicResult(n=2, note=item.doc_id)


async def _combine(ctx: StepContext, results: list[DynamicResult]) -> DynamicResult:
    _bump("combine")
    return DynamicResult(
        n=sum(result.n for result in results), note="+".join(r.note for r in results)
    )


async def _fat_map_source(ctx: StepContext) -> list[DynamicFatItem]:
    return [DynamicFatItem(idx=i, pad="p" * 600) for i in range(150)]


async def _fat_map_item(ctx: StepContext, item: DynamicFatItem) -> DynamicFatItem:
    return item


async def _combine_fat(ctx: StepContext, items: list[DynamicFatItem]) -> DynamicResult:
    _bump("combine_fat")
    return DynamicResult(n=len(items), note=str(items[0].idx if items else ""))


@pytest.fixture(autouse=True)
def _reset_calls() -> None:
    _CALLS.clear()


def _map_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_dyn_map_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DynamicResult]:
        source = step(_map_source, DynamicEntry(), key="media")
        mapped = map_source(source, _map_item)
        return build(step(_combine, mapped, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _route_workflow(
    name: str | None = None,
    *,
    child_driven: bool = False,
) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_dyn_route_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DynamicResult]:
        source = step(_route_source, DynamicEntry(), key="media")
        routed = route(
            source,
            {
                DynamicItem: RouteArm(body=_route_item),
                DynamicAudio: RouteArm(body=_route_audio),
            },
            child_driven=child_driven,
        )
        return build(step(_combine, routed, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _fat_map_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_dyn_fat_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DynamicResult]:
        source = step(_fat_map_source, key="media")
        mapped = map_source(source, _fat_map_item)
        return build(step(_combine_fat, mapped, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _nested_map_workflow(name: str | None = None) -> tuple[WorkflowApp, str]:
    app = WorkflowApp()
    workflow_name = name or f"wf_fork_nested_map_{_suffix()}"

    @app.workflow(workflow_name)
    def _flow() -> Promise[DynamicResult]:
        source = step(_map_source, DynamicEntry(doc_id="source"), key="media")
        mapped = map_source(source, _map_item)
        nested = map_source(mapped, _nested_map_item)
        return build(step(_combine, nested, key="done"))

    app.get(workflow_name)
    return app, workflow_name


def _source_row(step_key: str, *, result: str | None) -> ForkSourceRow:
    # result_truncated mirrors what the snapshot projection folds in SQL:
    # the marker probe on the loaded copy result.
    decoded: object = _json_loads(result) if isinstance(result, str) else result
    carries_marker = isinstance(decoded, dict) and "__truncated__" in decoded
    return ForkSourceRow(
        job_id=JobId(new_uuid()),
        step_key=step_key,
        status="succeeded",
        attempt=1,
        max_attempts=3,
        result_size_bytes=None if result is None else len(result.encode("utf-8")),
        result_expires_at=None,
        result_missing=result is None,
        result_expired=False,
        metadata_md5="metadata",
        copy_result=result,
        copy_payload="{}",
        copy_loaded=True,
        metadata={},
        result_truncated=carries_marker,
    )


# ── Unit: cut classification and pre-transaction validation ─────────────


def test_cut_classifies_dynamic_source_join_and_copied_fanout_plans() -> None:
    map_app, map_name = _map_workflow()
    map_compiled = map_app.get(map_name)
    source_id = JobId(new_uuid())

    source_plan = plan_fork(
        map_compiled,
        source_run_id=source_id,
        overrides={"media": [DynamicItem(value="a")]},
    )
    assert source_plan.overridden_steps == ("media",)
    assert source_plan.copied_steps == ()
    assert source_plan.pending_steps == ("done", "media.join")
    assert source_plan.spawned_child_counts == {"media": 1}

    join_plan = plan_fork(
        map_compiled,
        source_run_id=source_id,
        overrides={"media.join": [DynamicResult(n=1)]},
    )
    assert join_plan.overridden_steps == ("media.join",)
    assert join_plan.copied_steps == ("media",)
    assert join_plan.pending_steps == ("done",)

    copied_plan = plan_fork(
        map_compiled,
        source_run_id=source_id,
        from_steps={"done"},
    )
    assert copied_plan.overridden_steps == ()
    assert copied_plan.copied_steps == ("media", "media.join")
    assert copied_plan.required_copied_steps == ("media.join",)
    assert copied_plan.pending_steps == ("done",)

    route_app, route_name = _route_workflow()
    route_compiled = route_app.get(route_name)
    route_plan = plan_fork(
        route_compiled,
        source_run_id=source_id,
        overrides={"media": [DynamicItem(value="a"), DynamicAudio(doc_id="b")]},
    )
    assert route_plan.overridden_steps == ("media",)
    assert route_plan.pending_steps == ("done", "media.join")
    assert route_plan.spawned_child_counts == {"media": 2}


def test_plan_budget_counts_spawned_dynamic_children() -> None:
    app, name = _map_workflow()
    compiled = app.get(name)
    plan = plan_fork(
        compiled,
        source_run_id=JobId(new_uuid()),
        overrides={"media": [DynamicItem(value="a"), DynamicItem(value="bb")]},
    )
    row_count, _ = fork_plan_sizes(plan, {})
    # root + overridden source + pending join + pending done + two children
    assert row_count == 6


def test_dynamic_override_validation_rejects_non_lists_and_bad_route_tags() -> None:
    map_app, map_name = _map_workflow()
    map_compiled = map_app.get(map_name)
    source_id = JobId(new_uuid())
    with pytest.raises(ForkOverrideValidationError, match="map_source override"):
        plan_fork(
            map_compiled,
            source_run_id=source_id,
            overrides={"media": (DynamicItem(value="a"),)},
        )
    with pytest.raises(ForkOverrideValidationError, match="derived join override"):
        plan_fork(
            map_compiled,
            source_run_id=source_id,
            overrides={"media.join": {"value": []}},
        )

    route_app, route_name = _route_workflow()
    route_compiled = route_app.get(route_name)
    with pytest.raises(ForkOverrideValidationError, match="route source override"):
        plan_fork(
            route_compiled,
            source_run_id=source_id,
            overrides={"media": DynamicItem(value="a")},
        )
    route_compiled.nodes["media"].result_type = list[object]
    with pytest.raises(ForkOverrideValidationError, match="no declared route arm"):
        plan_fork(
            route_compiled,
            source_run_id=source_id,
            overrides={"media": [DynamicResult(n=1)]},
        )


def test_route_override_request_hash_distinguishes_same_json_arm_types() -> None:
    app = WorkflowApp()
    name = f"wf_fork_route_identity_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[DynamicResult]:
        source = step(_alternate_route_source, DynamicEntry(), key="media")
        routed = route(
            source,
            {
                DynamicItem: RouteArm(body=_route_item),
                DynamicAlternate: RouteArm(body=_route_alternate),
            },
        )
        return build(step(_combine, routed, key="done"))

    compiled = app.get(name)
    source_id = JobId(new_uuid())
    item_plan = plan_fork(
        compiled,
        source_run_id=source_id,
        overrides={"media": [DynamicItem(value="same")]},
    )
    alternate_plan = plan_fork(
        compiled,
        source_run_id=source_id,
        overrides={"media": [DynamicAlternate(value="same")]},
    )

    assert item_plan.override_results == alternate_plan.override_results
    assert item_plan.request_hash != alternate_plan.request_hash


def test_dynamic_override_validation_enforces_fan_in_and_map_index_ceilings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.workflows.fork as fork_module

    route_app, route_name = _route_workflow(child_driven=True)
    route_compiled = route_app.get(route_name)
    source_id = JobId(new_uuid())
    monkeypatch.setattr(fork_module, "SMALLINT_MAX", 2)
    with pytest.raises(ForkOverrideValidationError, match="smallint domain"):
        plan_fork(
            route_compiled,
            source_run_id=source_id,
            overrides={"media": [DynamicItem(value="a")] * 3},
        )

    bounded_app, bounded_name = _route_workflow()
    bounded_compiled = bounded_app.get(bounded_name)
    monkeypatch.setattr(fork_module, "SMALLINT_MAX", 10)
    monkeypatch.setattr(fork_module, "MAX_FAN_IN_PER_JOIN", 1)
    with pytest.raises(ForkOverrideValidationError, match="declared maximum fan-in"):
        plan_fork(
            bounded_compiled,
            source_run_id=source_id,
            overrides={"media": [DynamicItem(value="a")] * 2},
        )

    map_app, map_name = _map_workflow()
    map_compiled = map_app.get(map_name)
    monkeypatch.setattr(fork_module, "MAX_FAN_IN_PER_JOIN", 1000)
    monkeypatch.setattr(fork_module, "MAP_INDEX_CEILING", 2)
    monkeypatch.setattr(fork_module, "SMALLINT_MAX", 10)
    with pytest.raises(ForkOverrideValidationError, match="map_index identity ceiling"):
        plan_fork(
            map_compiled,
            source_run_id=source_id,
            overrides={"media": [DynamicItem(value="a")] * 4},
        )


def test_dynamic_target_refusals_cover_join_from_steps_source_rerun_and_conflicts() -> None:
    map_app, map_name = _map_workflow()
    compiled = map_app.get(map_name)
    source_id = JobId(new_uuid())
    with pytest.raises(
        UnsupportedForkTargetError, match=r"derived <source>\.join rows cannot be named"
    ):
        plan_fork(compiled, source_run_id=source_id, from_steps={"media.join"})
    with pytest.raises(UnsupportedForkTargetError, match="cannot be re-run via from_steps"):
        plan_fork(compiled, source_run_id=source_id, from_steps={"media"})
    with pytest.raises(UnsupportedForkTargetError, match="dynamic fan-out source"):
        plan_fork(compiled, source_run_id=source_id, input=DynamicEntry(doc_id="new"))
    with pytest.raises(ForkOverrideValidationError, match="cannot override both"):
        plan_fork(
            compiled,
            source_run_id=source_id,
            overrides={
                "media": [DynamicItem(value="a")],
                "media.join": [DynamicResult(n=1)],
            },
        )

    nested_app, nested_name = _nested_map_workflow()
    with pytest.raises(ForkOverrideValidationError, match="nested derived join"):
        plan_fork(
            nested_app.get(nested_name),
            source_run_id=source_id,
            overrides={
                "media": [DynamicItem(value="outer")],
                "media.join.join": [DynamicResult(n=8)],
            },
        )


def test_truncated_copied_join_in_required_set_is_refused() -> None:
    app, name = _map_workflow()
    compiled = app.get(name)
    cut = ForkCut(
        overridden_steps=(),
        copied_steps=("media", "media.join"),
        required_copied_steps=("media.join",),
        pending_steps=("done",),
    )
    truncated = _source_row(
        "media.join",
        result='{"value": [], "__truncated__": 4, "detail_home": "children"}',
    )
    with pytest.raises(UnsupportedForkTargetError, match="truncated"):
        validate_fork_source_rows(
            compiled,
            cut,
            {
                "media": _source_row("media", result='{"value": []}'),
                "media.join": truncated,
            },
        )


# ── Integration: real PostgreSQL and worker execution ───────────────────


async def _snapshot_run(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[tuple[object, ...]]:
    columns = (
        "id",
        "step_key",
        "map_index",
        "status_text",
        "attempt",
        "started_at",
        "finished_at",
        "result_text",
        "metadata_text",
        "error_class",
    )
    rows = await conn.fetch(
        f"SELECT id, step_key, map_index, status::text AS status_text, attempt, "
        f"started_at, finished_at, result::text AS result_text, "
        f"metadata::text AS metadata_text, error_class "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
        flow_id,
    )
    return [tuple(row[column] for column in columns) for row in rows]


async def _rows_by_step(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> dict[str, asyncpg.Record]:
    rows = await conn.fetch(
        f"SELECT id, parent_id, step_key, status::text AS status, attempt, started_at, "
        f"finished_at, result, metadata, result_expires_at, deps_pending "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
        "AND map_index IS NULL ORDER BY step_key",
        flow_id,
    )
    return {str(row["step_key"]): row for row in rows}


async def _child_rows(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> list[asyncpg.Record]:
    return await conn.fetch(
        f"SELECT id, parent_id, step_key, map_index, status::text AS status, metadata "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key LIKE 'media.item%' "
        "ORDER BY map_index",
        flow_id,
    )


async def _count(
    conn: asyncpg.Connection, schema: str, table: str, column: str, job_id: Any
) -> int:
    value = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".{table} WHERE {column} = $1', job_id
    )
    return int(value)


async def _run_source(
    app: WorkflowApp,
    name: str,
    pool: asyncpg.Pool,
    schema: str,
    *,
    flow_input: object,
) -> JobId:
    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id


@pytest.mark.integration
async def test_fork_route_source_override_spawns_typed_arms_and_executes(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _route_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="source")
    )
    source_before = await _snapshot_run(wf_conn, wf_schema, source_id)
    route_item_before = _CALLS.get("route_item", 0)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    forked = await runner.fork_run(
        source_id,
        overrides={
            "media": [
                DynamicItem(value="alpha"),
                DynamicAudio(doc_id="beta"),
                DynamicItem(value="gamma"),
            ]
        },
    )
    assert forked.claim.created
    assert forked.overridden_steps == ("media",)
    assert forked.pending_steps == ("done", "media.join")
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    media = rows["media"]
    join = rows["media.join"]
    done = rows["done"]
    assert _meta(media)["wf_fork_seed"]["mode"] == "overridden"
    assert int(media["attempt"]) == 0
    assert join["status"] == "pending"
    assert join["parent_id"] == media["id"]
    assert int(join["deps_pending"]) == 3
    assert int(done["deps_pending"]) == 1
    assert _meta(join)["wf_bypass_cache"] is True
    assert _meta(done)["wf_bypass_cache"] is True

    children = await _child_rows(wf_conn, wf_schema, forked.claim.flow_id)
    assert [child["map_index"] for child in children] == [0, 1, 2]
    assert [str(child["step_key"]) for child in children] == [
        f"media.item:{type_tag(DynamicItem)}",
        f"media.item:{type_tag(DynamicAudio)}",
        f"media.item:{type_tag(DynamicItem)}",
    ]
    for child in children:
        assert child["status"] == "pending"
        assert child["parent_id"] == media["id"]
        assert _meta(child)["wf_bypass_cache"] is True

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {
        "n": 12,
        "note": "alpha+beta+gamma",
    }
    assert _CALLS.get("route_source") == 1
    assert _CALLS.get("route_item") == route_item_before + 2
    assert _CALLS.get("route_audio") == 1
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    empty = await runner.fork_run(source_id, overrides={"media": []})
    assert empty.pending_steps == ("done", "media.join")
    assert await runner.drive(empty.claim.flow_id) == "terminal"
    assert await runner.result(empty.claim.flow_id) == {"n": 0, "note": ""}
    assert _CALLS.get("route_source") == 1
    assert _CALLS.get("route_item") == route_item_before + 2
    assert _CALLS.get("route_audio") == 1
    assert await _child_rows(wf_conn, wf_schema, empty.claim.flow_id) == []
    empty_rows = await _rows_by_step(wf_conn, wf_schema, empty.claim.flow_id)
    assert _meta(empty_rows["media.join"])["wf_bypass_cache"] is True
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before


@pytest.mark.integration
async def test_fork_overridden_route_source_row_stamps_wf_route_metadata(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _route_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="source")
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    item_tag = type_tag(DynamicItem)
    audio_tag = type_tag(DynamicAudio)
    forked = await runner.fork_run(
        source_id,
        overrides={"media": [DynamicItem(value="alpha")]},
    )
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert _meta(rows["media"]).get("wf_route") == {
        "chosen": [{"arm": item_tag, "target": f"media.item:{item_tag}"}],
        "skipped": [audio_tag],
    }

    empty = await runner.fork_run(source_id, overrides={"media": []})
    empty_rows = await _rows_by_step(wf_conn, wf_schema, empty.claim.flow_id)
    assert _meta(empty_rows["media"]).get("wf_route") == {
        "chosen": [],
        "skipped": [item_tag, audio_tag],
    }


@pytest.mark.integration
async def test_fork_map_source_override_spawns_items_and_empty_list_born_zero_join(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _map_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="src")
    )
    source_before = await _snapshot_run(wf_conn, wf_schema, source_id)
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    forked = await runner.fork_run(
        source_id,
        overrides={"media": [DynamicItem(value="aa"), DynamicItem(value="bbb")]},
    )
    assert forked.overridden_steps == ("media",)
    assert forked.pending_steps == ("done", "media.join")
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert int(rows["media.join"]["deps_pending"]) == 2
    assert int(rows["done"]["deps_pending"]) == 1
    children = await _child_rows(wf_conn, wf_schema, forked.claim.flow_id)
    assert [child["map_index"] for child in children] == [0, 1]
    assert {str(child["step_key"]) for child in children} == {"media.item"}
    assert all(_meta(child)["wf_bypass_cache"] is True for child in children)
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 5, "note": "aa+bbb"}
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    empty = await runner.fork_run(source_id, overrides={"media": []})
    empty_rows = await _rows_by_step(wf_conn, wf_schema, empty.claim.flow_id)
    join_row = empty_rows["media.join"]
    assert int(join_row["deps_pending"]) == 0
    assert int(empty_rows["done"]["deps_pending"]) == 1
    assert _meta(empty_rows["done"])["wf_bypass_cache"] is True
    assert await _count(wf_conn, wf_schema, "wf_join_fire", "join_job_id", join_row["id"]) == 1
    assert await _child_rows(wf_conn, wf_schema, empty.claim.flow_id) == []

    assert await runner.drive(empty.claim.flow_id) == "terminal"
    assert await runner.result(empty.claim.flow_id) == {"n": 0, "note": ""}
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before


@pytest.mark.integration
async def test_fork_direct_join_override_seeds_result_and_wires_consumer(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _map_workflow()
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="src")
    )
    source_before = await _snapshot_run(wf_conn, wf_schema, source_id)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".actor_config (actor, queue, result_ttl) '
        "VALUES ('wf', 'default', 3600) "
        "ON CONFLICT (actor) DO UPDATE SET result_ttl = EXCLUDED.result_ttl"
    )
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)

    forked = await runner.fork_run(
        source_id,
        overrides={
            "media.join": [
                DynamicResult(n=5, note="injected"),
                DynamicResult(n=7, note="direct"),
            ]
        },
    )
    assert forked.overridden_steps == ("media.join",)
    assert forked.pending_steps == ("done",)
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    join = rows["media.join"]
    done = rows["done"]
    assert join["status"] == "succeeded"
    assert int(join["attempt"]) == 0
    assert join["started_at"] is None
    assert join["parent_id"] == rows["media"]["id"]
    join_meta = _meta(join)
    assert join_meta["wf_fork_seed"]["mode"] == "overridden"
    assert join_meta["wf_result_hash"]["algorithm"] == "tors-content-hash-v1"
    assert join["result_expires_at"] is not None
    assert await _count(wf_conn, wf_schema, "wf_step_ledger", "job_id", join["id"]) == 0
    assert await _count(wf_conn, wf_schema, "job_attempts", "job_id", join["id"]) == 0
    assert await _count(wf_conn, wf_schema, "wf_join_fire", "join_job_id", join["id"]) == 0
    assert int(done["deps_pending"]) == 0
    consumer_edge = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_edge WHERE child_id = $1 AND parent_id = $2',
        done["id"],
        join["id"],
    )
    assert int(consumer_edge) == 1
    assert await _child_rows(wf_conn, wf_schema, forked.claim.flow_id) == []
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {
        "n": 12,
        "note": "injected+direct",
    }
    assert await _snapshot_run(wf_conn, wf_schema, source_id) == source_before


@pytest.mark.integration
async def test_fork_refuses_truncated_copied_map_join_before_writing(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _fat_map_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=None)
    source_rows = await _rows_by_step(wf_conn, wf_schema, source_id)
    join_raw = source_rows["media.join"]["result"]
    join_result = _json_loads(join_raw) if isinstance(join_raw, str) else join_raw
    assert isinstance(join_result, dict) and "__truncated__" in join_result

    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )
    jobs_before = int(await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".jobs'))
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    with pytest.raises(UnsupportedForkTargetError, match="truncated"):
        await runner.fork_run(source_id, from_steps={"done"})
    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )
    assert int(await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".jobs')) == jobs_before


@pytest.mark.integration
async def test_fork_join_override_feeds_a_nested_map_without_outer_item_rows(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _nested_map_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="source")
    )

    forked = await runner.fork_run(
        source_id,
        overrides={"media.join": [DynamicResult(n=3, note="injected")]},
    )

    assert forked.overridden_steps == ("media.join",)
    assert forked.pending_steps == ("done", "media.join.join")
    rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    assert rows["media.join"]["status"] == "succeeded"
    assert rows["media.join.join"]["status"] == "pending"
    assert await _child_rows(wf_conn, wf_schema, forked.claim.flow_id) == []
    nested_children = await wf_conn.fetch(
        f'SELECT step_key, status::text AS status FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'media.join.item'",
        forked.claim.flow_id,
    )
    assert [(str(row["step_key"]), str(row["status"])) for row in nested_children] == [
        ("media.join.item", "pending")
    ]

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 6, "note": "injected"}
    assert _CALLS.get("map_item") == 2
    assert _CALLS.get("nested_map_item") == 3


@pytest.mark.integration
async def test_fork_outer_source_and_nested_join_override_conflict_is_refused(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _nested_map_workflow()
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="source")
    )
    roots_before = int(
        await wf_conn.fetchval(
            f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
        )
    )

    with pytest.raises(ForkOverrideValidationError, match="nested derived join"):
        await runner.fork_run(
            source_id,
            overrides={
                "media": [DynamicItem(value="outer")],
                "media.join.join": [DynamicResult(n=8, note="nested-override")],
            },
        )

    assert (
        int(
            await wf_conn.fetchval(
                f"SELECT count(*) FROM \"{wf_schema}\".jobs WHERE step_key = '__flow__'"
            )
        )
        == roots_before
    )


@pytest.mark.integration
async def test_fork_dynamic_join_preserves_source_gather_parent_order(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = WorkflowApp()
    name = f"wf_fork_dynamic_gather_{_suffix()}"

    @app.workflow(name)
    def _flow() -> Promise[DynamicResult]:
        first = step(_map_source, DynamicEntry(doc_id="source"), key="media_a")
        second = step(_map_source, DynamicEntry(doc_id="source"), key="media_b")
        first_mapped = map_source(first, _map_item)
        second_mapped = map_source(second, _map_item)
        return build(step(_combine, gather([first_mapped, second_mapped]), key="done"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    source_id = await _run_source(
        app, name, wf_pool, wf_schema, flow_input=DynamicEntry(doc_id="source")
    )
    source_rows = await _rows_by_step(wf_conn, wf_schema, source_id)
    first_source_join = source_rows["media_a.join"]["id"]
    second_source_join = source_rows["media_b.join"]["id"]

    import taskq.workflows._fork as fork_module

    new_child_id = fork_module.new_uuid()
    if first_source_join < second_source_join:
        replacement_join_id = UUID("ffffffff-ffff-7fff-bfff-ffffffffffff")
        expected_note = "new+source+second"
    else:
        replacement_join_id = UUID("00000000-0000-7000-8000-000000000000")
        expected_note = "source+second+new"
    generated_ids = iter((new_child_id, replacement_join_id))
    monkeypatch.setattr(fork_module, "new_uuid", lambda: next(generated_ids))

    forked = await runner.fork_run(
        source_id,
        overrides={"media_a": [DynamicItem(value="new")]},
    )

    assert await runner.drive(forked.claim.flow_id) == "terminal"
    assert await runner.result(forked.claim.flow_id) == {"n": 15, "note": expected_note}


@pytest.mark.integration
async def test_read_map_aggregate_fails_closed_when_seeded_join_result_expires(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    app, name = _map_workflow()
    source_id = await _run_source(app, name, wf_pool, wf_schema, flow_input=DynamicEntry())
    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    forked = await runner.fork_run(source_id, from_steps={"done"})
    assert await runner.drive(forked.claim.flow_id) == "terminal"

    fork_rows = await _rows_by_step(wf_conn, wf_schema, forked.claim.flow_id)
    media_id = JobId(fork_rows["media"]["id"])
    join_id = JobId(fork_rows["media.join"]["id"])
    wsql = WorkflowSql.build(wf_schema)

    before_expiry = await read_map_aggregate(wf_pool, wsql, forked.claim.flow_id, media_id)
    assert before_expiry.children == 2

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = NULL WHERE id = $1',
        join_id,
    )
    with pytest.raises(WorkflowResultDetailUnavailableError):
        await read_map_aggregate(wf_pool, wsql, forked.claim.flow_id, media_id)

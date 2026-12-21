"""Behavioural contract for actor lineage and job decision inspection.

Covers ``JobInspector`` and its ``JobsClient`` delegates over both the
in-memory backend and real PostgreSQL: multi-level lineage trees, workflow-node
exclusion, honest incomplete-lineage flags, keyset pagination for children and
decisions, retention pruning honesty, and index-backed PostgreSQL queries.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from taskq._decisions import DecisionPage
from taskq._ids import new_job_id
from taskq._json import dumps_jsonb_str
from taskq._query import InvalidQueryError
from taskq.backend._protocol import JobId
from taskq.backend.postgres import PostgresBackend
from taskq.client._jobs import JobsClient
from taskq.inspection import (
    JobInspector,
    JobTreeView,
    LineageNode,
    decisions_possibly_pruned,
    parse_decision_cursor,
)
from taskq.settings import TaskQSettings
from taskq.testing._runner import archive_terminal_jobs
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter
from tests._dispatch_explain import plan_tree

pytestmark = pytest.mark.asyncio

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actor_config(actor="test_actor", queue="default")
    return backend


def _client(backend: InMemoryBackend) -> JobsClient:
    return JobsClient(
        backend,
        settings=TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_inspection_test"}),
    )


def _args(
    job_id: JobId,
    *,
    parent_id: JobId | None = None,
    metadata: dict[str, object] | None = None,
) -> Any:
    args = make_enqueue_args(
        actor="test_actor",
        queue="default",
        metadata=metadata if metadata is not None else {},
        scheduled_at=_START,
    )
    return replace(args, id=job_id, parent_id=parent_id)


async def _seed_memory_job(
    backend: InMemoryBackend,
    job_id: JobId,
    *,
    parent_id: JobId | None = None,
    metadata: dict[str, object] | None = None,
) -> None:
    await backend.enqueue(_args(job_id, parent_id=parent_id, metadata=metadata))


async def _archive_memory_job(backend: InMemoryBackend, job_id: JobId) -> None:
    claimed = await backend.dispatch_batch(
        backend.worker_id, ["default"], 10, timedelta(seconds=60)
    )
    target = next(row for row in claimed if row.id == job_id)
    await backend.mark_succeeded(
        job_id,
        backend.worker_id,
        {"ok": True},
        attempt=target.attempt,
        claim_epoch=target.claim_epoch,
    )
    backend.advance_clock_to(_START + timedelta(hours=2))
    archive_terminal_jobs(
        backend, retention=timedelta(minutes=1), archive_retention=timedelta(days=1)
    )


# ── In-memory lineage, pagination, and decisions ──────────────────────


async def test_memory_tree_reconstructs_multi_level_lineage_and_client_delegates() -> None:
    backend = _backend()
    root, child, legacy_child, grandchild, sibling = (new_job_id() for _ in range(5))
    await _seed_memory_job(backend, root)
    await _seed_memory_job(backend, child, parent_id=root, metadata={"root_job_id": str(root)})
    await _seed_memory_job(backend, legacy_child, parent_id=root)
    await _seed_memory_job(
        backend, grandchild, parent_id=child, metadata={"root_job_id": str(root)}
    )
    await _seed_memory_job(backend, sibling, parent_id=root, metadata={"root_job_id": str(root)})

    inspector = JobInspector.from_backend(backend)
    tree = await inspector.get_job_tree(grandchild)
    assert isinstance(tree, JobTreeView)
    assert tree is not None
    assert tree.requested_job_id == grandchild
    assert tree.root_job_id == root
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None
    assert {node.job_id for node in tree.nodes} == {root, child, legacy_child, grandchild, sibling}
    by_id = {node.job_id: node for node in tree.nodes}
    assert by_id[legacy_child].root_job_id is None
    assert by_id[child].root_job_id == root
    assert all(isinstance(node, LineageNode) for node in tree.nodes)

    client = _client(backend)
    client_tree = await client.get_job_tree(grandchild)
    assert client_tree is not None
    assert {node.job_id for node in client_tree.nodes} == {node.job_id for node in tree.nodes}
    assert await inspector.get_job_tree(new_job_id()) is None
    assert await client.get_job_tree(new_job_id()) is None


async def test_memory_tree_exact_node_limit_does_not_report_false_truncation() -> None:
    backend = _backend()
    root, child, grandchild = (new_job_id() for _ in range(3))
    await _seed_memory_job(backend, root)
    await _seed_memory_job(backend, child, parent_id=root)
    await _seed_memory_job(backend, grandchild, parent_id=child)

    tree = await JobInspector.from_backend(backend).get_job_tree(grandchild, max_nodes=3)

    assert tree is not None
    assert {node.job_id for node in tree.nodes} == {root, child, grandchild}
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None


async def test_memory_tree_depth_bound_does_not_discount_included_ancestors() -> None:
    backend = _backend()
    root, child, grandchild, sibling = (new_job_id() for _ in range(4))
    await _seed_memory_job(backend, root)
    await _seed_memory_job(backend, child, parent_id=root)
    await _seed_memory_job(backend, grandchild, parent_id=child)
    await _seed_memory_job(backend, sibling, parent_id=root)

    tree = await JobInspector.from_backend(backend).get_job_tree(grandchild, max_depth=1)

    assert tree is not None
    assert {node.job_id for node in tree.nodes} == {root, child, grandchild, sibling}
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None

    omitted_grandchild = new_job_id()
    await _seed_memory_job(backend, omitted_grandchild, parent_id=child)
    truncated = await JobInspector.from_backend(backend).get_job_tree(grandchild, max_depth=1)
    assert truncated is not None
    assert omitted_grandchild not in {node.job_id for node in truncated.nodes}
    assert truncated.lineage_complete is False
    assert truncated.truncated is True
    assert truncated.incomplete_reason == "depth_limit"


async def test_memory_tree_depth_bound_checks_descendants_below_requested_job() -> None:
    backend = _backend()
    root, requested, omitted_child = (new_job_id() for _ in range(3))
    await _seed_memory_job(backend, root)
    await _seed_memory_job(backend, requested, parent_id=root)
    await _seed_memory_job(backend, omitted_child, parent_id=requested)

    tree = await JobInspector.from_backend(backend).get_job_tree(requested, max_depth=0)

    assert tree is not None
    assert {node.job_id for node in tree.nodes} == {root, requested}
    assert tree.lineage_complete is False
    assert tree.truncated is True
    assert tree.incomplete_reason == "depth_limit"


async def test_memory_tree_reports_boundaries_limits_and_cycles_honestly() -> None:
    backend = _backend()
    inspector = JobInspector.from_backend(backend)

    orphan = new_job_id()
    missing_parent = new_job_id()
    await _seed_memory_job(backend, orphan, parent_id=missing_parent)
    missing_tree = await inspector.get_job_tree(orphan)
    assert missing_tree is not None
    assert missing_tree.lineage_complete is False
    assert missing_tree.truncated is False
    assert missing_tree.incomplete_reason == "missing_parent"

    parent, archived_child = new_job_id(), new_job_id()
    await _seed_memory_job(backend, parent)
    await _seed_memory_job(backend, archived_child, parent_id=parent)
    await _archive_memory_job(backend, parent)
    archived_tree = await inspector.get_job_tree(archived_child)
    assert archived_tree is not None
    assert archived_tree.lineage_complete is False
    assert archived_tree.truncated is False
    assert archived_tree.incomplete_reason == "archived_parent"

    root, leaf = new_job_id(), new_job_id()
    await _seed_memory_job(backend, root)
    await _seed_memory_job(backend, leaf, parent_id=root, metadata={"root_job_id": str(root)})

    ancestor_limited = await inspector.get_job_tree(leaf, max_ancestor_depth=0)
    assert ancestor_limited is not None
    assert ancestor_limited.lineage_complete is False
    assert ancestor_limited.truncated is True
    assert ancestor_limited.incomplete_reason == "depth_limit"

    depth_limited = await inspector.get_job_tree(root, max_depth=0)
    assert depth_limited is not None
    assert depth_limited.lineage_complete is False
    assert depth_limited.truncated is True
    assert depth_limited.incomplete_reason == "depth_limit"
    assert [node.job_id for node in depth_limited.nodes] == [root]

    node_limited = await inspector.get_job_tree(root, max_nodes=1)
    assert node_limited is not None
    assert node_limited.lineage_complete is False
    assert node_limited.truncated is True
    assert node_limited.incomplete_reason == "node_limit"
    assert [node.job_id for node in node_limited.nodes] == [root]

    cycle_a, cycle_b = new_job_id(), new_job_id()
    await _seed_memory_job(backend, cycle_a, parent_id=cycle_b)
    await _seed_memory_job(backend, cycle_b, parent_id=cycle_a)
    cycle_tree = await inspector.get_job_tree(cycle_a)
    assert cycle_tree is not None
    assert cycle_tree.lineage_complete is False
    assert cycle_tree.truncated is True
    assert cycle_tree.incomplete_reason == "cycle"
    assert {node.job_id for node in cycle_tree.nodes} >= {cycle_a, cycle_b}


async def test_memory_children_and_decisions_paginate_deterministically() -> None:
    backend = _backend()
    parent = new_job_id()
    await _seed_memory_job(backend, parent)
    child_ids: list[JobId] = []
    for _ in range(7):
        child_id = new_job_id()
        child_ids.append(child_id)
        await _seed_memory_job(backend, child_id, parent_id=parent)
    expected_order = sorted(child_ids)
    client = _client(backend)

    seen: list[JobId] = []
    cursor: str | None = None
    pages = 0
    while True:
        children_page = await client.list_children(parent, cursor=cursor, limit=3)
        pages += 1
        seen.extend(node.job_id for node in children_page.items)
        if children_page.next_cursor is None:
            break
        assert children_page.next_cursor == str(children_page.items[-1].job_id)
        cursor = children_page.next_cursor
    assert pages == 3
    assert seen == expected_order
    assert len(set(seen)) == len(seen)

    decision_ids: list[int] = []
    for index in range(7):
        decision_ids.append(
            await backend.append_decision_event(
                parent,
                {
                    "version": 1,
                    "origin": "actor",
                    "name": f"decide.{index}",
                    "outcome": "ok",
                },
            )
        )
    decision_seen: list[int] = []
    cursor = None
    decision_pages = 0
    while True:
        decision_page: DecisionPage = await client.list_decisions(parent, cursor=cursor, limit=3)
        decision_pages += 1
        assert decision_page.decisions_possibly_pruned is False
        decision_seen.extend(record.event_id for record in decision_page.items)
        if decision_page.next_cursor is None:
            break
        assert isinstance(decision_page.next_cursor, str)
        cursor = decision_page.next_cursor
    assert decision_pages == 3
    assert decision_seen == decision_ids
    assert len(set(decision_seen)) == len(decision_seen)

    # A later terminal prune advances the event watermark: a job that already
    # existed when the prune committed is conservatively flagged as possibly
    # pruned, while a job created after the prune is provably clean.
    archived_job = new_job_id()
    await _seed_memory_job(backend, archived_job)
    await backend.append_decision_event(
        archived_job,
        {"version": 1, "origin": "actor", "name": "old.decision", "outcome": "ok"},
    )
    await _archive_memory_job(backend, archived_job)
    flagged = await client.list_decisions(parent, limit=100)
    assert flagged.decisions_possibly_pruned is True
    backend.advance_clock_to(_START + timedelta(hours=3))
    fresh_job = new_job_id()
    await _seed_memory_job(backend, fresh_job)
    fresh = await client.list_decisions(fresh_job, limit=100)
    assert fresh.decisions_possibly_pruned is False


async def test_decisions_possibly_pruned_covers_row_prune_policy_horizon_and_ambiguity() -> None:
    horizon = _START + timedelta(hours=1)
    fresh = horizon + timedelta(seconds=1)

    assert not decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=_START,
        policy_horizon=None,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=None,
        decision_times=(),
    )
    assert decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=_START,
        policy_horizon=horizon,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=None,
        decision_times=(),
    )
    assert not decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=fresh,
        policy_horizon=horizon,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=None,
        decision_times=(),
    )
    assert decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=fresh,
        policy_horizon=horizon,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=None,
        decision_times=(horizon,),
    )
    assert decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=fresh,
        policy_horizon=None,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=fresh + timedelta(seconds=1),
        decision_times=(),
    )
    assert not decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=fresh,
        policy_horizon=None,
        policy_probe_ambiguous=False,
        earliest_retained_chunk_start=horizon,
        decision_times=(),
    )
    assert decisions_possibly_pruned(
        watermark=0,
        pruned_updated_at=None,
        job_created_at=fresh,
        policy_horizon=None,
        policy_probe_ambiguous=True,
        earliest_retained_chunk_start=None,
        decision_times=(),
    )


async def test_inspection_validates_inputs_before_io() -> None:
    backend = _backend()
    inspector = JobInspector.from_backend(backend)
    with pytest.raises(ValueError, match="max_nodes"):
        await inspector.get_job_tree(new_job_id(), max_nodes=0)
    with pytest.raises(ValueError, match="max_ancestor_depth"):
        await inspector.get_job_tree(new_job_id(), max_ancestor_depth=-1)
    with pytest.raises(ValueError, match="cursor"):
        await inspector.list_children(new_job_id(), cursor="not-a-job-id")
    with pytest.raises(ValueError, match="cursor"):
        await inspector.list_decisions(new_job_id(), cursor="not-a-decision-cursor")
    with pytest.raises(ValueError, match="cursor"):
        await inspector.list_decisions(new_job_id(), cursor="2025-01-01T00:00:00|1")
    with pytest.raises(ValueError, match="cursor"):
        await inspector.list_decisions(new_job_id(), cursor="2025-01-01T00:00:00+00:00|nope")
    with pytest.raises(ValueError, match="cursor"):
        await inspector.list_decisions(new_job_id(), cursor=f"2025-01-01T00:00:00+00:00|{2**63}")
    with pytest.raises(TypeError, match="cursor"):
        await inspector.list_decisions(new_job_id(), cursor=1.5)  # pyright: ignore[reportArgumentType]  # Why: the validation boundary must reject malformed runtime input.
    with pytest.raises(ValueError, match="limit"):
        await inspector.list_children(new_job_id(), limit=0)
    with pytest.raises(TypeError, match="job_id"):
        await inspector.get_job_tree(123)  # pyright: ignore[reportArgumentType]  # Why: the validation boundary must reject malformed runtime input.


@pytest.mark.parametrize(
    "overflow_timestamp",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
async def test_decision_cursor_rejects_offset_whose_utc_conversion_overflows(
    overflow_timestamp: str,
) -> None:
    """An aware decision cursor whose UTC normalization overflows datetime
    bounds fails as InvalidQueryError before any read rather than reaching
    asyncpg's timestamptz encoder and raising OverflowError."""
    inspector = JobInspector.from_backend(_backend())
    with pytest.raises(InvalidQueryError, match="decision cursor"):
        await inspector.list_decisions(new_job_id(), cursor=f"{overflow_timestamp}|1")


@pytest.mark.parametrize(
    "boundary_timestamp",
    ["0001-01-01T05:30:00+05:30", "9999-12-31T18:29:59.999999-05:30"],
    ids=["utc-minimum", "utc-maximum"],
)
async def test_decision_cursor_accepts_offset_normalizing_to_utc_boundary(
    boundary_timestamp: str,
) -> None:
    """Extreme calendar years remain valid when their offsets normalize
    exactly onto, rather than beyond, Python's UTC datetime bounds."""
    inspector = JobInspector.from_backend(_backend())

    page = await inspector.list_decisions(new_job_id(), cursor=f"{boundary_timestamp}|1")

    assert page.items == []
    assert page.next_cursor is None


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
async def test_decision_cursor_rejects_nul_byte_in_timestamp(
    nul_timestamp: str,
) -> None:
    """A NUL byte anywhere in a decision cursor's timestamp half fails as
    InvalidQueryError at parse time rather than being normalized by
    datetime.fromisoformat."""
    cursor = f"{nul_timestamp}|1"
    with pytest.raises(InvalidQueryError, match="decision cursor"):
        parse_decision_cursor(cursor)

    inspector = JobInspector.from_backend(_backend())
    with pytest.raises(InvalidQueryError, match="decision cursor"):
        await inspector.list_decisions(new_job_id(), cursor=cursor)


# ── PostgreSQL integration ────────────────────────────────────────────


async def _seed_hot_job(
    conn: Any,
    schema: str,
    job_id: JobId,
    *,
    parent_id: JobId | None = None,
    metadata: dict[str, object] | None = None,
    step_key: str | None = None,
    status: str = "pending",
    created_at: datetime | None = None,
    finished_at: datetime | None = None,
) -> None:
    effective_metadata = metadata if metadata is not None else {}
    fairness_key = (
        effective_metadata.get("flow_id")
        if step_key is not None and step_key != "__flow__" and "flow_id" in effective_metadata
        else None
    )
    statement = (
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
        "retry_kind, status, priority, scheduled_at, schedule_to_close, metadata, "
        "step_key, parent_id, created_at, finished_at, fairness_key) "
        f"VALUES ($1, 'test_actor', 'default', '{{\"value\": 1}}'::jsonb, 3, "
        f"'transient', $2::\"{schema}\".job_status, 0, now(), now() + interval '1 hour', "
        "$3::jsonb, $4, $5, COALESCE($6, now()), $7, $8)"
    )
    await conn.execute(
        statement,
        job_id,
        status,
        dumps_jsonb_str(effective_metadata),
        step_key,
        parent_id,
        created_at,
        finished_at,
        fairness_key,
    )


async def _seed_decision_event(
    conn: Any,
    schema: str,
    job_id: JobId,
    *,
    name: str,
    occurred_at: datetime | None = None,
) -> int:
    stamp_sql = "clock_timestamp()" if occurred_at is None else "$3::timestamptz"
    params: tuple[object, ...] = (
        (job_id, dumps_jsonb_str({"version": 1, "origin": "actor", "name": name, "outcome": "ok"}))
        if occurred_at is None
        else (
            job_id,
            dumps_jsonb_str({"version": 1, "origin": "actor", "name": name, "outcome": "ok"}),
            occurred_at,
        )
    )
    statement = (
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
        f"VALUES ($1, {stamp_sql}, 'decision', $2::jsonb) RETURNING id"
    )
    return int(await conn.fetchval(statement, *params))


@pytest.mark.integration
async def test_postgres_tree_excludes_workflow_nodes_and_paginates_children_and_decisions(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema: str = deps.settings.schema_name
    root, child, legacy_child, grandchild, child_flow, workflow_node = (
        new_job_id() for _ in range(6)
    )
    flow_id = new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(
            conn, schema, child, parent_id=root, metadata={"root_job_id": str(root)}
        )
        await _seed_hot_job(conn, schema, legacy_child, parent_id=root)
        await _seed_hot_job(
            conn, schema, grandchild, parent_id=child, metadata={"root_job_id": str(root)}
        )
        await _seed_hot_job(
            conn,
            schema,
            child_flow,
            parent_id=root,
            metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
            step_key="__flow__",
        )
        await _seed_hot_job(
            conn,
            schema,
            workflow_node,
            parent_id=root,
            metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
            step_key="step_a",
        )

    inspector = JobInspector(deps.worker_pool, schema)
    tree = await inspector.get_job_tree(grandchild)
    assert tree is not None
    assert tree.lineage_complete is True
    assert tree.root_job_id == root
    node_ids = {node.job_id for node in tree.nodes}
    assert node_ids == {root, child, legacy_child, grandchild, child_flow}
    assert workflow_node not in node_ids
    by_id = {node.job_id: node for node in tree.nodes}
    assert by_id[child_flow].step_key == "__flow__"
    assert by_id[legacy_child].root_job_id is None
    assert by_id[child].root_job_id == root
    assert await inspector.get_job_tree(new_job_id()) is None

    client = JobsClient(backend, settings=deps.settings)
    client_tree = await client.get_job_tree(grandchild)
    assert client_tree is not None
    assert {node.job_id for node in client_tree.nodes} == node_ids
    assert all(node.is_workflow_node is False for node in client_tree.nodes)

    direct_children: list[JobId] = []
    children_by_id: dict[JobId, LineageNode] = {}
    cursor: str | None = None
    while True:
        children_page = await client.list_children(root, cursor=cursor, limit=2)
        for node in children_page.items:
            direct_children.append(node.job_id)
            children_by_id[node.job_id] = node
        if children_page.next_cursor is None:
            break
        cursor = children_page.next_cursor
    assert direct_children == sorted([child, legacy_child, child_flow, workflow_node])
    assert len(direct_children) == len(set(direct_children))
    assert children_by_id[workflow_node].is_workflow_node is True
    assert children_by_id[child].is_workflow_node is False
    assert children_by_id[legacy_child].is_workflow_node is False
    assert children_by_id[child_flow].is_workflow_node is False

    base_time = datetime.now(UTC) - timedelta(minutes=5)
    async with deps.worker_pool.acquire() as conn:
        first = await _seed_decision_event(
            conn, schema, grandchild, name="decide.0", occurred_at=base_time
        )
        second = await _seed_decision_event(
            conn,
            schema,
            grandchild,
            name="decide.1",
            occurred_at=base_time + timedelta(seconds=1),
        )
        third = await _seed_decision_event(
            conn,
            schema,
            grandchild,
            name="decide.2",
            occurred_at=base_time + timedelta(seconds=1),
        )
        earliest = await _seed_decision_event(
            conn,
            schema,
            grandchild,
            name="decide.3",
            occurred_at=base_time - timedelta(seconds=1),
        )
        fourth = await _seed_decision_event(
            conn,
            schema,
            grandchild,
            name="decide.4",
            occurred_at=base_time + timedelta(seconds=1),
        )
    expected_names = ["decide.3", "decide.0", "decide.1", "decide.2", "decide.4"]
    assert len({first, second, third, earliest, fourth}) == 5
    seen_names: list[str] = []
    seen_ids: list[int] = []
    cursor = None
    while True:
        decision_page: DecisionPage = await client.list_decisions(
            grandchild, cursor=cursor, limit=2
        )
        assert decision_page.decisions_possibly_pruned is False
        seen_names.extend(record.name for record in decision_page.items)
        seen_ids.extend(record.event_id for record in decision_page.items)
        if decision_page.next_cursor is None:
            break
        cursor = decision_page.next_cursor
    assert seen_names == expected_names
    assert len(seen_ids) == len(set(seen_ids)) == 5


@pytest.mark.integration
async def test_postgres_tree_excludes_workflow_nodes_without_losing_actor_lineage(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, workflow_node, actor_child, actor_grandchild = (new_job_id() for _ in range(4))
    flow_id = new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(
            conn,
            schema,
            workflow_node,
            parent_id=root,
            metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
            step_key="step_a",
        )
        await _seed_hot_job(
            conn,
            schema,
            actor_child,
            parent_id=workflow_node,
            metadata={"root_job_id": str(root)},
        )
        await _seed_hot_job(
            conn,
            schema,
            actor_grandchild,
            parent_id=actor_child,
            metadata={"root_job_id": str(root)},
        )

    inspector = JobInspector(deps.worker_pool, schema)
    root_tree = await inspector.get_job_tree(root)
    child_tree = await inspector.get_job_tree(actor_child)
    grandchild_tree = await inspector.get_job_tree(actor_grandchild)

    assert root_tree is not None
    assert [node.job_id for node in root_tree.nodes] == [root, actor_child, actor_grandchild]
    assert root_tree.connector_links == ((workflow_node, root),)
    assert root_tree.lineage_complete is True
    assert root_tree.truncated is False
    assert root_tree.incomplete_reason is None
    assert child_tree is not None
    assert [node.job_id for node in child_tree.nodes] == [root, actor_child, actor_grandchild]
    assert child_tree.connector_links == ((workflow_node, root),)
    assert child_tree.lineage_complete is True
    assert child_tree.truncated is False
    assert child_tree.incomplete_reason is None
    assert grandchild_tree is not None
    assert grandchild_tree.lineage_complete is True
    assert [node.job_id for node in grandchild_tree.nodes] == [root, actor_child, actor_grandchild]
    assert grandchild_tree.connector_links == ((workflow_node, root),)
    assert await inspector.get_job_tree(workflow_node) is None


@pytest.mark.integration
async def test_postgres_tree_includes_actor_siblings_below_a_workflow_root(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    workflow_root, actor_child, actor_sibling, actor_grandchild = (new_job_id() for _ in range(4))
    flow_id = new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(
            conn,
            schema,
            workflow_root,
            metadata={"flow_id": str(flow_id)},
            step_key="step_a",
        )
        await _seed_hot_job(
            conn,
            schema,
            actor_child,
            parent_id=workflow_root,
            metadata={"root_job_id": str(workflow_root)},
        )
        await _seed_hot_job(
            conn,
            schema,
            actor_sibling,
            parent_id=workflow_root,
            metadata={"root_job_id": str(workflow_root)},
        )
        await _seed_hot_job(
            conn,
            schema,
            actor_grandchild,
            parent_id=actor_child,
            metadata={"root_job_id": str(workflow_root)},
        )

    inspector = JobInspector(deps.worker_pool, schema)
    tree = await inspector.get_job_tree(actor_child)
    sibling_tree = await inspector.get_job_tree(actor_sibling)

    assert tree is not None
    assert tree.root_job_id == workflow_root
    assert [node.job_id for node in tree.nodes] == [
        actor_child,
        actor_sibling,
        actor_grandchild,
    ]
    assert tree.connector_links == ((workflow_root, None),)
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None
    assert sibling_tree is not None
    assert sibling_tree.root_job_id == workflow_root
    assert sibling_tree.nodes == tree.nodes
    assert sibling_tree.connector_links == tree.connector_links


@pytest.mark.integration
async def test_postgres_tree_orders_branches_through_nested_workflow_connectors(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, actor_a, workflow_node, actor_b, sibling = (new_job_id() for _ in range(5))
    flow_id = new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(
            conn, schema, actor_a, parent_id=root, metadata={"root_job_id": str(root)}
        )
        await _seed_hot_job(
            conn,
            schema,
            workflow_node,
            parent_id=actor_a,
            metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
            step_key="step_a",
        )
        await _seed_hot_job(
            conn, schema, actor_b, parent_id=workflow_node, metadata={"root_job_id": str(root)}
        )
        await _seed_hot_job(
            conn, schema, sibling, parent_id=root, metadata={"root_job_id": str(root)}
        )

    inspector = JobInspector(deps.worker_pool, schema)
    root_tree = await inspector.get_job_tree(root)
    nested_tree = await inspector.get_job_tree(actor_b)

    assert root < actor_a < workflow_node < actor_b < sibling
    expected = [root, actor_a, sibling, actor_b]
    assert root_tree is not None
    assert [node.job_id for node in root_tree.nodes] == expected
    assert root_tree.connector_links == ((workflow_node, actor_a),)
    assert root_tree.lineage_complete is True
    assert nested_tree is not None
    assert [node.job_id for node in nested_tree.nodes] == expected
    assert nested_tree.connector_links == ((workflow_node, actor_a),)
    assert nested_tree.lineage_complete is True


@pytest.mark.integration
async def test_postgres_tree_bounds_wide_workflow_connector_scan_honestly(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root = new_job_id()
    flow_id = new_job_id()
    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        for _ in range(30):
            await _seed_hot_job(
                conn,
                schema,
                new_job_id(),
                parent_id=root,
                metadata={"root_job_id": str(root), "flow_id": str(flow_id)},
                step_key="step_a",
            )

    inspector = JobInspector(deps.worker_pool, schema)
    complete = await inspector.get_job_tree(root)
    bounded = await inspector.get_job_tree(root, max_nodes=1)

    assert complete is not None
    assert [node.job_id for node in complete.nodes] == [root]
    assert complete.connector_links == ()
    assert complete.lineage_complete is True
    assert complete.truncated is False
    assert complete.incomplete_reason is None
    assert bounded is not None
    assert [node.job_id for node in bounded.nodes] == [root]
    assert bounded.connector_links == ()
    assert bounded.lineage_complete is False
    assert bounded.truncated is True
    assert bounded.incomplete_reason == "node_limit"


@pytest.mark.integration
async def test_postgres_tree_reports_boundaries_cycles_and_pruning(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    inspector = JobInspector(deps.worker_pool, schema)

    orphan, missing_parent = new_job_id(), new_job_id()
    parent, archived_child = new_job_id(), new_job_id()
    root, leaf = new_job_id(), new_job_id()
    cycle_a, cycle_b = new_job_id(), new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, orphan, parent_id=missing_parent)
        await _seed_hot_job(conn, schema, parent)
        await _seed_hot_job(conn, schema, archived_child, parent_id=parent)
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(conn, schema, leaf, parent_id=root, metadata={"root_job_id": str(root)})
        await _seed_hot_job(conn, schema, cycle_a, parent_id=cycle_b)
        await _seed_hot_job(conn, schema, cycle_b, parent_id=cycle_a)
        await conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'succeeded', finished_at = now() - interval '2 hours' WHERE id = $1",  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
            parent,
        )
        from taskq.testing.pg import prune_terminal_jobs

        await prune_terminal_jobs(conn, schema, retention=timedelta(0))

    missing_tree = await inspector.get_job_tree(orphan)
    assert missing_tree is not None
    assert missing_tree.lineage_complete is False
    assert missing_tree.truncated is False
    assert missing_tree.incomplete_reason == "missing_parent"

    archived_tree = await inspector.get_job_tree(archived_child)
    assert archived_tree is not None
    assert archived_tree.lineage_complete is False
    assert archived_tree.truncated is False
    assert archived_tree.incomplete_reason == "archived_parent"
    assert await inspector.get_job_tree(parent) is None

    ancestor_limited = await inspector.get_job_tree(leaf, max_ancestor_depth=0)
    assert ancestor_limited is not None
    assert ancestor_limited.lineage_complete is False
    assert ancestor_limited.truncated is True
    assert ancestor_limited.incomplete_reason == "depth_limit"

    depth_limited = await inspector.get_job_tree(root, max_depth=0)
    assert depth_limited is not None
    assert depth_limited.lineage_complete is False
    assert depth_limited.truncated is True
    assert depth_limited.incomplete_reason == "depth_limit"

    node_limited = await inspector.get_job_tree(root, max_nodes=1)
    assert node_limited is not None
    assert node_limited.lineage_complete is False
    assert node_limited.truncated is True
    assert node_limited.incomplete_reason == "node_limit"
    assert [node.job_id for node in node_limited.nodes] == [root]

    exact_node_limit = await inspector.get_job_tree(leaf, max_nodes=2)
    assert exact_node_limit is not None
    assert {node.job_id for node in exact_node_limit.nodes} == {root, leaf}
    assert exact_node_limit.lineage_complete is True
    assert exact_node_limit.truncated is False
    assert exact_node_limit.incomplete_reason is None

    exact_depth_limit = await inspector.get_job_tree(leaf, max_depth=0)
    assert exact_depth_limit is not None
    assert {node.job_id for node in exact_depth_limit.nodes} == {root, leaf}
    assert exact_depth_limit.lineage_complete is True
    assert exact_depth_limit.truncated is False
    assert exact_depth_limit.incomplete_reason is None

    omitted_below_leaf = new_job_id()
    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, omitted_below_leaf, parent_id=leaf)
    depth_below_requested = await inspector.get_job_tree(leaf, max_depth=0)
    assert depth_below_requested is not None
    assert {node.job_id for node in depth_below_requested.nodes} == {root, leaf}
    assert depth_below_requested.lineage_complete is False
    assert depth_below_requested.truncated is True
    assert depth_below_requested.incomplete_reason == "depth_limit"

    cycle_tree = await inspector.get_job_tree(cycle_a)
    assert cycle_tree is not None
    assert cycle_tree.lineage_complete is False
    assert cycle_tree.truncated is True
    assert cycle_tree.incomplete_reason == "cycle"

    # Event retention deleting an old decision advances the watermark: the
    # surviving page reports the possible loss, and a job created after the
    # prune does not.
    async with deps.worker_pool.acquire() as conn:
        await _seed_decision_event(
            conn,
            schema,
            leaf,
            name="pruned.decision",
            occurred_at=datetime.now(UTC) - timedelta(days=2),
        )
        await _seed_decision_event(conn, schema, leaf, name="kept.decision")
        deleted = await PostgresBackend.sweep_expired_events(
            conn, schema=schema, retention=timedelta(hours=1), batch_size=100
        )
    assert deleted == 1
    decisions = await inspector.list_decisions(leaf)
    assert decisions.decisions_possibly_pruned is True
    assert [record.name for record in decisions.items] == ["kept.decision"]

    fresh_job = new_job_id()
    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, fresh_job)
        await _seed_decision_event(conn, schema, fresh_job, name="fresh.decision")
    fresh = await inspector.list_decisions(fresh_job)
    assert fresh.decisions_possibly_pruned is False
    assert [record.name for record in fresh.items] == ["fresh.decision"]


@pytest.mark.integration
async def test_postgres_tree_runs_inside_a_read_only_transaction(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, child = new_job_id(), new_job_id()
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    counter_installed = False
    try:
        await install_row_visit_counter(conn, schema)
        counter_installed = True
        await conn.execute(f'DROP POLICY taskq_count_row_visits ON "{schema}".jobs')
        await conn.execute(
            f'CREATE POLICY job_inspection_read_only_visibility ON "{schema}".jobs '
            "USING (current_setting('transaction_read_only') = 'on')"
        )
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(conn, schema, child, parent_id=root)

        pool = RowVisitCounter(deps.worker_pool, schema, method="not_measured")
        tree = await JobInspector(pool, schema).get_job_tree(child)

        assert tree is not None
        assert tree.lineage_complete is True
        assert {node.job_id for node in tree.nodes} == {root, child}
    finally:
        if counter_installed:
            await conn.execute(
                f'DROP POLICY IF EXISTS job_inspection_read_only_visibility ON "{schema}".jobs'
            )
            await conn.execute(f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{schema}".jobs')
            await conn.execute(
                f'CREATE POLICY taskq_count_row_visits ON "{schema}".jobs '
                f'USING ("{schema}".taskq_count_row_visit())'
            )
        await conn.close()


@pytest.mark.integration
async def test_postgres_statement_timeout_releases_a_reusable_checkout(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, child = new_job_id(), new_job_id()
    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(conn, schema, child, parent_id=root)
    inspector = JobInspector(deps.worker_pool, schema, statement_timeout=0.1)

    async with deps.worker_pool.acquire() as holder, holder.transaction():
        await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')
        with pytest.raises(asyncpg.QueryCanceledError):
            await inspector.list_children(root)

    recovered = await inspector.list_children(root)
    assert [node.job_id for node in recovered.items] == [child]


@pytest.mark.integration
async def test_postgres_acquire_timeout_bounds_a_saturated_pool(
    module_pg_schema: ModulePgSchema,
) -> None:
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
    try:
        inspector = JobInspector(pool, module_pg_schema.schema_name, acquire_timeout=0.05)
        async with pool.acquire():
            with pytest.raises(TimeoutError):
                await inspector.list_children(new_job_id())
    finally:
        await pool.close()


@pytest.mark.integration
async def test_postgres_children_pages_follow_forward_keyset_after_late_commit(
    clean_jobs_app: JobsApp,
) -> None:
    """Forward continuation skips a behind-cursor late commit; a fresh traversal sees it."""
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    parent, earlier_child, later_child, latest_child = (new_job_id() for _ in range(4))
    inspector = JobInspector(deps.worker_pool, schema)

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, parent)
    async with (
        deps.worker_pool.acquire() as earlier_writer,
        deps.worker_pool.acquire() as later_writer,
    ):
        async with earlier_writer.transaction():
            await _seed_hot_job(
                conn=earlier_writer, schema=schema, job_id=earlier_child, parent_id=parent
            )
            await _seed_hot_job(
                conn=later_writer, schema=schema, job_id=later_child, parent_id=parent
            )
            await _seed_hot_job(
                conn=later_writer, schema=schema, job_id=latest_child, parent_id=parent
            )
            first_page = await inspector.list_children(parent, limit=1)
        following_page = await inspector.list_children(
            parent, cursor=first_page.next_cursor, limit=1
        )
        fresh_page = await inspector.list_children(parent, limit=3)

    assert earlier_child < later_child < latest_child
    assert [node.job_id for node in first_page.items] == [later_child]
    assert first_page.next_cursor == str(later_child)
    assert [node.job_id for node in following_page.items] == [latest_child]
    assert following_page.next_cursor is None
    assert [node.job_id for node in fresh_page.items] == [
        earlier_child,
        later_child,
        latest_child,
    ]


@pytest.mark.integration
async def test_postgres_decision_pages_follow_forward_keyset_after_late_commit(
    clean_jobs_app: JobsApp,
) -> None:
    """Forward continuation skips a behind-cursor late commit; a fresh traversal sees it."""
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    job_id = new_job_id()
    inspector = JobInspector(deps.worker_pool, schema)

    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, job_id)
    async with (
        deps.worker_pool.acquire() as earlier_writer,
        deps.worker_pool.acquire() as later_writer,
    ):
        async with earlier_writer.transaction():
            earlier_id = await _seed_decision_event(earlier_writer, schema, job_id, name="earlier")
            later_id = await _seed_decision_event(later_writer, schema, job_id, name="later")
            latest_id = await _seed_decision_event(later_writer, schema, job_id, name="latest")
            first_page = await inspector.list_decisions(job_id, limit=1)
        following_page = await inspector.list_decisions(
            job_id, cursor=first_page.next_cursor, limit=1
        )
        fresh_page = await inspector.list_decisions(job_id, limit=3)

    assert earlier_id < later_id < latest_id
    assert [record.name for record in first_page.items] == ["later"]
    assert first_page.next_cursor is not None
    assert [record.name for record in following_page.items] == ["latest"]
    assert following_page.next_cursor is None
    assert [record.name for record in fresh_page.items] == ["earlier", "later", "latest"]


@pytest.mark.integration
@pytest.mark.parametrize("backend_kind", ["memory", "postgres"])
async def test_job_inspector_semantic_parity_between_memory_and_postgres(
    backend_kind: str,
    clean_jobs_app: JobsApp,
) -> None:
    """Identical lineage, bound, cycle, child-paging, and decision-paging
    scenarios produce the same observable results across ``InMemoryBackend``
    and ``PostgresBackend`` through ``JobInspector.from_backend``."""
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, child_a, child_b, grandchild = (new_job_id() for _ in range(4))
    missing_parent, orphan = new_job_id(), new_job_id()
    cycle_a, cycle_b = new_job_id(), new_job_id()
    t0 = _START
    t1 = _START + timedelta(seconds=1)
    t2 = _START + timedelta(seconds=2)

    if backend_kind == "memory":
        mem = _backend()
        await _seed_memory_job(mem, root)
        await _seed_memory_job(mem, child_a, parent_id=root, metadata={"root_job_id": str(root)})
        await _seed_memory_job(mem, child_b, parent_id=root, metadata={"root_job_id": str(root)})
        await _seed_memory_job(
            mem, grandchild, parent_id=child_a, metadata={"root_job_id": str(root)}
        )
        await _seed_memory_job(mem, orphan, parent_id=missing_parent)
        await _seed_memory_job(mem, cycle_a)
        await _seed_memory_job(mem, cycle_b, parent_id=cycle_a)
        mem._jobs[cycle_a] = replace(mem._jobs[cycle_a], parent_id=cycle_b)
        for name, occurred_at in (
            ("d.first", t0),
            ("d.tie_1", t1),
            ("d.tie_2", t1),
            ("d.last", t2),
        ):
            mem.advance_clock_to(occurred_at)
            await mem.append_decision_event(
                grandchild,
                {
                    "version": 1,
                    "origin": "actor",
                    "name": name,
                    "outcome": "ok",
                    "reason": None,
                    "alternatives": [],
                    "correlation_key": None,
                    "data": None,
                    "step_key": None,
                    "map_index": None,
                    "attempt": 1,
                    "claim_epoch": None,
                    "iteration": None,
                },
            )
        backend: object = mem
    else:
        async with deps.worker_pool.acquire() as conn:
            await _seed_hot_job(conn, schema, root)
            await _seed_hot_job(
                conn, schema, child_a, parent_id=root, metadata={"root_job_id": str(root)}
            )
            await _seed_hot_job(
                conn, schema, child_b, parent_id=root, metadata={"root_job_id": str(root)}
            )
            await _seed_hot_job(
                conn, schema, grandchild, parent_id=child_a, metadata={"root_job_id": str(root)}
            )
            await _seed_hot_job(conn, schema, orphan, parent_id=missing_parent)
            await _seed_hot_job(conn, schema, cycle_a)
            await _seed_hot_job(conn, schema, cycle_b, parent_id=cycle_a)
            await conn.execute(
                f'UPDATE "{schema}".jobs SET parent_id = $1 WHERE id = $2',  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
                cycle_b,
                cycle_a,
            )
            for name, occurred_at in (
                ("d.first", t0),
                ("d.tie_1", t1),
                ("d.tie_2", t1),
                ("d.last", t2),
            ):
                await _seed_decision_event(
                    conn, schema, grandchild, name=name, occurred_at=occurred_at
                )
        backend = clean_jobs_app.backend

    inspector = JobInspector.from_backend(backend)

    # Multi-level ancestor walk + descendant ordering
    tree = await inspector.get_job_tree(grandchild)
    assert tree is not None
    assert tree.requested_job_id == grandchild
    assert tree.root_job_id == root
    assert tree.lineage_complete is True
    assert tree.truncated is False
    assert tree.incomplete_reason is None
    assert [node.job_id for node in tree.nodes] == [root, *sorted([child_a, child_b]), grandchild]
    assert all(node.is_workflow_node is False for node in tree.nodes)

    # Depth and node bounds
    depth_bounded = await inspector.get_job_tree(root, max_depth=1)
    assert depth_bounded is not None
    assert depth_bounded.lineage_complete is False
    assert depth_bounded.truncated is True
    assert depth_bounded.incomplete_reason == "depth_limit"
    assert {node.job_id for node in depth_bounded.nodes} == {root, child_a, child_b}

    node_bounded = await inspector.get_job_tree(root, max_nodes=2)
    assert node_bounded is not None
    assert node_bounded.lineage_complete is False
    assert node_bounded.truncated is True
    assert node_bounded.incomplete_reason == "node_limit"
    assert len(node_bounded.nodes) == 2

    # Missing parent and cycle
    orphan_tree = await inspector.get_job_tree(orphan)
    assert orphan_tree is not None
    assert orphan_tree.lineage_complete is False
    assert orphan_tree.truncated is False
    assert orphan_tree.incomplete_reason == "missing_parent"

    cycle_tree = await inspector.get_job_tree(cycle_b)
    assert cycle_tree is not None
    assert cycle_tree.lineage_complete is False
    assert cycle_tree.truncated is True
    assert cycle_tree.incomplete_reason == "cycle"

    # Direct children forward keyset paging
    paged_children: list[JobId] = []
    cursor: str | None = None
    while True:
        child_page = await inspector.list_children(root, cursor=cursor, limit=1)
        assert all(node.is_workflow_node is False for node in child_page.items)
        paged_children.extend(node.job_id for node in child_page.items)
        if child_page.next_cursor is None:
            break
        cursor = child_page.next_cursor
    assert paged_children == sorted([child_a, child_b])

    # Decision ordering and keyset paging
    paged_decisions: list[str] = []
    cursor = None
    while True:
        decision_page = await inspector.list_decisions(grandchild, cursor=cursor, limit=2)
        assert decision_page.decisions_possibly_pruned is False
        paged_decisions.extend(record.name for record in decision_page.items)
        if decision_page.next_cursor is None:
            break
        cursor = decision_page.next_cursor
    assert paged_decisions == ["d.first", "d.tie_1", "d.tie_2", "d.last"]


@pytest.mark.integration
async def test_postgres_decision_pages_visit_bounded_rows_without_sequential_scan(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root = new_job_id()
    async with deps.worker_pool.acquire() as conn:
        await _seed_hot_job(conn, schema, root)
        await conn.execute(
            f"""\
INSERT INTO "{schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status, priority,
    scheduled_at, schedule_to_close, metadata
)
SELECT uuidv7(), 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
       'pending', 0, now(), now() + interval '1 hour', '{{}}'::jsonb
FROM generate_series(1, 200)"""  # noqa: S608  # Why: schema is an integration fixture identifier; filler seed only.
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
            "SELECT j.id, "
            "       timestamptz '2025-01-01 00:00:00+00' + (seq * interval '1 millisecond'), "
            "       'decision', jsonb_build_object("
            "'version', 1, 'origin', 'actor', 'name', 'decide', 'outcome', 'ok') "
            f'FROM "{schema}".jobs AS j CROSS JOIN generate_series(1, 500) AS seq '
            "WHERE j.id <> $1",
            root,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
            "SELECT $1, "
            "       timestamptz '2025-01-01 00:00:00+00' + (seq * interval '1 millisecond'), "
            "       'decision', jsonb_build_object("
            "'version', 1, 'origin', 'actor', 'name', 'decide', 'outcome', 'ok') "
            "FROM generate_series(1, 300) AS seq",
            root,
        )
        await conn.execute(f'ANALYZE "{schema}".job_events')
        first_row = await conn.fetchrow(
            f'SELECT occurred_at, id FROM "{schema}".job_events '  # noqa: S608  # Why: schema is an integration fixture identifier; every value is $N-bound.
            "WHERE job_id = $1 ORDER BY occurred_at, id LIMIT 1",
            root,
        )
        assert first_row is not None

        from taskq.inspection import _inspection_sql  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must audit the production statement.

        statements = _inspection_sql(schema)
        record = await conn.fetchrow(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statements.decisions_page}",
            root,
            "decision",
            101,
        )
        keyset_record = await conn.fetchrow(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statements.decisions_page_after}",
            root,
            first_row["occurred_at"],
            int(first_row["id"]),
            "decision",
            101,
        )

    for plan_record, label in ((record, "first"), (keyset_record, "keyset")):
        assert plan_record is not None
        raw = plan_record[0]
        entry = raw[0] if isinstance(raw, list) else json.loads(raw)[0]
        nodes = list(plan_tree(entry["Plan"]))
        seq_scans = [
            node
            for node in nodes
            if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "job_events"
        ]
        assert not seq_scans, (
            f"decision pagination ({label} page) performed a sequential scan on job_events: "
            f"{json.dumps(nodes, default=str)[:800]}"
        )

    async with deps.worker_pool.acquire() as conn:
        await install_row_visit_counter(conn, schema, table="job_events")
    try:
        counter = RowVisitCounter(deps.worker_pool, schema, method="fetch", force_read_write=True)
        inspector = JobInspector(counter, schema)
        first_page = await inspector.list_decisions(root, limit=100)
        assert len(first_page.items) == 100
        assert first_page.next_cursor is not None
        assert counter.per_statement[-1] <= 350, (
            f"first decision page visited {counter.per_statement[-1]} rows against 100k filler events"
        )
        second_page = await inspector.list_decisions(root, cursor=first_page.next_cursor, limit=100)
        assert len(second_page.items) == 100
        assert counter.per_statement[-1] <= 250, (
            f"second decision page visited {counter.per_statement[-1]} rows"
        )
    finally:
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{schema}".job_events'
            )
            await conn.execute(f'ALTER TABLE "{schema}".job_events DISABLE ROW LEVEL SECURITY')


@pytest.mark.integration
async def test_postgres_lineage_queries_have_no_sequential_scan_on_jobs(
    clean_jobs_app: JobsApp,
) -> None:
    deps = clean_jobs_app.deps
    schema: str = deps.settings.schema_name
    root, child, grandchild = new_job_id(), new_job_id(), new_job_id()

    async with deps.worker_pool.acquire() as conn:
        await conn.execute(
            f"""\
INSERT INTO "{schema}".jobs (
    id, actor, queue, payload, max_attempts, retry_kind, status, priority,
    scheduled_at, schedule_to_close, metadata
)
SELECT uuidv7(), 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
       'pending', 0, now(), now() + interval '1 hour', '{{}}'::jsonb
FROM generate_series(1, 3000)"""  # noqa: S608  # Why: schema is an integration fixture identifier; filler seed only.
        )
        await _seed_hot_job(conn, schema, root)
        await _seed_hot_job(
            conn, schema, child, parent_id=root, metadata={"root_job_id": str(root)}
        )
        await _seed_hot_job(
            conn, schema, grandchild, parent_id=child, metadata={"root_job_id": str(root)}
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')

    from taskq.inspection import _inspection_sql  # pyright: ignore[reportPrivateUsage]  # Why: the EXPLAIN pin must audit the production SQL statements.

    sql = _inspection_sql(schema)
    checks: list[tuple[str, str, tuple[object, ...]]] = [
        ("ancestor_chain", sql.ancestor_chain, (grandchild, 128)),
        ("descendant_walk", sql.descendant_walk, (root, 16, 202, (child,))),
        ("children_page", sql.children_page, (root, None, 51)),
    ]
    async with deps.worker_pool.acquire() as conn:
        for name, statement, args in checks:
            record = await conn.fetchrow(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}", *args
            )
            assert record is not None, f"{name}: EXPLAIN returned no row"
            raw = record[0]
            entry = raw[0] if isinstance(raw, list) else json.loads(raw)[0]
            nodes = list(plan_tree(entry["Plan"]))
            seq_scans = [
                node
                for node in nodes
                if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
            ]
            assert not seq_scans, (
                f"{name} performed a sequential scan on jobs: "
                f"{json.dumps(nodes, default=str)[:800]}"
            )
            if name in ("descendant_walk", "children_page"):
                index_names = sorted(
                    {str(node["Index Name"]) for node in nodes if node.get("Index Name")}
                )
                assert "jobs_wf_children_idx" in index_names, (
                    f"{name} did not seek jobs_wf_children_idx: {index_names}"
                )
        await install_row_visit_counter(conn, schema, table="jobs")
    try:
        counter = RowVisitCounter(deps.worker_pool, schema, method="fetch", force_read_write=True)
        inspector = JobInspector(counter, schema)
        tree = await inspector.get_job_tree(grandchild)
        assert tree is not None
        assert len(tree.nodes) == 3
        assert sum(counter.per_statement) < 50, (
            f"get_job_tree visited {sum(counter.per_statement)} rows against 3000 filler jobs"
        )
        before_children = len(counter.per_statement)
        children = await inspector.list_children(root, limit=10)
        assert [node.job_id for node in children.items] == [child]
        assert sum(counter.per_statement[before_children:]) < 20
    finally:
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{schema}".jobs')
            await conn.execute(f'ALTER TABLE "{schema}".jobs DISABLE ROW LEVEL SECURITY')

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE) or renders a production statement constant; all values are $n-bound.
"""The workflow root indexes (01.00.46_01.._04): definitions, population, and
plan pins for the statements they serve.

Four partial B-tree indexes ship over the workflow root population and must
stay root-only: every one of them is written on the create/terminal edge, on
rows the producer or the run's own terminal write already touches.

* ``jobs_wf_active_roots_scope_idx`` — the bounded-admission count
  (``FLOW_ACTIVE_RUN_COUNT_SQL``).
* ``jobs_wf_root_identity_idx`` — the windowed-dedupe preflight
  (``FLOW_UNIQUE_FOR_PREFLIGHT_SQL``), whose window bound must be a B-tree
  range condition rather than a post-scan filter.
* ``jobs_wf_on_terminal_pending_idx`` — the unsettled terminal-hook root probe
  (its consumer ships with the terminal-hook settlement, and the index is empty
  until a run declares one).
* ``jobs_wf_on_terminal_pending_status_idx`` — that same population keyed by
  terminal status, which is how the hook-backlog sampler reads it one status
  at a time (``_QUERY_TERMINAL_HOOKS_BACKLOG_SQL_TEMPLATE``); without the
  status leading key the per-status slice is a status scan of settled history.

The population pins prove the partial predicates do their job by watching the
index size: a bulk of rows the predicate must exclude leaves the index at its
build size, and a bulk it must cover grows it. That is the real observable
effect of a partial index, and it is what keeps vanilla jobs and workflow step
nodes out of these access paths.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.workflows._sql import WorkflowSql
from tests._pg_visibility import vacuum_until_all_visible

pytestmark = pytest.mark.integration

_ACTIVE_INDEX = "jobs_wf_active_roots_scope_idx"
_IDENTITY_INDEX = "jobs_wf_root_identity_idx"
_TERMINAL_INDEX = "jobs_wf_on_terminal_pending_idx"
_TERMINAL_STATUS_INDEX = "jobs_wf_on_terminal_pending_status_idx"

_VANILLA = "vanilla"
_STEP_NODE = "step_node"
_LIVE_ROOT = "live_root"
_ROOT_WITHOUT_IDENTITY = "root_without_identity"
_TERMINAL_ROOT = "terminal_root"
_IDENTITY_ROOT = "identity_root"
_MARKED_LIVE_ROOT = "marked_live_root"
_MARKED_TERMINAL_ROOT = "marked_terminal_root"


@dataclass(frozen=True, slots=True)
class _RowShape:
    """One seeded row's shape: the columns the producer predicates read."""

    step_key: str | None
    status: str
    identity_key: str | None = None
    on_terminal_pending: bool = False


_SHAPES: dict[str, _RowShape] = {
    # Vanilla unique_for jobs and workflow steps can carry identity keys too;
    # root-only indexes must exclude those rows as well as keyless ones.
    _VANILLA: _RowShape(step_key=None, status="pending", identity_key="vanilla-account"),
    _STEP_NODE: _RowShape(step_key="prepare", status="running", identity_key="step-account"),
    _LIVE_ROOT: _RowShape(step_key="__flow__", status="running"),
    _ROOT_WITHOUT_IDENTITY: _RowShape(step_key="__flow__", status="running"),
    _TERMINAL_ROOT: _RowShape(step_key="__flow__", status="succeeded"),
    _IDENTITY_ROOT: _RowShape(step_key="__flow__", status="running", identity_key="acct-7"),
    _MARKED_LIVE_ROOT: _RowShape(step_key="__flow__", status="running", on_terminal_pending=True),
    _MARKED_TERMINAL_ROOT: _RowShape(
        step_key="__flow__", status="succeeded", on_terminal_pending=True
    ),
}


async def _migrated_schema(pg_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    """A throwaway migrated schema (this module's own; dropped at teardown).

    A raw schema rather than the module template keeps these pins off the
    workflow root-status teardown: they seed rows directly to exercise index population,
    not to drive a run.
    """
    schema = f"producer_idx_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        # The shared test cluster runs synchronous_commit=off; that defers the
        # visibility-map update VACUUM logs, so an index-only scan's heap-fetch
        # count would measure the cluster's commit policy instead of the
        # covering index. This session only touches a throwaway schema.
        await conn.execute("SET synchronous_commit = on")
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await migrate_mod.apply_pending(conn, schema=schema)
        yield conn, schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest_asyncio.fixture(scope="module")
async def producer_index_schema(pg_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    async for pair in _migrated_schema(pg_dsn):
        yield pair


async def _seed_rows(
    conn: asyncpg.Connection,
    schema: str,
    count: int,
    shape: _RowShape,
    *,
    scope: str = "workflow-run:plan",
    created_at_offset_minutes: int = 0,
    label: str = "seed",
) -> None:
    """Seed *count* jobs rows with one shape's column values."""
    records = [
        (
            new_uuid(),
            "wf",
            "default",
            "{}",
            3,
            "transient",
            shape.status,
            shape.step_key,
            scope if shape.step_key == "__flow__" else "",
            f"{label}-{new_uuid().hex}",
            shape.identity_key,
            json.dumps({"wf_on_terminal_pending": True}) if shape.on_terminal_pending else "{}",
        )
        for _ in range(count)
    ]
    await conn.executemany(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, idempotency_scope, idempotency_key, identity_key, "
        "metadata, created_at, finished_at) VALUES "
        "($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, "
        "clock_timestamp() - $13::interval, clock_timestamp())",
        [(*record, timedelta(minutes=created_at_offset_minutes)) for record in records],
    )


async def _index_facts(conn: asyncpg.Connection, schema: str) -> dict[str, dict[str, Any]]:
    rows = await conn.fetch(
        """
        SELECT c.relname AS name,
               i.indisvalid AS is_valid,
               i.indisready AS is_ready,
               pg_get_indexdef(i.indexrelid) AS definition,
               pg_get_expr(i.indpred, i.indrelid) AS predicate,
               pg_relation_size(c.oid) AS size_bytes
        FROM pg_class c
        JOIN pg_index i ON i.indexrelid = c.oid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = ANY($2::text[])
        """,
        schema,
        [_ACTIVE_INDEX, _IDENTITY_INDEX, _TERMINAL_INDEX, _TERMINAL_STATUS_INDEX],
    )
    return {str(row["name"]): dict(row) for row in rows}


async def _index_size(conn: asyncpg.Connection, schema: str, index_name: str) -> int:
    return int((await _index_facts(conn, schema))[index_name]["size_bytes"])


async def _explain(conn: asyncpg.Connection, statement: str, *params: object) -> dict[str, Any]:
    """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) the production statement with
    sequential scans disabled, so the plan names the access path the index is
    supposed to win."""
    async with conn.transaction():
        await conn.execute("SET LOCAL enable_seqscan = off")
        rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {statement}", *params)
    return json.loads(rows[0][0])[0]


def _scan_nodes(plan: dict[str, Any], relation: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []

    def walk(node: dict[str, Any]) -> None:
        if node.get("Relation Name") == relation:
            found.append(node)
        for child in node.get("Plans", []):
            walk(child)

    walk(plan["Plan"])
    return found


def _node_types(plan: dict[str, Any]) -> list[str]:
    found: list[str] = []

    def walk(node: dict[str, Any]) -> None:
        found.append(str(node.get("Node Type")))
        for child in node.get("Plans", []):
            walk(child)

    walk(plan["Plan"])
    return found


async def test_producer_indexes_are_valid_root_scoped_partials(
    producer_index_schema: tuple[asyncpg.Connection, str],
) -> None:
    conn, schema = producer_index_schema
    facts = await _index_facts(conn, schema)

    assert set(facts) == {
        _ACTIVE_INDEX,
        _IDENTITY_INDEX,
        _TERMINAL_INDEX,
        _TERMINAL_STATUS_INDEX,
    }
    for name, fact in facts.items():
        assert fact["is_valid"], f"{name} is not a valid index"
        assert fact["is_ready"], f"{name} is not ready"
        assert "step_key = '__flow__'::text" in str(fact["predicate"]), (
            f"{name} is not scoped to the run roots: {fact['predicate']}"
        )

    assert "USING btree (idempotency_scope)" in facts[_ACTIVE_INDEX]["definition"]
    active_predicate = str(facts[_ACTIVE_INDEX]["predicate"])
    assert "status = ANY" in active_predicate
    for active_status in ("pending", "scheduled", "running"):
        assert f"'{active_status}'::" in active_predicate, active_predicate

    identity = facts[_IDENTITY_INDEX]
    assert (
        "USING btree (idempotency_scope, identity_key, created_at DESC, id)"
        in identity["definition"]
    )
    assert "INCLUDE (status, required_worker_schema)" in identity["definition"]
    assert "identity_key IS NOT NULL" in str(identity["predicate"]), identity["predicate"]

    terminal = facts[_TERMINAL_INDEX]
    assert "USING btree (finished_at, id)" in terminal["definition"]
    terminal_predicate = str(terminal["predicate"])
    assert "wf_on_terminal_pending" in terminal_predicate, terminal_predicate
    for terminal_status in ("succeeded", "failed", "cancelled", "crashed", "abandoned"):
        assert f"'{terminal_status}'::" in terminal_predicate, terminal_predicate

    # The same population keyed by status: the sampler's per-status slice needs
    # the status equality AND the (finished_at, id) order in the key itself. An
    # unrelated definition here silently returns the sampler to a status scan
    # of the settled history.
    terminal_status = facts[_TERMINAL_STATUS_INDEX]
    assert "USING btree (status, finished_at, id)" in terminal_status["definition"]
    assert str(terminal_status["predicate"]) == str(terminal_predicate), (
        "the two unsettled-hook indexes must hold the same population: "
        f"{terminal_status['predicate']} vs {terminal_predicate}"
    )


@pytest.mark.parametrize(
    ("index_name", "nonmatching", "matching"),
    [
        pytest.param(
            _ACTIVE_INDEX,
            (_VANILLA, _STEP_NODE, _TERMINAL_ROOT),
            _LIVE_ROOT,
            id="active-roots-excludes-non-roots-and-terminal-roots",
        ),
        pytest.param(
            _IDENTITY_INDEX,
            (_VANILLA, _STEP_NODE, _ROOT_WITHOUT_IDENTITY),
            _IDENTITY_ROOT,
            id="root-identity-excludes-non-roots-and-keyless-roots",
        ),
        pytest.param(
            _TERMINAL_INDEX,
            (_VANILLA, _STEP_NODE, _TERMINAL_ROOT, _MARKED_LIVE_ROOT),
            _MARKED_TERMINAL_ROOT,
            id="terminal-pending-excludes-unmarked-terminal-and-marked-live-roots",
        ),
        pytest.param(
            _TERMINAL_STATUS_INDEX,
            (_VANILLA, _STEP_NODE, _TERMINAL_ROOT, _MARKED_LIVE_ROOT),
            _MARKED_TERMINAL_ROOT,
            id="terminal-pending-status-excludes-unmarked-terminal-and-marked-live-roots",
        ),
    ],
)
async def test_partial_index_holds_only_its_root_population(
    producer_index_schema: tuple[asyncpg.Connection, str],
    index_name: str,
    nonmatching: tuple[str, ...],
    matching: str,
) -> None:
    conn, schema = producer_index_schema
    await conn.execute(f'TRUNCATE "{schema}".jobs CASCADE')
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    baseline = await _index_size(conn, schema, index_name)

    for shape_name in nonmatching:
        await _seed_rows(conn, schema, 500, _SHAPES[shape_name], label=shape_name)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    assert await _index_size(conn, schema, index_name) == baseline, (
        f"{index_name} grew on rows its partial predicate must exclude "
        f"(shapes: {nonmatching}) — vanilla jobs, step nodes, or keyless/marked "
        "roots would pay the index's write cost for nothing"
    )

    await _seed_rows(conn, schema, 1000, _SHAPES[matching], label=matching)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    assert await _index_size(conn, schema, index_name) > baseline, (
        f"{index_name} did not grow on the population it exists to serve "
        f"({matching}) — the population pin itself would be blind"
    )


async def test_active_run_count_reads_only_live_roots_through_the_index(
    producer_index_schema: tuple[asyncpg.Connection, str],
) -> None:
    conn, schema = producer_index_schema
    wsql = WorkflowSql.build(schema)
    await conn.execute(f'TRUNCATE "{schema}".jobs CASCADE')

    target_scope = "workflow-run:active-plan-target"
    for _ in range(30):
        for status in ("pending", "scheduled", "running"):
            await _seed_rows(conn, schema, 1, _RowShape("__flow__", status), scope=target_scope)
    await _seed_rows(conn, schema, 30, _SHAPES[_LIVE_ROOT], scope="workflow-run:other-workflow")
    await _seed_rows(conn, schema, 1000, _SHAPES[_VANILLA], label="vanilla")
    await _seed_rows(conn, schema, 1000, _SHAPES[_STEP_NODE], label="step")
    # Complete the visibility map so the index-only scan's heap-fetch count
    # reflects the covering index rather than concurrent snapshot lag.
    await vacuum_until_all_visible(conn, schema, "jobs")

    active = await conn.fetchval(wsql.flow_active_run_count, target_scope)
    assert active == 90, f"the admission count missed live roots for one workflow: {active}"

    plan = await _explain(conn, wsql.flow_active_run_count, target_scope)
    scans = _scan_nodes(plan, "jobs")
    assert len(scans) == 1, f"expected one jobs scan, got {scans}"
    scan = scans[0]
    assert scan["Node Type"] == "Index Only Scan", (
        f"the admission count heap-fetches live roots instead of walking the "
        f"root-only index: {scan['Node Type']}"
    )
    assert scan["Index Name"] == _ACTIVE_INDEX, scan.get("Index Name")
    assert scan["Heap Fetches"] == 0, scan
    assert scan["Actual Rows"] == 90, (
        f"the index walk covered {scan['Actual Rows']} rows for a workflow with 90 live "
        "roots — the count is reading other workflows or other row classes"
    )


async def test_unique_for_preflight_pushes_the_window_into_the_index_cond(
    producer_index_schema: tuple[asyncpg.Connection, str],
) -> None:
    conn, schema = producer_index_schema
    wsql = WorkflowSql.build(schema)
    await conn.execute(f'TRUNCATE "{schema}".jobs CASCADE')

    scope = "workflow-run:dedupe-plan-target"
    identity = "acct-plan"
    newest = new_uuid()
    # Rows straight from the production claim path's shape: four in-window
    # incarnations (newest first by created_at) plus one outside the window.
    offsets = [(1, newest), (2, new_uuid()), (3, new_uuid()), (90, new_uuid())]
    for minutes, row_id in offsets:
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, idempotency_scope, idempotency_key, "
            "identity_key, metadata, created_at) VALUES "
            "($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'running', '__flow__', "
            "$2, $3, $4, '{}'::jsonb, clock_timestamp() - $5::interval)",
            row_id,
            scope,
            f"run-{minutes}",
            identity,
            timedelta(minutes=minutes),
        )
    await _seed_rows(conn, schema, 1000, _SHAPES[_VANILLA], label="vanilla")
    await _seed_rows(conn, schema, 1000, _SHAPES[_STEP_NODE], label="step")
    await vacuum_until_all_visible(conn, schema, "jobs")

    window = timedelta(minutes=15)
    states = ["pending", "scheduled", "running", "succeeded"]
    hit = await conn.fetchrow(wsql.flow_unique_for_preflight, scope, identity, states, window)
    assert hit is not None
    assert hit["id"] == newest, (
        "the dedupe preflight did not return the newest in-window incarnation — "
        "the window bound or the ordering is not the index's own"
    )

    plan = await _explain(conn, wsql.flow_unique_for_preflight, scope, identity, states, window)
    scans = _scan_nodes(plan, "jobs")
    assert len(scans) == 1, f"expected one jobs scan, got {scans}"
    scan = scans[0]
    assert scan["Node Type"] == "Index Only Scan", scan["Node Type"]
    assert scan["Index Name"] == _IDENTITY_INDEX, scan.get("Index Name")
    assert scan["Heap Fetches"] == 0, scan
    index_cond = str(scan.get("Index Cond", ""))
    assert "created_at >" in index_cond, (
        f"the dedupe window is not an Index Cond — every candidate root in the scope "
        f"would be filtered after the scan: {index_cond!r}"
    )
    assert "statement_timestamp()" in index_cond, (
        f"the window bound is not the STABLE statement timestamp the index can plan "
        f"against: {index_cond!r}"
    )
    assert "Sort" not in _node_types(plan), (
        "the dedupe preflight sorts after the scan — the DESC key ordering is gone"
    )

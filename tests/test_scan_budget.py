"""Scan-regression pins: the hot claim/poll/page paths must run on indexes
at depth, on the REAL seeded tables.

The scale campaign (benchmarks/backlog_throughput.py,
benchmarks/archive_scale.py, artifacts in benchmarks/results/) measured the
hot paths at real backlog and archive depth. This module pins the plan
SHAPES those numbers depend on, so a future regression to a scan goes red
in CI instead of redrawing a curve nobody is watching. The doctrine is the
sibling depth-bound pin's (tests/test_dispatch_backlog_depth_bound.py):
EXPLAIN-based assertions on production SQL rendered against seeded tables,
row counts (not wall time) as the assertion medium.

Pins, one per hot path:

* **claim** — the dispatch CTE (both queue modes) at a 100k due backlog:
  the widest node's row work stays bounded (the depth-bound pin's contract,
  re-stated at campaign depth), the round's PostgreSQL 18 ``Index Searches``
  say it really sought, and the plan PostgreSQL builds under
  ``EXPLAIN (GENERIC_PLAN)`` — a separate statement, because PostgreSQL
  forbids combining it with ``ANALYZE`` — keeps its index shape and estimates
  a top-node output inside the round's own admission bound.
* **poll** — the claimable probe (the dispatch loop's every-tick
  existence probe): bounded row work at depth. A bounded Seq Scan under the
  probe's existence LIMIT is legitimate here (the row-work oracle counts what
  the LIMIT let it touch), so this pin is the touched count, not a node type.
* **admin archive page** — the archive tab's keyset walk at archive
  depth: page 1 and a deep value-cursor page must both run on
  ``jobs_archive_page_idx`` (migration 01.00.21_01) as Index Scan seeks,
  never a Seq Scan or a Filter-only scan. This is the regression pin for
  the campaign's regression: before 01.00.21_01 no shipped index served the
  tab's ``finished_at DESC NULLS last, id DESC`` ordering (every page
  top-N sorted the whole archive — the committed sweep artifact's
  3.81 ms/page @ 10k → 135.82 ms/page @ 2M plain points; the 10M
  before/after legs in archive-scale.json's pagination_pathology: 690 ms
  vs 0.47 ms), and before the builder's UNION split the or-wrapped
  cursor predicate defeated index-condition extraction (23.9 ms per
  cursor page, 58k rows removed by filter, at a 100k archive; the bare
  row compare seeks at 0.13 ms —
  benchmarks/results/archive-scale-before.json, the full A/B
  series). The
  behavioral half walks five real pages against a reference ORDER BY and
  asserts row identity, so the two-branch shape cannot quietly drop or
  duplicate rows (the archive seed carries NULL finished_at rows: the
  NULL tail the second branch exists to serve).

The dispatch EXPLAIN ANALYZE legs execute the claim UPDATE — each re-seeds
its own backlog first, exactly like the sibling depth-bound pin.

Already-owned plan pins are cross-referenced here rather than duplicated:

* Partition batch walk and slot summary:
  tests/test_queue_partition_assembled_acceptance.py::test_the_batch_walk_is_index_served_and_the_slot_summary_is_index_eligible.
* DLQ open page, summary, prune, and redrive source: tests/test_dlq_redrive_pg.py,
  tests/test_dead_letter_summary_pg.py, tests/test_dlq_leader_observability.py,
  tests/test_index_audit.py.
* Workflow admission count and windowed dedupe preflight:
  tests/test_wf_producer_indexes.py.
* Emit-capacity waiter probe: tests/test_wf_emit_wake_recovery.py::test_waiter_probe_populated_cap_uses_partial_index.
* Emit-capacity observation: tests/test_wf_park_envelope_control.py::test_hoisted_observation_at_the_control2_shape.
* Terminal-hook backstop batch: tests/test_wf_on_terminal_hook.py::test_the_backstop_batch_is_bounded_and_index_served.
* Sweep flow-fenced arm: tests/test_wf_sweep_pins.py::test_the_flow_fenced_arm_is_index_served_on_a_fleet_shape.
* Status rollup, per-node read, maintenance leg, and progress sampler:
  tests/test_wf_status_pins.py::test_rollup_cost_gate_index_driven.
* RunReviewer.list_forks metadata GIN page:
  tests/test_wf_diff.py::test_list_forks_uses_metadata_gin_index_without_jobs_scan.
* Default RunReviewer.diff_runs zero-result selection and bounded diff_run_steps_bounded:
  tests/test_wf_diff.py::test_diff_runs_classifies_real_fork_without_reading_results and
  tests/test_wf_review.py.
* RunReviewer parent manifest detoast buffer budget and flow-scoped wf_edge_flow_idx:
  tests/test_wf_review.py::test_parent_manifest_does_not_detoast_legacy_null_size_parent_results,
  tests/test_pg18_uuidv7_and_max_uuid.py, and tests/test_wf_retention_migration_pins.py.
* JobInspector.get_job_tree lineage queries:
  tests/test_job_inspection.py::test_postgres_lineage_queries_have_no_sequential_scan_on_jobs.
* The 500-row watch_events page-shape pins: tests/test_events_poll_parity_pg.py.

Pins added here are the genuinely uncovered plan and scale families: watch_events
keyset pages and the retention watermark at 100k events, all six chain_barrier
hot statements, emit pending-intent rotation and marker recovery,
RunReviewer.list_steps on jobs_wf_flow_nodes_idx, and the RunReviewer parent
manifest on wf_edge_pkey and jobs_pkey.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE) or renders a module SQL constant; all values are $n-bound.

from __future__ import annotations

import json
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

pytest.importorskip(
    "fastapi"
)  # Why: this module pins the admin page's builders; the extras legs without fastapi must skip, not error at collection.

from taskq import (
    migrate as migrate_mod,  # Why: importorskip must precede the optional-import chain.
)
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.backend._sql_templates import render as sql_render
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: after importorskip.
)
from taskq.web.admin._constants import (  # pyright: ignore[reportPrivateUsage]  # Why: the admin constants module publishes the page size the page statements fetch.
    _FETCH_SIZE,
)
from taskq.web.admin.history import (  # pyright: ignore[reportPrivateUsage]  # Why: pinning the production history summary builder directly rather than a copy that could drift.
    _SUMMARY_LIMIT,
    _history_summary_sql,
)
from taskq.web.admin.jobs import (  # pyright: ignore[reportPrivateUsage]  # Why: the admin module's own builders are the queries being pinned; a hand-copied shape would drift from the real page.
    _ARCHIVE_COLS,
    _CAPPED_COUNT_SQL,
    _SORTABLE_ARCHIVE,
    _TOTAL_COUNT_LIMIT,
    _build_paginated_sql,
    _build_where,
)
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sql_review import (  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN pins must audit the production run-review statements directly.
    review_sql,
)

pytestmark = [pytest.mark.integration, pytest.mark.load_sensitive]

_DEPTH = 100_000
_ARCHIVE_ROWS = 100_000
_LIMIT_N = 50
_OVERSAMPLE = 2
_LOCK_LEASE = timedelta(seconds=30)
_ACTOR = "scan_probe"
_QUEUE = "scan_q"

# The depth-bound pin's row-work bound (its arithmetic: limit_n *
# oversample candidate rows + the locked/eligible stages at limit_n ≈ 150
# rows on this module's single (actor, queue) seed; 4x headroom absorbs
# bounded shapes' constant factors — only backlog-proportional work
# exceeds it). Reused verbatim so the two pins state one contract.
_NODE_ROW_BOUND = 600

# The archive page pin's filter budget. The page fetch is _FETCH_SIZE
# rows (both union branches, each LIMIT-bound at the fetch size); the
# seed's status filter removes nothing (every archive row is terminal).
# A filter-only scan of the seeded archive removes ~tens of thousands of
# rows per page — four pages' fetch size is generous headroom for the
# seeks, and three orders of magnitude below a filter scan.
_PAGE_FILTER_BOUND = 4 * (_FETCH_SIZE)

# Archive seed shape: 2% of rows carry NULL finished_at (archived-
# unfinished rows — the NULL tail the page walk's second branch serves),
# the rest spread over a 1-360d finished_at window.
_NULL_FINISHED_MOD = 50


# ── module fixture ───────────────────────────────────────────────────────


@asynccontextmanager
async def _migrated_schema(pg_dsn: str, prefix: str) -> AsyncGenerator[str]:
    """Throwaway migrated schema, dropped on every exit path."""
    schema = f"{prefix}_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.fixture(scope="module")
async def scan_schema(pg_dsn: str) -> AsyncIterator[str]:
    """Throwaway schema, migrations applied, one registered actor."""
    async with _migrated_schema(pg_dsn, "scan_budget") as schema:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
                _ACTOR,
                _QUEUE,
            )
        finally:
            await conn.close()
        yield schema


async def _seed_pending_backlog(conn: asyncpg.Connection, schema: str, depth: int) -> None:
    """Re-seed ``depth`` due pending rows (the sibling's seed shape)."""
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, fairness_key) "
        "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
        "(g % 3)::smallint, clock_timestamp() - interval '1 minute', 3, "
        "'transient', $3 FROM generate_series(1, $4::int) AS g",
        _ACTOR,
        _QUEUE,
        "cohort_a",
        depth,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


async def _seed_archive(conn: asyncpg.Connection, schema: str, rows: int) -> None:
    """Seed the archive corpus once per module: terminal rows, 1-360d
    finished_at window, a NULL-finished tail, status mix, one tag."""
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs_archive CASCADE')
    await conn.execute(
        f'INSERT INTO "{schema}".jobs_archive '
        "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "created_at, scheduled_at, started_at, finished_at, archived_at, expire_at, tags, priority) "
        "SELECT md5(('a' || g)::text)::uuid, 'a' || (g % 8), 'q' || (g % 4), "
        "'{\"v\": 1}'::jsonb, "
        "(CASE WHEN g % 20 = 0 THEN 'failed' ELSE 'succeeded' END)::"
        f'"{schema}".job_status, '
        "1, 3, 'transient', "
        "$1::timestamptz - make_interval(days => 1 + (g % 360)), "
        "$1::timestamptz - make_interval(days => 1 + (g % 360)), "
        "$1::timestamptz - make_interval(days => 1 + (g % 360)) + interval '5 min', "
        f"(CASE WHEN g % {_NULL_FINISHED_MOD} = 0 THEN NULL "
        "ELSE $1::timestamptz - make_interval(days => 1 + (g % 360)) END), "
        "$1::timestamptz, $1::timestamptz + interval '365 days', "
        "ARRAY['regular'], (g % 3)::smallint "
        "FROM generate_series(1, $2::int) AS g",
        datetime.now(UTC),
        rows,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs_archive')


@pytest.fixture(scope="module")
async def archive_seeded(pg_dsn: str, scan_schema: str) -> None:
    """The archive corpus, seeded once for the page pins (read-only legs)."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_archive(conn, scan_schema, _ARCHIVE_ROWS)
    finally:
        await conn.close()


# ── plan-walking helpers ─────────────────────────────────────────────────


def _walk(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Every plan node, flattened, parents before children."""
    out: list[dict[str, Any]] = []
    stack = [plan]
    while stack:
        node = stack.pop()
        out.append(node)
        stack.extend(node.get("Plans") or [])
    return out


def _widest_row_touches(plan: dict[str, Any]) -> tuple[float, str]:
    """(rows touched, label) for the widest node — the bounded-work oracle.

    Touched = ``(Actual Rows + Rows Removed by Filter) * Actual Loops``:
    every row the node VISITED, emitted or filtered. The sibling
    depth-bound pin counts emitted rows (its plans emit their work); the
    probe pages pinned here are LIMIT-bounded existences whose cost hides
    in filter removals — a LIMIT-1 seq scan over a dense match visits 1
    row, over a non-matching backlog every row — and only ``Rows Removed
    by Filter`` shows the difference. Panning the touched count pins the
    work itself: a scan regression to unbounded row visits goes red
    regardless of which node shape carries it.
    """
    best = (0.0, "no nodes")
    for node in _walk(plan):
        emitted = float(node.get("Actual Rows", 0) or 0)
        removed = float(node.get("Rows Removed by Filter", 0) or 0)
        loops = int(node.get("Actual Loops", 1) or 1)
        node_type = str(node.get("Node Type", "unknown"))
        relation = node.get("Relation Name")
        label = node_type if relation is None else f"{node_type} on {relation}"
        if (emitted + removed) * loops > best[0]:
            best = ((emitted + removed) * loops, label)
    return best


async def _explain(conn: asyncpg.Connection, sql: str, *params: object) -> dict[str, Any]:
    """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) with bound params; the top Plan.

    ``BUFFERS`` is what turns on PostgreSQL 18's ``Index Searches`` counter on
    index nodes: the one metric that separates "the plan has an index node"
    from "the round actually SOUGHT through it", without reading a single
    timing number.
    """
    raw = await conn.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *params)
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    return document[0]["Plan"]


async def _generic_plan(conn: asyncpg.Connection, sql: str, *params: object) -> dict[str, Any]:
    """EXPLAIN (GENERIC_PLAN, FORMAT JSON) — the plan, never executed.

    The shape half of the pin, kept separate from the ``ANALYZE, BUFFERS``
    half because PostgreSQL forbids combining the two options: ``ANALYZE``
    executes the statement (here a claim UPDATE), while this asks only what
    the planner would do, so it leaves the seeded backlog untouched and can be
    checked independently of any measured row work.

    The one measured caveat, stated so this helper is not read as more than it
    is: through the extended protocol the parameter values ARE bound, and
    PostgreSQL folds them into a plan built under this option, so the plan is
    the generic-plan code path (`CURSOR_OPT_GENERIC_PLAN`) with the campaign's
    values folded — not a value-blind estimate. The genuinely value-independent
    behaviour (a round admitting its full ``limit_n`` with ``plan_cache_mode =
    force_generic_plan``) is pinned where it can be observed, by executing the
    round: ``tests/test_dispatch_fleet_scope_bound.py``.
    """
    raw = await conn.fetchval(f"EXPLAIN (GENERIC_PLAN, FORMAT JSON) {sql}", *params)
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    return document[0]["Plan"]


def _output_row_estimate(plan: dict[str, Any]) -> tuple[float, str]:
    """(the top node's ``Plan Rows`` estimate, its node type) — the PLAN-time
    output oracle for a statement nothing runs.

    The statement's own admission bound is what the top node estimates: the
    claim's ``ModifyTable`` admits at most ``limit_n * oversample`` rows per
    round whatever the backlog behind it. A top-node estimate proportional to
    the backlog is the shape that floods a round.
    """
    return float(plan.get("Plan Rows", 0) or 0), str(plan.get("Node Type", "unknown"))


def _index_searches(plan: dict[str, Any]) -> int:
    """PostgreSQL 18's ``Index Searches`` summed over the plan's nodes.

    The counter is reported on the index-scan family nodes (an index probe is a
    search; a scan of a btree is not), so the sum is the round's actual seek
    count — the metric that says the index was USED rather than merely
    present in the plan output.
    """
    total = 0
    for node in _walk(plan):
        total += int(node.get("Index Searches", 0) or 0)
    return total


def _assert_seeks_are_bounded(plan: dict[str, Any], label: str, bound: int) -> None:
    """PG 18's ``Index Searches``: the round really sought, and stayed bounded.

    A plan can carry index nodes it never probes (a zero-loop nested-loop
    inner side), so the plan's shape alone does not prove the seek happened.
    PostgreSQL 18 reports ``Index Searches`` per index node under
    ``EXPLAIN (ANALYZE, BUFFERS)`` — the count of actual index probes — which
    is both the proof the statement sought instead of walking, and a second
    bounded-work metric beside the row count: one probe per admitted row at
    most, never one per backlog row.
    """
    searches = _index_searches(plan)
    assert searches >= 1, (
        f"{label}: no node reports an Index Search — the statement walked its indexes "
        f"instead of seeking (plan: "
        f"{[(n['Node Type'], n.get('Relation Name'), n.get('Index Searches')) for n in _walk(plan)]})"
    )
    assert searches <= bound, (
        f"{label}: the round performed {searches} index search(es), past the {bound} the "
        f"row-work bound allows — a seek count proportional to the backlog is a scan "
        f"wearing an index node's name"
    )


def _assert_no_scan_on(plan: dict[str, Any], relation: str) -> None:
    """No node of the plan may Seq Scan *relation*."""
    for node in _walk(plan):
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == relation:
            pytest.fail(
                f"plan Seq Scans {relation} — a hot path regressed to a scan at depth: "
                f"nodes={[(n['Node Type'], n.get('Relation Name')) for n in _walk(plan)]}"
            )


def _index_names(plan: dict[str, Any]) -> set[str]:
    return {str(node["Index Name"]) for node in _walk(plan) if node.get("Index Name")}


def _assert_index_used(plan: dict[str, Any], index_name: str, *, label: str) -> None:
    """The executed plan must have probed *index_name* at least once."""
    nodes = [
        node
        for node in _walk(plan)
        if node.get("Index Name") == index_name and int(node.get("Actual Loops", 1) or 0) > 0
    ]
    assert nodes, (
        f"{label}: the plan did not execute {index_name}: "
        f"{[(n['Node Type'], n.get('Relation Name'), n.get('Index Name')) for n in _walk(plan)]}"
    )


def _assert_bounded_row_work(plan: dict[str, Any], label: str, bound: int) -> None:
    widest, widest_label = _widest_row_touches(plan)
    assert widest <= bound, (
        f"{label}: the widest node ({widest_label}) touched {widest:.0f} rows, past the "
        f"{bound}-row bound: work grew with table depth instead of the bounded request. "
        f"Nodes: {[(n['Node Type'], n.get('Relation Name')) for n in _walk(plan)]}"
    )


async def _explain_rolled_back(
    conn: asyncpg.Connection, sql: str, *params: object
) -> dict[str, Any]:
    """EXPLAIN ANALYZE a mutating statement without keeping its writes."""
    transaction = conn.transaction()
    await transaction.start()
    try:
        return await _explain(conn, sql, *params)
    finally:
        await transaction.rollback()


# ── claim pins ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("variant", "sql"),
    (
        ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
        ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
    ),
)
async def test_claim_plan_is_index_served_at_depth(
    pg_dsn: str, scan_schema: str, variant: str, sql: str
) -> None:
    """The dispatch CTE at a 100k due backlog: bounded row work and real
    index searches at the sibling depth-bound pin's bound."""
    rendered = sql.format(schema=scan_schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_pending_backlog(conn, scan_schema, _DEPTH)
        plan = await _explain(
            conn, rendered, [_QUEUE], _LIMIT_N, new_uuid(), _LOCK_LEASE, _OVERSAMPLE
        )
        widest, label = _widest_row_touches(plan)
        assert widest <= _NODE_ROW_BOUND, (
            f"{variant}: at a {_DEPTH:,}-row due backlog the dispatch plan's widest node "
            f"({label}) did {widest:.0f} rows of work — backlog-proportional, where a "
            f"depth-bounded dispatch does at most ~{_LIMIT_N * _OVERSAMPLE} candidate/locked "
            f"rows (bound {_NODE_ROW_BOUND}, the depth-bound pin's arithmetic). "
            f"Nodes: {[(n['Node Type'], n.get('Relation Name')) for n in _walk(plan)]}"
        )
        _assert_seeks_are_bounded(plan, f"{variant} claim", _NODE_ROW_BOUND)
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("variant", "sql"),
    (
        ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
        ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
    ),
)
async def test_claim_generic_plan_keeps_the_index_shape_at_depth(
    pg_dsn: str, scan_schema: str, variant: str, sql: str
) -> None:
    """The generic-plan shape, decided by the planner alone — no execution.

    ``EXPLAIN (GENERIC_PLAN)`` cannot be combined with ``ANALYZE`` (PostgreSQL
    refuses the pair), and that separation is the point: this leg asks only
    what the generic-plan code path chooses at campaign depth, so no claim
    UPDATE runs and the seeded backlog survives untouched for the executed
    leg. The shape's two claims: no Seq Scan of ``jobs`` (the depth-
    proportional scan the executed pin catches only after seeding), and a top
    node whose estimated OUTPUT stays at the round's own admission bound.

    Node estimates deeper in the plan legitimately grow with depth (a bitmap
    heap scan estimating the due population is the population probe the
    LIMIT then caps); the admitted work is what the top node estimates.
    """
    rendered = sql.format(schema=scan_schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_pending_backlog(conn, scan_schema, _DEPTH)
        plan = await _generic_plan(
            conn, rendered, [_QUEUE], _LIMIT_N, new_uuid(), _LOCK_LEASE, _OVERSAMPLE
        )
        _assert_no_scan_on(plan, "jobs")
        estimated, node_type = _output_row_estimate(plan)
        assert estimated > 0, (
            f"{variant}: the {node_type} node has no positive output estimate; "
            "an upper bound on zero cannot pin the admission shape"
        )
        assert estimated <= _LIMIT_N * _OVERSAMPLE, (
            f"{variant}: the generic-plan shape estimates {estimated:.0f} admitted rows at "
            f"its top node ({node_type}) against a {_DEPTH:,}-row backlog — past the round's "
            f"own admission bound of {_LIMIT_N * _OVERSAMPLE} (limit x oversample). The "
            "round's output must be capped by its LIMIT, never by how deep the queue is."
        )
    finally:
        await conn.close()


async def test_poll_probe_plan_is_index_served_at_depth(pg_dsn: str, scan_schema: str) -> None:
    """The claimable probe — the dispatch loop's every-tick existence
    probe — stays bounded at depth: its widest node stays at the row-work
    bound (a LIMIT-bounded Seq Scan is legitimate here). The probe is what a poll-only worker executes
    every tick against the backlog; a scan here is a per-tick tax at
    every poll interval."""
    rendered = DISPATCH_CLAIMABLE_PROBE_SQL.format(schema=scan_schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_pending_backlog(conn, scan_schema, _DEPTH)
        plan = await _explain(conn, rendered, [_QUEUE])
        widest, label = _widest_row_touches(plan)
        assert widest <= _NODE_ROW_BOUND, (
            f"the claimable probe's widest node ({label}) did {widest:.0f} rows of work at a "
            f"{_DEPTH:,}-row due backlog — backlog-proportional (bound {_NODE_ROW_BOUND}). "
            f"Nodes: {[(n['Node Type'], n.get('Relation Name')) for n in _walk(plan)]}"
        )
        # No seek-count pin for the probe: its plan legitimately contains index
        # nodes that never run (a zero-outer-row nested loop reports
        # ``Index Searches`` 0), and the existence LIMIT is free to stop a
        # bounded seq scan early. The touched-row bound above is this pin's
        # whole contract.
    finally:
        await conn.close()


# ── archive page pins ────────────────────────────────────────────────────


def _archive_page_sql(schema: str, cursor: tuple[str, str] | None) -> tuple[str, list[Any]]:
    """The archive tab's page statement, from the admin's own builders."""
    terminal = sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
    where, params = _build_where(terminal, None, None, None, None, None, None, None)
    return _build_paginated_sql(
        schema,
        "jobs_archive",
        _ARCHIVE_COLS,
        _SORTABLE_ARCHIVE,
        where,
        list(params),
        cursor[0] if cursor else None,
        cursor[1] if cursor else None,
        "next",
        "finished_at",
        "desc",
    )


async def _page_rows(
    conn: asyncpg.Connection, schema: str, cursor: tuple[str, str] | None
) -> list[asyncpg.Record]:
    sql, args = _archive_page_sql(schema, cursor)
    return await conn.fetch(sql, *args)


def _archive_prev_sql(schema: str, cursor: tuple[str, str] | None) -> tuple[str, list[Any]]:
    """The archive tab's PREV-page statement, from the admin's own builders."""
    terminal = sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
    where, params = _build_where(terminal, None, None, None, None, None, None, None)
    return _build_paginated_sql(
        schema,
        "jobs_archive",
        _ARCHIVE_COLS,
        _SORTABLE_ARCHIVE,
        where,
        list(params),
        cursor[0] if cursor else None,
        cursor[1] if cursor else None,
        "prev",
        "finished_at",
        "desc",
    )


async def test_archive_first_page_is_index_served(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """Page 1 of the archive tab at a 100k archive: an Index Scan seek on
    the page index, no Seq Scan, no Sort, filter removals bounded.

    Before migration 01.00.21_01 no shipped index served the tab's
    ``finished_at DESC NULLS last, id DESC`` ordering: every page — the
    first page included — top-N sorted the whole archive (16.6 ms at
    100k, the before-index measurement in the campaign artifact; the committed sweep's
    3.81→135.82 ms/page over 10k→2M rows is this shape at scale).
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        sql, args = _archive_page_sql(scan_schema, None)
        plan = await _explain(conn, sql, *args)
        _assert_no_scan_on(plan, "jobs_archive")
        sort_nodes = [n for n in _walk(plan) if n.get("Node Type", "").startswith("Sort")]
        assert not sort_nodes, (
            f"the archive tab's first page plans a Sort at a {_ARCHIVE_ROWS:,}-row archive — "
            f"an unserved ordering, the pre-01.00.21_01 shape "
            f"(nodes: {[(n['Node Type'], n.get('Relation Name')) for n in _walk(plan)]})"
        )
        index_names = [
            n.get("Index Name", "") for n in _walk(plan) if "Index" in n.get("Node Type", "")
        ]
        assert "jobs_archive_page_idx" in index_names, (
            f"the archive tab's first page does not run on jobs_archive_page_idx: {index_names}"
        )
        # PG 18's own seek counter: the page index node performed a real probe
        # (an index node that never searched is an index the page did not use).
        page_seeks = [
            int(n.get("Index Searches", 0) or 0)
            for n in _walk(plan)
            if n.get("Index Name") == "jobs_archive_page_idx"
        ]
        assert page_seeks and min(page_seeks) >= 1, (
            "the archive tab's first page reports Index Searches=0 on "
            f"jobs_archive_page_idx — the index is named in the plan but was never sought "
            f"(counts: {page_seeks})"
        )
    finally:
        await conn.close()


async def test_archive_cursor_page_seeks_not_filters(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """A deep VALUE-cursor page: the row-wise compare must extract as an
    Index Cond (the seek), not degrade to a Filter over the index.

    This is the pin for the campaign's second regression: the builder's
    single-statement shape wrapped the keyset predicate as
    ``(finished_at IS NULL or row-compare)``; the or defeated the
    extraction and every cursor page filter-scanned from the index start
    (23.9 ms/page, 58k rows removed, at a 100k archive — measured in the
    campaign artifact's pagination_pathology). The shipped UNION shape
    seeks both branches; a regression to the or shape re-appears here as
    Rows Removed by Filter ~ the walked depth.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        # A cursor ~half the archive deep: page 1, take the last row.
        first = await _page_rows(conn, scan_schema, None)
        assert len(first) == _FETCH_SIZE
        last = first[-1]
        assert last["finished_at"] is not None, "seed ordered a NULL row first"
        cursor = (last["finished_at"].isoformat(), str(last["id"]))

        sql, args = _archive_page_sql(scan_schema, cursor)
        plan = await _explain(conn, sql, *args)
        _assert_no_scan_on(plan, "jobs_archive")

        # The seek: some index node carries a row-wise Index Cond on the
        # keyset tuple, and filter removals across the whole plan stay at
        # page scale (a filter scan at this cursor's depth removes ~
        # _ARCHIVE_ROWS / 2 rows per page).
        seeks = [
            n
            for n in _walk(plan)
            if "Index" in n.get("Node Type", "")
            and n.get("Index Cond") is not None
            and "ROW" in str(n.get("Index Cond"))
        ]
        assert seeks, (
            "the archive tab's cursor page lost its row-wise index seek — the OR-wrapped "
            "predicate shape is back (the pre-UNION regression): "
            f"nodes={[(n['Node Type'], n.get('Relation Name'), n.get('Index Cond'), n.get('Filter')) for n in _walk(plan)]}"
        )
        # The seek that shape implies actually happened, per PG 18's counter.
        assert min(int(n.get("Index Searches", 0) or 0) for n in seeks) >= 1, (
            "the archive tab's cursor page carries the row-wise Index Cond but reports "
            "Index Searches=0 — the key-set predicate never probed the index: "
            f"nodes={[(n['Node Type'], n.get('Index Name'), n.get('Index Searches')) for n in seeks]}"
        )
        removed = sum(int(n.get("Rows Removed by Filter", 0) or 0) for n in _walk(plan))
        assert removed <= _PAGE_FILTER_BOUND, (
            f"the cursor page filtered {removed} rows at a {_ARCHIVE_ROWS:,}-row archive — "
            f"a filter scan, not a seek (bound {_PAGE_FILTER_BOUND})"
        )
    finally:
        await conn.close()


async def test_archive_prev_page_seeks_not_filters(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """A deep PREV-page fetch (both cursor seams) seeks the page index too.

    The backward fetch runs the ordering reversed (``finished_at ASC
    NULLS first, id ASC``) — exactly what a backward scan of
    ``jobs_archive_page_idx`` yields — and the bounded outer Sort re-sorts
    only the fetch's rows into forward display order. The regression this
    pins: the backward predicate losing the index (a seq scan or a
    filter-only walk of the archive's depth per prev page — the
    pre-01.00.21_01 pathology in the other direction). Pinned from a
    VALUE cursor deep in the walk and from a NULL-seam cursor (the
    backward predicate's ``or finished_at IS not NULL`` arm, whose filter
    removals are bounded by the seed's NULL tail, not the archive's
    depth).
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        null_count = int(
            await conn.fetchval(
                f'SELECT count(*) FROM "{scan_schema}".jobs_archive WHERE finished_at IS NULL'
            )
        )
        assert null_count > 0, "seed lost its NULL tail"

        def _prev_bound(nulls: int) -> int:
            # The value-cursor prev filter removes nothing meaningful; the
            # NULL-seam prev walks the index's NULL range past the cursor,
            # bounded by the NULL population, plus the fetch's headroom.
            return nulls + _PAGE_FILTER_BOUND

        # A value cursor ~half the archive deep.
        first = await _page_rows(conn, scan_schema, None)
        assert len(first) == _FETCH_SIZE
        deep = first[len(first) // 2]
        sql, args = _archive_prev_sql(
            scan_schema, (deep["finished_at"].isoformat(), str(deep["id"]))
        )
        plan = await _explain(conn, sql, *args)
        _assert_no_scan_on(plan, "jobs_archive")
        removed = sum(int(n.get("Rows Removed by Filter", 0) or 0) for n in _walk(plan))
        index_names = [
            n.get("Index Name", "") for n in _walk(plan) if "Index" in n.get("Node Type", "")
        ]
        assert "jobs_archive_page_idx" in index_names, (
            f"the archive tab's prev page does not run on jobs_archive_page_idx: {index_names}"
        )
        _assert_seeks_are_bounded(plan, "archive prev page (value cursor)", _NODE_ROW_BOUND)
        assert removed <= _PAGE_FILTER_BOUND, (
            f"the prev page from a value cursor filtered {removed} rows at a "
            f"{_ARCHIVE_ROWS:,}-row archive — a filter scan, not a seek "
            f"(bound {_PAGE_FILTER_BOUND})"
        )

        # A NULL-seam cursor (inside the archive's NULL tail).
        first_null = await conn.fetchrow(
            f'SELECT id FROM "{scan_schema}".jobs_archive WHERE finished_at IS NULL '
            "ORDER BY finished_at DESC NULLS LAST, id DESC OFFSET 10 LIMIT 1"
        )
        assert first_null is not None
        sql, args = _archive_prev_sql(scan_schema, ("", str(first_null["id"])))
        plan = await _explain(conn, sql, *args)
        _assert_no_scan_on(plan, "jobs_archive")
        removed = sum(int(n.get("Rows Removed by Filter", 0) or 0) for n in _walk(plan))
        index_names = [
            n.get("Index Name", "") for n in _walk(plan) if "Index" in n.get("Node Type", "")
        ]
        assert "jobs_archive_page_idx" in index_names, (
            f"the prev page from a NULL-seam cursor does not run on "
            f"jobs_archive_page_idx: {index_names}"
        )
        _assert_seeks_are_bounded(plan, "archive prev page (NULL-seam cursor)", _NODE_ROW_BOUND)
        assert removed <= _prev_bound(null_count), (
            f"the prev page from a NULL-seam cursor filtered {removed} rows at a "
            f"{_ARCHIVE_ROWS:,}-row archive with a {null_count}-row NULL tail — "
            f"a depth-proportional filter scan (bound {_prev_bound(null_count)})"
        )
    finally:
        await conn.close()


async def test_archive_walk_matches_reference_order(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """Behavioral half: five walked pages are exactly the reference
    ordering's next five pages — no dropped rows, no duplicates, NULL
    tail served (the two-branch UNION shape must be row-exact).

    The archive seed carries NULL-finished rows (every
    {_NULL_FINISHED_MOD}-th): the rows only the second branch can reach.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        walked: list[UUID] = []
        cursor: tuple[str, str] | None = None
        for _page in range(5):
            rows = await _page_rows(conn, scan_schema, cursor)
            assert rows, "page walk ran dry before five pages"
            walked.extend(r["id"] for r in rows)
            fin = rows[-1]["finished_at"]
            cursor = (fin.isoformat() if fin else "", str(rows[-1]["id"]))
        reference = await conn.fetch(
            f'SELECT id FROM "{scan_schema}".jobs_archive '
            "WHERE status::text = ANY($1) "
            "ORDER BY finished_at DESC NULLS LAST, id DESC "
            f"LIMIT {len(walked)}",
            sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"}),
        )
        assert [r["id"] for r in reference] == walked, (
            "the walked pages diverge from the reference ordering — the two-branch "
            "page shape dropped, duplicated, or reordered rows"
        )
        # The NULL tail must actually be reachable: keep walking from the
        # point the values run out and confirm NULL-finished rows arrive
        # (they exist in the seed; a shape that drops them strands them).
        while True:
            rows = await _page_rows(conn, scan_schema, cursor)
            if not rows:
                break
            walked.extend(r["id"] for r in rows)
            fin = rows[-1]["finished_at"]
            cursor = (fin.isoformat() if fin else "", str(rows[-1]["id"]))
        null_seen = await conn.fetchval(
            f'SELECT count(*) FROM "{scan_schema}".jobs_archive WHERE finished_at IS NULL'
        )
        assert null_seen > 0, "seed lost its NULL tail"
        reference_all = await conn.fetch(
            f'SELECT id FROM "{scan_schema}".jobs_archive '
            "WHERE status::text = ANY($1) "
            "ORDER BY finished_at DESC NULLS LAST, id DESC",
            sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"}),
        )
        assert [r["id"] for r in reference_all] == walked, (
            "the full walked archive diverges from the reference ordering — the NULL "
            "tail was dropped or reordered by the two-branch page shape"
        )
    finally:
        await conn.close()


# ── history summary and capped-count pins ────────────────────────────────


async def test_history_summary_is_index_served_at_archive_depth(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """``_history_summary_sql`` at a 100k archive: bounded index scan on
    ``jobs_archive_seam_idx`` with row work at window scale, never an
    archive-wide top-N sort or Seq Scan."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        terminal = sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
        sql = _history_summary_sql(scan_schema)
        plan = await _explain(conn, sql, terminal, None, None, None)

        _assert_no_scan_on(plan, "jobs_archive")
        index_names = [
            n.get("Index Name", "") for n in _walk(plan) if "Index" in n.get("Node Type", "")
        ]
        assert "jobs_archive_seam_idx" in index_names, (
            f"_history_summary_sql did not run on jobs_archive_seam_idx: {index_names}"
        )
        seam_seeks = [
            int(n.get("Index Searches", 0) or 0)
            for n in _walk(plan)
            if n.get("Index Name") == "jobs_archive_seam_idx"
        ]
        assert seam_seeks and min(seam_seeks) >= 1, (
            f"_history_summary_sql reported Index Searches=0 on jobs_archive_seam_idx: {seam_seeks}"
        )
        widest, label = _widest_row_touches(plan)
        bound = 4 * _SUMMARY_LIMIT
        assert widest <= bound, (
            f"_history_summary_sql's widest node ({label}) touched {widest:.0f} rows at a "
            f"{_ARCHIVE_ROWS:,}-row archive (bound {bound}): archive-proportional scan or sort"
        )
    finally:
        await conn.close()


async def test_capped_jobs_count_stops_at_cap_on_archive_depth(
    pg_dsn: str, scan_schema: str, archive_seeded: None
) -> None:
    """``_CAPPED_COUNT_SQL`` stops one row past the cap on a 100k archive
    instead of scanning the whole table."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        terminal = sorted({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
        where, params = _build_where(terminal, None, None, None, None, None, None, None)
        sql = _CAPPED_COUNT_SQL.format(table=f'"{scan_schema}".jobs_archive', where=where)
        plan = await _explain(conn, sql, *params)

        widest, label = _widest_row_touches(plan)
        bound = 2 * _TOTAL_COUNT_LIMIT
        assert widest <= bound, (
            f"_CAPPED_COUNT_SQL's widest node ({label}) touched {widest:.0f} rows at a "
            f"{_ARCHIVE_ROWS:,}-row archive (bound {bound}): failed to stop early at the cap"
        )
        count = int(await conn.fetchval(sql, *params))
        assert count == _TOTAL_COUNT_LIMIT
    finally:
        await conn.close()


# ── watch_events pages and retention watermark at 100k events ────────────


_EVENT_DEPTH = 100_000
_EVENT_PAGE = 200
_EVENT_CURSOR = 50_000
_EVENT_RECENT_TAIL = 25
_EVENT_FILLER_JOBS = 20_000
_EVENT_ACTOR = "events_scan_actor"
_EVENT_OTHER_ACTOR = "events_scan_other_actor"
_EVENT_QUEUE = "events_scan_queue"
_EVENT_OTHER_QUEUE = "events_scan_other_queue"
_EVENT_FILLER_ACTOR = "events_scan_filler"
_EVENT_FILLER_QUEUE = "events_scan_filler_queue"
# Wide enough that the seeded recent tail stays inside the visibility margin
# regardless of test order within the module; the visible log is two hours old.
_EVENT_VISIBILITY_DELAY = timedelta(hours=1)
# A page scan reads the bounded raw window (and its CTE re-read on the
# join side); a page is 200 rows, so 1,600 rows leaves room for the CTE
# reference count while staying far below the 100k log.
_EVENT_ROW_BOUND = 8 * _EVENT_PAGE
# The watermark walks the recent tail held back by the visibility margin plus
# the first visible row before it; the bound is tail scale, never log scale.
_EVENT_WATERMARK_ROW_BOUND = 4 * _EVENT_RECENT_TAIL + 100


@dataclass(frozen=True, slots=True)
class _WatchEventsSeed:
    schema: str
    newest_visible_id: int
    oldest_held_id: int


async def _seed_watch_events(conn: asyncpg.Connection, schema: str) -> _WatchEventsSeed:
    await conn.execute("SET synchronous_commit = on")
    job_ids = [new_uuid() for _ in range(4)]
    actors = (_EVENT_ACTOR, _EVENT_OTHER_ACTOR, _EVENT_ACTOR, _EVENT_OTHER_ACTOR)
    queues = (_EVENT_QUEUE, _EVENT_QUEUE, _EVENT_OTHER_QUEUE, _EVENT_OTHER_QUEUE)
    await conn.executemany(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status) "
        "VALUES ($1, $2, $3, '{}'::jsonb, 3, 'transient', 'succeeded')",
        list(zip(job_ids, actors, queues, strict=True)),
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status) "
        "SELECT gen_random_uuid(), $1, $2, '{}'::jsonb, 3, 'transient', 'succeeded' "
        "FROM generate_series(1, $3::int) AS g",
        _EVENT_FILLER_ACTOR,
        _EVENT_FILLER_QUEUE,
        _EVENT_FILLER_JOBS,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
        "SELECT CASE g % 4 WHEN 0 THEN $1::uuid WHEN 1 THEN $2::uuid "
        "WHEN 2 THEN $3::uuid ELSE $4::uuid END, "
        "clock_timestamp() - interval '2 hours' - make_interval(secs => g % 600), "
        "CASE WHEN g % 3 = 0 THEN 'progress' ELSE 'state_change' END, "
        "'{}'::jsonb FROM generate_series(1, $5::int) AS g",
        job_ids[0],
        job_ids[1],
        job_ids[2],
        job_ids[3],
        _EVENT_DEPTH,
    )
    newest_visible = int(await conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events'))
    await conn.execute(
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
        "SELECT $1, clock_timestamp(), 'state_change', '{}'::jsonb "
        "FROM generate_series(1, $2::int) AS g",
        job_ids[0],
        _EVENT_RECENT_TAIL,
    )
    oldest_held = int(
        await conn.fetchval(
            f'SELECT min(id) FROM "{schema}".job_events WHERE id > $1',
            newest_visible,
        )
    )
    assert oldest_held == newest_visible + 1, (
        "the recent tail must follow the visible log without an id gap"
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".job_events')
    return _WatchEventsSeed(
        schema=schema,
        newest_visible_id=newest_visible,
        oldest_held_id=oldest_held,
    )


@pytest.fixture(scope="module")
async def watch_events_seed(pg_dsn: str) -> AsyncIterator[_WatchEventsSeed]:
    async with _migrated_schema(pg_dsn, "scan_events") as schema:
        conn = await asyncpg.connect(pg_dsn)
        try:
            seed = await _seed_watch_events(conn, schema)
        finally:
            await conn.close()
        yield seed


@pytest.mark.parametrize(
    ("variant", "resolve_actor_queue"),
    (
        pytest.param("unfiltered", False, id="unfiltered"),
        pytest.param("actor_queue_filtered", True, id="actor-queue-filtered"),
    ),
)
async def test_watch_events_page_is_index_served_at_event_depth(
    pg_dsn: str,
    watch_events_seed: _WatchEventsSeed,
    variant: str,
    resolve_actor_queue: bool,
) -> None:
    """At 100k events, both page renders seek job_events_pkey from a deep
    cursor inside a bounded work envelope, and the generic-plan shape keeps
    the same index path. tests/test_events_poll_parity_pg.py owns the
    small-table page-shape contract; this pin is the 100k-row scale proof."""
    statements = sql_render(watch_events_seed.schema)
    statement = (
        statements.poll_job_events_with_actor_queue_filter
        if resolve_actor_queue
        else statements.poll_job_events
    )
    params: list[object] = [_EVENT_CURSOR, _EVENT_PAGE, _EVENT_VISIBILITY_DELAY, None, None]
    if resolve_actor_queue:
        params.extend([[_EVENT_ACTOR], [_EVENT_QUEUE]])
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(statement, *params)
        assert rows, f"{variant}: the deep-cursor page returned no rows"
        assert all(
            row["event_id"] is not None and int(row["event_id"]) > _EVENT_CURSOR for row in rows
        ), f"{variant}: the page returned an event outside the cursor range"
        assert int(rows[0]["next_cursor"]) > _EVENT_CURSOR, (
            f"{variant}: the page did not advance the keyset cursor past the scanned window"
        )

        plan = await _explain(conn, statement, *params)
        _assert_no_scan_on(plan, "job_events")
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "job_events_pkey", label=f"{variant} page")
        _assert_bounded_row_work(plan, f"{variant} page", _EVENT_ROW_BOUND)

        generic = await _generic_plan(conn, statement, *params)
        _assert_no_scan_on(generic, "job_events")
        _assert_no_scan_on(generic, "jobs")
        assert "job_events_pkey" in _index_names(generic), (
            f"{variant}: the generic plan lost the primary-key page seek: "
            f"{[(n['Node Type'], n.get('Relation Name'), n.get('Index Name')) for n in _walk(generic)]}"
        )
    finally:
        await conn.close()


async def test_latest_event_id_watermark_is_index_served_at_event_depth(
    pg_dsn: str, watch_events_seed: _WatchEventsSeed
) -> None:
    """The startup retention watermark at 100k events holds back the recent
    tail and returns the newest visible event without walking the log."""
    statements = sql_render(watch_events_seed.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        watermark = await conn.fetchval(statements.latest_event_id, _EVENT_VISIBILITY_DELAY)
        assert int(watermark) == watch_events_seed.newest_visible_id, (
            f"latest_event_id returned {watermark}, not the newest visible event "
            f"{watch_events_seed.newest_visible_id} before the held-back tail at "
            f"{watch_events_seed.oldest_held_id}"
        )

        plan = await _explain(conn, statements.latest_event_id, _EVENT_VISIBILITY_DELAY)
        _assert_no_scan_on(plan, "job_events")
        assert _index_names(plan) & {"job_events_occurred_at_idx", "job_events_pkey"}, (
            f"latest_event_id did not seek a job_events index: {sorted(_index_names(plan))}"
        )
        _assert_bounded_row_work(plan, "latest_event_id watermark", _EVENT_WATERMARK_ROW_BOUND)
    finally:
        await conn.close()


# ── chain_barrier settle probe, healer walk, and summary ─────────────────


_BARRIER_FILLER_JOBS = 30_000
_BARRIER_RUNS = 40
_BARRIER_CHAIN_CHILDREN = 40
_BARRIER_DONE_NODES = 50
_BARRIER_SWEEP_BATCH = 25
_BARRIER_SOURCE_KEY = "src"
_BARRIER_CHAIN_STEP_KEY = "leaf"
# One run's rows are root + source + barrier + 40 chain children + 50 done
# nodes; the lateral probes touch at most that run's static rows plus the
# armed barrier, never the fleet.
_BARRIER_ROW_BOUND = 600


@dataclass(frozen=True, slots=True)
class _ChainBarrierFleet:
    schema: str
    flow_id: UUID
    barrier_id: UUID


async def _seed_chain_barrier_fleet(conn: asyncpg.Connection, schema: str) -> _ChainBarrierFleet:
    await conn.execute("SET synchronous_commit = on")
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status) "
        "SELECT gen_random_uuid(), 'vanilla', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded' FROM generate_series(1, $1::int) AS g",
        _BARRIER_FILLER_JOBS,
    )
    flow_ids = [new_uuid() for _ in range(_BARRIER_RUNS)]
    barrier_ids = [new_uuid() for _ in range(_BARRIER_RUNS)]
    measured_flow = flow_ids[0]
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "deps_pending, metadata, fairness_key) "
        "SELECT f, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'running', "
        "'__flow__', 0, jsonb_build_object('flow_id', f::text), f::text "
        "FROM unnest($1::uuid[]) AS t(f)",
        flow_ids,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded', $1, jsonb_build_object('flow_id', f::text), f::text "
        "FROM unnest($2::uuid[]) AS t(f)",
        _BARRIER_SOURCE_KEY,
        flow_ids,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "deps_pending, metadata, fairness_key) "
        "SELECT b, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'pending', "
        "'src.barrier', 1, jsonb_build_object("
        "'flow_id', f::text, 'blocking_reason', 'chain_barrier', "
        "'wf_barrier_source', $3::text, 'wf_barrier_steps', jsonb_build_array($4::text)), f::text "
        "FROM unnest($1::uuid[], $2::uuid[]) AS t(f, b)",
        flow_ids,
        barrier_ids,
        _BARRIER_SOURCE_KEY,
        _BARRIER_CHAIN_STEP_KEY,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "map_index, metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded', $1, g, jsonb_build_object('flow_id', f::text), f::text "
        "FROM unnest($2::uuid[]) AS t(f) CROSS JOIN generate_series(1, $3::int) AS g",
        _BARRIER_CHAIN_STEP_KEY,
        flow_ids,
        _BARRIER_CHAIN_CHILDREN,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded', 'done', jsonb_build_object('flow_id', f::text), f::text "
        "FROM unnest($1::uuid[]) AS t(f) CROSS JOIN generate_series(1, $2::int) AS g",
        flow_ids,
        _BARRIER_DONE_NODES,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    return _ChainBarrierFleet(
        schema=schema,
        flow_id=measured_flow,
        barrier_id=barrier_ids[0],
    )


@pytest.fixture(scope="module")
async def chain_barrier_fleet(pg_dsn: str) -> AsyncIterator[_ChainBarrierFleet]:
    async with _migrated_schema(pg_dsn, "scan_barrier") as schema:
        conn = await asyncpg.connect(pg_dsn)
        try:
            fleet = await _seed_chain_barrier_fleet(conn, schema)
        finally:
            await conn.close()
        yield fleet


async def test_chain_barrier_reactive_settlement_is_index_served_on_a_fleet(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """The reactive settle probe on a populated fleet finds the run's armed
    barrier through jobs_wf_chain_barrier_idx and confines its lateral
    disposition probes to that run's rows."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        found = await conn.fetch(wsql.chain_barrier_settle_probe, chain_barrier_fleet.flow_id)
        assert [row["id"] for row in found] == [chain_barrier_fleet.barrier_id], (
            "the settle probe did not return the run's decidable armed barrier"
        )

        plan = await _explain(conn, wsql.chain_barrier_settle_probe, chain_barrier_fleet.flow_id)
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "jobs_wf_chain_barrier_idx", label="chain_barrier settle probe")
        _assert_bounded_row_work(plan, "chain_barrier settle probe", _BARRIER_ROW_BOUND)
    finally:
        await conn.close()


async def test_chain_barrier_candidate_lock_uses_job_keys(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """The lock before settlement seeks only the selected armed barrier."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_rolled_back(
            conn,
            wsql.chain_barrier_lock_candidates,
            [chain_barrier_fleet.barrier_id],
        )
        _assert_no_scan_on(plan, "jobs")
        assert _index_names(plan) & {"jobs_pkey", "jobs_wf_chain_barrier_walk_idx"}, (
            "chain_barrier candidate lock did not use an id-ordered armed-row index: "
            f"{sorted(_index_names(plan))}"
        )
        _assert_bounded_row_work(plan, "chain_barrier candidate lock", 64)
    finally:
        await conn.close()


async def test_chain_barrier_atomic_settlement_is_bounded_on_a_fleet(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """Atomic settlement confines its disposition reads to the selected run."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_rolled_back(
            conn,
            wsql.chain_barrier_settle,
            [chain_barrier_fleet.barrier_id],
        )
        _assert_no_scan_on(plan, "jobs")
        assert _index_names(plan) & {"jobs_pkey", "jobs_wf_chain_barrier_walk_idx"}, (
            "chain_barrier atomic settlement did not use an id-ordered armed-row index: "
            f"{sorted(_index_names(plan))}"
        )
        _assert_bounded_row_work(
            plan,
            "chain_barrier atomic settlement",
            _BARRIER_ROW_BOUND,
        )
    finally:
        await conn.close()


async def test_chain_barrier_sweep_candidates_walk_is_bounded_and_index_served(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """The healer's armed-barrier walk rides jobs_wf_chain_barrier_walk_idx and
    reads only its batch window plus the cycle ceiling probe."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        plan = await _explain_rolled_back(
            conn, wsql.chain_barrier_sweep_candidates, _BARRIER_SWEEP_BATCH
        )
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "jobs_wf_chain_barrier_walk_idx", label="chain_barrier sweep walk")
        _assert_bounded_row_work(
            plan,
            "chain_barrier sweep walk",
            4 * _BARRIER_SWEEP_BATCH + 64,
        )
    finally:
        await conn.close()


async def test_chain_barrier_summary_is_index_served_on_one_run(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """The barrier body's conservation summary reads one run's chain rows
    through jobs_wf_flow_nodes_idx, never the surrounding fleet."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        args = (
            chain_barrier_fleet.flow_id,
            _BARRIER_SOURCE_KEY,
            _BARRIER_CHAIN_STEP_KEY,
            [_BARRIER_CHAIN_STEP_KEY],
        )
        summary = await conn.fetchrow(wsql.chain_barrier_summary, *args)
        assert summary is not None
        assert int(summary["emitted_records"]) == _BARRIER_CHAIN_CHILDREN
        assert int(summary["record_groups"]) == _BARRIER_CHAIN_CHILDREN
        assert int(summary["succeeded_records"]) == _BARRIER_CHAIN_CHILDREN

        plan = await _explain(conn, wsql.chain_barrier_summary, *args)
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "jobs_wf_flow_nodes_idx", label="chain_barrier summary")
        _assert_bounded_row_work(
            plan,
            "chain_barrier summary",
            4 * _BARRIER_CHAIN_CHILDREN + 64,
        )
    finally:
        await conn.close()


async def test_chain_barrier_failed_source_fencing_is_index_served(
    pg_dsn: str, chain_barrier_fleet: _ChainBarrierFleet
) -> None:
    """Failed-source fencing finds the armed barrier without walking the fleet."""
    wsql = WorkflowSql.build(chain_barrier_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        source_id = await conn.fetchval(
            f'SELECT id FROM "{chain_barrier_fleet.schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
            chain_barrier_fleet.flow_id,
            _BARRIER_SOURCE_KEY,
        )
        assert source_id is not None
        transaction = conn.transaction()
        await transaction.start()
        try:
            await conn.execute(
                f"UPDATE \"{chain_barrier_fleet.schema}\".jobs SET status = 'failed' WHERE id = $1",
                source_id,
            )
            plan = await _explain(
                conn,
                wsql.chain_barrier_failed_stamp,
                chain_barrier_fleet.flow_id,
                _BARRIER_SOURCE_KEY,
                source_id,
            )
        finally:
            await transaction.rollback()
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "jobs_pkey", label="chain_barrier failed-source read")
        _assert_index_used(
            plan,
            "jobs_wf_chain_barrier_idx",
            label="chain_barrier failed-source fencing",
        )
        _assert_bounded_row_work(
            plan,
            "chain_barrier failed-source fencing",
            _BARRIER_ROW_BOUND,
        )
    finally:
        await conn.close()


# ── emit pending-intent rotation and marker recovery ─────────────────────


_EMIT_HISTORY = 20_000
_EMIT_FLOWS = 250
_EMIT_BATCH = 100
_EMIT_ROW_BOUND = 4 * _EMIT_BATCH


@dataclass(frozen=True, slots=True)
class _EmitFleet:
    schema: str
    intent_cursor: UUID
    intent_page: tuple[UUID, ...]
    marker_cursor: UUID
    marker_page: tuple[UUID, ...]


async def _seed_emit_fleet(conn: asyncpg.Connection, schema: str) -> _EmitFleet:
    await conn.execute("SET synchronous_commit = on")
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status) "
        "SELECT gen_random_uuid(), 'vanilla', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded' FROM generate_series(1, $1::int) AS g",
        _EMIT_HISTORY,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".wf_emit_capacity '
        "(flow_id, bound, wake_generation, handled_generation) "
        "SELECT gen_random_uuid(), 100, 0, 0 FROM generate_series(1, $1::int) AS g",
        _EMIT_HISTORY,
    )

    intent_ids = sorted(new_uuid() for _ in range(_EMIT_FLOWS))
    await conn.execute(
        f'INSERT INTO "{schema}".wf_emit_capacity '
        "(flow_id, bound, wake_generation, handled_generation) "
        "SELECT id, 100, 1, 0 FROM unnest($1::uuid[]) AS t(id)",
        intent_ids,
    )

    parked_ids = sorted(new_uuid() for _ in range(_EMIT_FLOWS))
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "'scheduled', 'source', jsonb_build_object("
        "'flow_id', f::text, 'blocking_reason', 'backpressure', "
        "'wf_deferral', jsonb_build_object("
        "'signal', 'EmitBackpressure', 'consume_budget', false, 'attempt', 0), "
        "'wf_emit_backpressure', jsonb_build_object('version', 1)), f::text "
        "FROM unnest($1::uuid[]) AS t(f)",
        parked_ids,
    )
    # Pending intents before the measured marker cursor must be anti-joined;
    # handled intents before it remain eligible. The final 100 parked flows
    # have no capacity row and form the exact expected keyset page.
    await conn.execute(
        f'INSERT INTO "{schema}".wf_emit_capacity '
        "(flow_id, bound, wake_generation, handled_generation) "
        "SELECT id, 100, 1, 0 FROM unnest($1::uuid[]) AS t(id)",
        parked_ids[:50],
    )
    await conn.execute(
        f'INSERT INTO "{schema}".wf_emit_capacity '
        "(flow_id, bound, wake_generation, handled_generation) "
        "SELECT id, 100, 0, 0 FROM unnest($1::uuid[]) AS t(id)",
        parked_ids[50:100],
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".wf_emit_capacity')
    return _EmitFleet(
        schema=schema,
        intent_cursor=intent_ids[-_EMIT_BATCH - 1],
        intent_page=tuple(intent_ids[-_EMIT_BATCH:]),
        marker_cursor=parked_ids[-_EMIT_BATCH - 1],
        marker_page=tuple(parked_ids[-_EMIT_BATCH:]),
    )


@pytest.fixture(scope="module")
async def emit_fleet(pg_dsn: str) -> AsyncIterator[_EmitFleet]:
    async with _migrated_schema(pg_dsn, "scan_emit") as schema:
        conn = await asyncpg.connect(pg_dsn)
        try:
            fleet = await _seed_emit_fleet(conn, schema)
        finally:
            await conn.close()
        yield fleet


async def test_emit_pending_intents_keyset_is_index_served_at_fleet_depth(
    pg_dsn: str, emit_fleet: _EmitFleet
) -> None:
    """The leader's pending-intent rotation seeks its partial index and
    reads one bounded page beside substantial handled history."""
    wsql = WorkflowSql.build(emit_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(wsql.emit_pending_intents, emit_fleet.intent_cursor)
        assert [row["flow_id"] for row in rows] == list(emit_fleet.intent_page)

        plan = await _explain(conn, wsql.emit_pending_intents, emit_fleet.intent_cursor)
        _assert_no_scan_on(plan, "wf_emit_capacity")
        _assert_index_used(plan, "wf_emit_capacity_pending_idx", label="pending emit intents")
        _assert_bounded_row_work(plan, "pending emit intents", _EMIT_ROW_BOUND)

        generic = await _generic_plan(conn, wsql.emit_pending_intents, emit_fleet.intent_cursor)
        _assert_no_scan_on(generic, "wf_emit_capacity")
        assert "wf_emit_capacity_pending_idx" in _index_names(generic), (
            "pending emit intents lost their partial-index path in the generic plan"
        )
    finally:
        await conn.close()


async def test_emit_marker_sweep_keyset_is_index_served_at_fleet_depth(
    pg_dsn: str, emit_fleet: _EmitFleet
) -> None:
    """The marker recovery walk seeks the parked-flow index and probes
    capacity by key rather than scanning ordinary jobs or capacity history."""
    wsql = WorkflowSql.build(emit_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch(wsql.emit_marker_sweep, emit_fleet.marker_cursor)
        assert [row["flow_id"] for row in rows] == list(emit_fleet.marker_page)

        plan = await _explain(conn, wsql.emit_marker_sweep, emit_fleet.marker_cursor)
        _assert_no_scan_on(plan, "jobs")
        _assert_no_scan_on(plan, "wf_emit_capacity")
        _assert_index_used(plan, "jobs_wf_emit_park_idx", label="emit marker sweep")
        capacity_nodes = [
            node
            for node in _walk(plan)
            if node.get("Relation Name") == "wf_emit_capacity"
            and int(node.get("Actual Loops", 0) or 0) > 0
        ]
        assert capacity_nodes and all(
            node.get("Index Name") in {"wf_emit_capacity_pkey", "wf_emit_capacity_pending_idx"}
            for node in capacity_nodes
        ), "emit marker sweep did not probe wf_emit_capacity by an eligible key"
        _assert_bounded_row_work(plan, "emit marker sweep", 2 * _EMIT_BATCH)

        generic = await _generic_plan(conn, wsql.emit_marker_sweep, emit_fleet.marker_cursor)
        _assert_no_scan_on(generic, "jobs")
        _assert_no_scan_on(generic, "wf_emit_capacity")
        assert "jobs_wf_emit_park_idx" in _index_names(generic), (
            "emit marker sweep lost its parked-flow index path in the generic plan"
        )
    finally:
        await conn.close()


# ── RunReviewer list_steps and parent manifest ───────────────────────────


_REVIEW_FILLER_JOBS = 24_000
_REVIEW_OTHER_RUNS = 23
_REVIEW_OTHER_RUN_NODES = 160
_REVIEW_MEASURED_STEPS = 260
_REVIEW_PAGE_LIMIT = 50
_REVIEW_FETCH_LIMIT = _REVIEW_PAGE_LIMIT + 1
_REVIEW_CURSOR_INDEX = 120
_REVIEW_MANIFEST_PARENTS = 24
_REVIEW_STEP_ROW_BOUND = 4 * _REVIEW_MEASURED_STEPS
_REVIEW_MANIFEST_ROW_BOUND = 8 * _REVIEW_MANIFEST_PARENTS


@dataclass(frozen=True, slots=True)
class _ReviewFleet:
    schema: str
    run_id: UUID
    cursor_step_id: UUID
    manifest_child_id: UUID
    parent_ids: tuple[UUID, ...]


async def _seed_review_fleet(conn: asyncpg.Connection, schema: str) -> _ReviewFleet:
    await conn.execute("SET synchronous_commit = on")
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status) "
        "SELECT gen_random_uuid(), 'vanilla', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded' FROM generate_series(1, $1::int) AS g",
        _REVIEW_FILLER_JOBS,
    )
    run_ids = [new_uuid() for _ in range(1 + _REVIEW_OTHER_RUNS)]
    measured_run = run_ids[0]
    other_runs = run_ids[1:]
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT r, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', "
        "'__flow__', jsonb_build_object('flow_id', r::text), r::text "
        "FROM unnest($1::uuid[]) AS t(r)",
        run_ids,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "CASE WHEN g % 10 = 0 THEN 'failed' ELSE 'succeeded' END::"
        f'"{schema}".job_status, '
        "'step', jsonb_build_object('flow_id', $1::text), $1::text "
        "FROM generate_series(1, $2::int) AS g",
        str(measured_run),
        _REVIEW_MEASURED_STEPS,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "SELECT gen_random_uuid(), 'wf', 'default', '{}'::jsonb, 3, 'transient', "
        "'succeeded', 'step', jsonb_build_object('flow_id', f::text), f::text "
        "FROM unnest($1::uuid[]) AS t(f) CROSS JOIN generate_series(1, $2::int) AS g",
        other_runs,
        _REVIEW_OTHER_RUN_NODES,
    )
    manifest_child = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 3, 'transient', 'succeeded', 'join', "
        "jsonb_build_object('flow_id', $2::text), $2::text)",
        manifest_child,
        str(measured_run),
    )
    measured_step_ids = [
        row["id"]
        for row in await conn.fetch(
            f'SELECT id FROM "{schema}".jobs '
            "WHERE step_key = 'step' AND (metadata->>'flow_id')::uuid = $1 "
            "ORDER BY id LIMIT $2",
            measured_run,
            _REVIEW_MEASURED_STEPS,
        )
    ]
    assert len(measured_step_ids) == _REVIEW_MEASURED_STEPS
    parent_ids = tuple(measured_step_ids[:_REVIEW_MANIFEST_PARENTS])
    await conn.execute(
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id) '
        "SELECT $1, p, $2 FROM unnest($3::uuid[]) AS t(p)",
        manifest_child,
        measured_run,
        list(parent_ids),
    )
    # Chain edges across the other runs give wf_edge multi-run depth; the
    # measured run's edges stay the fan-in above so its parent count is exact.
    await conn.execute(
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id) '
        "SELECT c.id, p.id, (p.flow_key)::uuid "
        "FROM (SELECT id, metadata->>'flow_id' AS flow_key, "
        "row_number() OVER (PARTITION BY metadata->>'flow_id' ORDER BY id) AS rn "
        f"FROM \"{schema}\".jobs WHERE step_key = 'step' "
        "AND (metadata->>'flow_id')::uuid = ANY($1::uuid[])) p "
        "JOIN (SELECT id, metadata->>'flow_id' AS flow_key, "
        "row_number() OVER (PARTITION BY metadata->>'flow_id' ORDER BY id) AS rn "
        f"FROM \"{schema}\".jobs WHERE step_key = 'step' "
        "AND (metadata->>'flow_id')::uuid = ANY($1::uuid[])) c "
        "ON c.flow_key = p.flow_key AND c.rn = p.rn + 1",
        other_runs,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".wf_edge')
    return _ReviewFleet(
        schema=schema,
        run_id=measured_run,
        cursor_step_id=measured_step_ids[_REVIEW_CURSOR_INDEX],
        manifest_child_id=manifest_child,
        parent_ids=parent_ids,
    )


@pytest.fixture(scope="module")
async def review_fleet(pg_dsn: str) -> AsyncIterator[_ReviewFleet]:
    async with _migrated_schema(pg_dsn, "scan_review") as schema:
        conn = await asyncpg.connect(pg_dsn)
        try:
            fleet = await _seed_review_fleet(conn, schema)
        finally:
            await conn.close()
        yield fleet


async def test_run_review_list_steps_pages_are_index_served_on_a_multi_run_table(
    pg_dsn: str, review_fleet: _ReviewFleet
) -> None:
    """Both list_steps page statements ride jobs_wf_flow_nodes_idx on a table
    holding many runs plus vanilla jobs, with row work bounded by the run's
    own step count."""
    sql = review_sql(review_fleet.schema)
    checks = (
        (
            "steps_page",
            sql.steps_page,
            (review_fleet.run_id, _REVIEW_FETCH_LIMIT),
        ),
        (
            "steps_page_after",
            sql.steps_page_after,
            (review_fleet.run_id, review_fleet.cursor_step_id, _REVIEW_FETCH_LIMIT),
        ),
    )
    conn = await asyncpg.connect(pg_dsn)
    try:
        for name, statement, args in checks:
            async with conn.transaction():
                await conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
                plan = await _explain(conn, statement, *args)
            _assert_no_scan_on(plan, "jobs")
            _assert_index_used(plan, "jobs_wf_flow_nodes_idx", label=name)
            _assert_bounded_row_work(plan, name, _REVIEW_STEP_ROW_BOUND)

            rows = await conn.fetch(statement, *args)
            assert len(rows) == _REVIEW_FETCH_LIMIT, (
                f"{name}: expected {_REVIEW_FETCH_LIMIT} rows on the measured run, got {len(rows)}"
            )
            ids = [row["id"] for row in rows]
            assert ids == sorted(ids), f"{name}: the page is not creation-ordered"
            if name == "steps_page_after":
                assert all(row_id > review_fleet.cursor_step_id for row_id in ids), (
                    f"{name}: the keyset page returned a row at or before its cursor"
                )
    finally:
        await conn.close()


async def test_run_review_parent_manifest_seeks_edge_and_job_keys(
    pg_dsn: str, review_fleet: _ReviewFleet
) -> None:
    """parent_manifest on a populated multi-run wf_edge/jobs table seeks the
    child's edges through wf_edge_pkey and each parent through jobs_pkey,
    with row work bounded by the child's fan-in. The detoast buffer budget
    lives in tests/test_wf_review.py::test_parent_manifest_does_not_detoast_legacy_null_size_parent_results;
    the flow-scoped wf_edge_flow_idx pins live in tests/test_pg18_uuidv7_and_max_uuid.py
    and tests/test_wf_retention_migration_pins.py."""
    sql = review_sql(review_fleet.schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        async with conn.transaction():
            await conn.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
            plan = await _explain(conn, sql.parent_manifest, review_fleet.manifest_child_id)
        _assert_no_scan_on(plan, "wf_edge")
        _assert_no_scan_on(plan, "jobs")
        _assert_index_used(plan, "wf_edge_pkey", label="parent_manifest edge seek")
        _assert_index_used(plan, "jobs_pkey", label="parent_manifest job seek")
        _assert_bounded_row_work(plan, "parent_manifest", _REVIEW_MANIFEST_ROW_BOUND)

        rows = await conn.fetch(sql.parent_manifest, review_fleet.manifest_child_id)
        assert [row["id"] for row in rows] == sorted(review_fleet.parent_ids), (
            "parent_manifest did not return exactly the child's parent rows in id order"
        )
    finally:
        await conn.close()

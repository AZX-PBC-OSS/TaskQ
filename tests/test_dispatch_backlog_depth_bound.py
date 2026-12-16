"""Dispatch's row work is independent of pending-backlog depth.

The dispatch CTE's bounds are all per-round probes over an index: the
STABLE ``scheduled_at`` selection bounds, the per-cohort ``ORDER BY`` +
``LIMIT`` candidate probes, ``per_actor_capacity``'s idle-actor EXISTS
prefilter, and the ``locked`` CTE's primary-key re-read of ``ranked``'s
ids. Each of those can regress into backlog-proportional work per round
without changing a single result, which is why every one of them has a
plan oracle here:

* a ``ROW_NUMBER()`` window over every due row of the (actor, queue)
pair instead of over the bounded probe output - a window function cannot
short-circuit;
* the ``locked`` CTE re-joined onto ``jobs`` as a Seq Scan + Hash over the
whole pending set;
* a cohort probe that trades its ordered walk for a backlog-wide bitmap
scan, the estimate-driven flip the cohort expression's statistics close;
* a cohort probe that keeps an ordered walk but on the cohort-less marker
index, discarding every other cohort's rows as a post-index Filter (the
skewed-cohort regime below, in custom and generic plans alike).

Oracle: actual JSON plans of the production constants, using EXPLAIN
(ANALYZE, BUFFERS, FORMAT JSON). The forced-generic skew leg executes a
prepared statement and captures auto_explain's equivalent plan because
PostgreSQL forbids ANALYZE with GENERIC_PLAN. Seeds cover single-cohort
depth, 10,000:100 analyzed cohort skew, and re-pended backlogs. A node's
``Actual Rows`` multiplied by its ``Actual Loops`` is its total row work -
deterministic for a fixed seed, the same doctrine as the loop-count
oracle in tests/test_sweepaudit_dispatch_bound.py - so the pin asserts
row counts, never wall time. A depth-bounded dispatch's widest node
carries the candidate/locked set: at most residual * oversample rows per
(actor, queue) pair (limit_n * oversample for a NULL-cap actor) plus the
locked/eligible stages at limit_n. The asserted bound holds that with
headroom at every depth; only backlog-proportional work exceeds it.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE), renders a module SQL constant, splices the plan_cache_mode setting the test parametrizes over a fixed keyword list, or supplies the generic EXECUTE's fixed test constants and generated worker UUID; all production data values are $n-bound.

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
)
from tests._dispatch_explain import plan_node_row_counts, plan_nodes, plan_tree

pytestmark = pytest.mark.integration

_SHALLOW_DEPTH = 1_000
_DEEP_DEPTH = 30_000
# The re-pended regime pin's depths: the flip is estimate-driven and only
# reachable past the planner's honest-walk crossover, so the shallow leg
# sits at the audit's 12k observation point and the deep leg at its 94k
# capture.
_REPENDED_SHALLOW_DEPTH = 12_000
_REPENDED_BITMAP_BOUND = 1_000
# The skewed-cohort regime pin's seed: one cohort owns a deep, ANALYZEd
# backlog and a second enters behind it, so the planner's estimates describe
# a table with one cohort only (the 100:1 shape the release's isolation
# criterion measures).
_SKEW_DEEP_COHORT = 10_000
_SKEW_THIN_COHORT = 100
_SKEW_DEEP_KEY = "tenant_deep"
_SKEW_THIN_KEY = "tenant_thin"
_LIMIT_N = 50
_OVERSAMPLE = 2
_LOCK_LEASE = timedelta(seconds=30)
_ACTOR = "depth_probe"
_QUEUE = "depth_q"
_FAIRNESS_KEY = "cohort_a"
# The label-routed arm's whole candidate window for the skewed pair: one
# ordered probe per cohort, each stopping at limit_n * oversample.
_SKEW_CANDIDATE_ROWS = 2 * _LIMIT_N * _OVERSAMPLE
# Three times that window absorbs the stages downstream of the cohort cut
# (the ranked/eligible windows and the id-array re-reads); only a read of
# the backlog itself exceeds it.
_SKEW_VISIT_BOUND = 3 * _SKEW_CANDIDATE_ROWS

_VARIANTS = (
    ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
    ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
)

# A depth-bounded dispatch's widest node carries ~limit_n * oversample
# candidate rows plus the locked/eligible stages at limit_n - ~100 rows on
# this module's single (actor, queue, cohort) seed. Six times that headroom
# absorbs any bounded shape's constant factors; only work that grows with
# the backlog (a window over every due row, a scan+hash of the whole
# pending set) exceeds it.
_NODE_ROW_BOUND = 600
# The same contract stated across depths: the deep backlog's widest node
# may not exceed a small multiple of the shallow one's.
_DEPTH_RATIO_BOUND = 3


async def _ensure_depth_actor(conn: asyncpg.Connection, schema: str) -> None:
    """Register the label-routed actor after any other seed reset the registry."""
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2) '
        "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue",
        _ACTOR,
        _QUEUE,
    )


@pytest.fixture(scope="module")
async def depth_schema(pg_dsn: str) -> Any:
    """Throwaway schema, migrations applied, one registered actor."""
    schema = f"dispatch_depth_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await _ensure_depth_actor(conn, schema)
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _insert_cohort_rows(
    conn: asyncpg.Connection, schema: str, fairness_key: str, count: int
) -> None:
    """Insert *count* due, pending, producer-placed rows for one cohort.

    One statement rather than *count* enqueues: these rows are fixture state,
    and the behaviour under test is the claim's treatment of them. Every row
    is identity-free, so the candidates/locked stages see the cohort itself
    and nothing else.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, fairness_key) "
        "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
        "(g % 3)::smallint, clock_timestamp() - interval '1 minute', 3, "
        "'transient', $3 FROM generate_series(1, $4::int) AS g",
        _ACTOR,
        _QUEUE,
        fairness_key,
        count,
    )


async def _seed_due_backlog(conn: asyncpg.Connection, schema: str, depth: int) -> None:
    """Re-seed ``depth`` due pending rows for the one (actor, queue, cohort).

    A single fairness_key cohort: whatever per-partition bound a
    depth-bounded round-robin lateral takes, this seed's candidate work
    stays at limit_n * oversample rows. VACUUM (ANALYZE) mirrors the
    steady-state plan surface every dispatch measurement in this repository
    seeds against.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await _ensure_depth_actor(conn, schema)
    await _insert_cohort_rows(conn, schema, _FAIRNESS_KEY, depth)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


async def _explain_row_work(
    conn: asyncpg.Connection, sql: str, worker_id: UUID
) -> tuple[float, list[tuple[float, str]]]:
    """EXPLAIN (ANALYZE) the rendered dispatch CTE.

    Returns (execution milliseconds, per-node row work widest-first).
    EXPLAIN ANALYZE executes the dispatch UPDATE, so each caller re-seeds
    the backlog first - the row counts are then exact for that depth.
    """
    rows = await conn.fetch(
        f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}",
        [_QUEUE],
        _LIMIT_N,
        worker_id,
        _LOCK_LEASE,
        _OVERSAMPLE,
    )
    raw = rows[0]["QUERY PLAN"]
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    top: dict[str, Any] = document[0]
    plan: dict[str, Any] = top["Plan"]
    execution_ms = float(top["Execution Time"])
    return execution_ms, plan_node_row_counts(plan)


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_dispatch_row_work_is_depth_bounded(
    pg_dsn: str, depth_schema: str, variant: str, sql: str
) -> None:
    """Every node of the dispatch plan processes a depth-independent
    number of rows, at a 1k and at a 30k due backlog.

    The dispatch round admits limit_n jobs from a single (actor, queue,
    cohort); a depth-bounded plan's widest node carries the
    candidate/locked set at every depth. A node whose actual row count
    grows with the seeded depth is backlog-proportional work per round -
    the round-robin lateral's unbounded ROW_NUMBER window over every due
    pending row, or the locked CTE's whole-backlog scan+hash
    re-resolution of ``j.status = 'pending'``.
    """
    rendered = sql.format(schema=depth_schema)
    worker_id = new_uuid()
    conn = await asyncpg.connect(pg_dsn)
    try:
        widest_by_depth: dict[int, float] = {}
        for depth in (_SHALLOW_DEPTH, _DEEP_DEPTH):
            await _seed_due_backlog(conn, depth_schema, depth)
            execution_ms, nodes = await _explain_row_work(conn, rendered, worker_id)
            widest, label = nodes[0]
            widest_by_depth[depth] = widest
            assert widest <= _NODE_ROW_BOUND, (
                f"{variant}: at a {depth}-row due backlog the dispatch plan's "
                f"widest node ({label}) did {widest:.0f} rows of work - "
                "backlog-proportional, where a depth-bounded dispatch does at "
                f"most ~{_LIMIT_N * _OVERSAMPLE} candidate/locked rows at any "
                f"depth (bound {_NODE_ROW_BOUND}). Widest nodes: {nodes[:5]}; "
                f"execution {execution_ms:.2f} ms."
            )
        deep_widest = widest_by_depth[_DEEP_DEPTH]
        shallow_widest = widest_by_depth[_SHALLOW_DEPTH]
        assert deep_widest <= _DEPTH_RATIO_BOUND * shallow_widest, (
            f"{variant}: the dispatch plan's widest node grows with backlog "
            f"depth - {shallow_widest:.0f} rows of work at {_SHALLOW_DEPTH} "
            f"pending vs {deep_widest:.0f} at {_DEEP_DEPTH} "
            f"(ratio bound {_DEPTH_RATIO_BOUND}x)."
        )
    finally:
        await conn.close()


async def test_claimable_probe_row_work_is_depth_bounded(pg_dsn: str, depth_schema: str) -> None:
    """The empty-round claimable-rows probe stays a first-entry index read
    at every backlog depth.

    The probe gates window expansion on an empty dispatch round, so it runs
    exactly where the backlog may be deep; a depth-proportional probe would
    tax every idle round with the walk the claim statement is built to
    avoid. Its inner probes are LIMIT-1 reads with no ORDER BY - the first
    matching entry answers - so the widest plan node is the one-row
    actor_config scan plus one matched probe row at any depth.
    """
    rendered = DISPATCH_CLAIMABLE_PROBE_SQL.format(schema=depth_schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        widest_by_depth: dict[int, float] = {}
        for depth in (_SHALLOW_DEPTH, _DEEP_DEPTH):
            await _seed_due_backlog(conn, depth_schema, depth)
            rows = await conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {rendered}",
                [_QUEUE],
            )
            raw = rows[0]["QUERY PLAN"]
            document: Any = json.loads(raw) if isinstance(raw, str) else raw
            top: dict[str, Any] = document[0]
            nodes = plan_node_row_counts(top["Plan"])
            widest, label = nodes[0]
            widest_by_depth[depth] = widest
            assert widest <= 100, (
                f"claimable probe: at a {depth}-row due backlog the widest plan "
                f"node ({label}) did {widest:.0f} rows of work - the probe is a "
                f"LIMIT-1 first-entry read and must stay at a handful of rows "
                f"whatever the depth. Widest nodes: {nodes[:5]}."
            )
        assert widest_by_depth[_DEEP_DEPTH] <= _DEPTH_RATIO_BOUND * max(
            widest_by_depth[_SHALLOW_DEPTH], 1.0
        ), (
            f"claimable probe: row work grows with backlog depth - "
            f"{widest_by_depth[_SHALLOW_DEPTH]:.0f} at {_SHALLOW_DEPTH} pending vs "
            f"{widest_by_depth[_DEEP_DEPTH]:.0f} at {_DEEP_DEPTH}."
        )
    finally:
        await conn.close()


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_dispatch_round_does_not_pay_jit_compilation_at_depth(
    pg_dsn: str, depth_schema: str, variant: str, sql: str
) -> None:
    """A depth-bounded row/buffer plan can still be slow, because the CTE
    chain's row-*count* bound (pinned above by
    ``test_dispatch_row_work_is_depth_bounded``) says nothing about the
    plan's row-*estimate*. The estimate is built before ``top_ids``' LIMIT
    or ``sliding_locked``'s LIMIT cuts the actual scan, off the candidate
    chain's uncapped index-range guess - at a 30k+ row backlog it pushes
    the terminal ``ModifyTable`` node's ``Total Cost`` into the tens of
    millions (measured ~15.8M at 200k due rows on strict-FIFO), which sits
    far above Postgres's default ``jit_above_cost`` (100000). Postgres
    JIT-compiles the plan on every dispatch round once that threshold is
    crossed - and the plan's own ``JIT`` block in EXPLAIN's JSON output
    reports that compile time directly, so this asserts on it rather than
    on wall clock: deterministic for a fixed seed and immune to CI-host
    timing noise, the same doctrine ``test_dispatch_row_work_is_depth_bounded``
    uses for row counts.

    Measured on the production statement (strict-FIFO, this module's
    fixture): ``JIT.Timing.Total`` was 0ms at 1k due rows and ~1000-1150ms
    at 30k/200k, all in ``Optimization``/``Emission`` - the plan's
    inflated *estimated* cost triggering compilation whose actual payoff
    (a bounded ~100-row scan) never justifies it. This is a second,
    independent instance of the same root defect the depth-bound fix
    above addresses (row-count estimates divorced from the LIMIT that
    actually bounds execution) - it produces the identical "queue gets
    slower the behinder you are" symptom via JIT compile time instead of
    scan time, and nothing in the production dispatch path
    (``taskq.backend._dispatch``, ``taskq.connections``, pool
    ``server_settings``, worker bootstrap) sets ``jit = off`` or raises
    ``jit_above_cost`` to prevent it - unlike
    ``benchmarks/pg_dispatch_depth_spike.py``, which disables JIT by
    default specifically because of this (see its own comment at the
    ``SET jit = off`` call), which is why the design doc's flat
    1.4-1.7ms measurement never surfaced this dimension.

    EXPECTED TO FAIL until the estimate cascade is fixed (or the
    production connection path disables JIT / raises jit_above_cost for
    this statement) - this pins a live defect, not a regression guard.
    """
    rendered = sql.format(schema=depth_schema)
    worker_id = new_uuid()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, depth_schema, _DEEP_DEPTH)
        rows = await conn.fetch(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {rendered}",
            [_QUEUE],
            _LIMIT_N,
            worker_id,
            _LOCK_LEASE,
            _OVERSAMPLE,
        )
        raw = rows[0]["QUERY PLAN"]
        document: Any = json.loads(raw) if isinstance(raw, str) else raw
        top: dict[str, Any] = document[0]
        jit = top.get("JIT")
        jit_total_ms = float(jit["Timing"]["Total"]) if jit and "Timing" in jit else 0.0
        assert jit_total_ms == 0.0, (
            f"{variant}: at a {_DEEP_DEPTH}-row due backlog the dispatch "
            f"statement triggered JIT compilation ({jit_total_ms:.1f} ms, "
            f"full JIT block: {jit}) despite the plan's actual row/buffer "
            "work staying bounded - the plan's ESTIMATED cost is still "
            "depth-proportional (divorced from the LIMIT that bounds "
            "actual execution), which crosses jit_above_cost and pays "
            "full JIT compile time on every round. This reproduces the "
            "original 'gets slower the behinder you are' symptom via "
            "compile time instead of scan time; see this test's docstring."
        )
    finally:
        await conn.close()


# The 100:1 skew regime: a deep ANALYZEd cohort, then a thin later one.


async def _seed_skewed_cohorts(conn: asyncpg.Connection, schema: str) -> None:
    """Seed the skewed pair: a deep cohort, ANALYZE, then a thin later one.

    The asymmetric order is the regime. ANALYZE runs while the deep tenant
    owns every pending row, so the planner's expression statistics describe
    a single-cohort table and the thin tenant's rows are invisible to them.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await _ensure_depth_actor(conn, schema)
    await _insert_cohort_rows(conn, schema, _SKEW_DEEP_KEY, _SKEW_DEEP_COHORT)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    await _insert_cohort_rows(conn, schema, _SKEW_THIN_KEY, _SKEW_THIN_COHORT)


async def _explain_in_plan_mode(
    conn: asyncpg.Connection, sql: str, plan_cache_mode: str
) -> dict[str, Any]:
    """Execute the dispatch statement and return its actual JSON plan.

    Custom planning uses EXPLAIN ANALYZE directly. PostgreSQL forbids combining
    ANALYZE with GENERIC_PLAN, so the generic leg executes a named prepared
    statement under forced generic planning and captures auto_explain's actual
    plan. Each mode rolls back its UPDATE so both see the same seeded backlog.
    """
    worker_id = new_uuid()
    transaction = conn.transaction()
    await transaction.start()
    try:
        await conn.execute(f"SET LOCAL plan_cache_mode = {plan_cache_mode}")
        params = ([_QUEUE], _LIMIT_N, worker_id, _LOCK_LEASE, _OVERSAMPLE)
        if plan_cache_mode == "force_generic_plan":
            await conn.execute("LOAD 'auto_explain'")
            await conn.execute("SET auto_explain.log_min_duration = 0")
            await conn.execute("SET auto_explain.log_analyze = on")
            await conn.execute("SET auto_explain.log_buffers = on")
            await conn.execute("SET auto_explain.log_settings = on")
            await conn.execute("SET auto_explain.log_format = 'json'")
            await conn.execute("SET client_min_messages = 'log'")
            documents: list[dict[str, Any]] = []

            def _capture_plan(_conn: Any, msg: Any) -> None:
                text = str(msg.message)
                if "plan:\n" in text and "WITH RECURSIVE params AS" in text:
                    documents.append(json.loads(text.split("plan:\n", 1)[1]))

            await conn.execute("PREPARE skew_dispatch(text[], int, uuid, interval, int) AS " + sql)
            conn.add_log_listener(_capture_plan)
            await conn.fetch(
                f"EXECUTE skew_dispatch(ARRAY['{_QUEUE}'], {_LIMIT_N}, "
                f"'{worker_id}', '{_LOCK_LEASE}', {_OVERSAMPLE})"
            )
            conn.remove_log_listener(_capture_plan)
            dispatch_documents = [
                document
                for document in documents
                if any(node.get("Relation Name") == "jobs" for node in plan_tree(document["Plan"]))
            ]
            assert len(dispatch_documents) == 1, (
                "forced generic execution produced "
                f"{len(dispatch_documents)} dispatch plans instead of one"
            )
            document = dispatch_documents[0]
        else:
            rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *params)
            raw = rows[0]["QUERY PLAN"]
            document = json.loads(raw) if isinstance(raw, str) else raw
            document = document[0]
    finally:
        await transaction.rollback()
    return document


def _label_routed_probe_node(plan: dict[str, Any]) -> dict[str, Any] | None:
    """The label-routed candidates arm's own probe over ``jobs``.

    EXPLAIN offers no alias-free handle on one subquery, and this arm's two
    ``jobs`` readers ride the same index: the probe (aliased ``j2`` in the
    production lateral) and the recursive cohort walk (``j3``/``j4``), both
    over ``jobs_unrouted_round_robin_probe_idx``. The alias is the only
    stable discriminator, so the lookup names it and the caller fails loudly
    if a rename makes it miss.
    """
    for node in plan_tree(plan):
        if node.get("Relation Name") == "jobs" and node.get("Alias") == "j2":
            return node
    return None


def _widest_visit(plan: dict[str, Any]) -> tuple[float, str]:
    """``(rows visited, node label)`` for the busiest node in the plan.

    ``rows * loops`` as everywhere in this module, plus the rows the node
    read and discarded: a post-index Filter pays that visit even though the
    node's output stays at its LIMIT.
    """
    return max(
        ((node.rows + node.rows_removed) * node.loops, node.label) for node in plan_nodes(plan)
    )


@pytest.mark.parametrize("plan_cache_mode", ("force_custom_plan", "force_generic_plan"))
async def test_round_robin_cohort_probe_reads_one_window_per_cohort_under_skew(
    pg_dsn: str, depth_schema: str, plan_cache_mode: str
) -> None:
    """At a 100:1 cohort skew the label-routed probe reads one bounded
    window per cohort, in custom and generic plans alike.

    Plain cohort equality cost this probe the index it is built for: the
    equality joins the cohort expression to the outer loop's key in one
    EquivalenceClass, so the planner drops the cohort term from the
    pathkeys, the narrower ``jobs_unrouted_actor_dispatch_idx`` serves the
    remaining order without a sort, and every other cohort's rows are
    discarded as a post-index Filter (measured on this seed: 10,000 rows
    read and discarded, ``Rows Removed by Filter`` 5,000 at two probe
    loops, to return the same 200). The single-key ScalarArrayOp plus the
    leading cohort ORDER BY term keeps that term in the pathkeys, so the
    cohort-keyed index is the only shape that serves both the seek and the
    order, and each probe stops at its LIMIT.
    """
    rendered = DISPATCH_ROUND_ROBIN_SQL.format(schema=depth_schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_skewed_cohorts(conn, depth_schema)
        document = await _explain_in_plan_mode(conn, rendered, plan_cache_mode)
    finally:
        await conn.close()

    plan: dict[str, Any] = document["Plan"]
    serialized_plan = json.dumps(plan)
    if plan_cache_mode == "force_generic_plan":
        settings = document.get("Settings", {})
        assert settings.get("plan_cache_mode") == "force_generic_plan", (
            f"the generic-plan leg did not execute under forced generic planning: {settings!r}"
        )
        assert str(document.get("Query Text", "")).startswith("PREPARE skew_dispatch"), (
            "the generic-plan leg did not execute the named prepared dispatch statement"
        )
    else:
        assert "$1" not in serialized_plan, (
            "the custom-plan leg still contains $1, so it did not exercise a "
            "custom plan with the round's queue list folded into the statement"
        )

    probe = _label_routed_probe_node(plan)
    assert probe is not None, (
        f"{plan_cache_mode}: no plan node reads jobs as the label-routed "
        "candidates arm's own probe (alias 'j2'). Either the arm vanished from "
        "the plan or its probe alias was renamed; update "
        f"_label_routed_probe_node with it. Plan:\n{json.dumps(plan, indent=1)}"
    )
    assert probe.get("Index Name") == "jobs_unrouted_round_robin_probe_idx", (
        f"{plan_cache_mode}: the label-routed cohort probe rode "
        f"{probe.get('Index Name')!r} instead of the cohort-keyed marker index. "
        "The probe's ORDER BY must lead with COALESCE(fairness_key, '__null__') "
        "and match it with the single-key ScalarArrayOp, or the planner "
        f"collapses the cohort term out of the pathkeys:\n{json.dumps(probe, indent=1)}"
    )
    loops = int(probe.get("Actual Loops", 0) or 0)
    assert loops == 2, (
        f"{plan_cache_mode}: the label-routed probe executed {loops} times instead "
        "of once for each of the two seeded cohorts, so this plan did not exercise "
        "the intended skewed pair"
    )
    removed = float(probe.get("Rows Removed by Filter", 0) or 0)
    assert removed == 0.0, (
        f"{plan_cache_mode}: the label-routed cohort probe discarded {removed:.0f} "
        "rows after the index scan: the cohort qual is not an Index Cond, so "
        "the probe walks other cohorts' rows and filters them out instead of "
        f"seeking its own:\n{json.dumps(probe, indent=1)}"
    )
    visited = (float(probe.get("Actual Rows", 0) or 0) + removed) * loops
    assert visited > 0, (
        f"{plan_cache_mode}: the label-routed cohort probe executed no row work, "
        "so the bounded-window assertion did not exercise the seeded cohorts"
    )
    assert visited <= _SKEW_CANDIDATE_ROWS, (
        f"{plan_cache_mode}: the label-routed cohort probes visited {visited:.0f} "
        f"rows for a {_SKEW_DEEP_COHORT}:{_SKEW_THIN_COHORT} skew, where two "
        f"cohorts at limit_n * oversample are {_SKEW_CANDIDATE_ROWS} rows. "
        "The probe is reading beyond its per-cohort window, potentially into "
        f"the deep cohort's backlog:\n{json.dumps(probe, indent=1)}"
    )
    widest, label = _widest_visit(plan)
    assert widest <= _SKEW_VISIT_BOUND, (
        f"{plan_cache_mode}: the busiest node of the dispatch plan ({label}) "
        f"visited {widest:.0f} rows, so some stage still reads work proportional "
        f"to the {_SKEW_DEEP_COHORT}-row backlog rather than to the round's own "
        f"window (bound {_SKEW_VISIT_BOUND})."
    )


async def _seed_repended_backlog(conn: asyncpg.Connection, schema: str, depth: int) -> None:
    """Seed the deep RE-PENDED regime: ``depth`` pending assignment-routed
    rows across 5 actors x 4 queue labels, NULL fairness keys (one cohort
    per actor), all due. This is the shape the SQL audit's deep-backlog
    capture measured - a crash-reclaim tail landing a fleet's whole
    backlog back into the pending pool, which routes every row to the
    claim statement's re-pended arm. VACUUM (ANALYZE) mirrors production
    (a table this size is above autovacuum's analyze threshold) and is
    what collects migration 01.00.22_01's expression statistics - the
    pin below reds without them, which is the mutation proof that the
    statistics object, not the seed, holds the plan shape.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await conn.execute(f'DELETE FROM "{schema}".actor_config')
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) '
        "SELECT 'actor' || g, 'q' || (g % 4) FROM generate_series(0, 4) g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, assignment_routed) "
        "SELECT gen_random_uuid(), 'actor' || (g % 5), 'q' || (g % 4), "
        "'{\"v\": 1}'::jsonb, 'pending', (g % 5)::smallint, "
        "clock_timestamp() - interval '1 minute', 3, 'transient', true "
        "FROM generate_series(1, $1::int) AS g",
        depth,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


def _worst_bitmap_row_work(plan: dict[str, Any]) -> tuple[float, str]:
    """(rows * loops, label) of the worst jobs bitmap node in the plan.

    The re-pended regime's flip signature is a bitmap over the cohort's
    whole index range feeding a sort (the planner under-prices the range
    when the cohort-key expression has no statistics); a bounded round's
    bitmap work stops at the claim window regardless of depth.
    """
    return max(
        (
            (node.rows * node.loops, node.label)
            for node in plan_nodes(plan)
            if node.relation == "jobs" and "Bitmap" in node.label
        ),
        default=(0.0, "no jobs bitmap node"),
    )


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_repended_cohort_probe_stays_bounded_at_depth(
    pg_dsn: str, depth_schema: str, variant: str, sql: str
) -> None:
    """The re-pended arm's per-cohort probe does not flip to a backlog-wide
    bitmap at depth.

    Breaking regime (SQL audit F1): a deep RE-PENDED backlog (the crash-
    reclaim tail shape seeded by ``_seed_repended_backlog``) drives the
    candidates lateral's per-cohort probe through an estimate comparison
    the ordered walk loses - the probe's range estimate is dominated by
    the selectivity of ``COALESCE(fairness_key, '__null__') = <key>``,
    which prices at the default eqsel (0.005) until a statistics object
    names the expression. Measured on PostgreSQL 18.6 without it: the
    round planned ``Bitmap Index Scan act=18,764 loops=5`` - 94k index
    entries + 28k heap blocks to claim 50 jobs (57-75 ms) where the
    bounded ordered walk costs 3.8-4.6 ms. Migration 01.00.22_01 ships
    the expression statistics; with them the bitmap alternative is
    priced at the cohort's real range and the probe stays an ordered
    walk that stops at its LIMIT at every depth. The pin asserts the
    plan shape (the worst jobs bitmap node's row work), the same
    deterministic oracle the depth-bound test above uses.
    """
    rendered = sql.format(schema=depth_schema)
    worker_id = new_uuid()
    conn = await asyncpg.connect(pg_dsn)
    try:
        worst_by_depth: dict[int, float] = {}
        for depth in (_REPENDED_SHALLOW_DEPTH, _DEEP_DEPTH):
            await _seed_repended_backlog(conn, depth_schema, depth)
            rows = await conn.fetch(
                f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {rendered}",
                ["q0", "q1", "q2", "q3"],
                _LIMIT_N,
                worker_id,
                _LOCK_LEASE,
                _OVERSAMPLE,
            )
            raw = rows[0]["QUERY PLAN"]
            document: Any = json.loads(raw) if isinstance(raw, str) else raw
            worst, label = _worst_bitmap_row_work(document[0]["Plan"])
            worst_by_depth[depth] = worst
            assert worst <= _REPENDED_BITMAP_BOUND, (
                f"{variant}: at a {depth}-row re-pended backlog the claim "
                f"plan's widest jobs bitmap node ({label}) did {worst:.0f} "
                "rows of work - the per-cohort probe flipped to a "
                "backlog-wide bitmap (the cohort-key expression's "
                "statistics are missing or stale: check migration "
                "01.00.22_01 and that the table was analyzed). Widest "
                f"nodes: {label}; execution would be 10-20x the bounded "
                "walk's at this depth."
            )
        assert worst_by_depth[_DEEP_DEPTH] <= _DEPTH_RATIO_BOUND * max(
            worst_by_depth[_REPENDED_SHALLOW_DEPTH], 1.0
        ), (
            f"{variant}: the re-pended probe's bitmap row work grows with "
            f"backlog depth - {worst_by_depth[_REPENDED_SHALLOW_DEPTH]:.0f} at "
            f"{_REPENDED_SHALLOW_DEPTH} pending vs {worst_by_depth[_DEEP_DEPTH]:.0f} "
            f"at {_DEEP_DEPTH}."
        )
    finally:
        await conn.close()

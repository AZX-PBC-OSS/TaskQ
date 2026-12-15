"""The claim-time partition damper's PostgreSQL 18 plan contract.

``DISPATCH_ROUND_ROBIN_SQL`` folds each ``(queue, fairness key)`` partition's
remaining per-partition budget (``queues.max_concurrent_per_key``) into both
candidate arms. The fold is read from ``reservation_slots`` through the
``reservation_slots_partition_held_idx`` partial index, so a saturated
tenant's deep backlog stops consuming claim slots without making the claim
statement pay for the backlog's depth.

Oracle doctrine (same as tests/test_dispatch_backlog_depth_bound.py and
tests/test_dispatch_cohort_scope_bound.py): assert deterministic
``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` plan properties of the production
constant, never wall time.

* the held-slot read is INDEX-SERVED on ``reservation_slots_partition_held_idx``
  with the queue segment in its Index Cond. A partial index is used only when
  the query's quals provably imply its predicate, so the plan is also the
  proof that the headroom CTE repeats the index predicate verbatim; a drifted
  predicate loses the index and shows up as a scan of the whole partition
  namespace.
* ``partition_headroom`` reads no ``jobs`` row: partition occupancy is holder
  state (slot -> job id), never a re-derivation from the backlog, so the CTE's
  own subtree touches ``queues`` and ``reservation_slots`` only.
* no ``Seq Scan`` of ``jobs`` and no backlog-wide sort or window: the
  candidate probes stay the equality-prefix, ``LIMIT``-bounded index reads the
  depth contract pins.
* row work is depth-independent: growing the round's pending backlog from
  100k to 500k rows must not multiply the widest plan node's ``actual rows *
  loops``.
* an unpartitioned round-robin queue and the strict-FIFO statement do ZERO
  partition-slot work: no plan node touches
  ``reservation_slots_partition_held_idx`` at all.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's throwaway schema identifier (built from new_base62, validated by _IDENT_RE) or renders a module SQL constant; all values are $n-bound.

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import DISPATCH_ROUND_ROBIN_SQL, DISPATCH_STRICT_FIFO_SQL
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    normalize_fairness_key,
    queue_partition_bucket_name,
)
from tests._dispatch_explain import plan_nodes, plan_tree

pytestmark = pytest.mark.integration

_LIMIT_N = 50
_OVERSAMPLE = 2
_LOCK_LEASE = timedelta(seconds=30)

_ACTOR = "partition_plan_actor"
_QUEUE = "partition_plan_q"
_UNPOLLED_QUEUE = "partition_plan_unpolled_q"

# The round's own partitions: fairness-key cohorts on the polled queue.
_PARTITION_COUNT = 40
# Partitions seeded fully occupied (``max_concurrent_per_key`` live-held
# slots), so the damper has real work to do; the rest hold no slot row at all
# (the never-held shape that must keep its full headroom).
_SATURATED_PARTITIONS = 10
_PARTITION_CAP = 4

# Held partition rows on queues this round never polls. They exist to make
# the partition namespace large enough that only an index-served read of the
# round's own queue range is affordable: a scan of the namespace becomes
# visibly more expensive than the bounded index range.
_UNPOLLED_HELD_BUCKETS = 400
_UNPOLLED_BUCKET_PREFIX = f"{QUEUE_PARTITION_CONCURRENCY_PREFIX}{_UNPOLLED_QUEUE}:"

# Depths the depth-independence claim is stated over.
_DEPTHS = (100_000, 500_000)
_DEPTH_RATIO_BOUND = 3

_PARTITION_INDEX = "reservation_slots_partition_held_idx"


@pytest.fixture(scope="module")
async def plan_schema(pg_dsn: str) -> Any:
    """Throwaway migrated schema with the round's static rows."""
    schema = f"dispatch_partition_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _ACTOR,
            _QUEUE,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, mode, max_concurrent_per_key) '
            "VALUES ($1, 'round_robin', $2)",
            _QUEUE,
            _PARTITION_CAP,
        )
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_unpolled_held_buckets(conn: asyncpg.Connection, schema: str) -> None:
    """Full partition buckets on a queue no round in this module polls.

    Their only job is to make the partition namespace big enough that a scan
    of it is measurably more expensive than the round's own bounded index
    range, which is what makes the plan's access-path choice meaningful. The
    rows' job ids are arbitrary: the headroom read never joins ``jobs`` (that
    is one of the properties the oracle asserts), and
    ``reservation_slots.job_id`` carries no foreign key.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".reservation_slots')
    await conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, keyed) "
        "SELECT $1 || 'other_partition_' || g::text, slot_index, "
        "gen_random_uuid(), gen_random_uuid(), clock_timestamp(), "
        "clock_timestamp() + interval '10 minutes', true "
        "FROM generate_series(1, $2::int) AS g "
        "CROSS JOIN generate_series(0, $3::int - 1) AS slot_index",
        _UNPOLLED_BUCKET_PREFIX,
        _UNPOLLED_HELD_BUCKETS,
        _PARTITION_CAP,
    )


async def _seed_round(
    conn: asyncpg.Connection,
    schema: str,
    *,
    depth: int,
    partition_cap: int | None,
    partition_count: int = _PARTITION_COUNT,
    saturated_partitions: int = _SATURATED_PARTITIONS,
    assignment_routed: bool = False,
) -> None:
    """Re-seed the round: *depth* due pending rows across the queue's
    partitions, plus the slot rows the partition fold reads."""
    await conn.execute("SET synchronous_commit = off")
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, fairness_key, assignment_routed) "
        "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
        "0::smallint, clock_timestamp() - interval '1 minute', 3, "
        "'transient', 'tenant_' || (g % $3::int)::text, $5::boolean "
        "FROM generate_series(1, $4::int) AS g",
        _ACTOR,
        _QUEUE,
        partition_count,
        depth,
        assignment_routed,
    )
    await _seed_unpolled_held_buckets(conn, schema)
    if partition_cap is not None:
        for partition in range(saturated_partitions):
            bucket = queue_partition_bucket_name(
                _QUEUE, normalize_fairness_key(f"tenant_{partition}")
            )
            await conn.execute(
                f'INSERT INTO "{schema}".reservation_slots '
                "(bucket_name, slot_index, job_id, held_by_worker_id, "
                "acquired_at, lease_expires_at, keyed) "
                "SELECT $1, slot_index, gen_random_uuid(), gen_random_uuid(), "
                "clock_timestamp(), clock_timestamp() + interval '10 minutes', true "
                "FROM generate_series(0, $2::int - 1) AS slot_index",
                bucket,
                partition_cap,
            )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".reservation_slots')


async def _explain(conn: asyncpg.Connection, sql: str, worker_id: UUID) -> dict[str, Any]:
    """EXPLAIN ANALYZE the rendered dispatch statement for the round's queue."""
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
    plan: dict[str, Any] = document[0]["Plan"]
    return plan


def _subplan(plan: dict[str, Any], name: str) -> dict[str, Any] | None:
    """The plan subtree of the CTE named *name*, or ``None`` when absent."""
    for node in plan_tree(plan):
        if node.get("Subplan Name") == f"CTE {name}":
            return node
    return None


def _relations(plan: dict[str, Any]) -> set[str]:
    return {node.relation for node in plan_nodes(plan) if node.relation is not None}


def _partition_index_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    return [node for node in plan_tree(plan) if node.get("Index Name") == _PARTITION_INDEX]


def _executed(node: dict[str, Any]) -> bool:
    """Whether the planner actually ran *node* (a never-executed subplan is
    present in the tree with zero loops; plan presence alone is not work)."""
    return int(node.get("Actual Loops", 0) or 0) > 0


async def test_partition_headroom_is_index_served_and_depth_independent(
    pg_dsn: str, plan_schema: str
) -> None:
    """The per-partition headroom fold rides the held-slot partial index and
    costs the same at a 100k and a 500k-row pending backlog."""
    rendered = DISPATCH_ROUND_ROBIN_SQL.format(schema=plan_schema)
    conn = await asyncpg.connect(pg_dsn)
    widest_by_depth: dict[int, float] = {}
    try:
        for depth in _DEPTHS:
            await _seed_round(conn, plan_schema, depth=depth, partition_cap=_PARTITION_CAP)
            plan = await _explain(conn, rendered, new_uuid())

            seq_scans_on_jobs = [
                node.label
                for node in plan_nodes(plan)
                if node.relation == "jobs" and node.label.startswith("Seq Scan")
            ]
            assert not seq_scans_on_jobs, (
                f"at a {depth}-row pending backlog the round-robin claim plans "
                f"a Seq Scan of jobs ({seq_scans_on_jobs}): the candidate probes "
                "must stay equality-prefix, LIMIT-bounded index reads. Widest "
                f"nodes: {sorted((n.rows * n.loops, n.label) for n in plan_nodes(plan))[-5:]}"
            )
            jobs_index_conds = [
                str(node.get("Index Cond"))
                for node in plan_tree(plan)
                if node.get("Relation Name") == "jobs" and node.get("Index Cond")
            ]
            assert any("actor = " in cond for cond in jobs_index_conds), (
                f"at a {depth}-row backlog no jobs probe carries the actor "
                "equality prefix as an Index Cond: the cohort probes must seek "
                f"their (actor, queue, fairness key) range, got {jobs_index_conds}"
            )

            index_nodes = _partition_index_nodes(plan)
            assert index_nodes, (
                f"at a {depth}-row backlog the partition headroom read is not "
                f"served by {_PARTITION_INDEX}: the headroom CTE must repeat the "
                "index's partial predicate verbatim (keyed, both holder columns "
                "non-NULL, the reserved prefix) and constrain the index's leading "
                "queue segment. Plan nodes: "
                + ", ".join(sorted({node.label for node in plan_nodes(plan)}))
            )
            node_types = {str(node.get("Node Type")) for node in index_nodes}
            assert node_types <= {"Index Scan", "Index Only Scan"}, (
                "the partition headroom read scanned the whole reservation_slots "
                f"namespace instead of the index range: {node_types}"
            )
            assert all(_executed(node) for node in index_nodes), (
                "the partition headroom read was planned but never executed while "
                "the round's queue carries a per-partition cap and holds slots"
            )
            index_conds = [node.get("Index Cond") for node in index_nodes]
            assert any("split_part" in str(cond) for cond in index_conds), (
                "the partition headroom read is not restricted by the index's "
                f"leading queue segment: Index Conds {index_conds}"
            )

            headroom_subtree = _subplan(plan, "partition_headroom")
            assert headroom_subtree is not None, (
                "the round-robin claim plan does not carry a partition_headroom CTE"
            )
            assert "jobs" not in _relations(headroom_subtree), (
                "partition_headroom reads the jobs table "
                f"({sorted(_relations(headroom_subtree))}): partition occupancy is "
                "holder state (slot -> job id), never a re-derivation from the backlog"
            )

            bound = _PARTITION_COUNT * _LIMIT_N * _OVERSAMPLE * 2
            for node in plan_nodes(plan):
                if node.label.split(" ")[0] not in {"Sort", "WindowAgg", "Incremental"}:
                    continue
                assert node.rows * node.loops <= bound, (
                    f"a {node.label} node processed {node.rows * node.loops:.0f} rows at "
                    f"a {depth}-row backlog: the round's sort/window input must stay "
                    "bounded by the candidate window (partitions x limit x oversample), "
                    f"never by backlog depth (bound {bound})"
                )

            widest_by_depth[depth] = max(node.rows * node.loops for node in plan_nodes(plan))

        shallow, deep = _DEPTHS
        assert widest_by_depth[deep] <= _DEPTH_RATIO_BOUND * max(widest_by_depth[shallow], 1.0), (
            "the round-robin claim's widest plan node grows with pending backlog "
            f"depth: {widest_by_depth[shallow]:.0f} rows of work at {shallow} pending "
            f"vs {widest_by_depth[deep]:.0f} at {deep} (bound {_DEPTH_RATIO_BOUND}x). "
            "The partition fold must be a bounded per-partition read, never a "
            "per-backlog-row computation."
        )
    finally:
        await conn.close()


@pytest.mark.parametrize(
    "assignment_routed", [False, True], ids=["producer-placed", "assignment-routed"]
)
@pytest.mark.parametrize("force_generic_plan", [False, True], ids=["custom-plan", "generic-plan"])
async def test_headroom_lookup_work_stays_linear_in_held_partition_count(
    pg_dsn: str, plan_schema: str, assignment_routed: bool, force_generic_plan: bool
) -> None:
    """Looking up every saturated cohort must not rescan every held bucket.

    The partition registry admits up to 10,000 partitions per worker. A scalar
    lookup that filters the materialized headroom relation once per cohort
    turns that supported shape into quadratic row work even though the slot
    read itself uses its index. Count rejected rows as work and double the
    saturated cohort population: total lookup work may grow only linearly.
    """
    rendered = DISPATCH_ROUND_ROBIN_SQL.format(schema=plan_schema)
    partition_counts = (500, 1_000)
    work_by_count: dict[int, float] = {}
    conn = await asyncpg.connect(pg_dsn)
    try:
        if force_generic_plan:
            await conn.execute("SET plan_cache_mode = force_generic_plan")
        for partition_count in partition_counts:
            await _seed_round(
                conn,
                plan_schema,
                depth=partition_count,
                partition_cap=_PARTITION_CAP,
                partition_count=partition_count,
                saturated_partitions=partition_count,
                assignment_routed=assignment_routed,
            )
            plan = await _explain(conn, rendered, new_uuid())
            lookup_work = sum(
                (
                    float(node.get("Actual Rows", 0) or 0)
                    + float(node.get("Rows Removed by Filter", 0) or 0)
                )
                * int(node.get("Actual Loops", 0) or 0)
                for node in plan_tree(plan)
                if node.get("CTE Name") == "partition_headroom"
            )
            assert lookup_work > 0, (
                "the saturated cohort round never read partition_headroom, so "
                "its lookup-cost assertion would be vacuous"
            )
            work_by_count[partition_count] = lookup_work
    finally:
        await conn.close()

    shallow, deep = partition_counts
    assert work_by_count[deep] <= 3 * work_by_count[shallow], (
        "partition headroom lookup work grew quadratically with the held "
        f"partition population: {work_by_count[shallow]:.0f} rows at {shallow} "
        f"partitions vs {work_by_count[deep]:.0f} at {deep}. Each cohort must "
        "not filter the whole materialized headroom relation again"
    )


async def test_unpartitioned_round_robin_does_no_partition_slot_work(
    pg_dsn: str, plan_schema: str
) -> None:
    """A round-robin queue with no per-partition cap pays nothing for the
    damper: ``partition_headroom``'s queue filter matches no row, so the
    lateral is never entered and its subtree executes no ``reservation_slots``
    read through any access path."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f'UPDATE "{plan_schema}".queues SET max_concurrent_per_key = NULL WHERE name = $1',
            _QUEUE,
        )
        await _seed_round(conn, plan_schema, depth=_DEPTHS[0], partition_cap=None)
        plan = await _explain(conn, DISPATCH_ROUND_ROBIN_SQL.format(schema=plan_schema), new_uuid())
        headroom_subtree = _subplan(plan, "partition_headroom")
        assert headroom_subtree is not None
        worked = [
            node
            for node in plan_tree(headroom_subtree)
            if node.get("Relation Name") == "reservation_slots" and _executed(node)
        ]
        assert not worked, (
            "an unpartitioned round-robin round read reservation_slots inside "
            f"partition_headroom ({[node.get('Node Type') for node in worked]}): "
            "the partition fold must short-circuit when no polled queue carries "
            "a per-partition cap, whatever access path the planner chooses"
        )
    finally:
        await conn.execute(
            f'UPDATE "{plan_schema}".queues SET max_concurrent_per_key = $2 WHERE name = $1',
            _QUEUE,
            _PARTITION_CAP,
        )
        await conn.close()


async def test_strict_fifo_does_no_partition_slot_work(pg_dsn: str, plan_schema: str) -> None:
    """The strict-FIFO statement carries no partition fold at all: its text is
    byte-identical to the pre-partition statement and its plan reads no
    partition slot row, whatever caps the fleet's queues carry."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_round(conn, plan_schema, depth=_DEPTHS[0], partition_cap=_PARTITION_CAP)
        plan = await _explain(conn, DISPATCH_STRICT_FIFO_SQL.format(schema=plan_schema), new_uuid())
        assert not [node for node in _partition_index_nodes(plan) if _executed(node)], (
            "a strict-FIFO round executed the partition held-slot index"
        )
        assert _subplan(plan, "partition_headroom") is None, (
            "a strict-FIFO round plan carries the round-robin partition fold"
        )
    finally:
        await conn.close()

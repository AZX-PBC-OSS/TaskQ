"""Paused-queue claim oracle: a paused queue costs the round zero jobs pages.

The pause gate lives in the dispatch statement itself (``queues.paused_at``,
see ``_dispatch_sql._QUEUE_PAUSED_GATE_SQL``), so it must hold for every
process whether or not that process's listener heard the queue-control
notification. The property that makes it an operational tool rather than a
slow filter is depth independence: an operator pausing a queue with a deep
backlog is asking to stop the work, not to keep paying for it.

The oracle is the house one - deterministic ``EXPLAIN (ANALYZE, BUFFERS)``
row work, never wall time. A paused queue's ``jobs`` rows must be visited
**zero** times at a 1k and at a 30k due backlog, and the plan's widest node
must not grow with depth, exactly as the unpaused depth oracle
(``tests/test_dispatch_backlog_depth_bound.py``) requires of an empty round.
The same holds for the assignment-routed population when the round polls
nothing but paused queues; a MIXED round cannot reach zero (the cohort walk
must discover that a re-pended row exists, and only ``jobs`` can tell it) and
is pinned at the honest contract instead: identical work at both depths, the
paused actor's cohorts left unenumerated, and every claimable actor's rows
still claimed. The remaining pins drive the statement for real: it claims
nothing from a paused queue and leaves every row pending.
"""

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE); all values are $n-bound.
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import (
    DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL,
    DISPATCH_CLAIMABLE_PROBE_SQL,
    DISPATCH_ROUND_ROBIN_SQL,
    DISPATCH_STRICT_FIFO_CURSOR_SQL,
    DISPATCH_STRICT_FIFO_SQL,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
)
from taskq.migrate import apply_pending
from tests._dispatch_explain import plan_nodes, plan_tree

pytestmark = pytest.mark.integration

_SHALLOW_DEPTH = 1_000
_DEEP_DEPTH = 30_000
_LIMIT_N = 50
_OVERSAMPLE = 2
_LOCK_LEASE = timedelta(seconds=30)
_ACTOR = "paused_probe"
_QUEUE = "paused_q"
# A mixed round's second queue: this one RUNNING (no ``queues`` row at all is
# the unpaused state), with a producer-placed row and a re-pended one so the
# round has something legitimate to claim beside the paused assignment arm -
# including a re-pended actor whose cohorts the walk MUST still enumerate.
_RUNNING_QUEUE = "mixed_running_q"
_RUNNING_ACTOR = "mixed_running_actor"
# Sorts AFTER _ACTOR so the mixed-round control must take the paused actor's
# skip branch before it can discover and claim this actor's re-pended row.
_RUNNING_REPEND_ACTOR = "zz_running_repend_actor"
# The capacity-probe pin's actor: admitted to ``per_actor_capacity`` from an
# UNPAUSED queue while every runnable-shape row it holds sits on the paused
# one, so only the probe's own queue gate can keep that index range closed.
_SHARED_ACTOR = "paused_shared_actor"
# Deep enough that any access path into the paused queue's range has to show
# up in the round's ``jobs`` row work (the probe is an ordered ``LIMIT 1``, so
# an entered range walks the whole blocked backlog before giving up).
_CAPACITY_PAUSED_DEPTH = 2_000

# Measured 7 rows at both depths on the shipped plan (2 for the
# capacity-probe seed). The bound leaves room for plan drift while staying an
# order of magnitude below the 1k backlog it would have to walk.
_MIXED_ROUND_ROW_BOUND = 20

_VARIANTS = (
    ("round_robin", DISPATCH_ROUND_ROBIN_SQL),
    ("strict_fifo", DISPATCH_STRICT_FIFO_SQL),
)

_ALL_CLAIM_VARIANTS = (
    ("round_robin", DISPATCH_ROUND_ROBIN_SQL, False),
    ("strict_fifo", DISPATCH_STRICT_FIFO_SQL, False),
    ("strict_fifo_cursor", DISPATCH_STRICT_FIFO_CURSOR_SQL, True),
)

#: PostgreSQL prices a recursive CTE as one seed row plus ten steps of the
#: recursive term's own estimate: ``1 + 10 * 10`` for a loose index scan whose
#: step emits one row, and ``1 + 10 * 20`` once a step's two ``UNION ALL``
#: branches are priced as two.
_RR_TAIL_ESTIMATED_ROWS = 1 + 10 * 10

_PAUSED_AT_COLUMN_RE = re.compile(r"\bpaused_at\b")
_PAUSE_PREDICATE_KEYS: tuple[str, ...] = (
    "Filter",
    "Recheck Cond",
    "Index Cond",
    "Join Filter",
    "One-Time Filter",
)


def _pause_filter_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Return plan nodes whose filter or index predicates reference ``paused_at``.

    Uses a whole-identifier match rather than substring containment: the
    module fixture names its throwaway schema ``dispatch_paused_<base62>``,
    and whenever the random suffix begins with ``at`` every schema-qualified
    enum cast in a ``jobs`` scan's ``Filter`` contains the literal substring
    ``paused_at``.
    """
    return [
        node
        for node in plan_tree(plan)
        if any(_PAUSED_AT_COLUMN_RE.search(str(node.get(key, ""))) for key in _PAUSE_PREDICATE_KEYS)
    ]


@pytest.fixture(scope="module")
async def paused_schema(pg_dsn: str) -> Any:
    """Throwaway schema with one registered actor and one PAUSED queue."""
    schema = f"dispatch_paused_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _ACTOR,
            _QUEUE,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _RUNNING_ACTOR,
            _RUNNING_QUEUE,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _RUNNING_REPEND_ACTOR,
            _RUNNING_QUEUE,
        )
        # Registered, but holding no rows of its own here: the capacity-probe
        # pin assigns it a round, and per_actor_capacity is read through
        # actor_config by primary key, so an unregistered actor would never
        # reach the probe the pin exists to exercise.
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _SHARED_ACTOR,
            _RUNNING_QUEUE,
        )
        # The only writer the statement trusts: the row itself. No seam, no
        # cache, the same shape an operator's emergency UPDATE produces.
        await conn.execute(
            f'INSERT INTO "{schema}".queues (name, paused_at) VALUES ($1, clock_timestamp())',  # Why: schema is the fixture-owned identifier; the name is bound.
            _QUEUE,
        )
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_due_backlog(
    conn: asyncpg.Connection,
    schema: str,
    depth: int,
    *,
    assignment_routed: bool = False,
) -> None:
    """Re-seed ``depth`` due pending rows for the paused (actor, queue).

    Re-pended rows get one distinct ``fairness_key`` per row, the worst case
    for the cohort walk: every row is its own cohort.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, assignment_routed, fairness_key) "
        "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
        "(g % 3)::smallint, clock_timestamp() - interval '1 minute', 3, "
        "'transient', $4, CASE WHEN $4::boolean THEN g::text ELSE NULL END "
        "FROM generate_series(1, $3::int) AS g",
        _ACTOR,
        _QUEUE,
        depth,
        assignment_routed,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


def _jobs_row_work(plan: dict[str, Any]) -> float:
    """Total rows visited on the ``jobs`` relation, at any depth of the plan.

    ``Actual Rows`` is per loop and ``Actual Loops`` is the node's execution
    count, so the product is that node's exact row work - deterministic for a
    fixed seed. Rows rejected by a filter count as work too.
    """
    return sum(
        (node.rows + node.rows_removed) * node.loops
        for node in plan_nodes(plan)
        if node.relation == "jobs"
    )


def _widest_node(plan: dict[str, Any]) -> tuple[float, str]:
    return max(
        ((node.rows * node.loops, node.label) for node in plan_nodes(plan)),
        default=(0.0, "none"),
    )


async def _explain(
    conn: asyncpg.Connection,
    sql: str,
    queues: tuple[str, ...] = (_QUEUE,),
    *,
    claim_cursor: UUID | None = None,
) -> dict[str, Any]:
    args: tuple[Any, ...] = (
        list(queues),
        _LIMIT_N,
        new_uuid(),
        _LOCK_LEASE,
        _OVERSAMPLE,
    )
    if claim_cursor is not None:
        args = (*args, claim_cursor)
    rows = await conn.fetch(
        f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}",
        *args,
    )
    raw = rows[0]["QUERY PLAN"]
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    plan: dict[str, Any] = document[0]["Plan"]
    return plan


def _find_subplan(plan: dict[str, Any], subplan_name: str) -> dict[str, Any] | None:
    """Return the first plan node with ``Subplan Name == subplan_name``."""
    for node in plan_tree(plan):
        if node.get("Subplan Name") == subplan_name:
            return node
    return None


async def _assert_claimable_probes_read_no_jobs(conn: asyncpg.Connection, schema: str) -> None:
    """Both probe renders refuse the paused queue before either routing arm."""
    variants = (
        (DISPATCH_CLAIMABLE_PROBE_SQL.format(schema=schema), ([_QUEUE],)),
        (
            DISPATCH_CLAIMABLE_PROBE_CURSOR_SQL.format(schema=schema),
            ([_QUEUE], UUID(int=0)),
        ),
    )
    for probe, args in variants:
        assert await conn.fetch(probe, *args) == []
        rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {probe}", *args)
        document: Any = rows[0]["QUERY PLAN"]
        if isinstance(document, str):
            document = json.loads(document)
        assert _jobs_row_work(document[0]["Plan"]) == 0, (
            "the claimable probe read paused jobs before applying its queue gate"
        )


async def _insert_due_row(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    assignment_routed: bool,
) -> None:
    """One due pending row, the mixed round's claimable control."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, priority, scheduled_at, "
        "max_attempts, retry_kind, assignment_routed) "
        "VALUES (gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
        "1::smallint, clock_timestamp() - interval '1 minute', 3, 'transient', "
        "$3::boolean)",
        actor,
        queue,
        assignment_routed,
    )


async def _seed_mixed_round(conn: asyncpg.Connection, schema: str, depth: int) -> None:
    """One paused assignment backlog of *depth* rows plus the running queue's
    claimable work: a producer-placed row and a re-pended one.

    The paused actor's rows span ``depth`` distinct cohorts, so a walk that
    enumerates them one by one costs depth; the skip must make that number
    independent of ``depth``. The re-pended row on the RUNNING queue is the
    control: its cohorts must still be enumerated and claimed.
    """
    await _seed_due_backlog(conn, schema, depth, assignment_routed=True)
    await _insert_due_row(
        conn, schema, actor=_RUNNING_ACTOR, queue=_RUNNING_QUEUE, assignment_routed=False
    )
    await _insert_due_row(
        conn, schema, actor=_RUNNING_REPEND_ACTOR, queue=_QUEUE, assignment_routed=True
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_paused_queue_costs_zero_jobs_pages_at_any_depth(
    pg_dsn: str, paused_schema: str, variant: str, sql: str
) -> None:
    """At a 1k and at a 30k due backlog, a paused queue's dispatch round
    visits no ``jobs`` row at all and its widest node does not grow with
    depth.

    A row-level pause predicate inside the bounded probe would still read the
    paused queue's index entries to reject them; the gate is on the queue, so
    the probe is never entered. This is what keeps "pause a deep queue"
    cheap instead of merely correct.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        work_by_depth: dict[int, float] = {}
        widest_by_depth: dict[int, float] = {}
        for depth in (_SHALLOW_DEPTH, _DEEP_DEPTH):
            await _seed_due_backlog(conn, paused_schema, depth)
            plan = await _explain(
                conn,
                sql.format(schema=paused_schema),
            )
            work_by_depth[depth] = _jobs_row_work(plan)
            widest_by_depth[depth], widest_label = _widest_node(plan)
            assert work_by_depth[depth] == 0.0, (
                f"{variant}: at a {depth}-row due backlog on a PAUSED queue "
                f"the round visited {work_by_depth[depth]:.0f} jobs row(s) "
                "(including index-only reads). A paused queue must cost the "
                "round zero jobs pages at any depth - the gate belongs on the "
                f"queue, before the probe, not on the rows. Widest node: "
                f"{widest_label}."
            )
            assert widest_by_depth[depth] <= _LIMIT_N * _OVERSAMPLE * 2, (
                f"{variant}: at a {depth}-row paused backlog the plan's widest "
                f"node ({widest_label}) did {widest_by_depth[depth]:.0f} rows "
                "of work; nothing about a paused round may scale with the "
                "paused queue's backlog"
            )
    finally:
        await conn.close()


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_paused_assignment_routed_backlog_costs_zero_jobs_pages(
    pg_dsn: str, paused_schema: str, variant: str, sql: str
) -> None:
    """A round polling nothing but a paused queue reads no jobs row at all.

    This is the stale-cache rehearsal: the process has not observed the
    pause, so it still polls the queue, and the statement itself must refuse
    the assignment arm's cohort enumeration before the scan. That walk is the
    one jobs read in the round that cannot be scoped by the round's queues
    from the row (a re-pended row's queue is its actor's assignment), so the
    refusal is the ``cardinality(p.queues) > 0`` guard on the seed lateral's
    outer ``params`` relation, which the planner evaluates once, before the
    scan.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, _SHALLOW_DEPTH, assignment_routed=True)
        plan = await _explain(conn, sql.format(schema=paused_schema))
        work = _jobs_row_work(plan)
        assert work == 0.0, (
            f"{variant}: a paused assignment queue visited {work:.0f} jobs rows "
            "while enumerating its re-pended cohorts; the pause gate must "
            "refuse the assignment before any jobs relation is read"
        )
    finally:
        await conn.close()


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_mixed_round_skips_a_paused_actors_cohorts(
    pg_dsn: str, paused_schema: str, variant: str, sql: str
) -> None:
    """In a mixed round the paused actor costs a constant, never its cohorts.

    One running queue keeps the statement in play (its producer-placed row is
    the round's legitimate claim), while the paused actor's re-pended backlog
    spans one distinct cohort per row. Enumerating those cohorts would make
    the round's work scale with the paused queue's depth; the actor's
    claimability is resolved once and its whole cohort range is jumped, so the
    work is the same at 1k and at 30k. Depth independence, not zero, is the
    contract a mixed round can honour: the walk must discover that the actor
    exists, and no index maps an actor to its assignment queue without a
    registry probe per key.
    """
    conn = await asyncpg.connect(pg_dsn)
    queues = (_RUNNING_QUEUE, _QUEUE)
    try:
        work_by_depth: dict[int, float] = {}
        for depth in (_SHALLOW_DEPTH, _DEEP_DEPTH):
            await _seed_mixed_round(conn, paused_schema, depth)
            work_by_depth[depth] = _jobs_row_work(
                await _explain(conn, sql.format(schema=paused_schema), queues)
            )
        shallow, deep = work_by_depth[_SHALLOW_DEPTH], work_by_depth[_DEEP_DEPTH]
        assert deep == shallow, (
            f"{variant}: the mixed round's jobs work grew with the paused "
            f"queue's depth ({shallow:.0f} rows at {_SHALLOW_DEPTH}, "
            f"{deep:.0f} at {_DEEP_DEPTH}); the walk enumerated cohorts it "
            "could never claim"
        )
        assert deep <= _MIXED_ROUND_ROW_BOUND, (
            f"{variant}: the mixed round visited {deep:.0f} jobs rows for a "
            f"paused actor whose {_DEEP_DEPTH}-row backlog is one cohort per "
            "row; only the actor's existence and the skip may be read"
        )

        # The skip must not swallow the claimable side: a fresh round claims
        # the running queue's producer-placed row AND the re-pended row whose
        # actor is assigned to that queue, while the paused actor's rows stay
        # pending. This is the control the row-work bound cannot give.
        await _seed_mixed_round(conn, paused_schema, _SHALLOW_DEPTH)
        claimed = await conn.fetch(
            sql.format(schema=paused_schema),
            list(queues),
            _LIMIT_N,
            new_uuid(),
            _LOCK_LEASE,
            _OVERSAMPLE,
        )
        assert {row["actor"] for row in claimed} == {_RUNNING_ACTOR, _RUNNING_REPEND_ACTOR}, (
            f"{variant}: a mixed round claimed {sorted(row['actor'] for row in claimed)}; "
            "the cohort skip must drop the paused actor's keys without dropping "
            "the claimable actors' cohorts"
        )
        paused_pending = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE actor = $1 AND status = 'pending'",
            _ACTOR,
        )
        assert paused_pending == _SHALLOW_DEPTH, (
            f"{variant}: {_SHALLOW_DEPTH - paused_pending} re-pended row(s) of the "
            "paused actor were claimed"
        )
    finally:
        await conn.close()


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_mixed_round_skips_paused_label_cohorts_without_walking_them(
    pg_dsn: str, paused_schema: str, variant: str, sql: str
) -> None:
    """In a stale-cache mixed round (one paused queue + one running queue),
    neither ``_PA_KEYS_CTE`` nor ``_RR_KEYS_CTE`` may walk paused label
    cohorts on the paused queue.

    Seeds 500 distinct producer-placed cohorts on the paused queue (distinct
    actors AND distinct ``fairness_key`` values so both the strict-FIFO
    ``(queue, actor)`` walk and the round-robin ``(actor, queue, fkey)`` walk
    are stressed) plus one due job on the running queue. The round must claim
    the running job while keeping ``jobs`` row work bounded by a small
    constant rather than scaling with the 500 paused cohorts.
    """
    cohort_count = 500
    conn = await asyncpg.connect(pg_dsn)
    queues = (_RUNNING_QUEUE, _QUEUE)
    try:
        await conn.execute(f'TRUNCATE TABLE "{paused_schema}".jobs CASCADE')
        await conn.execute(
            f'INSERT INTO "{paused_schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, "
            "max_attempts, retry_kind, assignment_routed, fairness_key) "
            "SELECT gen_random_uuid(), 'paused_cohort_' || g::text, $1, "
            "'{\"v\": 1}'::jsonb, 'pending', 1::smallint, "
            "clock_timestamp() - interval '1 minute', 3, 'transient', false, "
            "'fk_' || g::text "
            "FROM generate_series(1, $2::int) AS g",
            _QUEUE,
            cohort_count,
        )
        await _insert_due_row(
            conn,
            paused_schema,
            actor=_RUNNING_ACTOR,
            queue=_RUNNING_QUEUE,
            assignment_routed=False,
        )
        await conn.execute(f'VACUUM (ANALYZE) "{paused_schema}".jobs')

        plan = await _explain(conn, sql.format(schema=paused_schema), queues)
        work = _jobs_row_work(plan)
        assert work <= _MIXED_ROUND_ROW_BOUND, (
            f"{variant}: a stale-cache mixed round visited {work:.0f} jobs rows "
            f"for {cohort_count} paused label cohorts (bound {_MIXED_ROUND_ROW_BOUND}); "
            "the label-routed keys walk enumerated paused cohorts it could never claim"
        )

        # Control: the running queue's due row was actually claimed and every
        # paused-queue row remained pending.
        running_remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE queue = $1 AND status = 'pending'",
            _RUNNING_QUEUE,
        )
        paused_remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE queue = $1 AND status = 'pending'",
            _QUEUE,
        )
        assert running_remaining == 0, f"{variant}: the running queue's due job was not claimed"
        assert paused_remaining == cohort_count, (
            f"{variant}: {cohort_count - paused_remaining} paused-queue row(s) were claimed"
        )
    finally:
        await conn.close()


async def _seed_shared_actor_round(
    conn: asyncpg.Connection, schema: str, paused_depth: int
) -> None:
    """A mixed round whose only capacity-probe-eligible actor is *shared*.

    ``_SHARED_ACTOR`` holds ``paused_depth`` blocked pending rows on the
    paused queue (index-visible - pending and producer-placed - so a probe
    that enters that queue's range must walk them before its ``LIMIT 1``
    gives up) and one blocked pending row on the running queue, which is what
    admits the actor to ``per_actor_capacity`` from an unpaused queue. Nothing
    is claimable, so the round writes nothing and the seed reads the same on
    every run.
    """
    await conn.execute(f'TRUNCATE TABLE "{schema}".jobs CASCADE')
    for queue, count in ((_QUEUE, paused_depth), (_RUNNING_QUEUE, 1)):
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, "
            "max_attempts, retry_kind, assignment_routed, deps_pending) "
            "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
            "1::smallint, clock_timestamp() - interval '1 minute', 3, 'transient', "
            "false, 1 "
            "FROM generate_series(1, $3::int)",
            _SHARED_ACTOR,
            queue,
            count,
        )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')


@pytest.mark.parametrize(("variant", "sql"), _VARIANTS, ids=[v for v, _ in _VARIANTS])
async def test_capacity_probe_never_enters_the_paused_queues_index(
    pg_dsn: str, paused_schema: str, variant: str, sql: str
) -> None:
    """``per_actor_capacity``'s has-pending probe refuses a paused queue.

    The probe fans out over the round's queues per live actor, so on a
    stale-cache mixed round it is offered the paused queue too. Its answer is
    an admission-capacity verdict, not a claim, so nothing downstream would
    catch a probe that read the paused queue's rows anyway - the gate has to
    sit in the probe. The paused backlog is a wall of blocked rows the probe
    would have to walk to its ``LIMIT``, so the round's ``jobs`` row work
    either stays constant or scales with it. The unpaused control is what
    proves the shared actor really reaches the probe: a round that never
    enumerated it would pass the gated assertion vacuously.
    """
    conn = await asyncpg.connect(pg_dsn)
    queues = (_QUEUE, _RUNNING_QUEUE)
    try:
        await conn.execute(
            f'UPDATE "{paused_schema}".queues SET paused_at = clock_timestamp() '  # Why: fixture-owned schema identifier.
            "WHERE name = $1",
            _QUEUE,
        )
        await _seed_shared_actor_round(conn, paused_schema, _CAPACITY_PAUSED_DEPTH)
        work = _jobs_row_work(await _explain(conn, sql.format(schema=paused_schema), queues))
        assert work <= _MIXED_ROUND_ROW_BOUND, (
            f"{variant}: the round visited {work:.0f} jobs rows of a "
            f"{_CAPACITY_PAUSED_DEPTH}-row blocked backlog nobody can claim; "
            "the has-pending probe must refuse a paused queue before reading "
            "its index range"
        )

        # Control: the same seed with the queue open. The probe now enters the
        # paused queue's range for _SHARED_ACTOR and walks the blocked backlog
        # to its LIMIT, so the work must at least equal that backlog.
        try:
            await conn.execute(
                f'UPDATE "{paused_schema}".queues SET paused_at = NULL WHERE name = $1',
                _QUEUE,
            )
            open_work = _jobs_row_work(
                await _explain(conn, sql.format(schema=paused_schema), queues)
            )
        finally:
            await conn.execute(
                f'UPDATE "{paused_schema}".queues SET paused_at = clock_timestamp() '
                "WHERE name = $1",
                _QUEUE,
            )
        assert open_work >= _CAPACITY_PAUSED_DEPTH, (
            f"{variant}: with the queue open the round visited only "
            f"{open_work:.0f} jobs rows against a {_CAPACITY_PAUSED_DEPTH}-row "
            "blocked backlog, so this seed never reaches the capacity probe "
            "and the gated assertion above is vacuous"
        )
    finally:
        await conn.close()


async def test_paused_queue_round_claims_nothing(pg_dsn: str, paused_schema: str) -> None:
    """The claimable probe also answers "no" for a paused queue, and the
    round itself leaves every row pending.

    The probe is the window-expansion arbiter: if it still reported the
    paused queue's rows as claimable, every empty paused round would burn its
    expansion budget re-claiming the same nothing.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, _SHALLOW_DEPTH)
        await _assert_claimable_probes_read_no_jobs(conn, paused_schema)

        claimed = await conn.fetch(
            DISPATCH_STRICT_FIFO_SQL.format(schema=paused_schema),
            [_QUEUE],
            _LIMIT_N,
            new_uuid(),
            _LOCK_LEASE,
            _OVERSAMPLE,
        )
        assert claimed == [], "the claim statement admitted rows from a paused queue"

        remaining = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE status = 'pending'"
        )
        assert remaining == _SHALLOW_DEPTH, (
            "pause must stop new claims without touching the backlog: the "
            f"pending rows changed from {_SHALLOW_DEPTH} to {remaining}"
        )
    finally:
        await conn.close()


async def test_claimable_probes_gate_assignment_routing_before_jobs(
    pg_dsn: str, paused_schema: str
) -> None:
    """The assignment arm's pause gate also precedes its jobs existence probe."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, _SHALLOW_DEPTH, assignment_routed=True)
        await _assert_claimable_probes_read_no_jobs(conn, paused_schema)
    finally:
        await conn.close()


async def test_paused_queue_leaves_running_jobs_untouched(pg_dsn: str, paused_schema: str) -> None:
    """Pause stops NEW claims; a job already running keeps its lease.

    The distinction is the operational contract an operator relies on when
    pausing a queue to protect a downstream system: in-flight work finishes,
    queued work waits.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, 1)
        worker_id = new_uuid()
        claimed = await conn.fetch(
            DISPATCH_STRICT_FIFO_SQL.format(schema=paused_schema),
            [_QUEUE],
            _LIMIT_N,
            worker_id,
            _LOCK_LEASE,
            _OVERSAMPLE,
        )
        # Claim one job BEFORE the pause (the queue is paused in the fixture,
        # so lift it briefly) - then pause and confirm the running row's lease
        # and status survive a round. The lift is restored in a finally: the
        # fixture's schema is module-scoped, so a failure between the lift and
        # the re-pause would otherwise leave every later test in this module
        # running against an unpaused queue.
        assert claimed == []
        try:
            await conn.execute(
                f'UPDATE "{paused_schema}".queues SET paused_at = NULL WHERE name = $1',  # Why: fixture-owned schema identifier; name bound.
                _QUEUE,
            )
            claimed = await conn.fetch(
                DISPATCH_STRICT_FIFO_SQL.format(schema=paused_schema),
                [_QUEUE],
                _LIMIT_N,
                worker_id,
                _LOCK_LEASE,
                _OVERSAMPLE,
            )
            assert len(claimed) == 1
            running_id: UUID = claimed[0]["id"]
        finally:
            await conn.execute(
                f'UPDATE "{paused_schema}".queues SET paused_at = clock_timestamp() '  # Why: fixture-owned schema identifier.
                "WHERE name = $1",
                _QUEUE,
            )
        await conn.fetch(
            DISPATCH_STRICT_FIFO_SQL.format(schema=paused_schema),
            [_QUEUE],
            _LIMIT_N,
            new_uuid(),
            _LOCK_LEASE,
            _OVERSAMPLE,
        )
        row = await conn.fetchrow(
            f'SELECT status, locked_by_worker, lock_expires_at FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE id = $1",
            running_id,
        )
        assert row is not None
        assert row["status"] == "running"
        assert row["locked_by_worker"] == worker_id
        assert row["lock_expires_at"] is not None
        assert row["lock_expires_at"] > datetime.now(UTC) - timedelta(seconds=1)
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("variant", "sql", "uses_cursor"),
    _ALL_CLAIM_VARIANTS,
    ids=[v for v, _, _ in _ALL_CLAIM_VARIANTS],
)
async def test_dispatch_claim_evaluates_queue_pause_filter_once(
    pg_dsn: str, paused_schema: str, variant: str, sql: str, uses_cursor: bool
) -> None:
    """Every dispatch claim statement evaluates the pause filter once per round.

    The pause filter belongs in the top-level ``params`` CTE: one anti-join
    producing the round's claimable queues, which every downstream CTE then
    reads. Repeating it per site multiplies ``queues`` scan subtrees in the
    compiled plan (and their LLVM JIT functions) without adding a single
    safety property, because every CTE in one ``WITH ... UPDATE`` shares one
    READ COMMITTED snapshot. The claim control below proves the single filter
    still refuses the paused queue's rows and admits the running queue's.
    """
    conn = await asyncpg.connect(pg_dsn)
    queues = (_RUNNING_QUEUE, _QUEUE)
    try:
        await _seed_due_backlog(conn, paused_schema, 1)
        await _insert_due_row(
            conn,
            paused_schema,
            actor=_RUNNING_ACTOR,
            queue=_RUNNING_QUEUE,
            assignment_routed=False,
        )
        plan = await _explain(
            conn,
            sql.format(schema=paused_schema),
            queues,
            claim_cursor=UUID(int=0) if uses_cursor else None,
        )
        queues_scans = [node for node in plan_nodes(plan) if node.relation == "queues"]
        pause_filters = _pause_filter_nodes(plan)
        assert len(pause_filters) == 1, (
            f"{variant}: dispatch claim plan evaluates the pause filter "
            f"{len(pause_filters)} times ({[n.get('Node Type') for n in pause_filters]}); "
            "the pause filter must execute once in the top-level params CTE "
            "rather than repeating anti-joins across downstream CTEs"
        )
        # The round-robin statement reads the queues rows a second time for the
        # per-partition cap (the partition headroom fold); that read asks only
        # for max_concurrent_per_key and never repeats the pause filter, so it is
        # bounded at one extra primary-key probe per polled queue.
        assert len(queues_scans) <= (2 if "round_robin" in variant else 1), (
            f"{variant}: dispatch claim plan reads the queues table "
            f"{len(queues_scans)} times ({[n.label for n in queues_scans]}); only "
            "the params CTE's pause filter and the round-robin claim's "
            "per-partition cap read are accounted for"
        )
        # Behavioural control: the single pause filter still claims the running
        # queue's row while leaving the paused queue's row pending.
        running_pending = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE queue = $1 AND status = 'pending'",
            _RUNNING_QUEUE,
        )
        paused_pending = await conn.fetchval(
            f'SELECT count(*) FROM "{paused_schema}".jobs '  # Why: fixture-owned schema identifier.
            "WHERE queue = $1 AND status = 'pending'",
            _QUEUE,
        )
        assert running_pending == 0, f"{variant}: running queue row was not claimed"
        assert paused_pending == 1, f"{variant}: paused queue row was claimed"
    finally:
        await conn.close()


def test_pause_filter_matcher_ignores_schema_cast_collisions() -> None:
    """Schema-qualified enum casts whose schema embeds ``paused_at`` do not
    count as pause filters, while real column predicates are still detected.
    """
    single_filter_plan: dict[str, Any] = {
        "Node Type": "ModifyTable",
        "Plans": [
            {
                "Node Type": "Index Scan",
                "Relation Name": "queues",
                "Filter": "(paused_at IS NOT NULL)",
            },
            {
                "Node Type": "Seq Scan",
                "Relation Name": "jobs",
                "Filter": "(status = 'pending'::dispatch_paused_atypzp3a.job_status)",
            },
        ],
    }
    assert len(_pause_filter_nodes(single_filter_plan)) == 1

    duplicate_filter_plan: dict[str, Any] = {
        "Node Type": "ModifyTable",
        "Plans": [
            *single_filter_plan["Plans"],
            {
                "Node Type": "Seq Scan",
                "Relation Name": "queues",
                "Filter": "(pz.paused_at IS NOT NULL)",
            },
        ],
    }
    assert len(_pause_filter_nodes(duplicate_filter_plan)) == 2


@pytest.mark.parametrize(
    ("variant", "sql", "uses_cursor"),
    _ALL_CLAIM_VARIANTS,
    ids=[v for v, _, _ in _ALL_CLAIM_VARIANTS],
)
async def test_paused_claim_stays_closed_under_a_generic_plan(
    pg_dsn: str, paused_schema: str, variant: str, sql: str, uses_cursor: bool
) -> None:
    """The params-row guard refuses paused work without custom-plan folding.

    A generic plan cannot fold the polled array to a constant. The filtered
    params row must still annihilate every seed and fan-out before a jobs
    probe runs, including the cursor render's extra bound.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, _SHALLOW_DEPTH)
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        plan = await _explain(
            conn,
            sql.format(schema=paused_schema),
            claim_cursor=UUID(int=0) if uses_cursor else None,
        )
        assert _jobs_row_work(plan) == 0, (
            f"{variant}: a generic-plan round read paused jobs before the "
            "params queue filter refused the round"
        )
        remaining = await conn.fetchval(
            f"SELECT count(*) FROM \"{paused_schema}\".jobs WHERE status = 'pending'"
        )
        assert remaining == _SHALLOW_DEPTH
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("variant", "sql", "uses_cursor"),
    _ALL_CLAIM_VARIANTS,
    ids=[v for v, _, _ in _ALL_CLAIM_VARIANTS],
)
async def test_repended_cohort_walk_estimate_stays_single_row_per_step(
    pg_dsn: str, paused_schema: str, variant: str, sql: str, uses_cursor: bool
) -> None:
    """``rr_tail_keys`` must estimate one emitted row per recursive step.

    The recursive step's two ``UNION ALL`` branches (claimable actor vs
    unclaimable-actor skip) are mutually exclusive, but without an outer
    ``LIMIT 1`` PostgreSQL estimates the ``Append`` at 2 rows per step and
    doubles the ``Recursive Union`` estimate from 101 (1 seed + 10 estimated
    steps) to 201. That doubles every downstream CTE that sizes itself off
    this one, including ``capped_running``'s per-actor count subplan, which
    measured +49% on the statement's total estimated cost against a populated
    database.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await _seed_due_backlog(conn, paused_schema, 1, assignment_routed=True)
        plan = await _explain(
            conn,
            sql.format(schema=paused_schema),
            (_RUNNING_QUEUE, _QUEUE),
            claim_cursor=UUID(int=0) if uses_cursor else None,
        )
        rr_tail = _find_subplan(plan, "CTE rr_tail_keys")
        assert rr_tail is not None, f"{variant}: CTE rr_tail_keys missing from plan"
        estimated_rows = float(rr_tail.get("Plan Rows", 0))
        assert estimated_rows <= _RR_TAIL_ESTIMATED_ROWS, (
            f"{variant}: CTE rr_tail_keys estimated {estimated_rows:.0f} rows "
            f"(expected <= {_RR_TAIL_ESTIMATED_ROWS} for a 1-row-per-step "
            "recursive loose index scan); an unbounded mutually-exclusive "
            "UNION ALL lateral doubles the recursive estimate and cascades "
            "into capped_running's total cost"
        )
    finally:
        await conn.close()

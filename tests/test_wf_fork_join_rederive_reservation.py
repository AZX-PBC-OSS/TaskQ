# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Regression pins for fork-spawned join dep reservations under REDERIVE_SWEEP_SQL.

When a static consumer depends on both an ordinary static parent and a
fork-spawned join (e.g. ``assemble(lookup, map_source(fan_source, item))``),
``_insert_static_nodes`` writes the static edge and reserves an extra
``deps_pending`` count for the unwritten join edge. Until ``fan_source`` forks
and ``insert_fork`` writes ``wf_edge(assemble, fan_source.join)``, the consumer
has fewer written ``wf_edge`` rows than reserved dependencies.

Both ``REDERIVE_SWEEP_SQL`` and ``SWEEP_FIRE_SQL`` must honor durable
``metadata.reserved_parents`` records so the sweep neither shrinks the reserved
``deps_pending`` count nor fires the consumer prematurely while any reserved
fork-spawned join edge is still unwritten.
"""

from __future__ import annotations

import enum
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.exceptions import Snooze
from taskq.workflows import (
    DONE,
    Chain,
    FlowRunner,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    gather,
    map_source,
    route,
    step,
)
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import reconstruct_workflow_status
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.api._sql_runner import (
    CLAIMABLE_NODES_SQL_TEMPLATE,
    RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE,
    render_sql,
)
from tests._wf_fixtures import fire_count, seed_edge, seed_flow, seed_join, seed_running_node

pytestmark = pytest.mark.integration


class _RoutedNumber(BaseModel):
    value: int


async def _lookup(ctx: StepContext) -> str:
    return "lookup-ok"


async def _fan_source(ctx: StepContext) -> list[int]:
    return [10, 20, 30]


async def _fan_item(ctx: StepContext, item: int) -> int:
    return item * 2


async def _assemble(ctx: StepContext, tag: str, items: list[int]) -> dict[str, object]:
    return {"tag": tag, "items": sorted(items)}


async def _echo(ctx: StepContext, tag: str) -> str:
    return tag


async def _assemble_pair(
    ctx: StepContext, left: list[int], right: list[int]
) -> dict[str, list[int]]:
    return {"left": left, "right": right}


_NODE_COLUMNS = "id, step_key, status, deps_pending, error_class, error_message, metadata"


async def _node_row(
    conn: asyncpg.Connection, schema: str, flow_id: Any, step_key: str
) -> asyncpg.Record:
    row = await conn.fetchrow(
        f'SELECT {_NODE_COLUMNS} FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = $2",
        flow_id,
        step_key,
    )
    assert row is not None, f"expected row for step_key={step_key!r}"
    return row


async def _node_row_by_id(conn: asyncpg.Connection, schema: str, job_id: Any) -> asyncpg.Record:
    row = await conn.fetchrow(
        f'SELECT {_NODE_COLUMNS} FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None, f"expected row for id={job_id!r}"
    return row


def _meta(row: asyncpg.Record) -> dict[str, Any]:
    raw = row["metadata"]
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(parsed, dict), parsed
    return parsed


def _build_mixed_consumer_app(
    name: str,
    *,
    fan_source_body: Any = _fan_source,
) -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow(name)
    def workflow() -> Promise[object]:
        lookup = step(_lookup, key="lookup")
        items = map_source(step(fan_source_body, key="fan_source"), _fan_item)
        return build(step(_assemble, lookup, items, key="assemble"))

    return app


async def test_create_flow_records_reserved_parents_only_for_unwritten_fork_joins(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``create_flow`` stamps ``metadata.reserved_parents`` with only the
    unwritten fork-spawned join parent keys, leaving ordinary static parents
    and static-only consumers unstamped."""
    app = WorkflowApp()

    @app.workflow("mixed_reserved_parents_create")
    def workflow() -> Promise[object]:
        lookup = step(_lookup, key="lookup")
        after_lookup = step(_echo, lookup, key="after_lookup")
        items = map_source(step(_fan_source, key="fan_source"), _fan_item)
        return build(step(_assemble, after_lookup, items, key="assemble"))

    runner = FlowRunner(app.get("mixed_reserved_parents_create"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    assemble = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    after_lookup = await _node_row(wf_conn, wf_schema, flow_id, "after_lookup")

    assert assemble["deps_pending"] == 2
    assert _meta(assemble).get("reserved_parents") == ["fan_source.join"], _meta(assemble)
    assert after_lookup["deps_pending"] == 1
    assert "reserved_parents" not in _meta(after_lookup), _meta(after_lookup)


async def test_rederive_sweep_preserves_reserved_dep_in_first_window_before_static_parent_finishes(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """In the first reservation window (``lookup`` still pending, ``fan_source``
    not yet forked), ``assemble`` has ``deps_pending=2`` and 1 written edge.
    ``sweep_join_rederive`` must keep ``assemble.deps_pending == 2`` rather than
    shrinking it to ``unterminal=1``."""
    app = _build_mixed_consumer_app("mixed_consumer_first_window")
    runner = FlowRunner(app.get("mixed_consumer_first_window"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    before = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert before["deps_pending"] == 2

    await sweep_join_rederive(wf_pool, runner.wsql)

    after = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert after["deps_pending"] == 2, (
        f"REDERIVE_SWEEP_SQL erased the unwritten fork-join reservation in window 1: {dict(after)}"
    )
    assert await fire_count(wf_conn, wf_schema, after["id"]) == 0


async def test_rederive_sweep_preserves_reserved_dep_in_second_window_and_completes(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """In the second reservation window (``lookup`` terminal + tx2 decremented
    ``assemble.deps_pending`` from 2 to 1, while ``fan_source`` has not yet
    forked), ``REDERIVE_SWEEP_SQL`` must leave ``assemble.deps_pending == 1``
    and non-claimable. Once ``fan_source`` forks and ``fan_source.join``
    finishes, ``assemble`` fires and the workflow succeeds cleanly."""
    snoozed_once = False

    async def delayed_fan_source(ctx: StepContext) -> list[int]:
        nonlocal snoozed_once
        if not snoozed_once:
            snoozed_once = True
            raise Snooze(timedelta(hours=1))
        return [10, 20, 30]

    app = _build_mixed_consumer_app(
        "mixed_consumer_second_window",
        fan_source_body=delayed_fan_source,
    )
    runner = FlowRunner(app.get("mixed_consumer_second_window"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # One tick executes lookup (decrementing assemble 2 -> 1), snoozes
    # fan_source before forking, and runs sweep_join_rederive in that exact
    # second reservation window.
    await runner.tick(flow_id)

    lookup = await _node_row(wf_conn, wf_schema, flow_id, "lookup")
    fan_source = await _node_row(wf_conn, wf_schema, flow_id, "fan_source")
    assemble = await _node_row(wf_conn, wf_schema, flow_id, "assemble")

    assert lookup["status"] == "succeeded", dict(lookup)
    assert fan_source["status"] == "scheduled", dict(fan_source)
    assert fan_source["error_class"] is None, dict(fan_source)
    assert assemble["status"] == "pending", dict(assemble)
    assert assemble["deps_pending"] == 1, (
        f"REDERIVE_SWEEP_SQL prematurely shrunk assemble.deps_pending in window 2: {dict(assemble)}"
    )
    assert await fire_count(wf_conn, wf_schema, assemble["id"]) == 0, (
        "assemble must not have a wf_join_fire row before fan_source.join exists"
    )
    claimable = await wf_conn.fetch(
        render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, wf_schema),
        flow_id,
    )
    assert [r["step_key"] for r in claimable] == [], [dict(r) for r in claimable]

    # A second orchestration-only sweep tick in the same window stays a no-op.
    await runner.tick(flow_id, execute=False)
    assemble_after = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert assemble_after["deps_pending"] == 1, dict(assemble_after)
    assert await fire_count(wf_conn, wf_schema, assemble_after["id"]) == 0

    # Wake fan_source so it forks, writes fan_source.join -> assemble, and completes.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        fan_source["id"],
    )
    assert await runner.drive(flow_id) == "terminal"
    assert await reconstruct_workflow_status(wf_conn, runner.wsql, flow_id) == "complete"
    assert await runner.result(flow_id) == {"tag": "lookup-ok", "items": [20, 40, 60]}


async def test_sweep_fire_does_not_prematurely_fire_reserved_consumer_alongside_firable_sibling(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """When another join in the same sweep batch is genuinely firable so
    ``SWEEP_FIRE_SQL`` executes, ``SWEEP_FIRE_SQL`` must also exclude the
    reserved consumer whose fork-spawned join edge is still unwritten."""
    snoozed_once = False

    async def delayed_fan_source(ctx: StepContext) -> list[int]:
        nonlocal snoozed_once
        if not snoozed_once:
            snoozed_once = True
            raise Snooze(timedelta(hours=1))
        return [10, 20, 30]

    app = _build_mixed_consumer_app(
        "mixed_consumer_sibling_fire",
        fan_source_body=delayed_fan_source,
    )
    runner = FlowRunner(app.get("mixed_consumer_sibling_fire"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # Seed an unrelated flow with a crash-window settled join so the sweep's
    # firable count is >= 1 and SWEEP_FIRE_SQL runs in the same transaction.
    sibling_flow = await seed_flow(wf_conn, wf_schema)
    sibling_join = await seed_join(wf_conn, wf_schema, sibling_flow, step_key="settled", deps=1)
    sibling_parent = await seed_running_node(wf_conn, wf_schema, sibling_flow, step_key="p")
    await seed_edge(wf_conn, wf_schema, sibling_join, sibling_parent, sibling_flow)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        sibling_parent,
    )

    await runner.tick(flow_id)

    assemble = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert await fire_count(wf_conn, wf_schema, sibling_join) == 1, (
        "the unrelated settled join must still heal and fire"
    )
    assert assemble["deps_pending"] == 1, dict(assemble)
    assert await fire_count(wf_conn, wf_schema, assemble["id"]) == 0, (
        "SWEEP_FIRE_SQL must not prematurely fire a consumer with an unwritten reserved parent"
    )


async def test_rederive_sweep_defers_a_pre_record_reservation_until_the_ledger_catches_up(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """A consumer created before ``metadata.reserved_parents`` existed — a row
    still in flight across a deploy — carries a counter above its written
    edges with no record of why. The sweep must leave that counter alone (it
    is the reservation, not drift) and heal it once the fork's edge lands."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    assemble = await seed_join(wf_conn, wf_schema, flow_id, step_key="assemble", deps=2)
    lookup = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="lookup")
    await seed_edge(wf_conn, wf_schema, assemble, lookup, flow_id)
    # lookup's tx1 committed, its tx2 decrement never ran (the crash window):
    # the ledger reads terminal, the counter still holds both deps.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        lookup,
    )
    # A settled sibling makes the pass execute SWEEP_FIRE_SQL. The pre-record
    # row has no metadata reservation, so the fire statement's own edge-count
    # guard is the last fence against a premature receipt.
    sibling_flow = await seed_flow(wf_conn, wf_schema)
    sibling_join = await seed_join(wf_conn, wf_schema, sibling_flow, step_key="settled", deps=1)
    sibling_parent = await seed_running_node(wf_conn, wf_schema, sibling_flow, step_key="p")
    await seed_edge(wf_conn, wf_schema, sibling_join, sibling_parent, sibling_flow)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        sibling_parent,
    )

    await sweep_join_rederive(wf_pool, wf_sql)

    deferred = await _node_row_by_id(wf_conn, wf_schema, assemble)
    assert deferred["deps_pending"] == 2, (
        f"the sweep erased a counter the ledger cannot yet explain: {dict(deferred)}"
    )
    assert await fire_count(wf_conn, wf_schema, sibling_join) == 1
    assert await fire_count(wf_conn, wf_schema, assemble) == 0

    # The fork writes its edge and its join terminalizes: the ledger now
    # explains every dep, so the counter heals and the row fires.
    fork_join = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fan_source.join")
    await seed_edge(wf_conn, wf_schema, assemble, fork_join, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() WHERE id = $1",
        fork_join,
    )

    await sweep_join_rederive(wf_pool, wf_sql)

    healed = await _node_row_by_id(wf_conn, wf_schema, assemble)
    assert healed["deps_pending"] == 0, dict(healed)
    assert await fire_count(wf_conn, wf_schema, assemble) == 1, (
        "the deferred row must fire once its reserved edge exists"
    )


async def test_reserved_consumer_heals_once_its_fork_join_edge_exists(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    wf_sql: WorkflowSql,
) -> None:
    """The reservation record must never strand a row once the fork's edge is
    written: a reserved consumer whose parents are all terminal but whose
    decrements never ran (the crash window) reconciles and fires on the next
    sweep pass."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    assemble = await seed_join(wf_conn, wf_schema, flow_id, step_key="assemble", deps=1)
    await wf_conn.execute(
        render_sql(RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE, wf_schema),
        assemble,
        "fan_source.join",
    )
    lookup = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="lookup")
    fork_join = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fan_source.join")
    await seed_edge(wf_conn, wf_schema, assemble, lookup, flow_id)
    await seed_edge(wf_conn, wf_schema, assemble, fork_join, flow_id)
    # Both parents terminalized; neither decrement committed (the crash
    # window), so the counter still holds the reserved dep.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = ANY($1::uuid[])",
        [lookup, fork_join],
    )
    assert (await _node_row_by_id(wf_conn, wf_schema, assemble))["deps_pending"] == 2

    await sweep_join_rederive(wf_pool, wf_sql)

    healed = await _node_row_by_id(wf_conn, wf_schema, assemble)
    assert healed["deps_pending"] == 0, dict(healed)
    assert await fire_count(wf_conn, wf_schema, assemble) == 1, (
        "a reserved consumer must still heal and fire once every reserved edge is written"
    )


async def test_partially_written_multiple_reservations_do_not_release_the_consumer(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """One written fork-join edge must not retire a different reservation.

    The partial ledger is the important multi-fork window: the completed
    left join has decremented the consumer to one, while the right source
    has not forked and its parent key remains unwritten.
    """
    snoozed_once = False

    async def delayed_right_source(ctx: StepContext) -> list[int]:
        nonlocal snoozed_once
        if not snoozed_once:
            snoozed_once = True
            raise Snooze(timedelta(hours=1))
        return [5, 6]

    app = WorkflowApp()

    @app.workflow("multiple_reserved_parents_partial_ledger")
    def workflow() -> Promise[object]:
        left = map_source(step(_fan_source, key="fan_left"), _fan_item)
        right = map_source(step(delayed_right_source, key="fan_right"), _fan_item)
        return build(step(_assemble_pair, left, right, key="assemble"))

    runner = FlowRunner(app.get("multiple_reserved_parents_partial_ledger"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    created = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert created["deps_pending"] == 2
    assert _meta(created).get("reserved_parents") == ["fan_left.join", "fan_right.join"]

    for _ in range(10):
        await runner.tick(flow_id)
        partial = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
        if partial["deps_pending"] == 1:
            break
    else:
        pytest.fail("the left fork join did not complete within ten runner ticks")

    parent_edges = await wf_conn.fetch(
        f'SELECT p.step_key, p.status FROM "{wf_schema}".wf_edge e '
        f'JOIN "{wf_schema}".jobs p ON p.id = e.parent_id '
        "WHERE e.child_id = $1",
        partial["id"],
    )
    assert [(r["step_key"], r["status"]) for r in parent_edges] == [("fan_left.join", "succeeded")]
    assert await fire_count(wf_conn, wf_schema, partial["id"]) == 0

    await runner.tick(flow_id, execute=False)
    deferred = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert deferred["deps_pending"] == 1, dict(deferred)
    assert await fire_count(wf_conn, wf_schema, deferred["id"]) == 0

    right_source = await _node_row(wf_conn, wf_schema, flow_id, "fan_right")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        right_source["id"],
    )
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {
        "left": [20, 40, 60],
        "right": [10, 12],
    }


async def test_bodyless_gather_waits_for_every_reserved_parent_before_packing(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A premature bodyless gather would succeed with the missing map
    parent's items silently absent, so its reservation window needs an
    observable result pin as well as a counter pin."""
    snoozed_once = False

    async def delayed_fan_source(ctx: StepContext) -> list[int]:
        nonlocal snoozed_once
        if not snoozed_once:
            snoozed_once = True
            raise Snooze(timedelta(hours=1))
        return [10, 20, 30]

    app = WorkflowApp()

    @app.workflow("bodyless_gather_reserved_parent")
    def workflow() -> Promise[object]:
        lookup = step(_lookup, key="lookup")
        items = map_source(step(delayed_fan_source, key="fan_source"), _fan_item)
        return build(gather([lookup, items]))

    runner = FlowRunner(app.get("bodyless_gather_reserved_parent"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    gather_key = next(key for key, node in runner.compiled.nodes.items() if node.kind == "gather")

    await runner.tick(flow_id)

    waiting = await _node_row(wf_conn, wf_schema, flow_id, gather_key)
    assert waiting["deps_pending"] == 1, dict(waiting)
    assert await fire_count(wf_conn, wf_schema, waiting["id"]) == 0
    fan_source = await _node_row(wf_conn, wf_schema, flow_id, "fan_source")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        fan_source["id"],
    )

    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == ["lookup-ok", [20, 40, 60]]


async def test_chain_source_waits_for_reserved_parent_arguments(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """``chain_source`` is also a statically inserted consumer: its body
    must not resolve a partial parent set while the map source is delayed."""
    snoozed_once = False
    received: list[tuple[str, list[int]]] = []

    async def delayed_fan_source(ctx: StepContext) -> list[int]:
        nonlocal snoozed_once
        if not snoozed_once:
            snoozed_once = True
            raise Snooze(timedelta(hours=1))
        return [10, 20, 30]

    class ChainOutcome(enum.Enum):
        OK = "ok"

    async def screen(ctx: StepContext, item: object) -> ChainOutcome:
        return ChainOutcome.OK

    async def source(ctx: StepContext, tag: str, items: list[int]) -> None:
        received.append((tag, items))

    chain = Chain(
        name="reserved-parent-chain",
        start="screen",
        steps={
            "screen": Step(
                body=screen,
                outcomes=ChainOutcome,
                route=Route({ChainOutcome.OK: DONE}),
            )
        },
    )
    app = WorkflowApp()

    @app.workflow("chain_source_reserved_parent")
    def workflow() -> Promise[object]:
        lookup = step(_lookup, key="lookup")
        items = map_source(step(delayed_fan_source, key="fan_source"), _fan_item)
        return build(chain_source(chain, source, lookup, items, key="chain_source"))

    runner = FlowRunner(app.get("chain_source_reserved_parent"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    await runner.tick(flow_id)

    waiting = await _node_row(wf_conn, wf_schema, flow_id, "chain_source")
    assert waiting["deps_pending"] == 1, dict(waiting)
    assert _meta(waiting).get("reserved_parents") == ["fan_source.join"]
    assert await fire_count(wf_conn, wf_schema, waiting["id"]) == 0
    assert received == []
    fan_source = await _node_row(wf_conn, wf_schema, flow_id, "fan_source")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        fan_source["id"],
    )

    assert await runner.drive(flow_id) == "terminal"
    assert received == [("lookup-ok", [20, 40, 60])]
    assert (await _node_row(wf_conn, wf_schema, flow_id, "chain_source"))["status"] == "succeeded"


async def test_fail_closed_healing_and_retry_preserve_the_unwritten_reservation(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A failed static parent must still block its reserved consumer in
    the tx1/tx2 crash window. Retrying that parent reopens the consumer
    and preserves the fork-join reservation even after the retried parent
    succeeds while the fork source is still delayed."""
    app = _build_mixed_consumer_app("reserved_consumer_fail_closed_retry")
    runner = FlowRunner(app.get("reserved_consumer_fail_closed_retry"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    lookup = await _node_row(wf_conn, wf_schema, flow_id, "lookup")
    fan_source = await _node_row(wf_conn, wf_schema, flow_id, "fan_source")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', error_class = 'RuntimeError', "
        "error_message = 'lookup failed before tx2', finished_at = now() WHERE id = $1",
        lookup["id"],
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'scheduled', "
        "scheduled_at = now() + interval '1 hour' WHERE id = $1",
        fan_source["id"],
    )

    await sweep_join_rederive(wf_pool, runner.wsql)

    blocked = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert _meta(blocked).get("blocking_reason") == "failed_parent", dict(blocked)
    assert _meta(blocked).get("reserved_parents") == ["fan_source.join"]
    assert blocked["deps_pending"] == 2
    assert await fire_count(wf_conn, wf_schema, blocked["id"]) == 0

    assert await runner.retry_node(flow_id, "lookup")

    reopened = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert _meta(reopened).get("blocking_reason") == "join", dict(reopened)
    assert _meta(reopened).get("reserved_parents") == ["fan_source.join"]
    assert reopened["deps_pending"] == 2

    # Tick executes the retried static parent (decrementing assemble 2 -> 1)
    # and runs REDERIVE_SWEEP_SQL while fan_source remains scheduled — proving
    # the reopened reservation survives the zero-unterminal-edge sweep window.
    await runner.tick(flow_id)
    assert (await _node_row(wf_conn, wf_schema, flow_id, "lookup"))["status"] == "succeeded"
    deferred = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert deferred["deps_pending"] == 1, dict(deferred)
    assert _meta(deferred).get("reserved_parents") == ["fan_source.join"]
    assert await fire_count(wf_conn, wf_schema, deferred["id"]) == 0
    claimable = await wf_conn.fetch(
        render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, wf_schema),
        flow_id,
    )
    assert claimable == []

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        fan_source["id"],
    )
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {"tag": "lookup-ok", "items": [20, 40, 60]}


async def test_duplicate_fork_join_parent_key_reserves_once_and_reconciles_cleanly(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """Referencing the same fork-spawned join promise multiple times in a
    consumer reserves deps_pending once (matching the single wf_edge row),
    keeps RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE idempotent, and heals cleanly
    in both normal execution and the tx2 crash window."""

    async def _combine_triple(
        ctx: StepContext,
        first: list[int],
        second: list[int],
        third: list[int],
    ) -> dict[str, list[int]]:
        return {
            "first": sorted(first),
            "second": sorted(second),
            "third": sorted(third),
        }

    app = WorkflowApp()

    @app.workflow("duplicate_fork_join_parent")
    def duplicate_fork_join_parent() -> Promise[dict[str, list[int]]]:
        items = map_source(step(_fan_source, key="fan_source"), _fan_item)
        return build(step(_combine_triple, items, items, items, key="combine"))

    runner = FlowRunner(app.get("duplicate_fork_join_parent"), wf_pool, wf_schema)

    # Normal execution with a 3x repeated fork-join parent.
    normal_flow = (await runner.create_flow()).flow_id
    combine_initial = await _node_row(wf_conn, wf_schema, normal_flow, "combine")
    assert combine_initial["deps_pending"] == 1, dict(combine_initial)
    assert _meta(combine_initial).get("reserved_parents") == ["fan_source.join"]

    # Direct repeat execution of RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE is a no-op.
    await wf_conn.execute(
        render_sql(RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE, wf_schema),
        combine_initial["id"],
        "fan_source.join",
    )
    combine_after_repeat = await _node_row(wf_conn, wf_schema, normal_flow, "combine")
    assert combine_after_repeat["deps_pending"] == 1, dict(combine_after_repeat)
    assert _meta(combine_after_repeat).get("reserved_parents") == ["fan_source.join"]

    assert await runner.drive(normal_flow) == "terminal"
    assert await runner.result(normal_flow) == {
        "first": [20, 40, 60],
        "second": [20, 40, 60],
        "third": [20, 40, 60],
    }

    # tx2 crash window: join succeeded and edge exists, but decrement was lost.
    crash_flow = (await runner.create_flow()).flow_id
    # Execute fan_source (forks) and items, then simulate a lost decrement on join.
    await runner.tick(crash_flow)  # runs fan_source and forks fan_item + fan_source.join
    join_row = await _node_row(wf_conn, wf_schema, crash_flow, "fan_source.join")
    combine_row = await _node_row(wf_conn, wf_schema, crash_flow, "combine")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', result = $1::jsonb, "
        "finished_at = now() WHERE id = $2",
        json.dumps([20, 40, 60]),
        join_row["id"],
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', result = '0'::jsonb, "
        "finished_at = now() WHERE (metadata->>'flow_id')::uuid = $1 "
        "AND step_key NOT IN ('__flow__', 'fan_source', 'fan_source.join', 'combine')",
        crash_flow,
    )
    assert (await _node_row(wf_conn, wf_schema, crash_flow, "combine"))["deps_pending"] == 1

    await sweep_join_rederive(wf_pool, runner.wsql)
    healed = await _node_row(wf_conn, wf_schema, crash_flow, "combine")
    assert healed["deps_pending"] == 0, dict(healed)
    assert await fire_count(wf_conn, wf_schema, combine_row["id"]) == 1


async def test_route_fork_spawned_join_preserves_unwritten_reservation(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """A mixed consumer depending on a static parent and a route() join
    retains its reservation until the route source forks."""
    snoozed = {"once": False}

    async def _route_source(ctx: StepContext) -> list[_RoutedNumber]:
        if not snoozed["once"]:
            snoozed["once"] = True
            raise Snooze(timedelta(hours=1))
        return [_RoutedNumber(value=3), _RoutedNumber(value=5)]

    async def _double_routed(ctx: StepContext, item: _RoutedNumber) -> int:
        return item.value * 2

    app = WorkflowApp()

    @app.workflow("mixed_route_reservation")
    def mixed_route_reservation() -> Promise[dict[str, object]]:
        tag = step(_lookup, key="lookup")
        routed = route(
            step(_route_source, key="route_source"),
            {_RoutedNumber: _double_routed},
        )
        return build(step(_assemble, tag, routed, key="assemble"))

    runner = FlowRunner(app.get("mixed_route_reservation"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    await runner.tick(flow_id)

    waiting = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert (await _node_row(wf_conn, wf_schema, flow_id, "lookup"))["status"] == "succeeded"
    assert waiting["deps_pending"] == 1, dict(waiting)
    assert _meta(waiting).get("reserved_parents") == ["route_source.join"]
    assert await fire_count(wf_conn, wf_schema, waiting["id"]) == 0

    route_source = await _node_row(wf_conn, wf_schema, flow_id, "route_source")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET scheduled_at = now() - interval '1 second' WHERE id = $1",
        route_source["id"],
    )
    assert await runner.drive(flow_id) == "terminal"
    assert await runner.result(flow_id) == {"tag": "lookup-ok", "items": [6, 10]}


async def test_flow_fenced_marks_reserved_consumer_flow_dead_when_flow_fails(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """When the fork source fails and terminalizes the flow after the static
    parent succeeded, REDERIVE_SWEEP_SQL's flow_fenced arm must still mark
    the reserved consumer flow_dead rather than stranding it."""

    async def _failing_source(ctx: StepContext) -> list[int]:
        raise RuntimeError("source unavailable")

    app = WorkflowApp()

    @app.workflow("reserved_consumer_flow_dead")
    def reserved_consumer_flow_dead() -> Promise[dict[str, object]]:
        tag = step(_lookup, key="lookup")
        items = map_source(step(_failing_source, key="fan_source"), _fan_item)
        return build(step(_assemble, tag, items, key="assemble"))

    runner = FlowRunner(app.get("reserved_consumer_flow_dead"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    # Execute lookup -> succeeded, fan_source -> failed (flow root fails).
    assert await runner.drive(flow_id) == "terminal"

    # Simulate a reserved consumer that has not yet been stamped flow_dead by tx2.
    assemble = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        'SET metadata = metadata || \'{"blocking_reason": "join"}\'::jsonb '
        "WHERE id = $1",
        assemble["id"],
    )

    await sweep_join_rederive(wf_pool, runner.wsql)

    fenced = await _node_row(wf_conn, wf_schema, flow_id, "assemble")
    assert _meta(fenced).get("blocking_reason") == "flow_dead", dict(fenced)
    assert await fire_count(wf_conn, wf_schema, fenced["id"]) == 0

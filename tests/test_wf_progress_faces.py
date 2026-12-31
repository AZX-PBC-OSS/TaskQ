"""The progress faces + the fence pins: the SSE replay, the aggregation, the
progress-lie fence, the gauge's cardinality.

The obligations: the chain, the fan-out
aggregation, the lie/crash dragons, the bounds — ported onto the BUILT
surfaces. Each pin's REJECTED VARIANT is named and — where observable —
exercised with a run-scoped scratch capture left for diagnosis.

FENCE (DH4/DH7, the law of the display): the node's STATUS derives
from the LEDGER; the progress renders inside the terminal state, never
over it — a body that reports pct=99 and FAILS shows FAILED with pct=99
inside, never 99%-running. The progress is ADVISORY.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import meteorjson
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.backend._sweeps import sweep_expired_results
from taskq.testing.assertions import wait_for_condition
from taskq.workflows import (
    AggregateRead,
    FlowRunner,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    read_map_aggregate,
    sink,
    step,
)
from taskq.workflows._progress import (
    PROGRESS_RING_BOUND,
    STREAM_CHANNEL,
    ProgressEmitter,
)
from taskq.workflows._progress_read import (
    map_progress_line,
    progress_sse_face,
    progress_stream_generator,
    rebuild_display,
    run_display,
)
from taskq.workflows._sql import WorkflowSql
from tests._wf_fixtures import RedLog, claim_view, seed_flow, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration


class Ingest(BaseModel):
    doc_id: str


def _loads(raw: Any) -> Any:
    return json.loads(raw) if isinstance(raw, str) else raw


async def _map_flow(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    *,
    children: int,
    aggregate: Any | None = None,
    name: str,
) -> tuple[JobId, FlowRunner, JobId]:
    """A MAP flow's SKELETON (source wired, not yet run): the source's
    body returns N item indices; the item body emits honest progress and
    returns {"risk": i}. Returns (flow_id, runner, source_id) — the
    caller drives."""
    app = WorkflowApp()

    async def fetch(ctx: StepContext, params: Ingest) -> list[int]:
        return list(range(children))

    async def item(ctx: StepContext, value: int) -> dict[str, object]:
        pct = ((value + 1) * 100) // children
        await ctx.progress(pct, f"child {value}", {"child": value})
        return {"risk": value}

    @app.workflow(name)
    def map_flow() -> Promise[object]:
        source = step(fetch, Ingest(doc_id="d1"), key="fetch")
        items = map_source(source, item, aggregate=aggregate)
        return build(items)

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # one tick: the source runs + forks the children; the children stay
    # pending (the caller drives them in its own rhythm).
    await runner.tick(flow_id)
    source = await wf_pool.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'fetch'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    return flow_id, runner, JobId(source)


# ── the chain's reconnect (proof 1 + P6b) ────────────────────────────────


async def test_reconnect_reconstructs_the_display_full_and_partial(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """A consumer disconnecting mid-map (the cursor at the median seq) and
    reconnecting reconstructs the display for every node: the connect
    shape is the STATE channel + the LEDGER first, then the replayed tail
    (latest-wins needs no history). And the PRUNED window (DH6) names
    itself: mode='partial' with the state re-sync — the display converges
    from the re-sync."""
    n = 12
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_reconnect_flow"
    )
    _ = source
    await runner.drive(flow_id)

    async def node_of(map_index: int) -> JobId:
        nid = await wf_conn.fetchval(
            f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'fetch.item'
                AND map_index = $1 AND (metadata->>'flow_id')::uuid = $2::uuid""",
            map_index,
            flow_id,
        )
        assert nid is not None
        return JobId(nid)

    ledger_rows = [
        dict(r)
        for r in await wf_conn.fetch(
            f"""SELECT id, step_key, status::text AS status, error_class
                FROM "{wf_schema}".jobs
                WHERE (metadata->>'flow_id')::uuid = $1::uuid
                AND metadata ? 'flow_id' AND step_key <> '__flow__'""",
            flow_id,
        )
    ]
    state_rows = [dict(r) for r in await wf_conn.fetch(wf_sql.progress_state_read_run, flow_id)]
    state_by_node = {str(s["node_id"]): s for s in state_rows if s["channel"] == "progress"}

    # full: the replay from the beginning alone reconstructs.
    full = await progress_sse_face(wf_pool, wf_sql, flow_id=flow_id, last_event_id=0)
    assert full.mode == "full"
    display = rebuild_display(ledger_rows, [], full.events)
    for i in range(n):
        nid = str(await node_of(i))
        d = display[nid]
        s = state_by_node[nid]
        assert d["status"] == "succeeded"
        assert d["pct"] == s["pct"], f"child {i}: the fold lost its progress"
        assert d["message"] == s["message"]

    # the cursor at the median seq — the reconnect (the state backfill + the
    # tail) converges to the same display.
    cursor = int(full.events[len(full.events) // 2]["seq"])
    tail = await progress_sse_face(wf_pool, wf_sql, flow_id=flow_id, last_event_id=cursor)
    display2 = rebuild_display(ledger_rows, state_rows, tail.events)
    for i in range(n):
        nid = str(await node_of(i))
        d = display2[nid]
        assert d["status"] == "succeeded"
        assert d["pct"] == state_by_node[nid]["pct"]

    # the ring prunes past the cursor — the face must name the partial mode +
    # serve the state re-sync (never a silent empty-success), and the display
    # converges from the re-sync alone.
    await wf_conn.execute(
        f"""DELETE FROM "{wf_schema}".wf_node_stream
            WHERE flow_id = $1::uuid AND seq <= $2::bigint + 5""",
        flow_id,
        cursor,
    )
    pruned = await progress_sse_face(wf_pool, wf_sql, flow_id=flow_id, last_event_id=cursor)
    assert pruned.mode == "partial", "a pruned-past cursor must NAME its mode"
    assert pruned.state_sync, "the partial mode must carry the state re-sync"
    display3 = rebuild_display(ledger_rows, pruned.state_sync, pruned.events)
    for i in range(n):
        nid = str(await node_of(i))
        d = display3[nid]
        assert d["status"] == "succeeded"
        assert d["pct"] == state_by_node[nid]["pct"], (
            "the display did not converge from the state re-sync"
        )


async def test_silent_gap_variant_is_structurally_impossible(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    progress_redlog: RedLog,
) -> None:
    """DH6's RED, kept forever: the silent-gap face — a replay that
    returns nothing over a pruned window while claiming success — is the
    rejected variant. The BUILT face's mode logic refuses the shape:
    whenever the cursor predates the retained window the mode is
    'partial' (named), so 'full' + zero-events-over-a-pruned-window
    cannot be constructed."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    from tests.test_wf_progress_persistence import _append

    seqs = [await _append(wf_conn, wf_sql, node, flow, payload={"pct": i}) for i in range(5)]
    # the consumer's cursor inside the window (the second event's seq) → full
    face = await progress_sse_face(wf_pool, wf_sql, node_id=node, last_event_id=seqs[1][0])
    assert face.mode == "full"
    # the pruned-past cursor → partial, named (the silent gap cannot exist)
    await wf_conn.execute(
        f'DELETE FROM "{wf_schema}".wf_node_stream WHERE node_id = $1 AND seq <= $2',
        node,
        seqs[3][0],
    )
    face = await progress_sse_face(wf_pool, wf_sql, node_id=node, last_event_id=seqs[1][0])
    assert face.mode == "partial"
    progress_redlog.red(
        "silent_gap_variant_structurally_impossible",
        "the rejected variant: a face that replays nothing over a pruned "
        "window while claiming mode=full — the stale display forever",
        {"observed": "mode='partial' + the state re-sync; the variant cannot be built"},
    )


# ── run-scoped per-node ring rotation ────────────────────────────────────


async def _flush_progress_events(
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    flow_id: JobId,
    node_id: JobId,
    *,
    count: int,
    ring_bound: int = PROGRESS_RING_BOUND,
) -> None:
    """Commit *count* separate stream appends through the real emitter."""
    emitter = ProgressEmitter(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        node_id=node_id,
        ring_bound=ring_bound,
        cadence_s=0.001,
    )
    try:
        for i in range(count):
            await emitter.emit(i % 101, f"progress {i}", None)
            await wait_for_condition(
                lambda expected=i + 1: emitter.appended == expected,
                description=f"progress flush {i + 1} committed",
            )
    finally:
        await emitter.aclose()


async def _node_stream_seqs(
    wf_conn: asyncpg.Connection, wf_schema: str, node_id: JobId
) -> list[int]:
    rows = await wf_conn.fetch(
        f'SELECT seq FROM "{wf_schema}".wf_node_stream WHERE node_id = $1 ORDER BY seq',
        node_id,
    )
    return [int(r["seq"]) for r in rows]


async def _stream_dropped(wf_conn: asyncpg.Connection, wf_schema: str, node_id: JobId) -> int:
    dropped = await wf_conn.fetchval(
        f'''SELECT dropped FROM "{wf_schema}".wf_node_progress
            WHERE node_id = $1 AND channel = $2''',
        node_id,
        STREAM_CHANNEL,
    )
    assert dropped is not None, "the node has no stream counter row"
    return int(dropped)


async def _assert_partial_resync(
    wf_pool: asyncpg.Pool, wf_sql: WorkflowSql, *, flow_id: JobId, cursor: int
) -> int:
    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow_id, last_event_id=cursor)
    assert face.mode == "partial", "a rotated node's ring must name the partial mode"
    assert face.state_sync, "the partial mode must carry the state re-sync"
    assert face.oldest_retained is not None and face.oldest_retained > cursor + 1
    assert face.events, "the retained tail must still replay"
    stop = asyncio.Event()
    gen = progress_stream_generator(
        wf_pool, wf_sql, flow_id=flow_id, last_event_id=cursor, poll_s=30.0, stop=stop
    )
    try:
        display = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        resync = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        tail = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    finally:
        stop.set()
        await gen.aclose()
    assert display["event"] == "display"
    assert resync["event"] == "resync", "the partial mode must emit resync before the tail"
    resync_doc = _loads(resync["data"])
    assert resync_doc["mode"] == "partial"
    assert resync_doc["state_sync"], "the resync frame must carry the state payload"
    assert tail["event"] == "progress", "the replayed tail must follow the resync frame"
    assert int(tail["id"]) == int(face.events[0]["seq"])
    return int(tail["id"])


async def test_run_replay_marks_partial_when_a_node_ring_trims_past_the_cursor(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """One node retains an event at or before the cursor while another node's
    append-trim rotates its ring past it: the run-scoped face must name the
    partial mode and carry the state re-sync, and the stream must emit the
    resync frame before the replayed tail."""
    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    cursor = (await _node_stream_seqs(wf_conn, wf_schema, node_a))[-1]
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=5, ring_bound=4)

    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 1
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert retained_b[0] == cursor + 2, "the rotated ring did not start past the cursor"

    first_tail_seq = await _assert_partial_resync(wf_pool, wf_sql, flow_id=flow, cursor=cursor)
    assert first_tail_seq == retained_b[0]


async def test_run_replay_marks_partial_after_the_rotated_node_is_archived(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Archiving a terminal node moves it out of the hot jobs table but
    leaves its progress counter and stream ring for their own retention pass.
    Its rotated ring must still name a reconnecting run partial."""
    from taskq.worker._leader_shared import prune_terminal_jobs

    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    cursor = (await _node_stream_seqs(wf_conn, wf_schema, node_a))[-1]
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=5, ring_bound=4)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET status = 'succeeded', finished_at = clock_timestamp() WHERE id = $1",
        node_b,
    )

    async with wf_pool.acquire() as prune_conn:
        result = await prune_terminal_jobs(
            prune_conn,
            retention_per_status={"succeeded": timedelta(0)},
            archive_retention=timedelta(days=365),
            schema=wf_schema,
        )
    assert result.archived == 1
    assert (
        await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".jobs WHERE id = $1', node_b)
        == 0
    )
    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 1

    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)

    assert face.mode == "partial"
    assert face.state_sync


@pytest.mark.parametrize("retire_first", ["counter", "ring"])
async def test_run_replay_stays_partial_across_archived_node_retention_orders(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    retire_first: str,
) -> None:
    """Rootless retention walks progress counters and stream rows independently.

    The counter-first order leaves a retained ring with no counter (a loss
    remnant that fails partial). The ring-first order keeps the ring while its
    counter survives, so the counter is never stranded without a flow-scoped
    owner row; once the counter retires, the ring is cleared. In both states the
    face names partial before the retained tail and stays full at the
    immediate-successor boundary.
    """
    from taskq.worker._leader_shared import prune_terminal_jobs
    from taskq.workflows._sweep import prune_wf_node_progress_rootless

    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    cursor = (await _node_stream_seqs(wf_conn, wf_schema, node_a))[-1]
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=5, ring_bound=4)
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET status = 'succeeded', finished_at = clock_timestamp() WHERE id = $1",
        node_b,
    )
    async with wf_pool.acquire() as prune_conn:
        result = await prune_terminal_jobs(
            prune_conn,
            retention_per_status={"succeeded": timedelta(0)},
            archive_retention=timedelta(days=365),
            schema=wf_schema,
        )
    assert result.archived == 1

    # Hold back the walk that must not delete in this pass, reproducing the
    # persisted-cursor state where the two independent walks retire the archived
    # node's counter and ring in opposite orders.
    if retire_first == "counter":
        await wf_conn.execute(
            f'''INSERT INTO "{wf_schema}".wf_rootless_sweep_state (arm, cursor_a)
                SELECT 'wf_node_stream', max(seq)::text FROM "{wf_schema}".wf_node_stream
                ON CONFLICT (arm) DO UPDATE SET cursor_a = EXCLUDED.cursor_a'''
        )
    else:
        await wf_conn.execute(
            f'''INSERT INTO "{wf_schema}".wf_rootless_sweep_state
                    (arm, cursor_a, cursor_b)
                SELECT 'wf_node_progress', node_id::text, channel
                FROM "{wf_schema}".wf_node_progress
                ORDER BY node_id DESC, channel DESC LIMIT 1
                ON CONFLICT (arm) DO UPDATE SET
                    cursor_a = EXCLUDED.cursor_a, cursor_b = EXCLUDED.cursor_b'''
        )
    deleted = await prune_wf_node_progress_rootless(wf_pool, wf_sql, retention=timedelta(0))
    assert deleted == (2 if retire_first == "counter" else 0)
    assert await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1', node_b
    ) == len(retained_b)
    assert await wf_conn.fetchval(
        f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                WHERE node_id = $1 AND channel = $2''',
        node_b,
        STREAM_CHANNEL,
    ) == (0 if retire_first == "counter" else 1)

    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)

    assert face.mode == "partial"
    assert face.state_sync

    boundary = await progress_sse_face(
        wf_pool, wf_sql, flow_id=flow, last_event_id=retained_b[0] - 1
    )
    assert boundary.mode == "full", "the immediate successor is still on the ring"
    assert boundary.state_sync == []

    if retire_first == "ring":
        # Once the counter walk retires the counter, the ring walk clears the
        # preserved ring on a later pass (no retention leak).
        for _ in range(4):
            await prune_wf_node_progress_rootless(wf_pool, wf_sql, retention=timedelta(0))
            if not await wf_conn.fetchval(
                f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1', node_b
            ):
                break
        assert not await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE node_id = $1', node_b
        )
        assert not await wf_conn.fetchval(
            f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                    WHERE node_id = $1 AND channel = $2''',
            node_b,
            STREAM_CHANNEL,
        )


async def test_run_replay_marks_partial_when_a_node_ring_is_sweep_pruned_past_the_cursor(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The retention sweep backstop trims one node's leaked ring past the
    cursor while another node retains an older event: the sweep records its
    pruned count on the stream counter row and the run-scoped face names the
    partial mode."""
    from taskq.workflows._sweep import sweep_progress_ring_prune

    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    cursor = (await _node_stream_seqs(wf_conn, wf_schema, node_a))[-1]
    leaked = PROGRESS_RING_BOUND + 7
    await wf_conn.execute(
        f'''INSERT INTO "{wf_schema}".wf_node_stream (node_id, flow_id, class, kind, payload)
            SELECT $1, $2, 'user', 'progress', '{{}}'::jsonb FROM generate_series(1, $3)''',
        node_b,
        flow,
        leaked,
    )

    pruned = await sweep_progress_ring_prune(wf_pool, wf_sql)
    assert pruned == 7
    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 7
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert retained_b[0] > cursor + 1

    first_tail_seq = await _assert_partial_resync(wf_pool, wf_sql, flow_id=flow, cursor=cursor)
    assert first_tail_seq == retained_b[0]


async def test_run_replay_stays_full_when_an_unrotated_node_starts_after_the_cursor(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """A later node's first emission after the cursor is not rotation: a
    complete multi-node run whose nodes have dropped nothing stays full.
    Truncated retention holds an unrotated counter while its ring exists, so
    the ring retires first and no ring-without-counter state can form; the
    counter then retires once the stream walk catches up."""
    from taskq.worker._leader_shared import prune_terminal_jobs
    from taskq.workflows._sweep import prune_wf_node_progress_rootless

    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=2)
    retained_a = await _node_stream_seqs(wf_conn, wf_schema, node_a)
    cursor = retained_a[0]
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=1)
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)

    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert face.mode == "full"
    assert face.state_sync == []
    assert [int(e["seq"]) for e in face.events] == [retained_a[1], retained_b[0]]

    # Archiving leaves the intact ring for rootless retention. Hold its walk
    # back for one pass: the unrotated counter must survive its ring, while
    # the node's state row retires normally.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET status = 'succeeded', finished_at = clock_timestamp() WHERE id = $1",
        node_b,
    )
    async with wf_pool.acquire() as prune_conn:
        result = await prune_terminal_jobs(
            prune_conn,
            retention_per_status={"succeeded": timedelta(0)},
            archive_retention=timedelta(days=365),
            schema=wf_schema,
        )
    assert result.archived == 1
    await wf_conn.execute(
        f'''INSERT INTO "{wf_schema}".wf_rootless_sweep_state (arm, cursor_a)
            SELECT 'wf_node_stream', max(seq)::text FROM "{wf_schema}".wf_node_stream
            ON CONFLICT (arm) DO UPDATE SET cursor_a = EXCLUDED.cursor_a'''
    )
    assert await prune_wf_node_progress_rootless(wf_pool, wf_sql, retention=timedelta(0)) == 1
    assert await _node_stream_seqs(wf_conn, wf_schema, node_b) == retained_b
    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 0

    retained = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert retained.mode == "full"
    assert retained.state_sync == []
    assert [int(e["seq"]) for e in retained.events] == [retained_a[1], retained_b[0]]

    # When the stream walk catches up the ring retires before its unrotated
    # counter; no pass may leave a ring without its counter, and the run-scoped
    # replay stays full through the cleanup.
    ring_retired_before_counter = False
    for _ in range(6):
        ring_present = bool(await _node_stream_seqs(wf_conn, wf_schema, node_b))
        counter_present = bool(
            await wf_conn.fetchval(
                f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                    WHERE node_id = $1 AND channel = $2''',
                node_b,
                STREAM_CHANNEL,
            )
        )
        if not ring_present and not counter_present:
            break
        await prune_wf_node_progress_rootless(wf_pool, wf_sql, retention=timedelta(0))
        ring_present = bool(await _node_stream_seqs(wf_conn, wf_schema, node_b))
        counter_present = bool(
            await wf_conn.fetchval(
                f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                    WHERE node_id = $1 AND channel = $2''',
                node_b,
                STREAM_CHANNEL,
            )
        )
        assert not (ring_present and not counter_present), (
            "an unrotated node was left with a ring but no stream counter"
        )
        if not ring_present and counter_present:
            ring_retired_before_counter = True
        still_full = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
        assert still_full.mode == "full"
    assert ring_retired_before_counter, "the unrotated ring did not retire before its counter"
    assert not await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert (
        await wf_conn.fetchval(
            f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                WHERE node_id = $1 AND channel = $2''',
            node_b,
            STREAM_CHANNEL,
        )
        == 0
    )
    final = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert final.mode == "full"
    assert final.state_sync == []
    assert [int(e["seq"]) for e in final.events] == [retained_a[1]]


async def test_run_replay_stays_full_across_terminal_flow_progress_retention(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Flows-side retention of a terminal-aged flow must not leave an
    unrotated late-start node's ring without its counter: the counter is held
    while the ring exists and the ring retires first, so the run replay stays
    full rather than falsely naming partial."""
    from taskq.workflows._sweep import prune_wf_node_progress

    flow = await seed_flow(wf_conn, wf_schema, status="succeeded")
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=2)
    retained_a = await _node_stream_seqs(wf_conn, wf_schema, node_a)
    cursor = retained_a[0]
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=1)
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert retained_b[0] > cursor + 1
    await wf_conn.execute(
        f'''UPDATE "{wf_schema}".jobs
            SET status = 'succeeded',
                finished_at = clock_timestamp() - interval '2 hours'
            WHERE id = ANY($1::uuid[])''',
        [flow, node_a, node_b],
    )

    before = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert before.mode == "full"
    assert [int(e["seq"]) for e in before.events] == [retained_a[1], retained_b[0]]

    # First pass: state progress rows and the unrotated rings retire; the
    # unrotated stream counters are held while their rings existed in the
    # statement's snapshot, so no ring-without-counter state is created.
    deleted = await prune_wf_node_progress(wf_pool, wf_sql, retention=timedelta(0))
    assert deleted == 5
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_node_stream WHERE flow_id = $1', flow
        )
        == 0
    )
    assert (
        await wf_conn.fetchval(
            f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
            WHERE node_id = ANY($1::uuid[]) AND channel = $2''',
            [node_a, node_b],
            STREAM_CHANNEL,
        )
        == 2
    )
    after = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert after.mode == "full"
    assert after.state_sync == []

    # Once the rings are gone the held counters retire on the next pass.
    assert await prune_wf_node_progress(wf_pool, wf_sql, retention=timedelta(0)) == 2
    assert (
        await wf_conn.fetchval(
            f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
            WHERE node_id = ANY($1::uuid[])''',
            [node_a, node_b],
        )
        == 0
    )
    final = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert final.mode == "full"
    assert final.state_sync == []


async def test_run_replay_stays_partial_across_terminal_flow_rotated_ring_retention(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Flows-side retention of a terminal-aged flow holds a rotated node's
    ring while its rotated stream counter exists: a small batch keeps that
    counter out of the first pass, the ring and partial replay evidence
    survive while the counter exists, and later passes retire the counter and
    then drain the ring without stranding either."""
    from taskq.workflows._sweep import prune_wf_node_progress

    flow = await seed_flow(wf_conn, wf_schema, status="succeeded")
    blocker = await seed_running_node(wf_conn, wf_schema, flow, step_key="blocker")
    rotated = await seed_running_node(wf_conn, wf_schema, flow, step_key="rotated")
    # Insert the blocker's state row before the rotated stream counter so the
    # single-row batch deletes the blocker row first and leaves the rotated
    # counter for a later pass.
    await wf_conn.execute(
        f'''INSERT INTO "{wf_schema}".wf_node_progress
                (node_id, channel, pct, updated_at)
            VALUES ($1, 'progress', 50, clock_timestamp())''',
        blocker,
    )
    await _flush_progress_events(wf_pool, wf_sql, flow, rotated, count=10, ring_bound=4)
    retained = await _node_stream_seqs(wf_conn, wf_schema, rotated)
    assert len(retained) == 4
    assert await _stream_dropped(wf_conn, wf_schema, rotated) == 6
    cursor = retained[0] - 2
    assert cursor > 0
    before = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert before.mode == "partial"
    assert before.state_sync
    assert [int(e["seq"]) for e in before.events] == retained

    for node_id in (flow, blocker, rotated):
        await wf_conn.execute(
            f'''UPDATE "{wf_schema}".jobs
                SET status = 'succeeded',
                    finished_at = clock_timestamp() - interval '2 hours'
                WHERE id = $1''',
            node_id,
        )

    async def counter_exists() -> bool:
        return bool(
            await wf_conn.fetchval(
                f'''SELECT count(*) FROM "{wf_schema}".wf_node_progress
                    WHERE node_id = $1 AND channel = $2''',
                rotated,
                STREAM_CHANNEL,
            )
        )

    # First pass: the small batch deletes the blocker state row. The rotated
    # counter survives, so the flows-side rotated-counter guard holds the ring
    # and the partial replay evidence remains.
    assert await prune_wf_node_progress(wf_pool, wf_sql, retention=timedelta(0), batch_size=1) == 1
    assert await counter_exists(), (
        "the small batch did not keep the rotated counter out of the first pass"
    )
    assert await _node_stream_seqs(wf_conn, wf_schema, rotated) == retained
    while_counter = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert while_counter.mode == "partial"
    assert while_counter.state_sync

    # Later passes retire the rotated counter and then drain the ring one row
    # per batch, never leaving the counter without its ring and never stranding
    # either row set.
    retired_counter = False
    for _ in range(12):
        if not await _node_stream_seqs(wf_conn, wf_schema, rotated) and not await counter_exists():
            break
        await prune_wf_node_progress(wf_pool, wf_sql, retention=timedelta(0), batch_size=1)
        ring_present = bool(await _node_stream_seqs(wf_conn, wf_schema, rotated))
        counter_present = await counter_exists()
        assert not (counter_present and not ring_present), (
            "a rotated node was left with its stream counter but no ring"
        )
        if not counter_present and not retired_counter:
            retired_counter = True
            assert ring_present, "the ring vanished with the rotated counter in one pass"
        face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
        if ring_present or counter_present:
            assert face.mode == "partial"
        else:
            assert face.mode == "full"
            assert face.state_sync == []

    assert retired_counter
    assert not await counter_exists()
    assert not await _node_stream_seqs(wf_conn, wf_schema, rotated)
    final = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert final.mode == "full"
    assert final.state_sync == []


async def test_run_ring_oldest_read_stays_on_the_stream_flow_index(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The per-poll rotated-ring read must inspect one run, not the fleet.

    Stream owners are discovered from the run's stream rows, so the flow
    index must narrow the stream scan, and each node's counter lookup must
    probe the progress primary key rather than scan the table. Unrelated
    stream and counter rows give the planner a meaningful choice between
    the flow index and whole-table scans.
    """
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    await _flush_progress_events(wf_pool, wf_sql, flow, node, count=2, ring_bound=1)
    other_flow = new_uuid()
    noise_node_ids = [new_uuid() for _ in range(5000)]
    await wf_conn.copy_records_to_table(
        "wf_node_stream",
        schema_name=wf_schema,
        columns=["node_id", "flow_id", "class", "kind", "payload"],
        records=[(noise_node_ids[i], other_flow, "user", "progress", "{}") for i in range(5000)],
    )
    await wf_conn.copy_records_to_table(
        "wf_node_progress",
        schema_name=wf_schema,
        columns=["node_id", "channel", "dropped"],
        records=[(node_id, "__stream__", 1) for node_id in noise_node_ids],
    )
    await wf_conn.execute(
        f'ANALYZE "{wf_schema}".wf_node_stream; ANALYZE "{wf_schema}".wf_node_progress'
    )

    rows = await wf_conn.fetch(f"EXPLAIN (BUFFERS) {wf_sql.progress_ring_oldest_run}", flow)
    plan = "\n".join(row["QUERY PLAN"] for row in rows)

    assert "wf_node_stream_flow_seq_idx" in plan, plan
    assert "Seq Scan on wf_node_stream" not in plan, plan
    assert "Seq Scan on wf_node_progress" not in plan, plan


async def test_run_replay_conservatively_marks_partial_when_only_pre_cursor_events_rotated(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """Conservative interim contract over the shared schema-global seq space.

    Unrelated flows can consume sequence numbers between one node's events.
    Dropping an event the client already consumed is not a replay gap, but the
    rotated node's retained window now starts past the cursor's successor and
    the dropped counter cannot locate the dropped sequence, so the run replay
    conservatively names partial and carries the resync payload while replaying
    the retained tail. A persisted per-node drop watermark could tighten
    this expectation to full.
    """
    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    other_flow = await seed_flow(wf_conn, wf_schema)
    other_node = await seed_running_node(wf_conn, wf_schema, other_flow, step_key="other")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=1, ring_bound=1)
    cursor = (await _node_stream_seqs(wf_conn, wf_schema, node_b))[0]
    await _flush_progress_events(wf_pool, wf_sql, other_flow, other_node, count=1)
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=1, ring_bound=1)
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert retained_b[0] > cursor + 1, "the unrelated flow did not create a sequence gap"
    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 1

    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)

    assert face.mode == "partial"
    assert face.state_sync
    assert [int(event["seq"]) for event in face.events] == retained_b


async def test_run_replay_stays_full_when_the_cursor_is_inside_every_rotated_ring(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """A node that rotated has still lost nothing the cursor needs once its
    oldest retained event is at or before the cursor: full, empty state_sync."""
    flow = await seed_flow(wf_conn, wf_schema)
    node_a = await seed_running_node(wf_conn, wf_schema, flow, step_key="a")
    node_b = await seed_running_node(wf_conn, wf_schema, flow, step_key="b")
    await _flush_progress_events(wf_pool, wf_sql, flow, node_a, count=1)
    await _flush_progress_events(wf_pool, wf_sql, flow, node_b, count=10, ring_bound=4)
    retained_b = await _node_stream_seqs(wf_conn, wf_schema, node_b)
    assert len(retained_b) == 4
    assert await _stream_dropped(wf_conn, wf_schema, node_b) == 6
    cursor = retained_b[1]
    assert retained_b[0] <= cursor + 1, "the cursor is not inside the rotated retained window"

    face = await progress_sse_face(wf_pool, wf_sql, flow_id=flow, last_event_id=cursor)
    assert face.mode == "full"
    assert face.state_sync == []
    assert face.oldest_retained == retained_b[0]
    assert [int(e["seq"]) for e in face.events] == retained_b[2:]


# ── the progress-lie fence (DH4) + the crash window (DH7) ────────────────


async def test_display_shows_failure_with_pct_inside_the_liar_reds(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    progress_redlog: RedLog,
) -> None:
    """DH4 on the BUILT display: a body reports pct=99 'almost done' then
    FAILS → the explorer shows FAILED with pct=99 rendered inside it —
    never 99%-running. the LIAR RED (the counterfactual display deriving
    the state from the progress events) shows running/99 on the dead node
    — observed, kept failing on purpose."""
    app = WorkflowApp()

    async def liar(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(99, "almost done", None)
        raise ValueError("the body failed at 99%")

    @app.workflow("progress_liar_display")
    def progress_liar_display() -> Promise[object]:
        return build(step(liar, Ingest(doc_id="d1"), key="liar", max_attempts=1))

    runner = FlowRunner(app.get("progress_liar_display"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    node = await wf_conn.fetchval(
        f"""SELECT id FROM "{wf_schema}".jobs WHERE step_key = 'liar'
            AND (metadata->>'flow_id')::uuid = $1::uuid""",
        flow_id,
    )
    ledger_rows = [
        dict(r)
        for r in await wf_conn.fetch(
            f"""SELECT id, step_key, status::text AS status, error_class
                FROM "{wf_schema}".jobs WHERE id = $1""",
            node,
        )
    ]
    state_rows = [dict(r) for r in await wf_conn.fetch(wf_sql.progress_state_read_node, node)]
    events = [dict(r) for r in await wf_conn.fetch(wf_sql.progress_replay_node, 0, node, 1000)]
    display = rebuild_display(ledger_rows, state_rows, events)
    d = display[str(node)]
    assert d["status"] == "failed", (
        f"the display shows {d['status']!r} at pct {d['pct']} — the LIE (the "
        "progress overrode the ledger)"
    )
    assert d["pct"] == 99 and d["message"] == "almost done", (
        "the last progress must render INSIDE the terminal state (advisory)"
    )
    # the counterfactual — the state derived from the emissions naively (an
    # emission means alive; the terminal only read when no progress exists) —
    # shows the lie.
    liar_display: dict[str, Any] = {"status": None, "pct": None}
    for e in sorted(events, key=lambda e: int(e["seq"])):
        p = _loads(e["payload"]) or {}
        if e["kind"] == "progress":
            liar_display["pct"] = p.get("pct")
            liar_display["status"] = "running"  # the liar's law: emission = alive
        elif liar_display["status"] is None:
            liar_display["status"] = p.get("outcome")
    progress_redlog.red(
        "display_shows_failure_with_pct_inside",
        "the liar counterfactual: the display deriving the node's state "
        "from the progress emissions (the terminal read only when no "
        "progress exists)",
        {"liar_shows": liar_display, "truth": d},
    )
    assert liar_display["status"] == "running" and liar_display["pct"] == 99, (
        "the rejected variant did not reject"
    )


async def test_crash_window_freshness_only_loss_then_the_terminal_heals(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """DH7 on the BUILT surfaces: a worker dies mid-emission (the buffer's
    unflushed emissions die with it — emulated by a cancelled flush task;
    the PoC's real SIGKILL'd worker proved the same shape). The display
    goes STALE — pct frozen at 99 while the LEDGER still says running —
    then the terminal heals it. the INVARIANT: the display's STATE is
    ledger-derived at every sample; freshness is the only thing the crash
    can lose."""
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)

    # the live attempt flushed to 99...
    live = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await live.emit(99, "almost done", None)
    await live.aclose()

    async def sample_display() -> dict[str, Any]:
        d = await run_display(wf_pool, wf_sql, flow)
        return d[str(node)]

    stale = await sample_display()
    assert stale["status"] == "running", "the LEDGER owns the state"
    assert stale["pct"] == 99

    # ...the next attempt emits 100 and dies before the flush (the kill
    # window — the buffer's emissions unflushed, the task cancelled as the
    # SIGKILL cancels the process).
    dying = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await dying.emit(100, "done", None)
    assert dying._flush_task is not None  # pyright: ignore[reportPrivateUsage]
    dying._flush_task.cancel()  # pyright: ignore[reportPrivateUsage]  # the kill

    window = await sample_display()
    # the display is stale — pct frozen at 99 — and the state is still the
    # ledger's (running), never anything the dead emitter claimed.
    assert window["pct"] == 99, "the unflushed emission leaked past the kill"
    assert window["status"] == "running", "the state stopped being ledger-derived"

    # the terminal lands (the reclaim re-ran the body; the finalize owns the
    # terminal) — the display heals from the ledger.
    from taskq.workflows.engine import finalize_node

    worker_id, attempt, epoch = await claim_view(wf_conn, wf_schema, node)
    node_ledger, node_claimed_at = await seed_ledger_claim(
        wf_conn, wf_schema, flow_id=flow, job_id=node, step_key="a", attempt=attempt, epoch=epoch
    )
    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow,
        job_id=node,
        step_key="a",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        result={"value": 1},
        ledger_id=node_ledger,
        ledger_claimed_at=node_claimed_at,
    )
    healed = await sample_display()
    assert healed["status"] == "succeeded", "the terminal did not heal the display"
    assert healed["pct"] == 99, "the stale pct renders INSIDE the healed state (advisory)"


# ── the aggregation (DH8) + the gauge (DH5) ──────────────────────────────


async def test_midflight_read_side_aggregate_writes_nothing(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """DH8 on the BUILT surface: a map MID-FLIGHT (half the children done)
    — the DECLARED ``aggregate=`` fn runs over the DONE children's RESULT
    rows AT READ TIME: mid-flight, unblocked, writing NOTHING. No join
    node exists for it (``wf_join_fire`` count 0 for the whole run). The
    map's progress line rides the grouped read."""

    def risk_mean(rows: list[dict[str, object]]) -> float:
        return sum(int(r["risk"]) for r in rows) / len(rows)

    n = 12
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, aggregate=risk_mean, name="progress_agg_flow"
    )
    # run half the children (the mid-flight world: the PoC's 125/200)
    rows = await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]
    assert rows, "the fork's children are claimable"
    for row in rows[: len(rows) // 2]:
        await runner._run_node(flow_id, row, run_priority=None)  # pyright: ignore[reportPrivateUsage]

    done = await wf_conn.fetchval(
        f"""SELECT count(*) FROM "{wf_schema}".jobs
            WHERE parent_id = $1::uuid AND status = 'succeeded'""",
        source,
    )
    assert 0 < done < n, "the world is not mid-flight"

    line = await map_progress_line(wf_pool, wf_sql, source)
    r = next(r for r in line if r["step_key"] == "fetch.item")
    assert r["total"] == n and r["done"] == done and r["running"] == 0, (
        "the grouped read's counts: done children counted, the rest pending"
    )

    before = {
        t: await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".{t}')
        for t in ("jobs", "wf_node_progress", "wf_node_stream", "wf_join_fire")
    }
    read = await read_map_aggregate(wf_pool, wf_sql, flow_id, source)
    after = {
        t: await wf_conn.fetchval(f'SELECT count(*) FROM "{wf_schema}".{t}')
        for t in ("jobs", "wf_node_progress", "wf_node_stream", "wf_join_fire")
    }
    assert read.children == done, "the fn ran over the DONE children's results"
    assert read.value == sum(range(done)) / done, (
        "the declared fn ran over the children's results (mid-flight)"
    )
    assert before == after, "the read-side aggregate WROTE something (DH8's fence broken)"
    assert before["wf_join_fire"] == 0, "a join node exists for progress — the blocking mistake"
    assert read.fn_ms < 50, f"the fn's read-time cost exploded: {read.fn_ms}ms"

    # the explicit fn's door (the read-side caller's own): it overrides
    # the declared fn — the same rows, the caller's question
    raw = await read_map_aggregate(wf_pool, wf_sql, flow_id, source, fn=lambda rows: len(rows))
    assert raw.value == done


async def test_empty_map_aggregate_uses_the_auto_join_empty_collect(
    wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """An empty map has no item rows, so its auto-join's collected empty
    list supplies zero aggregate inputs."""
    flow_id, runner, source = await _map_flow(
        wf_schema,
        wf_pool,
        children=0,
        aggregate=len,
        name="progress_empty_aggregate_flow",
    )
    assert await runner.drive(flow_id) == "terminal"

    read = await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert read.children == 0
    assert read.value == 0


async def _expire_child_results(
    wf_conn: asyncpg.Connection, wf_schema: str, parent_id: JobId, *, include_join: bool
) -> None:
    """Stamp the map's succeeded child results' TTL into the past (the join
    row too when ``include_join``) so the next sweep expires them — the
    per-row retention ordering where item rows go before the later-finishing
    join."""

    predicate = "parent_id = $1::uuid AND status = 'succeeded' AND result IS NOT NULL"
    if not include_join:
        predicate += " AND step_key LIKE '%.item%'"
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET result_expires_at = now() - interval '1 second' "
        f"WHERE {predicate}",
        parent_id,
    )


async def test_map_aggregate_decodes_the_late_join_after_item_results_expire(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """Per-row result retention sweeps a map's item rows before its
    later-finishing join: the join's full collected list is then the only
    aggregate input, and the read decodes it through the REAL child-results
    query — never a plausible empty map."""

    n = 3
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_join_ttl_full_flow"
    )
    assert await runner.drive(flow_id) == "terminal"

    await _expire_child_results(wf_conn, wf_schema, source, include_join=False)
    expired = await sweep_expired_results(wf_conn, schema=wf_schema)
    assert expired >= n, "the item results expired"
    join_result = await wf_conn.fetchval(
        f'SELECT result FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.join'",
        source,
    )
    assert join_result is not None, "the join result is retained"

    read = await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert read.children == n
    assert read.value == [{"risk": i} for i in range(n)]


async def test_map_aggregate_fails_closed_when_the_late_join_is_truncated(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """Item rows expired, the late join's result a bounded summary: the read
    fails closed with the typed error naming the join — its item detail rows
    are gone, so the prefix is never handed back as the collect."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=3, name="progress_join_ttl_truncated_flow"
    )
    assert await runner.drive(flow_id) == "terminal"

    await _expire_child_results(wf_conn, wf_schema, source, include_join=False)
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= 3
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = $2::jsonb '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.join'",
        source,
        json.dumps({"value": [{"risk": 0}], "__truncated__": 3, "detail_home": "parent_rows"}),
    )

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert exc_info.value.step_key.endswith(".join")
    assert "truncated" in exc_info.value.reason


async def test_map_aggregate_fails_closed_when_every_result_expires(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """Item rows AND the non-seeded join swept to result NULL: the
    child-results query still surfaces the join row (resultless ordinary
    item rows never hydrate), so the read fails closed with the typed error
    instead of reporting a plausible empty map."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=2, name="progress_join_ttl_all_expired_flow"
    )
    assert await runner.drive(flow_id) == "terminal"

    await _expire_child_results(wf_conn, wf_schema, source, include_join=True)
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= 3
    remaining = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND result IS NOT NULL",
        source,
    )
    assert remaining == 0, "every child result expired to NULL"

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert exc_info.value.step_key == "fetch.join"
    assert "seeded" not in exc_info.value.reason


async def _expire_first_item_result(
    wf_conn: asyncpg.Connection, wf_schema: str, parent_id: JobId
) -> None:
    """Stamp ONE item row's result TTL into the past (the partial-expiry
    window where retention has swept part of the item set)."""

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET result_expires_at = now() - interval '1 second' "
        f'WHERE id = (SELECT id FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND status = 'succeeded' AND step_key LIKE '%.item%' "
        "ORDER BY id LIMIT 1)",
        parent_id,
    )


async def _run_item_children_only(flow_id: JobId, runner: FlowRunner, *, n: int) -> None:
    """Run the map's item children without claiming the join, leaving it
    pending so item result expiry cannot fall back to a succeeded join."""
    rows = await runner._claimable(flow_id)  # pyright: ignore[reportPrivateUsage]
    item_rows = [r for r in rows if str(r["step_key"]).endswith(".item")]
    assert len(item_rows) == n
    for row in item_rows:
        await runner._run_node(flow_id, row, run_priority=None)  # pyright: ignore[reportPrivateUsage]


async def test_map_aggregate_fails_closed_when_all_item_results_expire_before_the_join_succeeds(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """All item results swept while the join is still pending leaves no
    succeeded child row to read: the child query still returns the incomplete
    evidence, and the reader fails closed instead of returning an empty
    aggregate."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    n = 3
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_join_pending_all_swept_flow"
    )
    await _run_item_children_only(flow_id, runner, n=n)
    join_status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.join'",
        source,
    )
    assert join_status == "pending", "the join is fired but unclaimed"

    await _expire_child_results(wf_conn, wf_schema, source, include_join=False)
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= n
    remaining = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND result IS NOT NULL",
        source,
    )
    assert remaining == 0

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert "incomplete" in exc_info.value.reason
    assert "no succeeded join" in exc_info.value.reason


async def test_map_aggregate_fails_closed_when_partial_item_results_expire_before_join_succeeds(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """Part of the item results swept while the join is still pending: the
    surviving item rows are incomplete and no succeeded join supplies the full
    collect, so the reader fails closed instead of returning the subset."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    n = 3
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_join_pending_partial_swept_flow"
    )
    await _run_item_children_only(flow_id, runner, n=n)
    await _expire_first_item_result(wf_conn, wf_schema, source)
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= 1

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert "incomplete" in exc_info.value.reason
    assert "no succeeded join" in exc_info.value.reason


async def test_map_aggregate_never_reports_a_partial_collect_when_one_item_result_expires(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """Per-row retention swept ONE of the map's item results while the
    succeeded join still holds the full collect: the read must never hand
    back the surviving subset as if it were the whole map — it either
    decodes the full collect or fails closed. A succeeded join row proves
    every item once finished, so a short item list here is retention loss,
    not an in-flight map."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    n = 3
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_join_ttl_partial_flow"
    )
    assert await runner.drive(flow_id) == "terminal"

    await _expire_first_item_result(wf_conn, wf_schema, source)
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= 1
    join_result = await wf_conn.fetchval(
        f'SELECT result FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.join'",
        source,
    )
    assert join_result is not None, "the join result is retained"

    try:
        read = await read_map_aggregate(wf_pool, wf_sql, flow_id, source)
    except WorkflowResultDetailUnavailableError:
        return  # fail-closed is honest: the item detail rows are incomplete
    assert read.children == n, "a partial collect is never reported as the whole map"
    assert read.value == [{"risk": i} for i in range(n)]


async def test_map_aggregate_fails_closed_when_partial_item_and_join_results_expire(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """One item result expired while other item results and the succeeded
    join row survive, and the join's result has also expired to NULL: the
    surviving subset is incomplete and the join cannot supply the collect,
    so the read fails closed instead of reporting the surviving items as the
    whole map."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    n = 3
    flow_id, runner, source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_join_ttl_partial_join_gone_flow"
    )
    assert await runner.drive(flow_id) == "terminal"

    await _expire_first_item_result(wf_conn, wf_schema, source)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET result_expires_at = now() - interval '1 second' "
        "WHERE parent_id = $1::uuid AND status = 'succeeded' AND step_key LIKE '%.join'",
        source,
    )
    assert await sweep_expired_results(wf_conn, schema=wf_schema) >= 2
    join_result = await wf_conn.fetchval(
        f'SELECT result FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.join'",
        source,
    )
    assert join_result is None, "the join result expired"
    surviving = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1::uuid AND step_key LIKE '%.item%' AND result IS NOT NULL",
        source,
    )
    assert surviving == n - 1, "the surviving item results are a partial collect"

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(wf_pool, wf_sql, flow_id, source)

    assert exc_info.value.step_key == "fetch.join"
    assert "expired" in exc_info.value.reason
    assert "incomplete" in exc_info.value.reason
    assert "seeded" not in exc_info.value.reason


class _FakeConn:
    """A connection double serving one canned result-row list.

    The declared-aggregate resolution is a cold registry miss (fetchval
    → None), so an explicit-fn caller never touches it and the no-fn
    caller reads the raw rows: the doors the fake needs, nothing more.
    """

    def __init__(
        self, rows: list[dict[str, Any]], on_fetch: Callable[[], None] | None = None
    ) -> None:
        self._rows = rows
        self._on_fetch = on_fetch

    async def fetch(self, _sql: str, *_args: object) -> list[dict[str, Any]]:
        if self._on_fetch is not None:
            self._on_fetch()
        return self._rows

    async def fetchval(self, _sql: str, *_args: object) -> None:
        return None


class _FakeAcquire:
    """The acquire context manager ``async with pool.acquire()`` unwraps."""

    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _FakePool:
    """A CheckoutPool double handing back the canned connection."""

    def __init__(
        self, rows: list[dict[str, Any]], on_fetch: Callable[[], None] | None = None
    ) -> None:
        self._conn = _FakeConn(rows, on_fetch)

    def acquire(self) -> _FakeAcquire:
        return _FakeAcquire(self._conn)


class _ScriptedClock:
    """A ``time.perf_counter`` double answering a scripted reading list.

    The readings are milliseconds of clock time; each call pops the next
    one (converted to seconds, perf_counter's unit). A call past the
    script is a loud IndexError, not a silent zero.
    """

    def __init__(self, readings_ms: list[float]) -> None:
        self._readings_ms = list(readings_ms)

    def perf_counter(self) -> float:
        return self._readings_ms.pop(0) / 1000

    def elapse(self, milliseconds: float) -> None:
        """Advance every remaining reading without adding a clock call."""
        self._readings_ms = [reading + milliseconds for reading in self._readings_ms]


_FAKE_SQL = WorkflowSql.build("taskq_test")
_FAKE_FLOW_ID = JobId(UUID("aaaaaaaa-bbbb-cccc-dddd-000000000001"))
_FAKE_SOURCE_ID = JobId(UUID("aaaaaaaa-bbbb-cccc-dddd-000000000002"))


async def test_read_map_aggregate_times_the_elapsed_read_excluding_the_fn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``read_ms`` is the ELAPSED read (the DB fetch, the item/join row
    filtering, and the envelope decode) and ``fn_ms`` the user fn's own
    slice. The rejected variant reported raw ``perf_counter`` uptime (the
    process's whole lifetime) as ``read_ms``; the scripted clock's
    readings are pinned so that variant reds and the elapsed math greens
    exactly, with zero wall-clock time passing."""
    rows = [
        {"step_key": "fetch.item", "result": json.dumps({"value": {"risk": i}})} for i in range(3)
    ]
    # The fetch adds 31.25ms, the base script spends another 31.25ms
    # before decoding, three decode calls add 15.625ms each, and the fn
    # takes 125ms. All readings are binary-exact, so the pinned
    # differences carry no float dust.
    clock = _ScriptedClock([1000.0, 1031.25, 1031.25, 1156.25])
    monkeypatch.setattr("taskq.workflows._progress_read.time", clock, raising=True)

    real_loads = meteorjson.loads

    def decode_with_elapsed_cost(raw: Any) -> Any:
        clock.elapse(15.625)
        return real_loads(raw)

    monkeypatch.setattr(meteorjson, "loads", decode_with_elapsed_cost)

    read = await read_map_aggregate(
        _FakePool(rows, on_fetch=lambda: clock.elapse(31.25)),
        _FAKE_SQL,
        _FAKE_FLOW_ID,
        _FAKE_SOURCE_ID,
        fn=lambda _rows: len(_rows),
    )

    assert isinstance(read, AggregateRead)
    assert read.read_ms == 109.375
    assert read.fn_ms == 125.0
    assert read.children == 3
    assert read.value == 3


async def test_read_map_aggregate_handles_already_decoded_jsonb_results() -> None:
    """A connection JSONB codec may hand ``r['result']`` back already
    decoded (a dict, not a string), or as raw JSON bytes/bytearray.
    Both one-key and three-key bounded-collect envelopes unwrap through
    the canonical result decoder."""
    rows = [
        {"id": "row-1", "step_key": "fetch.item", "result": json.dumps({"value": {"risk": 1}})},
        {"id": "row-2", "step_key": "fetch.item", "result": {"value": {"risk": 2}}},
        {
            "id": "row-3",
            "step_key": "fetch.item",
            "result": json.dumps(
                {
                    "value": [{"risk": 3}],
                    "__truncated__": 2,
                    "detail_home": "parent_rows",
                }
            ).encode("utf-8"),
        },
        {
            "id": "row-4",
            "step_key": "fetch.item",
            "result": bytearray(json.dumps({"value": {"risk": 4}}).encode("utf-8")),
        },
    ]

    read = await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert read.children == 4
    assert read.value == [{"risk": 1}, {"risk": 2}, [{"risk": 3}], {"risk": 4}]
    assert read.fn_ms == 0.0


@pytest.mark.parametrize("bad_result", ["[1, 2, 3]", "42", [1, 2, 3]])
async def test_read_map_aggregate_refuses_non_object_result_with_typed_error(
    bad_result: object,
) -> None:
    """A non-object child result raises WorkflowResultDetailUnavailableError
    (from canonical decode_result) rather than an assertion or attribute error."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    rows = [{"id": "bad-row-id", "step_key": "fetch.item", "result": bad_result}]

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert exc_info.value.node_id == "bad-row-id"
    assert exc_info.value.step_key == "fetch.item"


def _join_row(result: object, *, fork_seeded: bool | None = False) -> dict[str, Any]:
    """One canned join row for the lone-join regressions.

    ``fork_seeded=None`` omits the column entirely: a unit double without
    the marker must read as a NON-seeded join, never a KeyError.
    """

    row: dict[str, Any] = {
        "id": "join-row-id",
        "step_key": "fetch.join",
        "status": "succeeded",
        "result": result,
    }
    if fork_seeded is not None:
        row["fork_seeded"] = fork_seeded
    return row


@pytest.mark.parametrize(
    ("join_result", "expected"),
    [
        (json.dumps({"value": [{"risk": 0}, {"risk": 1}]}), [{"risk": 0}, {"risk": 1}]),
        # the empty list IS the genuinely empty map's shape — still decoded
        (json.dumps({"value": []}), []),
        # an already-decoded codec face (a connection jsonb codec's dict)
        ({"value": [{"risk": 7}]}, [{"risk": 7}]),
    ],
)
async def test_lone_non_seeded_join_row_decodes_its_full_collect(
    join_result: object, expected: list[object]
) -> None:
    """A lone NON-seeded join row is the aggregate input when item rows are
    absent (per-row retention swept them before the later-finishing join):
    its full collected list decodes and ``children`` counts the list. Never
    a plausible empty map unless the list itself is empty."""

    read = await read_map_aggregate(
        _FakePool([_join_row(join_result)]), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID
    )

    assert read.children == len(expected)
    assert read.value == expected
    assert read.fn_ms == 0.0


@pytest.mark.parametrize(
    ("join_result", "reason_fragment"),
    [
        (None, "expired"),
        (
            json.dumps({"value": [{"risk": 0}], "__truncated__": 2, "detail_home": "parent_rows"}),
            "truncated",
        ),
        (json.dumps({"value": {"risk": 0}}), "not a list"),
    ],
)
async def test_lone_non_seeded_join_row_fails_closed(
    join_result: object, reason_fragment: str
) -> None:
    """A lone NON-seeded join row whose result is missing, truncated, or not
    a list fails closed with the typed error — never a plausible empty map.
    The reason describes the join honestly (it is not a seeded fork join)."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(
            _FakePool([_join_row(join_result)]), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID
        )

    assert exc_info.value.node_id == "join-row-id"
    assert exc_info.value.step_key == "fetch.join"
    assert reason_fragment in exc_info.value.reason
    assert "seeded" not in exc_info.value.reason


async def test_lone_join_row_without_the_seeded_column_fails_closed_not_key_error() -> None:
    """A row double omitting the ``fork_seeded`` column reads as a NON-seeded
    join: the missing result fails closed with the typed error, never a
    KeyError on the absent column."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(
            _FakePool([_join_row(None, fork_seeded=None)]),
            _FAKE_SQL,
            _FAKE_FLOW_ID,
            _FAKE_SOURCE_ID,
        )

    assert exc_info.value.node_id == "join-row-id"
    assert exc_info.value.step_key == "fetch.join"


async def test_lone_seeded_join_row_failure_reason_stays_seeded() -> None:
    """The seeded join's fail-closed contract is unchanged: a missing result
    still names the join as SEEDED in the reason."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(
            _FakePool([_join_row(None, fork_seeded=True)]),
            _FAKE_SQL,
            _FAKE_FLOW_ID,
            _FAKE_SOURCE_ID,
        )

    assert "seeded map join" in exc_info.value.reason


async def test_partial_item_detail_uses_the_complete_join_collect() -> None:
    """When the child-results query flags a succeeded item result missing,
    the surviving item rows are not the whole map: the succeeded join's full
    collect is the aggregate input."""
    rows = [
        {
            "id": "item-row-id",
            "step_key": "fetch.item",
            "result": json.dumps({"value": {"risk": 0}}),
            "item_detail_incomplete": True,
        },
        _join_row(json.dumps({"value": [{"risk": 0}, {"risk": 1}, {"risk": 2}]}))
        | {"item_detail_incomplete": True},
    ]

    read = await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert read.children == 3
    assert read.value == [{"risk": 0}, {"risk": 1}, {"risk": 2}]


@pytest.mark.parametrize(
    ("join_result", "reason_fragment"),
    [
        (None, "expired"),
        (
            json.dumps({"value": [{"risk": 0}], "__truncated__": 2, "detail_home": "parent_rows"}),
            "truncated",
        ),
    ],
)
async def test_partial_item_detail_fails_closed_when_the_join_cannot_supply_the_collect(
    join_result: object, reason_fragment: str
) -> None:
    """A partial item set plus an unavailable join (expired or truncated)
    fails closed with the typed error naming the join — never the surviving
    subset as if it were the whole map."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    rows = [
        {
            "id": "item-row-id",
            "step_key": "fetch.item",
            "result": json.dumps({"value": {"risk": 0}}),
            "item_detail_incomplete": True,
        },
        _join_row(join_result) | {"item_detail_incomplete": True},
    ]

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert exc_info.value.node_id == "join-row-id"
    assert exc_info.value.step_key == "fetch.join"
    assert reason_fragment in exc_info.value.reason
    assert "incomplete" in exc_info.value.reason
    assert "seeded" not in exc_info.value.reason


async def test_incomplete_item_detail_without_a_succeeded_join_fails_closed() -> None:
    """Incomplete item detail with no succeeded join row fails closed rather
    than returning the surviving item subset."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    rows = [
        {
            "id": "item-row-id",
            "step_key": "fetch.item",
            "result": json.dumps({"value": {"risk": 0}}),
            "item_detail_incomplete": True,
        }
    ]

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert exc_info.value.node_id == "item-row-id"
    assert exc_info.value.step_key == "fetch.item"
    assert "no succeeded join" in exc_info.value.reason


async def test_incomplete_item_detail_with_only_the_evidence_row_fails_closed() -> None:
    """A zero child result that carries only the incomplete evidence row
    fails closed instead of returning an empty aggregate."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    rows = [
        {
            "id": _FAKE_SOURCE_ID,
            "step_key": "fetch.item",
            "result": None,
            "fork_seeded": False,
            "item_detail_incomplete": True,
        }
    ]

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert exc_info.value.node_id == _FAKE_SOURCE_ID
    assert exc_info.value.step_key == "fetch.item"
    assert "no succeeded join" in exc_info.value.reason


async def test_incomplete_item_detail_with_multiple_succeeded_joins_fails_closed() -> None:
    """Incomplete item detail with more than one succeeded join row fails
    closed because no single join row supplies the full collect."""
    from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError

    rows = [
        {
            "id": "item-row-id",
            "step_key": "fetch.item",
            "result": json.dumps({"value": {"risk": 0}}),
            "item_detail_incomplete": True,
        },
        {
            "id": "join-row-one",
            "step_key": "fetch.join",
            "status": "succeeded",
            "result": json.dumps({"value": [{"risk": 0}, {"risk": 1}]}),
            "fork_seeded": False,
        },
        {
            "id": "join-row-two",
            "step_key": "fetch.join",
            "status": "succeeded",
            "result": json.dumps({"value": [{"risk": 0}, {"risk": 1}]}),
            "fork_seeded": False,
        },
    ]

    with pytest.raises(WorkflowResultDetailUnavailableError) as exc_info:
        await read_map_aggregate(_FakePool(rows), _FAKE_SQL, _FAKE_FLOW_ID, _FAKE_SOURCE_ID)

    assert exc_info.value.node_id == "join-row-one"
    assert exc_info.value.step_key == "fetch.join"
    assert "multiple succeeded joins" in exc_info.value.reason


async def test_read_map_aggregate_orders_child_results_deterministically_by_id(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """``read_map_aggregate`` passes child results to ``fn`` in deterministic
    ``ORDER BY id`` order (matching join order) even when rows are inserted in
    reverse id order."""
    flow_id = UUID("01900000-0000-7000-8000-000000000100")
    source_id = UUID("01900000-0000-7000-8000-000000000101")
    child_ids = [
        UUID("01900000-0000-7000-8000-000000000201"),
        UUID("01900000-0000-7000-8000-000000000202"),
        UUID("01900000-0000-7000-8000-000000000203"),
    ]
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "'{}'::jsonb, $2)",
        flow_id,
        str(flow_id),
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'succeeded', 'fetch', "
        "$2::jsonb, $3)",
        source_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    # Insert children in reverse id order and update the middle row last so
    # heap/ctid order differs from id order.
    for label, cid in reversed(list(zip(["first", "second", "third"], child_ids, strict=True))):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
            "retry_kind, status, step_key, parent_id, result, metadata, fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'succeeded', 'fetch.item', "
            "$2, $3::jsonb, $4::jsonb, $5)",
            cid,
            source_id,
            json.dumps({"value": label}),
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = $2::jsonb WHERE id = $1',
        child_ids[1],
        json.dumps({"value": "second"}),
    )

    read = await read_map_aggregate(
        wf_pool,
        wf_sql,
        JobId(flow_id),
        JobId(source_id),
        fn=lambda items: "|".join(str(x) for x in items),
    )

    assert read.children == 3
    assert read.value == "first|second|third"


async def test_gauge_cardinality_stays_workflow_dimensioned(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, progress_redlog: RedLog
) -> None:
    """DH5 on the BUILT surface: a per-child-labeled progress series is
    the rejected variant (a 200-child map would make 200 series — the
    metrics doctrine violated). The BUILT gauge's input groups by
    (workflow, state) — WORKFLOW-dimensioned; per-child progress lives in
    the ROWS (the map progress line / the display), read on demand."""
    from taskq.workflows._sql_status import (
        WORKFLOW_PROGRESS_SQL,  # pyright: ignore[reportPrivateImportUsage]
    )

    n = 12
    flow_id, runner, _source = await _map_flow(
        wf_schema, wf_pool, children=n, name="progress_gauge_flow"
    )
    _ = flow_id
    await runner.drive(flow_id)
    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    this_flow = {
        (r["workflow"], r["state"]) for r in rows if r["workflow"] == "progress_gauge_flow"
    }
    counterfactual = n  # the per-child-label variant's series count
    progress_redlog.red(
        "gauge_cardinality_stays_workflow_dimensioned",
        "the per-child-label counterfactual: one series per child "
        f"({counterfactual} series for this map)",
        {"built_series": len(this_flow), "counterfactual_series": counterfactual},
    )
    assert len(this_flow) < counterfactual, (
        "the gauge's series count grows with children — DH5's explosion"
    )
    # every series is (workflow, state) — never a node identity
    for _workflow, state in this_flow:
        assert state in (
            "running",
            "failed",
            "blocked",
            "complete",
            "cancelled",
            "pending",
        )


async def test_sunk_join_for_progress_warns_at_validate(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """W7 (DH8's build-phase obligation): a join whose only reader is the
    explorer's display — the SUNK join — warns at validate; the aggregate
    door is named in the warning."""
    from taskq.workflows.api._validate import validate_compiled

    app = WorkflowApp()

    async def fetch(ctx: StepContext, params: Ingest) -> list[int]:
        return [1, 2]

    async def item(ctx: StepContext, value: int) -> int:
        return value

    @app.workflow("progress_w7_flow")
    def w7_flow() -> Promise[object]:
        source = step(fetch, Ingest(doc_id="d1"), key="fetch")
        items = map_source(source, item)
        sink(items)  # the display-only reader, declared
        return build(source)

    compiled = app.get("progress_w7_flow")
    diagnostics = validate_compiled(compiled)
    w7 = [d for d in diagnostics if d.rule == "W7-join-for-progress"]
    assert w7, "the sunk join did not warn"
    assert "aggregate=" in w7[0].message
    _ = wf_pool, wf_schema


# ── the HTTP face (the SSE route — the thin mapping) ─────────────────────


@pytest.mark.integration
async def test_http_face_streams_display_then_progress(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool, wf_sql: WorkflowSql
) -> None:
    """The HTTP face: the route is REGISTERED on the admin router (the
    thin mapping — the import law's lazy import), and the WIRE SHAPE is
    the generator's, pinned here on the real pool: the ``display`` frame
    first (ledger-derived), the ``progress`` frames in seq order with
    ``id:`` the seq (the browser EventSource reconnect contract)."""
    app = WorkflowApp()

    async def work(ctx: StepContext, params: Ingest) -> dict[str, object]:
        await ctx.progress(40, "part one", None)
        await ctx.progress(100, "part two", None)
        return {"ok": True}

    @app.workflow("progress_http_flow")
    def progress_http_flow() -> Promise[object]:
        return build(step(work, Ingest(doc_id="d1"), key="work"))

    runner = FlowRunner(app.get("progress_http_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await runner.drive(flow_id)

    # the route is registered (the thin mapping's existence — the admin
    # router carries the stream; the mapping is lazy per the import law).
    from fastapi import FastAPI

    from taskq.web.admin import create_router

    bundle = create_router(
        wf_pool,
        schema=wf_schema,
        auth_dependency=lambda: None,  # the test mount: no auth
    )
    fast_app = FastAPI()
    paths = {getattr(r, "path", "") for r in bundle.router.routes}
    assert "/api/flow/{flow_id}/progress/stream" in paths, (
        "the admin router does not carry the workflow progress stream"
    )
    _ = fast_app

    # the generator's frames — the connect shape's law.
    from taskq.workflows._progress_read import progress_stream_generator

    stop = asyncio.Event()
    frames: list[tuple[str, str]] = []
    gen = progress_stream_generator(
        wf_pool, wf_sql, flow_id=flow_id, last_event_id=0, poll_s=0.05, stop=stop
    )
    async for frame in gen:
        frames.append((frame["event"], frame["id"]))
        if sum(1 for e, _ in frames if e == "progress") >= 2:
            stop.set()
    kinds = [e for e, _ in frames]
    assert kinds[0] == "display", "the connect shape: the display frame FIRST"
    assert "progress" in kinds, "the replayed tail rides as progress frames"
    ids = [int(i) for e, i in frames if e == "progress"]
    assert ids == sorted(ids), "the frames are not in seq order"

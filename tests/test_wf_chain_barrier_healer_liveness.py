# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated; every value is $N-bound.
"""Healer liveness pins for ``sweep_chain_barriers`` under steady arrivals.

``sweep_chain_barriers`` walks the armed population in ceiling-bounded cycles
(persisting ``cursor_a`` and ``cursor_b`` in ``wf_rootless_sweep_state``).
Closing each cycle once the snapshot ceiling is reached guarantees that every
still-armed barrier is revisited within ``ceil(armed_at_cycle_start / batch)``
passes, even while new barrier runs arrive continuously.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._barrier import sweep_chain_barriers
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration


def _document(flow_id: JobId) -> str:
    return json.dumps({"flow_id": str(flow_id)})


async def _seed_flow(
    conn: asyncpg.Connection,
    schema: str,
    *,
    root: str,
    source: str,
    leaf: str,
) -> tuple[JobId, JobId]:
    """Seed one armed barrier and the rows that decide its disposition.

    ``source="succeeded"`` + ``leaf="running"`` leaves the barrier undecidable
    (its chain is still draining); flipping the leaf to a terminal status is
    the crash window — the last leaf committed in tx1 and the releasing tx2
    never ran. Returns the barrier id and the leaf id.
    """
    flow, source_id, leaf_id, barrier_id = new_uuid(), new_uuid(), new_uuid(), new_uuid()
    meta = _document(flow)
    for row_id, status, step_key, map_index in (
        (flow, root, "__flow__", None),
        (source_id, source, "src", None),
        (leaf_id, leaf, "leaf", 0),
    ):
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
            "max_attempts, retry_kind, step_key, map_index, metadata, fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', $2, 3, 'transient', $3, $4, $5::jsonb, $6)",
            row_id,
            status,
            step_key,
            map_index,
            meta,
            str(flow),
        )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, deps_pending, metadata, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 'pending', 3, 'transient', "
        "'src.barrier', 1, $2::jsonb, $3)",
        barrier_id,
        json.dumps(
            {
                "flow_id": str(flow),
                "blocking_reason": "chain_barrier",
                "wf_barrier_source": "src",
                "wf_barrier_steps": ["leaf"],
            }
        ),
        str(flow),
    )
    return JobId(barrier_id), JobId(leaf_id)


async def _barrier_row(conn: asyncpg.Connection, schema: str, barrier_id: JobId) -> dict[str, Any]:
    raw = await conn.fetchrow(
        f'SELECT deps_pending, metadata FROM "{schema}".jobs WHERE id = $1', barrier_id
    )
    assert raw is not None
    metadata = raw["metadata"]
    return {
        "deps_pending": int(raw["deps_pending"]),
        "metadata": json.loads(metadata) if isinstance(metadata, str) else dict(metadata),
    }


async def _fire_count(conn: asyncpg.Connection, schema: str, barrier_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_join_fire WHERE join_job_id = $1',
            barrier_id,
        )
    )


async def _arrivals(conn: asyncpg.Connection, schema: str, count: int) -> Sequence[JobId]:
    """*count* more barrier runs created above the walk's cursor: each is born
    armed with its chain still draining, exactly as any new run is."""
    seeded: list[JobId] = []
    for _ in range(count):
        barrier_id, _ = await _seed_flow(
            conn, schema, root="running", source="succeeded", leaf="running"
        )
        seeded.append(barrier_id)
    return seeded


async def test_the_healer_heals_a_crash_window_once_arrivals_stop(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
) -> None:
    """The control: with no new arrivals, the rewind runs and the crash window
    is healed — so the seeding and the settle path are sound."""
    wsql = render_workflow_sql(wf_schema)
    barrier_id, leaf_id = await _seed_flow(
        wf_conn, wf_schema, root="running", source="succeeded", leaf="running"
    )
    assert (await sweep_chain_barriers(wf_conn, wsql, batch_size=1)).released == 0
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = clock_timestamp() WHERE id = $1',
        leaf_id,
        "succeeded",
    )
    for _ in range(3):
        settled = await sweep_chain_barriers(wf_conn, wsql, batch_size=1)
        if settled.released:
            break
    row = await _barrier_row(wf_conn, wf_schema, barrier_id)
    assert row["deps_pending"] == 0
    assert "blocking_reason" not in row["metadata"]
    assert await _fire_count(wf_conn, wf_schema, barrier_id) == 1


@pytest.mark.parametrize("batch", [1, 100])
async def test_a_steady_arrival_of_barrier_runs_starves_the_crash_window(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_conn: asyncpg.Connection,
    batch: int,
) -> None:
    """One new barrier run per healer pass — a live estate — must not stop the
    walk from coming back around to a crash window it has already passed.

    The walk's rewind fires only on a pass whose scan above the cursor is
    EMPTY. A pass that finds even one freshly-armed barrier above the cursor
    advances the cursor past it and never rewinds, so a barrier the walk
    visited while its chain was still draining is never revisited: the run's
    downstream stays blocked (root 'running') for as long as the estate keeps
    creating runs.
    """
    wsql = render_workflow_sql(wf_schema)
    barrier_id, leaf_id = await _seed_flow(
        wf_conn, wf_schema, root="running", source="succeeded", leaf="running"
    )
    # The walk visits the barrier while its chain still drains: armed, passed.
    assert (await sweep_chain_barriers(wf_conn, wsql, batch_size=batch)).released == 0
    # The crash window: the last leaf terminalizes with no releasing tx2.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2, finished_at = clock_timestamp() WHERE id = $1',
        leaf_id,
        "succeeded",
    )

    passes = 4
    for _ in range(passes):
        await _arrivals(wf_conn, wf_schema, 1)
        await sweep_chain_barriers(wf_conn, wsql, batch_size=batch)

    row = await _barrier_row(wf_conn, wf_schema, barrier_id)
    cursor = await wf_conn.fetchval(
        f'SELECT cursor_a FROM "{wf_schema}".wf_rootless_sweep_state '
        "WHERE arm = 'wf_chain_barrier'"
    )
    assert row["deps_pending"] == 0, (
        f"a decidable crash-window barrier was never revisited: {passes} healer "
        f"passes with one new barrier arriving per pass left it armed "
        f"(deps_pending={row['deps_pending']}, "
        f"blocking_reason={row['metadata'].get('blocking_reason')!r}, "
        f"cursor={cursor!r}). The walk rewinds only on a pass that finds NO "
        "armed barrier above its cursor, so any steady arrival keeps the "
        "cursor from wrapping and the crash window is never healed."
    )
    assert await _fire_count(wf_conn, wf_schema, barrier_id) == 1

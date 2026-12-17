# ruff: noqa: S608,ASYNC109  # Why: the schema is the settings-validated identifier and every data value is $-bound; the transparent observer mirrors asyncpg's native fetchval(timeout=...) surface.
"""Private two-process worker entry for the real emit-saturation proof.

This module also OWNS the small synthetic source/leaf/probe declarations and
their minimal durable gates: a keyset-paged record stream whose leaves wait on
a real PostgreSQL release row.  Every table, queue, actor, and record below is
synthetic and hermetic to this suite; no external provider, network, or private
data participates.

The production bootstrap and native asyncpg connections remain in use.  A
narrow method observer records each actual ``EMIT_IN_FLIGHT_SQL`` read in its
own committed witness row; it does not replace a pool, result, claim, or
transaction.  The independent witness insert survives a subsequent emit
rollback, so refused locked admissions cannot disappear from the evidence.

``SECOND_CHUNK_PAUSE_ENV`` is this module's other test-owned instrument: set,
it holds a drain's second chunk open between committed chunks so the
kill-window controls can SIGKILL the process parked there.  Unset, nothing is
installed.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import faulthandler
import json
import os
import signal
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import TYPE_CHECKING, Any, Final, cast

import asyncpg
from pydantic import BaseModel

from taskq import JobContext, actor
from taskq._ids import new_uuid
from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit
from taskq.workflows import (
    DONE,
    Chain,
    EmitBackpressure,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
)

if TYPE_CHECKING:
    from taskq.backend._protocol import JobId
    from taskq.workflows._emit import EmitWakeResult
    from taskq.workflows._sql import WorkflowSql

FLOW_NAME: Final = "emit_saturation_stream"
SOURCE_QUEUE: Final = "emit_saturation_source"
LEAF_QUEUE: Final = "emit_saturation_record"
SIBLING_QUEUE: Final = "emit_saturation_sibling"
PAGE_WIDTH: Final = 2
RECORD_COUNT: Final = 4

_SOURCE_ACTOR: Final = "emit_saturation_source_worker"
_LEAF_ACTOR: Final = "emit_saturation_record_worker"


def _scenario_name() -> str:
    scenario = os.environ.get("EMIT_SATURATION_SCENARIO")
    if not scenario:
        raise RuntimeError("EMIT_SATURATION_SCENARIO must name this local scenario")
    return scenario


def gate_channel(schema: str) -> str:
    """Real cross-process cooperative release channel for the local scenario."""
    return f"emit_saturation_gate_{schema}"


async def write_record(ctx: StepContext, item: dict[str, object]) -> str:
    """Wait on a real PostgreSQL gate, then durably apply exactly one record."""
    record_id = item["record_id"]
    if not isinstance(record_id, str):
        raise TypeError("record_id must be text")
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    scenario = _scenario_name()
    # One native session per leaf body: the leaf-run witness, the gate's
    # LISTEN, and the applied record all ride it; it closes in the finally.
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    released = asyncio.Event()

    def notice(*_args: object) -> None:
        released.set()

    try:
        await conn.execute(
            f'INSERT INTO "{schema}".emit_saturation_leaf_runs '
            "(scenario, flow_id, job_id, map_index, record_id, pid, attempt) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            scenario,
            ctx.flow_id,
            ctx.job_id,
            ctx.map_index,
            record_id,
            os.getpid(),
            ctx.attempt,
        )
        await ctx.progress(10, "record waiting", {"record_id": record_id})

        # NOTIFY is only an accelerator; each wakeup also reads the durable
        # release row (the durable row is the gate's authority).
        await conn.add_listener(gate_channel(schema), notice)
        while True:
            released.clear()
            released_at = await conn.fetchval(
                f'SELECT release_at FROM "{schema}".emit_saturation_control WHERE scenario = $1',
                scenario,
            )
            if released_at is not None:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(released.wait(), timeout=1.0)
        await conn.execute(
            f'INSERT INTO "{schema}".emit_saturation_records_applied '
            "(scenario, flow_id, job_id, record_id, content, applied_by_pid) "
            "VALUES ($1, $2, $3, $4, $5, $6)",
            scenario,
            ctx.flow_id,
            ctx.job_id,
            record_id,
            item["content"],
            os.getpid(),
        )
        await conn.execute(
            f'UPDATE "{schema}".emit_saturation_leaf_runs '
            "SET released_at = clock_timestamp(), body_returned_at = clock_timestamp() "
            "WHERE scenario = $1 AND job_id = $2",
            scenario,
            ctx.job_id,
        )
    finally:
        await conn.close()
    await ctx.progress(100, "record applied", {"record_id": record_id})
    return record_id


RECORD_CHAIN: Final = Chain(
    name="emit-saturation-record-work",
    start="write_record",
    steps={"write_record": Step(body=write_record, outcomes=str)},
    actor=_LEAF_ACTOR,
    queue=LEAF_QUEUE,
)


async def _fetch_page(
    conn: asyncpg.Connection, schema: str, scenario: str, cursor: str | None
) -> tuple[list[dict[str, object]], str | None]:
    """The synthetic keyset page read plus its scenario counters.

    The cursor token is the NEXT ordinal to fetch (inclusive): the first
    page's token names the first unseen ordinal, so a resumed page
    re-reads exactly the parked page's records. ``next_cursor`` is
    ``None`` exactly when no records remain after this page, so a
    fully-consumed set terminates without an empty fetch."""
    after = int(cursor) if cursor is not None else 0
    rows = await conn.fetch(
        f'SELECT ordinal, record_id, content FROM "{schema}".emit_saturation_records '
        "WHERE scenario_id = $1 AND ordinal >= $2 ORDER BY ordinal LIMIT $3",
        scenario,
        after,
        PAGE_WIDTH,
    )
    page = [dict(row) for row in rows]
    last = int(page[-1]["ordinal"]) if page else after - 1
    remaining = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".emit_saturation_records WHERE scenario_id = $1 AND ordinal > $2',
        scenario,
        last,
    )
    next_cursor = str(last + 1) if page and int(remaining or 0) > 0 else None
    await conn.execute(
        f'UPDATE "{schema}".emit_saturation_provider_scenario '
        "SET fetch_calls = fetch_calls + 1, pages_returned = pages_returned + 1, "
        "records_returned = records_returned + $2 "
        "WHERE scenario_id = $1",
        scenario,
        len(page),
    )
    return page, next_cursor


async def stream_pages(ctx: StepContext) -> None:
    """Re-drive only the uncommitted page after slot-free parking."""
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    scenario = _scenario_name()
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        entry_id = await conn.fetchval(
            f'INSERT INTO "{schema}".emit_saturation_source_entries '
            "(scenario, flow_id, job_id, pid, logical_attempt, claim_epoch) "
            "VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
            scenario,
            ctx.flow_id,
            ctx.job_id,
            os.getpid(),
            ctx.attempt,
            ctx.claim_epoch,
        )
        checkpoint = await ctx.cursor()
        raw_cursor = checkpoint.get("next_cursor")
        cursor = raw_cursor if isinstance(raw_cursor, str) else None
        while True:
            page, next_cursor = await _fetch_page(conn, schema, scenario, cursor)
            await conn.execute(
                f'INSERT INTO "{schema}".emit_saturation_fetches '
                "(scenario, source_entry_id, cursor_in, cursor_out, record_ids) "
                "VALUES ($1, $2, $3, $4, $5::jsonb)",
                scenario,
                entry_id,
                cursor,
                next_cursor,
                json.dumps([str(row["record_id"]) for row in page]),
            )
            if not page:
                break
            children = [
                chain_start(
                    RECORD_CHAIN,
                    {"record_id": row["record_id"], "content": row["content"]},
                    map_index=int(row["ordinal"]),
                    trace_id=f"record:{row['record_id']}",
                )
                for row in page
            ]
            await ctx.emit_batch(
                children,
                cursor={"next_cursor": next_cursor},
                backpressure_timeout_s=30.0,
            )
            await ctx.progress(
                50,
                "page emitted",
                {"records": len(page), "logical_attempt": ctx.attempt},
            )
            if next_cursor is None:
                break
            cursor = next_cursor
        await conn.execute(
            f'UPDATE "{schema}".emit_saturation_source_entries '
            "SET body_returned_at = clock_timestamp() WHERE id = $1",
            entry_id,
        )
    finally:
        await conn.close()


emit_saturation_app: Final = WorkflowApp()


# The worker subprocesses resolve these flows through this module's registry;
# a WorkflowApp local to the test process would be invisible to them.
class SaturationOutcome(enum.Enum):
    OK = "ok"


_CHILD_SLOT_HOLD_S: Final = 3.0

#: Each source emits exactly these pages. Readiness predicates derive the
#: expected child set from the same constants so the declarations and their
#: controls cannot drift apart.
KILL_RECOVERY_PAGES: Final = ((0, 1), (2,))
PARK_RECOVERY_PAGES: Final = ((0,), (1,))


async def _hold_kill_recovery_child_slot(ctx: StepContext, item: object) -> SaturationOutcome:
    del item
    # Page-0 children hold the bound so page 1 parks its source. The resumed
    # page-1 child then keeps the run live past the source terminal, exposing
    # the preserved awaited/succeeded ledger pair before the run can terminalize.
    if ctx.map_index is not None:
        await asyncio.sleep(_CHILD_SLOT_HOLD_S)
    return SaturationOutcome.OK


async def _emit_kill_recovery_pages(ctx: Any) -> None:
    cursor = await ctx.cursor()
    start_page = int(cursor.get("page", -1)) + 1
    for page in range(start_page, len(KILL_RECOVERY_PAGES)):
        await ctx.emit_batch(
            [
                chain_start(_KILL_RECOVERY_CHAIN, {"app_id": m}, map_index=m, trace_id=f"app-{m}")
                for m in KILL_RECOVERY_PAGES[page]
            ],
            cursor={"page": page},
        )


_KILL_RECOVERY_CHAIN: Final = Chain(
    name=f"kill-recovery-{new_uuid()}",
    start="screen",
    queue=SOURCE_QUEUE,
    steps={
        "screen": Step(
            body=_hold_kill_recovery_child_slot,
            outcomes=SaturationOutcome,
            route=Route({SaturationOutcome.OK: DONE}),
        )
    },
)


@emit_saturation_app.workflow(
    "emit_capacity_kill_recovery_flow", queue=SOURCE_QUEUE, max_in_flight=2
)
def emit_capacity_kill_recovery_flow() -> Promise[object]:
    return build(
        chain_source(
            _KILL_RECOVERY_CHAIN,
            _emit_kill_recovery_pages,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


async def _hold_park_recovery_child_slot(ctx: StepContext, item: object) -> SaturationOutcome:
    del item
    # Page-0 holds the bound so page 1 parks its source. The resumed page-1
    # child keeps the run live past the source terminal, exposing the preserved
    # awaited/succeeded ledger pair before the run can terminalize.
    if ctx.map_index is not None:
        await asyncio.sleep(_CHILD_SLOT_HOLD_S)
    return SaturationOutcome.OK


async def _emit_park_recovery_pages(ctx: Any) -> None:
    cursor = await ctx.cursor()
    start_page = int(cursor.get("page", -1)) + 1
    for page in range(start_page, len(PARK_RECOVERY_PAGES)):
        await ctx.emit_batch(
            [
                chain_start(_PARK_RECOVERY_CHAIN, {"app_id": m}, map_index=m, trace_id=f"app-{m}")
                for m in PARK_RECOVERY_PAGES[page]
            ],
            cursor={"page": page},
        )


_PARK_RECOVERY_CHAIN: Final = Chain(
    name=f"park-recovery-{new_uuid()}",
    start="screen",
    queue=SOURCE_QUEUE,
    steps={
        "screen": Step(
            body=_hold_park_recovery_child_slot,
            outcomes=SaturationOutcome,
            route=Route({SaturationOutcome.OK: DONE}),
        )
    },
)


@emit_saturation_app.workflow("emit_capacity_park_kill_flow", queue=SOURCE_QUEUE, max_in_flight=1)
def emit_capacity_park_kill_flow() -> Promise[object]:
    return build(
        chain_source(
            _PARK_RECOVERY_CHAIN,
            _emit_park_recovery_pages,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


# The mid-chunk source emits MID_CHUNK_ESTATE children. Seeded controls
# pre-stamp every child's gate row, so each promoted child completes without
# requesting capacity control. A child without a pre-stamped gate raises
# EmitBackpressure from a Chain step; only a chain_source may park, so the
# runner fails that step deterministically with EmitOutsideChainSourceError.
MID_CHUNK_ESTATE: Final = 400


async def _run_mid_chunk_child(ctx: StepContext, item: object) -> SaturationOutcome:
    del item
    # Seeded controls find their pre-stamped gate and return below. An A
    # without one stamps it autonomously before requesting capacity control.
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        inserted = await conn.fetchval(
            'INSERT INTO "'
            + os.environ["TASKQ_SCHEMA_NAME"]
            + '".emit_saturation_mid_chunk_child_gate (flow_id, map_index) VALUES ($1::uuid, $2) '
            "ON CONFLICT DO NOTHING RETURNING 1",
            str(ctx.flow_id),
            int(ctx.map_index if ctx.map_index is not None else 0),
        )
    finally:
        await conn.close()
    if inserted is None:
        # A pre-stamped gate lets this A complete without requesting a park.
        return SaturationOutcome.OK
    await asyncio.sleep(2.0)
    # An A without a pre-stamped gate requests backpressure with this flow's
    # own declared bound. The shared chain serves estates declaring different
    # bounds — mid_chunk_drain_flow 400, seeded_mid_chunk_drain_flow 800 — so a hard-coded
    # constant would drift the estate's declaration and the body's raise apart.
    declared = ctx._max_in_flight
    if declared is None:
        # The explicit unbounded declaration has no park bound to raise
        # with; fabricating one would be exactly the drift this body
        # refuses. Fail closed.
        raise RuntimeError(
            "the mid-chunk child estate's flow declared no max_in_flight; "
            "the park raise has no declared bound to present"
        )
    conn2 = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        outstanding = int(
            await conn2.fetchval(
                'SELECT count(*) FROM "'
                + os.environ["TASKQ_SCHEMA_NAME"]
                + "\".jobs WHERE (metadata->>'flow_id')::uuid = $1::uuid "
                "AND status IN ('pending', 'running')",
                str(ctx.flow_id),
            )
        )
    finally:
        await conn2.close()
    raise EmitBackpressure(
        page_width=1,
        bound=declared,  # this flow's own declared max_in_flight
        outstanding=outstanding,
    )


_MID_CHUNK_CHAIN: Final = Chain(
    name=f"mid-chunk-{new_uuid()}",
    start="spawn",
    queue=SOURCE_QUEUE,
    steps={
        "spawn": Step(
            body=_run_mid_chunk_child,
            outcomes=SaturationOutcome,
            route=Route({SaturationOutcome.OK: DONE}),
        )
    },
)


async def _emit_mid_chunk_children(ctx: Any) -> None:
    await ctx.emit_batch(
        [
            chain_start(_MID_CHUNK_CHAIN, {"app_id": i}, map_index=i, trace_id=f"mid-chunk-{i}")
            for i in range(MID_CHUNK_ESTATE)
        ],
        cursor={"page": 0},
    )


@emit_saturation_app.workflow(
    "mid_chunk_drain_flow", queue=SOURCE_QUEUE, max_in_flight=MID_CHUNK_ESTATE
)
def mid_chunk_drain_flow() -> Promise[object]:
    return build(
        chain_source(
            _MID_CHUNK_CHAIN,
            _emit_mid_chunk_children,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


async def _finish_seeded_mid_chunk_source(ctx: Any) -> None:
    """Terminalize after the seeded mid-chunk park rows have been installed."""
    del ctx


ROTATION_CEILING_ESTATE: Final = 600


# A one-slot child actor serialises the occupancy estate. Source parking and
# wake-up must make progress without requiring a slot on that actor.
OCCUPANCY_CHILD_QUEUE: Final = "emit_saturation_occupancy_child"


async def _hold_occupancy_child_slot(ctx: StepContext, item: object) -> SaturationOutcome:
    del item
    import asyncio as _aio

    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        hold = await conn.fetchval(
            'SELECT hold_s FROM "'
            + os.environ["TASKQ_SCHEMA_NAME"]
            + '".emit_saturation_occupancy_gate WHERE id = 1'
        )
    finally:
        await conn.close()
    if hold is not None:
        await _aio.sleep(float(hold))
    return SaturationOutcome.OK


_OCCUPANCY_CHAIN: Final = Chain(
    name=f"occupancy-{new_uuid()!s}",
    start="child",
    actor="emit_saturation_occupancy_child",
    queue=OCCUPANCY_CHILD_QUEUE,
    steps={
        "child": Step(
            body=_hold_occupancy_child_slot,
            outcomes=SaturationOutcome,
            route=Route({SaturationOutcome.OK: DONE}),
        )
    },
)


def _aio_monotonic() -> float:
    import time as _t

    return _t.monotonic()


async def _emit_occupancy_pages(ctx: Any) -> None:
    cursor = await ctx.cursor()
    start_page = int(cursor.get("page", -1)) + 1
    for page in range(start_page, 2):
        await ctx.emit_batch(
            [
                chain_start(
                    _OCCUPANCY_CHAIN,
                    {"app_id": page},
                    map_index=page,
                    trace_id=f"occupancy-app-{page}",
                )
            ],
            cursor={"page": page},
        )
        if page == 0:
            # Wait for the first child to hold its actor's only slot before
            # emitting page 1. The second admission then observes charge 1 and
            # parks the source without guessing at a dispatch delay.
            conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
            try:
                schema_name = os.environ["TASKQ_SCHEMA_NAME"]
                deadline = _aio_monotonic() + 60.0
                while _aio_monotonic() < deadline:
                    state = await conn.fetchval(
                        'SELECT status FROM "'
                        + schema_name
                        + "\".jobs WHERE (metadata->>'flow_id')::uuid = $1::uuid "
                        "AND step_key = 'child' AND map_index = 0",
                        ctx.flow_id,
                    )
                    if state == "running":
                        break
                    await asyncio.sleep(0.05)
            finally:
                await conn.close()


@emit_saturation_app.workflow("single_slot_occupancy_flow", queue=SOURCE_QUEUE, max_in_flight=1)
def single_slot_occupancy_flow() -> Promise[object]:
    return build(
        chain_source(
            _OCCUPANCY_CHAIN,
            _emit_occupancy_pages,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


async def _finish_rotation_ceiling_source(ctx: Any) -> None:
    """Terminalize after the 600 rotation-ceiling park rows are installed."""
    del ctx


@emit_saturation_app.workflow(
    "rotation_ceiling_drain_flow", queue=SOURCE_QUEUE, max_in_flight=ROTATION_CEILING_ESTATE * 2
)
def rotation_ceiling_drain_flow() -> Promise[object]:
    return build(
        chain_source(
            _MID_CHUNK_CHAIN,
            _finish_rotation_ceiling_source,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


@emit_saturation_app.workflow(
    "seeded_mid_chunk_drain_flow", queue=SOURCE_QUEUE, max_in_flight=MID_CHUNK_ESTATE * 2
)
def seeded_mid_chunk_drain_flow() -> Promise[object]:
    return build(
        chain_source(
            _MID_CHUNK_CHAIN,
            _finish_seeded_mid_chunk_source,
            key="source",
            actor=_SOURCE_ACTOR,
            max_attempts=2,
            queue=SOURCE_QUEUE,
        )
    )


@emit_saturation_app.workflow(FLOW_NAME, queue=SOURCE_QUEUE, max_in_flight=PAGE_WIDTH)
def emit_saturation_stream() -> Promise[object]:
    return build(
        chain_source(
            RECORD_CHAIN,
            stream_pages,
            key="source",
            actor=_SOURCE_ACTOR,
            queue=SOURCE_QUEUE,
            max_attempts=2,
        )
    )


class ProbePayload(BaseModel):
    scenario: str
    ordinal: int


async def _probe(payload: ProbePayload, ctx: JobContext[ProbePayload]) -> dict[str, int]:
    """Ordinary same-queue work, independent of leaf caps and source state."""
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        schema = os.environ["TASKQ_SCHEMA_NAME"]
        await conn.execute(
            f'INSERT INTO "{schema}".emit_saturation_probe_runs '
            "(scenario, ordinal, job_id, actor, queue, pid, attempt) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            payload.scenario,
            payload.ordinal,
            ctx.job_id,
            ctx.actor,
            ctx.queue,
            os.getpid(),
            ctx.attempt,
        )
    finally:
        await conn.close()
    return {"ordinal": payload.ordinal}


source_probe = actor(name="emit_saturation_source_probe", queue=SOURCE_QUEUE)(_probe)
leaf_probe = actor(name="emit_saturation_record_probe", queue=LEAF_QUEUE)(_probe)
sibling_probe = actor(name="emit_saturation_sibling_probe", queue=SIBLING_QUEUE)(_probe)


async def initialize_sample(
    pool: asyncpg.Pool,
    *,
    schema: str,
    scenario: str,
) -> None:
    """Initialize observer/control tables and the synthetic record scenario."""
    await pool.execute(
        f"""
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_control (
            scenario text PRIMARY KEY,
            release_at timestamptz,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_provider_scenario (
            scenario_id text PRIMARY KEY,
            record_count integer NOT NULL,
            fetch_calls integer NOT NULL DEFAULT 0,
            pages_returned integer NOT NULL DEFAULT 0,
            records_returned integer NOT NULL DEFAULT 0,
            fault_gates_tripped integer NOT NULL DEFAULT 0,
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_records (
            scenario_id text NOT NULL,
            ordinal integer NOT NULL,
            record_id text NOT NULL,
            content text NOT NULL,
            PRIMARY KEY (scenario_id, ordinal)
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_source_entries (
            id bigserial PRIMARY KEY,
            scenario text NOT NULL,
            flow_id uuid NOT NULL,
            job_id uuid NOT NULL,
            pid integer NOT NULL,
            logical_attempt integer NOT NULL,
            claim_epoch bigint NOT NULL,
            entered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            body_returned_at timestamptz
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_fetches (
            id bigserial PRIMARY KEY,
            scenario text NOT NULL,
            source_entry_id bigint NOT NULL,
            cursor_in text,
            cursor_out text,
            record_ids jsonb NOT NULL,
            fetched_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_leaf_runs (
            id bigserial PRIMARY KEY,
            scenario text NOT NULL,
            flow_id uuid NOT NULL,
            job_id uuid NOT NULL,
            map_index bigint NOT NULL,
            record_id text NOT NULL,
            pid integer NOT NULL,
            attempt integer NOT NULL,
            started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            released_at timestamptz,
            body_returned_at timestamptz,
            UNIQUE (scenario, job_id, attempt)
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_records_applied (
            scenario text NOT NULL,
            flow_id uuid NOT NULL,
            job_id uuid NOT NULL,
            record_id text NOT NULL,
            content text NOT NULL,
            applied_by_pid integer NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (scenario, flow_id, record_id)
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_probe_runs (
            scenario text NOT NULL,
            ordinal integer NOT NULL,
            job_id uuid NOT NULL,
            actor text NOT NULL,
            queue text NOT NULL,
            pid integer NOT NULL,
            attempt integer NOT NULL,
            occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (scenario, actor, ordinal)
        );
        CREATE TABLE IF NOT EXISTS "{schema}".emit_saturation_admission_reads (
            id bigserial PRIMARY KEY,
            scenario text NOT NULL,
            pid integer NOT NULL,
            flow_id uuid NOT NULL,
            source_id uuid NOT NULL,
            outstanding integer NOT NULL,
            source_status text NOT NULL,
            in_transaction boolean NOT NULL,
            occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """,
    )
    await pool.execute(
        f'INSERT INTO "{schema}".emit_saturation_control (scenario) VALUES ($1) '
        "ON CONFLICT (scenario) DO NOTHING",
        scenario,
    )
    await pool.execute(
        f'INSERT INTO "{schema}".emit_saturation_provider_scenario '
        "(scenario_id, record_count) VALUES ($1, $2) "
        "ON CONFLICT (scenario_id) DO UPDATE SET updated_at = clock_timestamp()",
        scenario,
        RECORD_COUNT,
    )
    await pool.execute(
        f'DELETE FROM "{schema}".emit_saturation_records WHERE scenario_id = $1',
        scenario,
    )
    await pool.execute(
        f'INSERT INTO "{schema}".emit_saturation_records (scenario_id, ordinal, record_id, content) '
        "SELECT $1, ordinal, 'record-' || ordinal, 'value-' || ordinal "
        "FROM generate_series(0, $2 - 1) AS ordinal",
        scenario,
        RECORD_COUNT,
    )


# ── The two-process worker entry ──────────────────────────────────────

_ORIGINAL_FETCHVAL: Callable[..., Awaitable[object]] = asyncpg.Connection.fetchval


# Why: this transparent observer mirrors the native asyncpg timeout parameter.
async def _observed_fetchval(
    conn: asyncpg.Connection,
    query: str,
    *args: object,
    column: int = 0,
    timeout: float | None = None,
) -> object:
    result = await _ORIGINAL_FETCHVAL(conn, query, *args, column=column, timeout=timeout)
    if (
        "Only the exact committed park representation is not executable work." in query
        and "AND id <> $2::uuid" in query
        and len(args) >= 2
    ):
        # The schema is validated by WorkerSettings before this process serves
        # work.  A separate native-bound read makes the admission's phase visible
        # even when the engine's enclosing emit transaction later rolls back.
        schema = os.environ["TASKQ_SCHEMA_NAME"]
        source_status = await _ORIGINAL_FETCHVAL(
            conn,
            f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # settings-validated identifier only
            args[1],
            column=0,
        )
        witness = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
        try:
            await witness.execute(
                f'INSERT INTO "{schema}".emit_saturation_admission_reads '  # settings-validated identifier only
                "(scenario, pid, flow_id, source_id, outstanding, source_status, in_transaction) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7)",
                os.environ["EMIT_SATURATION_SCENARIO"],
                os.getpid(),
                args[0],
                args[1],
                int(result or 0),
                source_status,
                conn.is_in_transaction(),
            )
        finally:
            await witness.close()
    return result


# ── The test-only second-chunk drain pause ────────────────────────────

SECOND_CHUNK_PAUSE_ENV: Final = "EMIT_SATURATION_CHUNK_PAUSE_S"
"""Seconds to hold a drain's second chunk open; unset installs no pause."""


class _SecondChunkPauseConnection:
    """Transparent connection proxy that reports each statement's completion."""

    def __init__(self, real: asyncpg.Connection, pool: _SecondChunkPausePool) -> None:
        self._real = real
        self._pool = pool

    async def execute(self, sql: str, *args: object) -> object:
        result = await self._real.execute(sql, *args)
        await self._pool.statement_executed(sql)
        return result

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


class _SecondChunkPausePool:
    """Pool proxy installed for ONE ``wake_emit_backpressure`` invocation.

    The drain opens one transaction per chunk, so the second execution of
    ``wsql.emit_admission_lock`` on an invocation IS its second chunk: the
    first chunk's ceiling wins are committed and the generation is still
    pending. The admission lock is the first lock each chunk takes, so
    pausing once it returns parks the drain in the exact state the kill
    window needs, holding only the flow's admission lock.
    """

    def __init__(self, real: asyncpg.Pool, admission_sql: str, pause_s: float) -> None:
        self._real = real
        self._admission_sql = admission_sql
        self._pause_s = pause_s
        self._admissions = 0

    @contextlib.asynccontextmanager
    async def acquire(
        self, *, timeout: float | None = None
    ) -> AsyncGenerator[_SecondChunkPauseConnection, None]:
        async with self._real.acquire(timeout=timeout) as conn:
            yield _SecondChunkPauseConnection(conn, self)

    async def statement_executed(self, sql: str) -> None:
        if sql != self._admission_sql:
            return
        self._admissions += 1
        if self._admissions == 2:
            await asyncio.sleep(self._pause_s)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


def _install_second_chunk_pause() -> None:
    """Pause a drain's second chunk for the kill-window controls, when asked.

    ``SECOND_CHUNK_PAUSE_ENV`` is this proof pod's own switch: unset (every
    other pod, and production) nothing is installed and the shipped drain
    runs untouched. When set, each drain invocation gets a fresh pool proxy so
    the counted chunks are that invocation's own; the pause is bounded by the
    named seconds, since the control's release is a SIGKILL.
    """
    raw = os.environ.get(SECOND_CHUNK_PAUSE_ENV)
    if not raw:
        return
    pause_s = float(raw)
    if pause_s <= 0:
        raise RuntimeError(f"{SECOND_CHUNK_PAUSE_ENV} must be a positive number of seconds")

    import taskq.workflows._emit as emit_module

    real_wake = emit_module.wake_emit_backpressure

    async def paused_wake(
        pool: asyncpg.Pool,
        wsql: WorkflowSql,
        *,
        flow_id: JobId,
        acquire_timeout: float | None = None,
    ) -> EmitWakeResult:
        return await real_wake(
            cast("asyncpg.Pool", _SecondChunkPausePool(pool, wsql.emit_admission_lock, pause_s)),
            wsql,
            flow_id=flow_id,
            acquire_timeout=acquire_timeout,
        )

    emit_module.wake_emit_backpressure = paused_wake


async def _run() -> int:
    # Instrument only in these owned proof subprocesses.  Production and every
    # other system worker retain the untouched method.
    asyncpg.Connection.fetchval = _observed_fetchval  # type: ignore[method-assign]  # Why: process-local transparent observation only.
    _install_second_chunk_pause()
    settings = WorkerSettings.load()
    # THE OPERATION CENSUS, logged PERIODICALLY by this proof pod: the counts
    # are cumulative, so the LAST census line in the pod's log is its
    # end-of-run census (within the cadence's tail). The lane's
    # pre-registered V reads the two pods' last snapshots from their worker
    # logs. Test-owned proof subprocesses only; production workers never
    # log the census.
    import structlog

    from taskq.workflows._emit import COUNTERS

    async def _census_logger() -> None:
        while True:
            await asyncio.sleep(10.0)
            structlog.get_logger("emit_saturation.census").warning(
                "emit-saturation-census",
                **{key: int(value) for key, value in COUNTERS.snapshot().items()},
            )

    census_task = asyncio.create_task(_census_logger())
    try:
        code = await _main(
            settings,
            actor_registry={
                "emit_saturation_source_probe": source_probe,
                "emit_saturation_record_probe": leaf_probe,
                "emit_saturation_sibling_probe": sibling_probe,
            },
        )
    finally:
        census_task.cancel()
        # The FINAL snapshot at return (the loop's own 10s cadence may
        # miss the tail's arms): the `final=True` field is the reader's
        # own discriminator — the control asserts this line EXISTS for
        # every pod and reads IT (never a periodic line) as the pod's
        # census.
        structlog.get_logger("emit_saturation.census").warning(
            "emit-saturation-census",
            final=True,
            **{key: int(value) for key, value in COUNTERS.snapshot().items()},
        )
    return code


if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    try:
        sys.exit(run_worker_to_exit(_run()))
    except KeyboardInterrupt:
        sys.exit(0)

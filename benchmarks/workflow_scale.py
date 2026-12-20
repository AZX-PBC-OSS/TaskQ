"""Human-run workflow scale benchmarks on real PostgreSQL.

Four independent modes measure the workflow engine at scale and can be run
together (``--mode all``, the default) or one at a time:

* ``dag``: static multi-stage DAG throughput and end-to-end latency. Each run
  sources a batch, fans it out through ``map_source`` with a declared read-side
  aggregate, joins, summarizes a decision, and finalizes.
* ``stream``: streaming chain throughput and backpressure. A paged
  ``chain_source`` emits records into a two-step typed-outcome chain under the
  workflow's ``max_in_flight`` bound and records the observed deferral count.
* ``rss``: a workflow with 50,000 map-child nodes (fifty sequential map
  stages of one thousand children) drained by a real in-process worker while
  the process samples its resident set. Reports peak RSS and the least-squares
  RSS slope in bytes per completed map child.
* ``review``: query counts for ``read_map_aggregate`` (declared aggregate and
  explicit function) and the ``RunReviewer`` read surfaces, plus JSON
  ``EXPLAIN (ANALYZE, BUFFERS)`` plan summaries for every data statement those
  calls execute.

Every mode provisions its own unique schema, uses a uniquely named container
with ownership labels and a dynamic host port when no ``--dsn`` is supplied,
records environment metadata in the output JSON, and tears down cleanly in
``finally`` on every exit path. By default, ``--smoke`` scales the workloads
down and writes a separate artifact so tracked canonical results stay
untouched; ``--out`` overrides that destination. ``--keep`` retains the
container and schema for debugging. Never wired into CI; this is a human-run
workload.

Run:
    uv run --no-sync python benchmarks/workflow_scale.py --smoke
    uv run --no-sync python benchmarks/workflow_scale.py --mode review
    uv run --no-sync python benchmarks/workflow_scale.py --mode all --dsn "$TASKQ_PG_DSN"
"""

from __future__ import annotations

import argparse
import asyncio
import enum
import gc
import json
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import asyncpg
from pydantic import BaseModel

sys.path.insert(0, str(Path(__file__).parent))

from bench_support import (  # pyright: ignore[reportMissingImports]  # Why: the sys.path bootstrap above is the benchmarks/ convention.
    ProvisionedPostgres,
    artifact_path,
    drop_schema,
    environment_metadata,
    read_rss_kib,
    slope_per_job,
    start_postgres_container,
    stop_postgres_container,
    unique_schema,
    wait_ready,
)
from tors_harness import ms_distribution  # pyright: ignore[reportMissingImports]  # Why: the sys.path bootstrap above is the benchmarks/ convention.

from taskq.migrate import apply_pending  # pyright: ignore[reportPrivateUsage]
from taskq.settings import WorkerSettings  # pyright: ignore[reportPrivateUsage]
from taskq.worker import worker_main_async  # pyright: ignore[reportPrivateUsage]
from taskq.workflows import (
    DONE,
    Chain,
    FlowRunner,
    Promise,
    Route,
    RunReviewer,
    Step,
    StepContext,
    StepTarget,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    map_source,
    read_map_aggregate,
    step,
)
from taskq.workflows._sql import WorkflowSql  # pyright: ignore[reportPrivateUsage]  # Why: read_map_aggregate takes the schema's rendered workflow SQL handle.

IMAGE = "postgres:18.6"
SERVER_FLAGS = ["-c", "max_connections=100", "-c", "shared_buffers=256MB"]

QUEUE = "default"
WORKER_CONCURRENCY = 4
WORKER_ENV: dict[str, str] = {
    "TASKQ_QUEUES": QUEUE,
    "TASKQ_MAX_CONCURRENCY": str(WORKER_CONCURRENCY),
    "TASKQ_HEALTH_ENABLED": "false",
    "TASKQ_SWEEP_INTERVAL": "1.0",
    "TASKQ_LEADER_LEASE": "5.0",
    "TASKQ_HEARTBEAT_INTERVAL": "0.5",
    "TASKQ_LOG_LEVEL": "error",
}

DAG_RUNS = 20
DAG_RUNS_SMOKE = 2
DAG_ITEMS = 20
DAG_ITEMS_SMOKE = 4

STREAM_RECORDS = 512
STREAM_RECORDS_SMOKE = 32
STREAM_PAGE_SIZE = 16
STREAM_MAX_IN_FLIGHT = STREAM_PAGE_SIZE

RSS_STAGES = 50
RSS_ITEMS_PER_STAGE = 1_000
RSS_ITEMS_PER_STAGE_SMOKE = 20
RSS_SAMPLE_TARGET = 20
RSS_SLOPE_BOUND_BYTES_PER_NODE = 2 * 1024  # 2 KiB per node, the backlog soak envelope.

REVIEW_ITEMS = 8
REVIEW_ITEMS_SMOKE = 3

RESULTS_DIR = Path(__file__).parent / "results"
RESULTS_NAME = "workflow-scale.json"

MODE_NAMES = ("dag", "stream", "rss", "review")

SCALE_DAG_WORKFLOW = "workflow_scale_dag"
SCALE_STREAM_WORKFLOW = "workflow_scale_stream"
SCALE_RSS_WORKFLOW = "workflow_scale_rss"


# ── Workflow payloads, bodies, and graphs ────────────────────────────────


class DagInput(BaseModel):
    """The static DAG run's input: the items to fan out through the map."""

    items: list[str]


class EnrichedItem(BaseModel):
    """One map child's typed result."""

    item: str
    length: int


class DagSummary(BaseModel):
    """The DAG's terminal summary."""

    count: int
    total_length: int


class RssInput(BaseModel):
    """The RSS soak workflow's scale parameters."""

    items_per_stage: int


class RssItem(BaseModel):
    """One RSS soak map child's result."""

    item: str
    length: int


class StreamInput(BaseModel):
    """The streaming run's input: how many records to emit and the page width."""

    records: int
    page_size: int


class _StreamOutcome(enum.Enum):
    OK = "ok"


def aggregate_enriched(results: list[object]) -> dict[str, int]:
    """Declared read-side aggregate over the DAG map's decoded child results."""
    total_length = 0
    for result in results:
        if isinstance(result, dict):
            typed_result = cast("dict[str, object]", result)
            length = typed_result.get("length", 0)
            if isinstance(length, int):
                total_length += length
    return {"count": len(results), "total_length": total_length}


async def collect_items(ctx: StepContext) -> list[str]:
    return DagInput.model_validate(ctx.input).items


async def enrich_item(ctx: StepContext, item: str) -> EnrichedItem:
    return EnrichedItem(item=item, length=len(item))


async def summarize_items(ctx: StepContext, items: list[EnrichedItem]) -> DagSummary:
    await ctx.record_decision("workflow_scale.summary", "computed", data={"count": len(items)})
    return DagSummary(
        count=len(items),
        total_length=sum(item.length for item in items),
    )


async def finalize_summary(ctx: StepContext, summary: DagSummary) -> DagSummary:
    return summary


async def _stream_ingest(ctx: StepContext, record: dict[str, object]) -> _StreamOutcome:
    del ctx, record
    return _StreamOutcome.OK


async def _stream_finish(ctx: StepContext, record: dict[str, object]) -> _StreamOutcome:
    del ctx, record
    return _StreamOutcome.OK


STREAM_CHAIN = Chain(
    name="workflow_scale_stream_chain",
    start="ingest",
    steps={
        "ingest": Step(
            body=_stream_ingest,
            outcomes=_StreamOutcome,
            route=Route({_StreamOutcome.OK: "finish"}),
        ),
        "finish": Step(
            body=_stream_finish,
            outcomes=_StreamOutcome,
            route=Route({_StreamOutcome.OK: DONE}),
        ),
    },
)


async def stream_source(ctx: StepContext) -> None:
    data = StreamInput.model_validate(ctx.input)
    pages = (data.records + data.page_size - 1) // data.page_size
    while True:
        cursor = await ctx.cursor()
        previous_page = cursor.get("page", -1)
        if not isinstance(previous_page, int):
            raise TypeError("stream cursor page must be an integer")
        page = previous_page + 1
        if page >= pages:
            return
        start = page * data.page_size
        stop = min(data.records, start + data.page_size)
        children = [
            chain_start(
                STREAM_CHAIN,
                {"record": index},
                map_index=index,
                trace_id=f"{ctx.flow_id}:{index}",
            )
            for index in range(start, stop)
        ]
        await ctx.emit_batch(children, cursor={"page": page})


@dataclass
class _RssState:
    """The RSS soak's completion counter and sampled (node, RSS KiB) points."""

    sample_every: int = 1
    completed: int = 0
    samples: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])

    def reset(self, *, sample_every: int) -> None:
        self.sample_every = sample_every
        self.completed = 0
        self.samples.clear()

    def record_completion(self) -> None:
        self.completed += 1
        if self.completed % self.sample_every == 0:
            self.samples.append((self.completed, read_rss_kib()))

    def finish(self) -> None:
        if not self.samples or self.samples[-1][0] != self.completed:
            self.samples.append((self.completed, read_rss_kib()))


# One benchmark process runs one soak at a time on one event loop; the map
# child bodies and the driver share this counter and sample list, reset per run.
_RSS_STATE = _RssState()


async def _rss_stage_items(ctx: StepContext) -> list[str]:
    data = RssInput.model_validate(ctx.input)
    stage = int(ctx.node_key.removeprefix("stage_").removesuffix("_source"))
    return [f"stage-{stage}-item-{index}" for index in range(data.items_per_stage)]


async def rss_first_source(ctx: StepContext) -> list[str]:
    return await _rss_stage_items(ctx)


async def rss_next_source(ctx: StepContext, _previous: list[RssItem]) -> list[str]:
    return await _rss_stage_items(ctx)


async def rss_enrich_item(ctx: StepContext, item: str) -> RssItem:
    del ctx
    _RSS_STATE.record_completion()
    return RssItem(item=item, length=len(item))


def _build_rss_flow() -> Promise[object]:
    previous: Promise[list[RssItem]] | None = None
    for stage in range(RSS_STAGES):
        source_key = f"stage_{stage}_source"
        if previous is None:
            source = step(rss_first_source, key=source_key)
        else:
            source = step(rss_next_source, previous, key=source_key)
        previous = map_source(source, rss_enrich_item)
    assert previous is not None
    return build(previous)


app = WorkflowApp(actor="wf")


@app.workflow(SCALE_DAG_WORKFLOW)
def _scale_dag_flow() -> Promise[object]:
    source = step(collect_items, key="collect")
    enriched = map_source(source, enrich_item, aggregate=aggregate_enriched)
    summarized = step(summarize_items, enriched, key="summarize")
    return build(step(finalize_summary, summarized, key="finalize"))


@app.workflow(SCALE_STREAM_WORKFLOW, max_in_flight=STREAM_MAX_IN_FLIGHT)
def _scale_stream_flow() -> Promise[object]:
    return build(chain_source(STREAM_CHAIN, stream_source, key="source", max_attempts=1))


@app.workflow(SCALE_RSS_WORKFLOW)
def _scale_rss_flow() -> Promise[object]:
    return _build_rss_flow()


# ── Measurement helpers ──────────────────────────────────────────────────


class _CountingTransaction:
    """Transaction proxy that includes its wire round trips in query counts."""

    def __init__(self, transaction: Any, statements: list[tuple[str, tuple[object, ...]]]) -> None:
        self._transaction = transaction
        self._statements = statements

    async def start(self) -> None:
        await self._transaction.start()
        self._statements.append(("BEGIN", ()))

    async def commit(self) -> None:
        await self._transaction.commit()
        self._statements.append(("COMMIT", ()))

    async def rollback(self) -> None:
        await self._transaction.rollback()
        self._statements.append(("ROLLBACK", ()))

    async def __aenter__(self) -> _CountingTransaction:
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()

    def __getattr__(self, name: str) -> object:
        return getattr(self._transaction, name)


class _CountingConnection:
    """Transparent asyncpg connection proxy that records every statement."""

    def __init__(self, conn: Any, statements: list[tuple[str, tuple[object, ...]]]) -> None:
        self._conn = conn
        self._statements = statements

    def _record(self, sql: str, args: tuple[object, ...]) -> None:
        self._statements.append((sql, args))

    async def execute(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._record(sql, args)
        return await self._conn.execute(sql, *args, **kwargs)

    async def executemany(self, sql: str, args: Any, **kwargs: object) -> Any:
        batch = tuple(args)
        self._record(sql, batch)
        return await self._conn.executemany(sql, batch, **kwargs)

    async def fetch(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._record(sql, args)
        return await self._conn.fetch(sql, *args, **kwargs)

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._record(sql, args)
        return await self._conn.fetchrow(sql, *args, **kwargs)

    async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._record(sql, args)
        return await self._conn.fetchval(sql, *args, **kwargs)

    def transaction(self, *args: object, **kwargs: object) -> _CountingTransaction:
        return _CountingTransaction(
            self._conn.transaction(*args, **kwargs),
            self._statements,
        )

    def __getattr__(self, name: str) -> object:
        return getattr(self._conn, name)


class _CountingPool:
    """Pool proxy that records every SQL statement forwarded through it."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[tuple[str, tuple[object, ...]]] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any, None]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[arg-type]  # Why: acquire kwargs forwarded verbatim.
            yield _CountingConnection(conn, self.statements)


def _statement_head(sql: str) -> str:
    return " ".join(sql.split())[:160]


def _is_explainable(sql: str) -> bool:
    head = sql.lstrip().upper()
    return head.startswith(("SELECT", "WITH")) and "SET_CONFIG(" not in head


def _iter_plan_nodes(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield node
    raw_children: object = node.get("Plans") or []
    if not isinstance(raw_children, list):
        return
    children = cast("list[object]", raw_children)
    for child in children:
        if isinstance(child, dict):
            yield from _iter_plan_nodes(cast("dict[str, Any]", child))


def _summarize_explain(raw: object) -> dict[str, Any]:
    """Summarize one EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) payload."""
    document = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(document, list) or not document:
        raise ValueError(f"unexpected EXPLAIN payload: {document!r}")
    entries = cast("list[object]", document)
    entry = entries[0]
    if not isinstance(entry, dict):
        raise ValueError(f"unexpected EXPLAIN entry: {entry!r}")
    typed_entry = cast("dict[str, Any]", entry)
    plan = typed_entry["Plan"]
    if not isinstance(plan, dict):
        raise ValueError(f"unexpected EXPLAIN plan: {plan!r}")
    typed_plan = cast("dict[str, Any]", plan)
    nodes = list(_iter_plan_nodes(typed_plan))
    seq_scans = [
        str(node["Relation Name"])
        for node in nodes
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name")
    ]
    index_names = sorted({str(node["Index Name"]) for node in nodes if node.get("Index Name")})
    return {
        "planning_time_ms": round(float(typed_entry.get("Planning Time", 0.0)), 3),
        "execution_time_ms": round(float(typed_entry.get("Execution Time", 0.0)), 3),
        "top_node_type": str(typed_plan.get("Node Type", "")),
        "actual_rows": int(typed_plan.get("Actual Rows", 0) or 0),
        # PostgreSQL's root counts already include every descendant.
        "shared_hit_blocks": int(typed_plan.get("Shared Hit Blocks", 0) or 0),
        "shared_read_blocks": int(typed_plan.get("Shared Read Blocks", 0) or 0),
        "shared_dirtied_blocks": int(typed_plan.get("Shared Dirtied Blocks", 0) or 0),
        "node_count": len(nodes),
        "seq_scan_relations": seq_scans,
        "index_names": index_names,
        "nodes": [
            {
                "node_type": str(node.get("Node Type", "")),
                "relation": node.get("Relation Name"),
                "index": node.get("Index Name"),
                "actual_rows": int(node.get("Actual Rows", 0) or 0),
                "actual_loops": int(node.get("Actual Loops", 0) or 0),
                "rows_removed_by_filter": int(node.get("Rows Removed by Filter", 0) or 0),
            }
            for node in nodes
        ],
    }


async def _explain_statement(
    conn: asyncpg.pool.PoolConnectionProxy, sql: str, args: tuple[object, ...]
) -> dict[str, Any]:
    raw = await conn.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args)
    return _summarize_explain(raw)


async def _measure(
    name: str,
    counting: _CountingPool,
    explain_conn: asyncpg.pool.PoolConnectionProxy,
    operation: Callable[[], Awaitable[Any]],
) -> tuple[Any, dict[str, Any]]:
    start = len(counting.statements)
    t0 = time.perf_counter()
    result = await operation()
    elapsed_ms = (time.perf_counter() - t0) * 1000
    captured = counting.statements[start:]
    plans: list[dict[str, Any]] = []
    for index, (sql, args) in enumerate(captured):
        if not _is_explainable(sql):
            continue
        summary = await _explain_statement(explain_conn, sql, args)
        summary["statement_index"] = index
        summary["statement"] = _statement_head(sql)
        plans.append(summary)
    record = {
        "operation": name,
        "query_count": len(captured),
        "explained_statements": len(plans),
        "elapsed_ms": round(elapsed_ms, 3),
        "plans": plans,
    }
    return result, record


# ── Isolation and worker harness ─────────────────────────────────────────


@asynccontextmanager
async def _managed_schema(dsn: str, prefix: str, *, keep: bool) -> AsyncGenerator[str, None]:
    schema = unique_schema(prefix)
    created = False
    try:
        conn = await asyncpg.connect(dsn)
        created = True
        try:
            await apply_pending(conn, schema=schema)
        finally:
            await conn.close()
        yield schema
    finally:
        if created and keep:
            print(f"kept schema {schema}", flush=True)
        elif created:
            await drop_schema(dsn, schema)


def _worker_settings(dsn: str, schema: str) -> WorkerSettings:
    data = {
        "TASKQ_PG_DSN": dsn,
        "TASKQ_SCHEMA_NAME": schema,
        **WORKER_ENV,
    }
    return WorkerSettings.load_from_dict(data)


async def _drain_with_worker(dsn: str, schema: str, *, runtime_cap_s: float) -> None:
    settings = _worker_settings(dsn, schema)
    # An empty actor registry is deliberate: the stub consumer loop used when
    # actor_registry is None does not execute workflow nodes, so a workflow-only
    # worker passes an empty mapping to get the real DI consumer loop.
    rc = await worker_main_async(
        settings,
        actor_registry={},
        until_idle=True,
        idle_settle_window=0.2,
        idle_poll_interval=0.2,
        idle_max_runtime=runtime_cap_s,
    )
    if rc != 0:
        raise RuntimeError(
            f"workflow worker drain exited {rc} (0 = succeeded, 3 = failed jobs, "
            f"4 = runtime cap {runtime_cap_s}s exceeded)"
        )


async def _flow_rows_summary(
    pool: asyncpg.Pool, schema: str, flow_ids: list[Any]
) -> dict[str, int]:
    ids = [UUID(str(flow_id)) for flow_id in flow_ids]
    row = await pool.fetchrow(
        f"SELECT count(*)::int AS total, "  # noqa: S608  # Why: schema is a per-run unique_schema identifier; values are $-bound.
        f"count(*) FILTER (WHERE status = 'succeeded')::int AS succeeded "
        f'FROM "{schema}".jobs '
        f"WHERE (metadata->>'flow_id')::uuid = ANY($1::uuid[])",
        ids,
    )
    assert row is not None
    return {"total": int(row["total"]), "succeeded": int(row["succeeded"])}


async def _root_latencies_ms(
    pool: asyncpg.Pool, schema: str, flow_ids: list[Any]
) -> tuple[list[str], list[float]]:
    ids = [UUID(str(flow_id)) for flow_id in flow_ids]
    rows = await pool.fetch(
        f"SELECT id, status::text AS status, created_at, finished_at "  # noqa: S608  # Why: schema is a per-run unique_schema identifier; values are $-bound.
        f"FROM \"{schema}\".jobs WHERE step_key = '__flow__' AND id = ANY($1::uuid[]) "
        f"ORDER BY created_at, id",
        ids,
    )
    statuses: list[str] = []
    latencies: list[float] = []
    for row in rows:
        statuses.append(str(row["status"]))
        created_at = row["created_at"]
        finished_at = row["finished_at"]
        if created_at is not None and finished_at is not None:
            latencies.append((finished_at - created_at).total_seconds() * 1000.0)
    return statuses, latencies


# ── Modes ────────────────────────────────────────────────────────────────


async def run_dag_mode(dsn: str, *, keep: bool, smoke: bool) -> dict[str, Any]:
    runs = DAG_RUNS_SMOKE if smoke else DAG_RUNS
    items = DAG_ITEMS_SMOKE if smoke else DAG_ITEMS
    t_mode = time.perf_counter()
    async with _managed_schema(dsn, "tq_wf_scale_dag", keep=keep) as schema:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
        try:
            compiled = app.get(SCALE_DAG_WORKFLOW)
            flow_ids: list[Any] = []
            t_create = time.perf_counter()
            async with FlowRunner(compiled, pool, schema) as runner:
                for run_index in range(runs):
                    claim = await runner.create_flow(
                        input=DagInput(items=[f"run-{run_index}-item-{i}" for i in range(items)])
                    )
                    flow_ids.append(claim.flow_id)
            create_wall = time.perf_counter() - t_create

            t_drain = time.perf_counter()
            await _drain_with_worker(dsn, schema, runtime_cap_s=300.0 if smoke else 1800.0)
            drain_wall = time.perf_counter() - t_drain

            statuses, latencies = await _root_latencies_ms(pool, schema, flow_ids)
            if any(status != "succeeded" for status in statuses):
                raise RuntimeError(f"dag runs did not all succeed: {statuses}")
            expected_total = runs * (items + 5)
            counts = await _flow_rows_summary(pool, schema, flow_ids)
            if counts != {"total": expected_total, "succeeded": expected_total}:
                raise RuntimeError(
                    f"dag node count mismatch: expected {expected_total} succeeded nodes, "
                    f"got {counts}"
                )
            if len(latencies) != runs:
                raise RuntimeError(f"missing root latency rows: {len(latencies)} of {runs}")
            return {
                "runs": runs,
                "items_per_run": items,
                "nodes_per_run": items + 5,
                "total_nodes": expected_total,
                "create_wall_s": round(create_wall, 3),
                "drain_wall_s": round(drain_wall, 3),
                "mode_wall_s": round(time.perf_counter() - t_mode, 3),
                "runs_per_s": round(runs / drain_wall, 3),
                "nodes_per_s": round(expected_total / drain_wall, 3),
                "latency_ms": ms_distribution(latencies),
                "schema": schema,
            }
        finally:
            await pool.close()


async def run_stream_mode(dsn: str, *, keep: bool, smoke: bool) -> dict[str, Any]:
    records = STREAM_RECORDS_SMOKE if smoke else STREAM_RECORDS
    t_mode = time.perf_counter()
    async with _managed_schema(dsn, "tq_wf_scale_stream", keep=keep) as schema:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
        try:
            compiled = app.get(SCALE_STREAM_WORKFLOW)
            async with FlowRunner(compiled, pool, schema) as runner:
                claim = await runner.create_flow(
                    input=StreamInput(records=records, page_size=STREAM_PAGE_SIZE)
                )
                flow_id = claim.flow_id

            t_drain = time.perf_counter()
            await _drain_with_worker(dsn, schema, runtime_cap_s=300.0 if smoke else 1800.0)
            drain_wall = time.perf_counter() - t_drain

            statuses, _ = await _root_latencies_ms(pool, schema, [flow_id])
            if statuses != ["succeeded"]:
                raise RuntimeError(f"stream run did not succeed: {statuses}")
            expected_total = 2 * records + 2
            counts = await _flow_rows_summary(pool, schema, [flow_id])
            if counts != {"total": expected_total, "succeeded": expected_total}:
                raise RuntimeError(
                    f"stream node count mismatch: expected {expected_total} succeeded nodes, "
                    f"got {counts}"
                )
            raw_metadata = await pool.fetchval(
                f'SELECT metadata FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a per-run unique_schema identifier; values are $-bound.
                f"WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'source'",
                flow_id,
            )
            metadata: dict[str, Any] = (
                json.loads(raw_metadata)
                if isinstance(raw_metadata, str)
                else dict(raw_metadata or {})
            )
            pressure: object = metadata.get("wf_emit_backpressure") or {}
            deferrals = 0
            if isinstance(pressure, dict):
                typed_pressure = cast("dict[str, object]", pressure)
                raw_deferrals = typed_pressure.get("deferrals", 0)
                if isinstance(raw_deferrals, int):
                    deferrals = raw_deferrals
            if deferrals < 1:
                raise RuntimeError(
                    f"stream run emitted {records} records without observing backpressure"
                )
            return {
                "records": records,
                "page_size": STREAM_PAGE_SIZE,
                "max_in_flight": STREAM_MAX_IN_FLIGHT,
                "chain_steps_per_record": 2,
                "total_nodes": expected_total,
                "drain_wall_s": round(drain_wall, 3),
                "mode_wall_s": round(time.perf_counter() - t_mode, 3),
                "records_per_s": round(records / drain_wall, 3),
                "nodes_per_s": round(expected_total / drain_wall, 3),
                "backpressure_deferrals": deferrals,
                "schema": schema,
            }
        finally:
            await pool.close()


async def run_rss_mode(dsn: str, *, keep: bool, smoke: bool) -> dict[str, Any]:
    items_per_stage = RSS_ITEMS_PER_STAGE_SMOKE if smoke else RSS_ITEMS_PER_STAGE
    children = RSS_STAGES * items_per_stage
    sample_every = max(1, children // RSS_SAMPLE_TARGET)
    t_mode = time.perf_counter()
    async with _managed_schema(dsn, "tq_wf_scale_rss", keep=keep) as schema:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
        try:
            compiled = app.get(SCALE_RSS_WORKFLOW)
            async with FlowRunner(compiled, pool, schema) as runner:
                claim = await runner.create_flow(input=RssInput(items_per_stage=items_per_stage))
                flow_id = claim.flow_id

            _RSS_STATE.reset(sample_every=sample_every)
            # Release cyclic garbage left by earlier modes in this process so
            # the soak's baseline and samples measure the drain, not a delayed
            # collection of another mode's allocations.
            gc.collect()
            baseline_kib = read_rss_kib()
            t_drain = time.perf_counter()
            await _drain_with_worker(dsn, schema, runtime_cap_s=300.0 if smoke else 3600.0)
            drain_wall = time.perf_counter() - t_drain
            _RSS_STATE.finish()

            statuses, _ = await _root_latencies_ms(pool, schema, [flow_id])
            if statuses != ["succeeded"]:
                raise RuntimeError(f"rss run did not succeed: {statuses}")
            expected_total = 1 + RSS_STAGES * (2 + items_per_stage)
            counts = await _flow_rows_summary(pool, schema, [flow_id])
            if counts != {"total": expected_total, "succeeded": expected_total}:
                raise RuntimeError(
                    f"rss node count mismatch: expected {expected_total} succeeded nodes, "
                    f"got {counts}"
                )
            if _RSS_STATE.completed != children:
                raise RuntimeError(
                    f"rss child completions mismatch: expected {children}, "
                    f"got {_RSS_STATE.completed}"
                )
            samples = list(_RSS_STATE.samples)
            slope = slope_per_job(samples)
            peak_kib = max(baseline_kib, *(rss for _, rss in samples))
            growth_mb = (peak_kib - baseline_kib) / 1024.0
            verdict = (
                "flat-or-sublinear"
                if slope <= RSS_SLOPE_BOUND_BYTES_PER_NODE
                else "leak-shaped (over bound)"
            )
            return {
                "stages": RSS_STAGES,
                "items_per_stage": items_per_stage,
                "children": children,
                "total_nodes": expected_total,
                "sample_every": sample_every,
                "samples": len(samples),
                "rss_baseline_kib": baseline_kib,
                "rss_peak_kib": peak_kib,
                "rss_growth_mb": round(growth_mb, 3),
                "slope_bytes_per_node": round(slope, 1),
                "slope_bound_bytes_per_node": RSS_SLOPE_BOUND_BYTES_PER_NODE,
                "verdict": verdict,
                "rss_samples": [[completed, rss] for completed, rss in samples],
                "drain_wall_s": round(drain_wall, 3),
                "mode_wall_s": round(time.perf_counter() - t_mode, 3),
                "schema": schema,
            }
        finally:
            await pool.close()


async def run_review_mode(dsn: str, *, keep: bool, smoke: bool) -> dict[str, Any]:
    items = REVIEW_ITEMS_SMOKE if smoke else REVIEW_ITEMS
    t_mode = time.perf_counter()
    async with _managed_schema(dsn, "tq_wf_scale_review", keep=keep) as schema:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
        try:
            compiled = app.get(SCALE_DAG_WORKFLOW)
            run_inputs = [
                [f"run-a-item-{i}" for i in range(items)],
                [f"run-b-item-{i}" for i in range(items)],
            ]
            flow_ids: list[Any] = []
            async with FlowRunner(compiled, pool, schema) as runner:
                for run_items in run_inputs:
                    claim = await runner.create_flow(input=DagInput(items=run_items))
                    flow_ids.append(claim.flow_id)

            await _drain_with_worker(dsn, schema, runtime_cap_s=300.0 if smoke else 1800.0)
            statuses, _ = await _root_latencies_ms(pool, schema, flow_ids)
            if any(status != "succeeded" for status in statuses):
                raise RuntimeError(f"review runs did not all succeed: {statuses}")
            expected_total = len(flow_ids) * (items + 5)
            counts = await _flow_rows_summary(pool, schema, flow_ids)
            if counts != {"total": expected_total, "succeeded": expected_total}:
                raise RuntimeError(
                    f"review node count mismatch: expected {expected_total} succeeded nodes, "
                    f"got {counts}"
                )

            flow_a, flow_b = flow_ids
            collect_a = await pool.fetchval(
                f'SELECT id FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a per-run unique_schema identifier; values are $-bound.
                f"WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'collect'",
                flow_a,
            )
            if collect_a is None:
                raise RuntimeError("review run A has no map source row")
            wsql = WorkflowSql.build(schema)
            counting = _CountingPool(pool)
            reviewer = RunReviewer(counting, schema, workflow_app=app)

            measurements: list[dict[str, Any]] = []
            async with pool.acquire() as explain_conn:

                async def _recorded(name: str, operation: Callable[[], Awaitable[Any]]) -> Any:
                    result, record = await _measure(name, counting, explain_conn, operation)
                    measurements.append(record)
                    return result

                declared_read = await _recorded(
                    "read_map_aggregate_declared_aggregate",
                    lambda: read_map_aggregate(counting, wsql, flow_a, collect_a),
                )
                explicit_read = await _recorded(
                    "read_map_aggregate_explicit_fn",
                    lambda: read_map_aggregate(
                        counting, wsql, flow_a, collect_a, fn=lambda rows: len(rows)
                    ),
                )
                run = await _recorded(
                    "RunReviewer.get_run",
                    lambda: reviewer.get_run(flow_a),
                )
                steps = await _recorded(
                    "RunReviewer.list_steps",
                    lambda: reviewer.list_steps(flow_a),
                )
                trace = await _recorded(
                    "RunReviewer.get_trace",
                    lambda: reviewer.get_trace(flow_a),
                )
                decisions = await _recorded(
                    "RunReviewer.list_decisions",
                    lambda: reviewer.list_decisions(flow_a),
                )
                step_io = await _recorded(
                    "RunReviewer.get_step_io_view",
                    lambda: reviewer.get_step_io_view(flow_a, StepTarget.parse("finalize")),
                )
                runs_page = await _recorded(
                    "RunReviewer.list_runs",
                    lambda: reviewer.list_runs(workflow=SCALE_DAG_WORKFLOW),
                )
                forks_page = await _recorded(
                    "RunReviewer.list_forks",
                    lambda: reviewer.list_forks(flow_a),
                )
                diff = await _recorded(
                    "RunReviewer.diff_runs",
                    lambda: reviewer.diff_runs(flow_a, flow_b),
                )

            expected_total_length = sum(len(item) for item in run_inputs[0])
            if declared_read.children != items or declared_read.value != {
                "count": items,
                "total_length": expected_total_length,
            }:
                raise RuntimeError(f"declared map aggregate mismatch: {declared_read}")
            if explicit_read.children != items or explicit_read.value != items:
                raise RuntimeError(f"explicit map aggregate mismatch: {explicit_read}")
            if run is None or run.root_status != "succeeded" or run.workflow != SCALE_DAG_WORKFLOW:
                raise RuntimeError(f"get_run returned unexpected review: {run!r}")
            if len(steps.items) < items or not any(
                item.step_key == "finalize" and item.status == "succeeded" for item in steps.items
            ):
                raise RuntimeError(f"list_steps returned unexpected steps: {len(steps.items)}")
            if not trace.items:
                raise RuntimeError("get_trace returned no events for a completed run")
            if len(decisions.items) != 1:
                raise RuntimeError(
                    f"list_decisions expected one recorded decision, got {len(decisions.items)}"
                )
            if step_io is None or step_io.step_key != "finalize" or step_io.status != "succeeded":
                raise RuntimeError(f"get_step_io_view returned unexpected view: {step_io!r}")
            if not any(item.run_id == flow_a for item in runs_page.items):
                raise RuntimeError("list_runs did not include the reviewed run")
            if forks_page.items:
                raise RuntimeError(f"list_forks expected no forks, got {len(forks_page.items)}")
            if diff.total_steps < items:
                raise RuntimeError(f"diff_runs returned too few steps: {diff.total_steps}")

            return {
                "runs": len(flow_ids),
                "items_per_run": items,
                "measurements": measurements,
                "mode_wall_s": round(time.perf_counter() - t_mode, 3),
                "schema": schema,
            }
        finally:
            await pool.close()


# ── Runner ───────────────────────────────────────────────────────────────


def _selected_modes(mode: str) -> list[str]:
    return list(MODE_NAMES) if mode == "all" else [mode]


def _print_mode_summary(mode: str, result: dict[str, Any]) -> None:
    if mode == "dag":
        latency = result["latency_ms"]
        print(
            f"dag: {result['runs']} runs, {result['total_nodes']} nodes in "
            f"{result['drain_wall_s']:.2f}s ({result['nodes_per_s']:,.1f} nodes/s); "
            f"latency p50 {latency['p50_ms']:.1f}ms p95 {latency['p95_ms']:.1f}ms",
            flush=True,
        )
    elif mode == "stream":
        print(
            f"stream: {result['records']} records, {result['total_nodes']} nodes in "
            f"{result['drain_wall_s']:.2f}s ({result['records_per_s']:,.1f} records/s); "
            f"backpressure deferrals {result['backpressure_deferrals']}",
            flush=True,
        )
    elif mode == "rss":
        print(
            f"rss: {result['children']} children, {result['total_nodes']} nodes; "
            f"peak {result['rss_peak_kib']:,} KiB (+{result['rss_growth_mb']:.1f} MB); "
            f"slope {result['slope_bytes_per_node']:,.0f} bytes/node: {result['verdict']}",
            flush=True,
        )
    elif mode == "review":
        print("review: query counts", flush=True)
        for measurement in result["measurements"]:
            print(
                f"  {measurement['operation']}: {measurement['query_count']} queries, "
                f"{measurement['elapsed_ms']:.2f}ms",
                flush=True,
            )


async def run_benchmark(
    args: argparse.Namespace,
    *,
    dsn: str,
    provisioned: ProvisionedPostgres | None,
) -> dict[str, Any]:
    selected = _selected_modes(args.mode)
    if provisioned is not None:
        await wait_ready(dsn, label="postgres")

    runners: dict[str, Callable[..., Awaitable[dict[str, Any]]]] = {
        "dag": run_dag_mode,
        "stream": run_stream_mode,
        "rss": run_rss_mode,
        "review": run_review_mode,
    }
    t_start = time.perf_counter()
    print(
        f"workflow scale benchmark: modes {selected}; smoke={args.smoke}; schema per mode",
        flush=True,
    )
    mode_results: dict[str, Any] = {}
    for mode in selected:
        result = await runners[mode](
            dsn,
            keep=args.keep,
            smoke=args.smoke,
        )
        mode_results[mode] = result
        _print_mode_summary(mode, result)

    env = await environment_metadata(
        dsn,
        mode="smoke" if args.smoke else "full",
        flags={
            "modes": selected,
            "keep": args.keep,
            "dsn_provided": args.dsn is not None,
            "out": args.out,
            "dag_runs": DAG_RUNS_SMOKE if args.smoke else DAG_RUNS,
            "dag_items": DAG_ITEMS_SMOKE if args.smoke else DAG_ITEMS,
            "stream_records": STREAM_RECORDS_SMOKE if args.smoke else STREAM_RECORDS,
            "stream_page_size": STREAM_PAGE_SIZE,
            "stream_max_in_flight": STREAM_MAX_IN_FLIGHT,
            "rss_stages": RSS_STAGES,
            "rss_items_per_stage": (
                RSS_ITEMS_PER_STAGE_SMOKE if args.smoke else RSS_ITEMS_PER_STAGE
            ),
            "review_items": REVIEW_ITEMS_SMOKE if args.smoke else REVIEW_ITEMS,
        },
    )
    results = {
        "schema": 1,
        "recorded_at": datetime.now(UTC).isoformat(),
        "meta": {
            "image": provisioned.image if provisioned is not None else None,
            "container": (
                f"{provisioned.container}:{provisioned.port}" if provisioned is not None else None
            ),
            "server_flags": SERVER_FLAGS if provisioned is not None else None,
            "modes": selected,
            "smoke": args.smoke,
            "wall_s": round(time.perf_counter() - t_start, 3),
        },
        "environment": env,
        "modes": mode_results,
    }
    path = artifact_path(RESULTS_DIR, RESULTS_NAME, smoke=args.smoke, out=args.out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(results, indent=2, default=str) + "\n")
    print(f"\nresults -> {path}", flush=True)
    return results


def main() -> None:
    ap = argparse.ArgumentParser(description="Workflow scale benchmark suite")
    ap.add_argument(
        "--mode",
        choices=["all", *MODE_NAMES],
        default="all",
        help="benchmark mode to run (default: all four modes)",
    )
    ap.add_argument(
        "--dsn", default=None, help="reuse this PostgreSQL DSN instead of starting a container"
    )
    ap.add_argument(
        "--out",
        default=None,
        help=(
            "artifact path (defaults to results/workflow-scale.json, or "
            "results/workflow-scale.smoke.json with --smoke)"
        ),
    )
    ap.add_argument(
        "--smoke",
        action="store_true",
        help="run scaled-down workloads without overwriting canonical artifacts",
    )
    ap.add_argument(
        "--keep", action="store_true", help="keep the container and schemas after the run"
    )
    args = ap.parse_args()

    provisioned: ProvisionedPostgres | None = None
    if args.dsn is None:
        provisioned = start_postgres_container(
            name_prefix="taskq-workflow-scale",
            image=IMAGE,
            server_flags=SERVER_FLAGS,
        )
        dsn = provisioned.dsn
    else:
        dsn = args.dsn

    try:
        asyncio.run(run_benchmark(args, dsn=dsn, provisioned=provisioned))
    finally:
        if provisioned is not None and not args.keep:
            stop_postgres_container(provisioned.container)


if __name__ == "__main__":
    main()

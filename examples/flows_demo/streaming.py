"""Streaming chain workflow for the flows demo.

The streaming graph is separate from the static DAG in ``app.py`` because
streaming workflows are rejected as fork targets. It exercises:

* ``chain_source`` with a typed ``Chain`` whose router sends records to
  index or quarantine branches;
* caller-owned transactions: each page stages application rows and calls
  ``ctx.emit_batch(..., conn=...)`` in one transaction, so an emit failure
  (including backpressure) rolls the page's stage writes back atomically;
* a declared ``max_in_flight`` bound whose page width equals the bound, so a
  multi-page source parks and resumes on capacity rather than over-emitting;
* cursor resume: the source reads ``ctx.cursor(conn=...)`` and continues from
  the last committed page;
* ``chain_barrier`` conservation: the terminal node receives the summary and
  verifies the emitted, succeeded, failed, and cancelled counts against the
  processed stage rows.

The crash and branch-failure drills are explicit CLI flags on ``run_demo``;
ordinary runs keep the happy path fast and deterministic.
"""

from __future__ import annotations

import enum
import os

import asyncpg
from pydantic import BaseModel, Field

from examples.flows_demo.runtime import DemoDeps, managed_demo_deps
from taskq import RetryPolicy
from taskq.constants import require_schema
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    ExecutionPolicy,
    Promise,
    RetrySpec,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    step,
)

STREAMING_WORKFLOW_NAME = "flows_demo_streaming"
STREAMING_QUEUE = "flows-stream"
STREAMING_QUEUES: tuple[str, ...] = (STREAMING_QUEUE,)
STAGE_TABLE = "flows_demo_stream_stage"

DEFAULT_PAGE_SIZE = 3
DEFAULT_PAGES = 3
MAX_IN_FLIGHT = 3
CRASH_EXIT_CODE = 75

ONE_SHOT = ExecutionPolicy(
    retry=RetrySpec(policy=RetryPolicy(max_attempts=1)),
)


class StreamingSpec(BaseModel):
    """The streaming run's input contract."""

    page_size: int = Field(default=DEFAULT_PAGE_SIZE, ge=1, le=MAX_IN_FLIGHT)
    pages: int = Field(default=DEFAULT_PAGES, ge=1, le=10)
    crash_after_page: int | None = Field(default=None, ge=0)
    fail_record_id: int | None = Field(default=None, ge=0)


class StreamRecord(BaseModel):
    """One record emitted into the chain."""

    record_id: int
    label: str
    flagged: bool
    fail_branch: bool = False


class ScreenOutcome(enum.Enum):
    CLEAN = "clean"
    FLAGGED = "flagged"


class IndexOutcome(enum.Enum):
    INDEXED = "indexed"


class QuarantineOutcome(enum.Enum):
    FILED = "filed"


class StreamingReport(BaseModel):
    """The streaming graph's typed terminal report."""

    source_key: str
    emitted_records: int
    succeeded_records: int
    failed_records: int
    cancelled_records: int
    cursor: dict[str, object]
    processed_records: int
    stage_records: int


async def ensure_stage_table(conn: asyncpg.Connection, schema: str) -> None:
    """Create the streaming demo's application staging table if absent."""
    require_schema(schema)
    await conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{schema}".{STAGE_TABLE} ('  # Why: require_schema validated the identifier; every value below is bound.
        "run_id uuid NOT NULL, "
        "record_id integer NOT NULL, "
        "page integer NOT NULL, "
        "label text NOT NULL, "
        "flagged boolean NOT NULL, "
        "processed boolean NOT NULL DEFAULT false, "
        "emitted_at timestamptz NOT NULL DEFAULT clock_timestamp(), "
        "PRIMARY KEY (run_id, record_id))"
    )


def _spec_from_input(raw: object) -> StreamingSpec:
    if raw is None:
        return StreamingSpec()
    return StreamingSpec.model_validate(raw)


def _pages(spec: StreamingSpec) -> list[list[StreamRecord]]:
    total = spec.page_size * spec.pages
    records = [
        StreamRecord(
            record_id=index,
            label=f"record-{index:02d}",
            flagged=index % 4 == 2,
            fail_branch=index == spec.fail_record_id,
        )
        for index in range(total)
    ]
    return [records[start : start + spec.page_size] for start in range(0, total, spec.page_size)]


async def stream_pages(ctx: StepContext, deps: DemoDeps) -> None:
    """Page records through caller-owned transactions with cursor resume."""
    spec = _spec_from_input(ctx.input)
    pages = _pages(spec)
    async with deps.pool.acquire() as conn:
        async with conn.transaction():
            cursor = await ctx.cursor(conn=conn)
        raw_start = cursor.get("page", -1)
        start_page = int(raw_start) + 1 if isinstance(raw_start, int) else 0
        for page_index in range(start_page, len(pages)):
            records = pages[page_index]
            offset = page_index * spec.page_size
            async with conn.transaction():
                # Application staging and TaskQ's page share one commit or rollback.
                await conn.executemany(
                    f'INSERT INTO "{deps.schema}".{STAGE_TABLE} '  # noqa: S608  # Why: the schema is the settings-validated identifier; every value is a bound parameter.
                    "(run_id, record_id, page, label, flagged) "
                    "VALUES ($1, $2, $3, $4, $5) "
                    "ON CONFLICT (run_id, record_id) DO NOTHING",
                    [
                        (ctx.flow_id, record.record_id, page_index, record.label, record.flagged)
                        for record in records
                    ],
                )
                children = [
                    chain_start(
                        STREAM_CHAIN,
                        record.model_dump(mode="json"),
                        map_index=offset + index,
                        trace_id=f"{ctx.flow_id}:{record.record_id}",
                    )
                    for index, record in enumerate(records)
                ]
                await ctx.emit_batch(children, cursor={"page": page_index}, conn=conn)
            if spec.crash_after_page == page_index:
                os._exit(CRASH_EXIT_CODE)


async def _mark_processed(ctx: StepContext, deps: DemoDeps, record: StreamRecord) -> None:
    async with deps.pool.acquire() as conn:
        result = await conn.execute(
            f'UPDATE "{deps.schema}".{STAGE_TABLE} SET processed = true '  # noqa: S608  # Why: the schema is the settings-validated identifier; every value is a bound parameter.
            "WHERE run_id = $1 AND record_id = $2",
            ctx.flow_id,
            record.record_id,
        )
    if result != "UPDATE 1":
        raise RuntimeError(
            f"stream record {record.record_id} was missing from the stage table ({result})"
        )


async def screen_record(ctx: StepContext, record: StreamRecord) -> ScreenOutcome:
    """Route flagged records to quarantine and the rest to indexing."""
    _ = ctx
    return ScreenOutcome.FLAGGED if record.flagged else ScreenOutcome.CLEAN


async def index_record(ctx: StepContext, record: StreamRecord, deps: DemoDeps) -> IndexOutcome:
    """Index one clean record and mark its staged row processed."""
    if record.fail_branch:
        raise RuntimeError(f"the branch-failure drill failed record {record.record_id}")
    await _mark_processed(ctx, deps, record)
    return IndexOutcome.INDEXED


async def quarantine_record(
    ctx: StepContext, record: StreamRecord, deps: DemoDeps
) -> QuarantineOutcome:
    """File one flagged record in quarantine and mark its staged row processed."""
    if record.fail_branch:
        raise RuntimeError(f"the branch-failure drill failed record {record.record_id}")
    await _mark_processed(ctx, deps, record)
    return QuarantineOutcome.FILED


STREAM_CHAIN = Chain(
    name="flows_demo_stream_chain",
    start="screen",
    actor="flows-stream-worker",
    queue=STREAMING_QUEUE,
    steps={
        "screen": Step(
            body=screen_record,
            outcomes=ScreenOutcome,
            route=Route(
                {
                    ScreenOutcome.CLEAN: "index",
                    ScreenOutcome.FLAGGED: "quarantine",
                }
            ),
        ),
        "index": Step(
            body=index_record,
            outcomes=IndexOutcome,
            route=Route({IndexOutcome.INDEXED: DONE}),
            policy=ONE_SHOT,
        ),
        "quarantine": Step(
            body=quarantine_record,
            outcomes=QuarantineOutcome,
            route=Route({QuarantineOutcome.FILED: DONE}),
            policy=ONE_SHOT,
        ),
    },
)


async def finalize_manifest(
    ctx: StepContext, summary: ChainBarrierSummary, deps: DemoDeps
) -> StreamingReport:
    """Verify the barrier's conservation against the processed stage rows."""
    async with deps.pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT count(*)::bigint AS total, "  # noqa: S608  # Why: the schema is the settings-validated identifier; every value is a bound parameter.
            f"count(*) FILTER (WHERE processed)::bigint AS processed "
            f'FROM "{deps.schema}".{STAGE_TABLE} WHERE run_id = $1',
            ctx.flow_id,
        )
    assert row is not None  # an aggregate SELECT always returns one row
    stage_records = int(row["total"])
    processed_records = int(row["processed"])
    if stage_records != summary.emitted_records:
        raise RuntimeError(
            "the stage table and the barrier disagree: "
            f"{stage_records} staged rows vs {summary.emitted_records} emitted records"
        )
    if (
        summary.emitted_records
        != summary.succeeded_records + summary.failed_records + summary.cancelled_records
    ):
        raise RuntimeError("the barrier summary does not conserve its record counts")
    return StreamingReport(
        source_key=summary.source_key,
        emitted_records=summary.emitted_records,
        succeeded_records=summary.succeeded_records,
        failed_records=summary.failed_records,
        cancelled_records=summary.cancelled_records,
        cursor=summary.cursor,
        processed_records=processed_records,
        stage_records=stage_records,
    )


streaming_app = WorkflowApp(deps_factory=managed_demo_deps)


@streaming_app.workflow(
    STREAMING_WORKFLOW_NAME,
    actor="flows-stream-worker",
    queue=STREAMING_QUEUE,
    max_in_flight=MAX_IN_FLIGHT,
)
def flows_demo_streaming() -> Promise[StreamingReport]:
    """Wire the streaming chain source, barrier, and manifest step."""
    source = chain_source(
        STREAM_CHAIN,
        stream_pages,
        key="stream_source",
        actor="flows-stream-source",
        queue=STREAMING_QUEUE,
    )
    commit = step(
        finalize_manifest,
        chain_barrier(source),
        key="commit",
        actor="flows-stream-commit",
        queue=STREAMING_QUEUE,
    )
    return build(commit)

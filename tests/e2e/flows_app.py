"""Compact TaskQFlow app packaged into the e2e worker image.

The workflow proves the wheel's ``[flows]`` extra works end to end inside a
real worker container: a source step fans items out through ``map_source``,
the derived join feeds a typed summary step, and an ``on_terminal`` hook
writes the run's terminal verdict into the e2e effects scratch table.

The module is imported at worker boot only by a container carrying
``TASKQ_E2E_FLOWS=1`` (see ``e2e.worker_entry``). It depends only on the
installed wheel and its own code, never on ``examples/``.
"""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import asyncpg
from pydantic import BaseModel

from taskq.settings import WorkerSettings
from taskq.workflows import (
    ExecutionPolicy,
    Promise,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    map_source,
    step,
)

__all__ = [
    "FLOW_NAME",
    "EnrichedItem",
    "FlowInput",
    "FlowSummary",
    "FlowsDeps",
    "enrich_item",
    "flows_app",
    "record_terminal",
    "summarize_items",
]

FLOW_NAME = "e2e_flows_wheel"


class FlowInput(BaseModel):
    """The run's input: a correlation id plus the items to fan out."""

    run_id: str
    items: list[str]


class EnrichedItem(BaseModel):
    """One map child's typed result."""

    item: str
    length: int


class FlowSummary(BaseModel):
    """The typed terminal result derived from the map join's collection."""

    run_id: str
    items: list[EnrichedItem]
    total_length: int


@dataclass(frozen=True, slots=True)
class FlowsDeps:
    """Flow-body dependencies: the schema's pool and its validated name."""

    pool: asyncpg.Pool
    schema: str


@asynccontextmanager
async def _open_flows_deps() -> AsyncGenerator[FlowsDeps, None]:
    """Open this worker's pool on its running loop and close it on teardown."""
    settings = WorkerSettings.load()
    pool = await asyncpg.create_pool(str(settings.pg_dsn), min_size=1, max_size=2)
    try:
        yield FlowsDeps(pool=pool, schema=settings.schema_name)
    finally:
        await pool.close()


async def collect_items(ctx: StepContext) -> list[str]:
    """Return the caller's items; the map fans each one out as its own job."""
    return FlowInput.model_validate(ctx.input).items


async def enrich_item(ctx: StepContext, item: str) -> EnrichedItem:
    """Deterministic per-item map body."""
    return EnrichedItem(item=item, length=len(item))


async def summarize_items(ctx: StepContext, items: list[EnrichedItem]) -> FlowSummary:
    """Combine the joined children into the run's typed terminal result."""
    flow_input = FlowInput.model_validate(ctx.input)
    return FlowSummary(
        run_id=flow_input.run_id,
        items=sorted(items, key=lambda item: item.item),
        total_length=sum(item.length for item in items),
    )


async def record_terminal(ctx: StepContext, event: RunTerminalEvent, deps: FlowsDeps) -> None:
    """Record the run-level terminal hook as an observable effects row."""
    await deps.pool.execute(
        f'INSERT INTO "{deps.schema}".e2e_effects (actor, job_id, attempt, kind, detail) '
        "VALUES ($1, $2, $3, $4, $5::jsonb)",
        "e2e_flows_wheel_terminal",
        ctx.job_id,
        ctx.attempt,
        "flow-terminal",
        json.dumps(
            {
                "run_id": event.run_key,
                "flow_id": str(event.flow_id),
                "flow_name": event.flow_name,
                "outcome": event.outcome,
                "terminal_node_key": event.terminal_node_key,
            }
        ),
    )


flows_app = WorkflowApp(deps_factory=_open_flows_deps)


@flows_app.workflow(
    FLOW_NAME,
    on_terminal=TerminalEffect(
        body=record_terminal,
        policy=ExecutionPolicy(actor="e2e_flows_terminal", queue="e2e"),
    ),
)
def e2e_flows_wheel() -> Promise[object]:
    source = step(collect_items, key="collect", queue="e2e")
    enriched = map_source(source, enrich_item, queue="e2e")
    summary = step(summarize_items, enriched, key="summarize", queue="e2e")
    return build(summary)

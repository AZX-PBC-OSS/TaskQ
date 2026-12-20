"""Shared runtime helpers for the flows demo scenarios.

The module owns the example's loop-bound dependency factory, worker
subprocess lifecycle, static run admission and completion waits, and the
public review reads shared by ``run_demo.py`` and ``review_run.py``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import asyncpg

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    apply_migrations,
    wait_until,
)
from examples._demo_runtime import resolve_environment as _resolve_environment
from examples._demo_runtime import running_worker as _running_worker
from taskq.settings import TaskQSettings
from taskq.workflows import FlowRunner, HitlClient, RunClaim, RunReview, RunReviewer

DEFAULT_SCHEMA = "flows_demo"
WORKER_MODULE = "examples.flows_demo.worker"
TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "crashed", "abandoned"})


@dataclass(frozen=True, slots=True)
class DemoDeps:
    """The pool and schema bound to the streaming workflow's bodies."""

    pool: asyncpg.Pool
    schema: str


@asynccontextmanager
async def managed_demo_deps() -> AsyncGenerator[DemoDeps, None]:
    """Create the streaming workflow's pool from the process settings and close it."""
    settings = TaskQSettings.load()
    pool = await asyncpg.create_pool(
        str(settings.resolved_pg_dsn_direct),
        min_size=1,
        max_size=4,
    )
    assert pool is not None  # asyncpg.create_pool returns Pool | None only on type overloading
    try:
        yield DemoDeps(pool=pool, schema=settings.schema_name)
    finally:
        await pool.close()


def resolve_environment(*, dsn: str | None, schema: str | None) -> DemoEnvironment:
    """Resolve the demo target from flags, the environment, or defaults."""
    return _resolve_environment(dsn=dsn, schema=schema, default_schema=DEFAULT_SCHEMA)


@asynccontextmanager
async def open_pool(environment: DemoEnvironment) -> AsyncGenerator[asyncpg.Pool, None]:
    """Open a small observation pool for the controller process."""
    pool = await asyncpg.create_pool(environment.dsn, min_size=1, max_size=4)
    assert pool is not None  # asyncpg.create_pool returns Pool | None only on type overloading
    try:
        yield pool
    finally:
        await pool.close()


async def prepare_environment(environment: DemoEnvironment, *, streaming: bool) -> None:
    """Apply migrations and create the streaming demo's application table."""
    await apply_migrations(environment)
    if not streaming:
        return
    conn = await asyncpg.connect(environment.dsn)
    try:
        from examples.flows_demo.streaming import ensure_stage_table

        await ensure_stage_table(conn, environment.schema)
    finally:
        await conn.close()


def _scenario_queues(scenario: str) -> tuple[str, ...]:
    if scenario == "static":
        from examples.flows_demo.app import STATIC_QUEUES

        return STATIC_QUEUES
    if scenario == "streaming":
        from examples.flows_demo.streaming import STREAMING_QUEUES

        return STREAMING_QUEUES
    if scenario == "all":
        from examples.flows_demo.app import STATIC_QUEUES
        from examples.flows_demo.streaming import STREAMING_QUEUES

        return tuple(dict.fromkeys((*STATIC_QUEUES, *STREAMING_QUEUES)))
    raise ValueError(f"unknown flows demo scenario {scenario!r}")


@asynccontextmanager
async def running_flows_worker(
    environment: DemoEnvironment,
    *,
    scenario: str,
    max_concurrency: int,
    log_path: Path,
    extra_env: Mapping[str, str] | None = None,
    allow_nonzero_exit: bool = False,
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one real worker subprocess for the named flows demo scenario."""
    async with _running_worker(
        environment,
        worker_module=WORKER_MODULE,
        worker_label_prefix="flows",
        scenario=scenario,
        queues=_scenario_queues(scenario),
        log_path=log_path,
        workflows_enabled=True,
        max_concurrency=max_concurrency,
        extra_env=extra_env,
        allow_nonzero_exit=allow_nonzero_exit,
    ) as worker:
        yield worker


async def create_static_run(
    pool: asyncpg.Pool,
    schema: str,
    *,
    identity_key: str | None = None,
) -> RunClaim:
    """Create one run of the static DAG workflow."""
    from examples.flows_demo.app import ITEMS, WORKFLOW_NAME, BatchSpec, flows_app

    runner = FlowRunner(flows_app.get(WORKFLOW_NAME), pool, schema)
    return await runner.create_flow(
        input=BatchSpec(items=list(ITEMS)),
        identity_key=identity_key,
    )


async def wait_for_static_completion(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: str,
    worker: WorkerProcess,
) -> RunReview:
    """Resolve pending review holds and wait for the run and its hook to settle."""
    from examples.flows_demo.app import flows_app

    reviewer = RunReviewer(pool, schema, workflow_app=flows_app)
    hitl = HitlClient(pool, schema)
    resolved: set[str] = set()

    async def _completed_run() -> RunReview | None:
        run = await reviewer.get_run(flow_id)
        if run is None:
            return None
        if run.root_status in TERMINAL_STATUSES:
            decisions = await reviewer.list_decisions(flow_id)
            if any(decision.name == "run.terminal" for decision in decisions.items):
                return run
            return None
        for hold in await hitl.list(run=flow_id):
            if hold.signal_name != "Approval" or hold.hold_id in resolved:
                continue
            delivery = await hitl.resolve(
                hold.hold_id,
                {"verdict": "approve", "note": "ship it"},
                principal="flows-demo:run_demo",
            )
            if delivery.status == "refused":
                raise RuntimeError(f"review hold {hold.hold_id} was refused: {delivery.reason}")
            resolved.add(hold.hold_id)
        return None

    return await wait_until(
        "the static workflow run to reach terminal and settle its on_terminal hook",
        _completed_run,
        budget_seconds=120.0,
        worker=worker,
    )


async def wait_for_terminal_run(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: str,
    worker: WorkerProcess,
) -> RunReview:
    """Wait for a workflow root to reach any terminal status."""
    reviewer = RunReviewer(pool, schema)

    async def _terminal_run() -> RunReview | None:
        run = await reviewer.get_run(flow_id)
        if run is not None and run.root_status in TERMINAL_STATUSES:
            return run
        return None

    return await wait_until(
        "the workflow run to reach a terminal status",
        _terminal_run,
        budget_seconds=120.0,
        worker=worker,
    )


async def describe_failed_steps(
    pool: asyncpg.Pool,
    schema: str,
    flow_id: str,
) -> str:
    """Return one readable summary of a run's failed step rows."""
    reviewer = RunReviewer(pool, schema)
    steps = (await reviewer.list_steps(flow_id, limit=200)).items
    failed = [step for step in steps if step.status == "failed"]
    if not failed:
        return "no failed step rows reported"
    return "; ".join(
        f"{step.step_key}[{step.map_index}] {step.error_class}: {step.error_message}"
        for step in failed
    )


async def wait_for_worker_exit(worker: WorkerProcess, *, timeout_seconds: float = 60.0) -> int:
    """Wait for a crash-drill worker to exit on its own and return its status."""
    try:
        returncode = await asyncio.wait_for(worker.proc.wait(), timeout=timeout_seconds)
    except TimeoutError as exc:
        raise RuntimeError(
            f"worker pid {worker.pid} did not exit within {timeout_seconds:g}s; "
            f"log tail:\n{worker.log_tail()}"
        ) from exc
    return int(returncode or 0)

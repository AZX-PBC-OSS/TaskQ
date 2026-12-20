"""Command-line entry point for the tenant fairness demo.

Runs one or all scenarios against a real PostgreSQL schema through real
TaskQ worker processes and public APIs:

    TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \\
    TASKQ_ENVIRONMENT=dev \\
        uv run python -m examples.tenant_fairness_demo.run_demo --scenario all

Three scenarios cover the tenant isolation surfaces:

1. ``fairness``: vanilla actors on a round-robin queue with fairness keys,
   a per-partition concurrency budget, noisy-neighbor isolation, and live
   partition inspection through ``fetch_queue_partitions`` and
   ``taskq queues partitions``.
2. ``cost``: a keyed PostgreSQL-backed cost function on a vanilla actor, an
   observable over-capacity ``RateLimitCostExceededError`` refusal, and
   independent per-tenant buckets.
3. ``workflow``: a multi-tenant workflow map with a keyed rate limit running
   through real worker composition.
"""

from __future__ import annotations

import argparse
import asyncio
import signal
from collections.abc import Awaitable, Callable, Sequence

from examples._demo_runtime import DemoEnvironment, apply_migrations, emit_evidence
from examples.tenant_fairness_demo.cost import run_cost
from examples.tenant_fairness_demo.fairness import run_fairness
from examples.tenant_fairness_demo.runtime import resolve_environment
from examples.tenant_fairness_demo.workflow import run_workflow

type ScenarioRunner = Callable[[DemoEnvironment], Awaitable[object]]

SCENARIOS: dict[str, ScenarioRunner] = {
    "fairness": run_fairness,
    "cost": run_cost,
    "workflow": run_workflow,
}

SCENARIO_ORDER: tuple[str, ...] = ("fairness", "cost", "workflow")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.tenant_fairness_demo.run_demo",
        description="Run the tenant fairness demos against a real PostgreSQL instance.",
    )
    parser.add_argument(
        "--scenario",
        default="all",
        choices=("all", *SCENARIO_ORDER),
        help="Scenario to run, or 'all' to run every scenario in order (default).",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="PostgreSQL DSN (defaults to TASKQ_PG_DSN or the local compose stack).",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help="Schema to migrate and use (defaults to TASKQ_SCHEMA_NAME or tenant_demo).",
    )
    return parser


async def run_scenario(name: str, environment: DemoEnvironment) -> None:
    if name == "all":
        for scenario_name in SCENARIO_ORDER:
            evidence = await SCENARIOS[scenario_name](environment)
            emit_evidence(scenario_name, evidence)
        return
    evidence = await SCENARIOS[name](environment)
    emit_evidence(name, evidence)


async def _run(namespace: argparse.Namespace) -> int:
    environment = resolve_environment(dsn=namespace.dsn, schema=namespace.schema)
    await apply_migrations(environment)
    await run_scenario(namespace.scenario, environment)
    return 0


async def _run_with_termination(namespace: argparse.Namespace) -> int:
    """Turn SIGTERM into task cancellation so scenario cleanup can finish."""
    task = asyncio.current_task()
    if task is None:
        return await _run(namespace)
    loop = asyncio.get_running_loop()
    terminated = False

    def _request_termination() -> None:
        nonlocal terminated
        terminated = True
        task.cancel()

    try:
        loop.add_signal_handler(signal.SIGTERM, _request_termination)
    except (NotImplementedError, RuntimeError):
        return await _run(namespace)
    try:
        return await _run(namespace)
    except asyncio.CancelledError:
        if terminated:
            return 128 + signal.SIGTERM
        raise
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    namespace = parser.parse_args(list(argv) if argv is not None else None)
    return asyncio.run(_run_with_termination(namespace))


if __name__ == "__main__":
    raise SystemExit(main())

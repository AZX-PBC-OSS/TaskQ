"""Command-line entry point for the actor patterns demo."""

from __future__ import annotations

import argparse
import asyncio
import signal
from collections.abc import Awaitable, Callable, Sequence

from examples._demo_runtime import DemoEnvironment, apply_migrations, emit_evidence
from examples.actor_patterns_demo import (
    credential_reload,
    defaults_and_tags,
    dlq_lifecycle,
    fault_isolation,
    watch_events,
)
from examples.actor_patterns_demo.runtime import resolve_environment

type ScenarioRunner = Callable[[DemoEnvironment], Awaitable[object]]

SCENARIOS: dict[str, ScenarioRunner] = {
    "defaults": defaults_and_tags.run_defaults,
    "dlq": dlq_lifecycle.run_dlq,
    "events": watch_events.run_events,
    "isolation": fault_isolation.run_isolation,
    "reload": credential_reload.run_reload,
}

SCENARIO_ORDER: tuple[str, ...] = ("defaults", "dlq", "events", "isolation", "reload")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.actor_patterns_demo",
        description="Run the actor pattern demos against a real PostgreSQL instance.",
    )
    parser.add_argument(
        "--scenario",
        required=True,
        choices=("all", *SCENARIO_ORDER),
        help="Scenario to run, or 'all' to run every scenario in order.",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="PostgreSQL DSN (defaults to TASKQ_PG_DSN or the local compose stack).",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help="Schema to migrate and use (defaults to TASKQ_SCHEMA_NAME or actor_patterns_demo).",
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

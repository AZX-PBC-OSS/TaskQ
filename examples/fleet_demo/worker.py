"""Worker process entry point for the fleet demo.

The demo starts one worker subprocess per phase. The shared example runtime
passes a single scenario selector, ``fleet``, so the worker follows the same
launch contract as the other executable example packages. Importing the
workflow module registers the demo's workflow definitions for the worker's
boot projection.
"""

from __future__ import annotations

import sys

import examples.fleet_demo.workflows  # noqa: F401  # pyright: ignore[reportUnusedImport]  # Why: importing the workflow module registers its WorkflowApp for the worker boot projection.
from examples.fleet_demo.actors import FLEET_ACTORS
from taskq.settings import WorkerSettings
from taskq.worker import run_worker_to_exit, worker_main_async

SCENARIO = "fleet"


async def run_worker() -> int:
    """Run the production worker bootstrap with every fleet actor and cron."""
    return await worker_main_async(
        WorkerSettings.load(),
        actor_registry=FLEET_ACTORS,
    )


def main(argv: list[str]) -> int:
    if argv != [SCENARIO]:
        print(f"usage: python -m examples.fleet_demo.worker {SCENARIO}", file=sys.stderr)
        return 2
    return run_worker_to_exit(run_worker())


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

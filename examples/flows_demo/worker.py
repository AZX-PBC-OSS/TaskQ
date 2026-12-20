"""Worker process entry point for the flows demo.

The CLI starts one worker subprocess per scenario as
``python -m examples.flows_demo.worker static|streaming|all``. Importing the
scenario module registers its ``WorkflowApp`` definitions with the boot
projection, and the public ``worker_main_async`` bootstrap runs the queue
consumers, leader sweeps, and workflow execution seam.
"""

from __future__ import annotations

import importlib
import sys

from taskq.settings import WorkerSettings
from taskq.worker import run_worker_to_exit, worker_main_async

SCENARIO_MODULES: dict[str, tuple[str, ...]] = {
    "static": ("examples.flows_demo.app",),
    "streaming": ("examples.flows_demo.streaming",),
    "all": ("examples.flows_demo.app", "examples.flows_demo.streaming"),
}


async def run_worker(scenario: str) -> int:
    """Run the production worker bootstrap for *scenario*."""
    for module_name in SCENARIO_MODULES[scenario]:
        importlib.import_module(module_name)
    settings = WorkerSettings.load()
    return await worker_main_async(
        settings,
        actor_registry={},
        cron_registry=[],
    )


def main(argv: list[str]) -> int:
    if len(argv) != 1 or argv[0] not in SCENARIO_MODULES:
        print(
            f"usage: python -m examples.flows_demo.worker {{{','.join(SCENARIO_MODULES)}}}",
            file=sys.stderr,
        )
        return 2
    return run_worker_to_exit(run_worker(argv[0]))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

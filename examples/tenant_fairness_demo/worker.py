"""Worker process entry point for the tenant fairness demo.

The CLI starts one worker subprocess per scenario as
``python -m examples.tenant_fairness_demo.worker <scenario>``. The
subprocess loads ``WorkerSettings`` from its environment exactly like the
production worker entry points and runs the public ``worker_main_async``
bootstrap with the scenario's actor registry. The workflow scenario imports
the workflow app module before the boot so its definitions are registered
for projection.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from typing import Any

from examples.tenant_fairness_demo import cost, fairness
from taskq import ActorRef
from taskq.settings import WorkerSettings
from taskq.worker import run_worker_to_exit, worker_main_async

SCENARIO_ACTORS: dict[str, Mapping[str, ActorRef[Any, Any]]] = {
    "fairness": fairness.ACTORS,
    "cost": cost.ACTORS,
    "workflow": {},
}


async def run_worker(scenario: str) -> int:
    """Run the production worker bootstrap for *scenario*."""
    if scenario == "workflow":
        # Importing the app module constructs ``tenant_app``, which registers
        # it for the boot's workflow projection and capability stamp.
        from examples.tenant_fairness_demo import app as _app_module

        _ = _app_module.tenant_app
    settings = WorkerSettings.load()
    return await worker_main_async(
        settings,
        actor_registry=SCENARIO_ACTORS[scenario],
        cron_registry=[],
    )


def main(argv: list[str]) -> int:
    if len(argv) != 1 or argv[0] not in SCENARIO_ACTORS:
        print(
            f"usage: python -m examples.tenant_fairness_demo.worker "
            f"{{{','.join(SCENARIO_ACTORS)}}}",
            file=sys.stderr,
        )
        return 2
    return run_worker_to_exit(run_worker(argv[0]))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

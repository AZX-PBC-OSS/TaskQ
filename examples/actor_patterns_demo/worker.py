"""Worker process entry point for the actor patterns demo.

The CLI starts one worker subprocess per scenario as
``python -m examples.actor_patterns_demo.worker <scenario>``. The
subprocess loads ``WorkerSettings`` from its environment exactly like the
production worker entry points. The reload scenario additionally builds
provider-backed worker connections with the shared lease-capped
``ReloadSchedule`` and the rotating-file credential provider.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from typing import Any

from examples.actor_patterns_demo import (
    credential_reload,
    defaults_and_tags,
    dlq_lifecycle,
    fault_isolation,
    watch_events,
)
from taskq import ActorRef
from taskq.auth import build_worker_connections
from taskq.settings import WorkerSettings
from taskq.worker import run_worker_to_exit, worker_main_async

SCENARIO_ACTORS: dict[str, Mapping[str, ActorRef[Any, Any]]] = {
    "defaults": defaults_and_tags.ACTORS,
    "dlq": dlq_lifecycle.ACTORS,
    "events": watch_events.ACTORS,
    "isolation": fault_isolation.ACTORS,
    "reload": credential_reload.ACTORS,
}


async def run_worker(scenario: str) -> int:
    """Run the production worker bootstrap for *scenario*."""
    settings = WorkerSettings.load()
    actors = SCENARIO_ACTORS[scenario]
    if scenario == "reload":
        provider = credential_reload.FileCredentialProvider()
        schedule = credential_reload.build_reload_schedule()
        connections = build_worker_connections(
            settings,
            pg_provider=provider,
            reload_schedule=schedule,
        )
        return await worker_main_async(
            settings,
            actor_registry=actors,
            cron_registry=[],
            connections=connections,
            pg_credential_provider=provider,
        )
    return await worker_main_async(
        settings,
        actor_registry=actors,
        cron_registry=[],
    )


def main(argv: list[str]) -> int:
    if len(argv) != 1 or argv[0] not in SCENARIO_ACTORS:
        print(
            f"usage: python -m examples.actor_patterns_demo.worker {{{','.join(SCENARIO_ACTORS)}}}",
            file=sys.stderr,
        )
        return 2
    return run_worker_to_exit(run_worker(argv[0]))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

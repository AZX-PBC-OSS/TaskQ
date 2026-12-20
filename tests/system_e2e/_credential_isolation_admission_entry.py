"""Worker entry for the keyed cost admission system scenario.

Spawned as ``sys.executable -m tests.system_e2e._credential_isolation_admission_entry``.
Uses the production ``worker_main_async`` startup with the admission actor
registry, which needs no credential provider or Redis broker.
"""

import asyncio
import faulthandler
import signal
import sys

from taskq.settings import WorkerSettings
from taskq.worker.run import worker_main_async
from tests.system_e2e._credential_isolation_app import ADMISSION_ACTORS as REGISTRY

if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    try:
        with asyncio.Runner() as runner:
            code = runner.run(
                worker_main_async(
                    settings,
                    actor_registry=REGISTRY,
                    cron_registry=[],
                    ignore_sigterm_on_exit=True,
                )
            )
        sys.exit(code)
    except KeyboardInterrupt:
        sys.exit(0)

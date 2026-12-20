"""Worker subprocess entry point for the partition operations system scenarios.

Spawned as ``sys.executable -m tests.system_e2e._partition_ops_entry`` with
the worker's ``TASKQ_*`` environment set by the spawning scenario. Mirrors
``_worker_entry.py``: production ``WorkerSettings.load()`` and
``_main(settings, actor_registry=REGISTRY)``, with the registry imported from
``_partition_ops_app``. Importing the app module also registers its declared
cron schedule, which the bootstrap discovers through the production scheduler
registry.
"""

import faulthandler
import signal
import sys

from taskq.scheduler import get_registered_crons
from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit
from tests.system_e2e._partition_ops_app import ACTORS as REGISTRY

if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    try:
        sys.exit(
            run_worker_to_exit(
                _main(settings, actor_registry=REGISTRY, _cron_registry=get_registered_crons())
            )
        )
    except KeyboardInterrupt:
        sys.exit(0)

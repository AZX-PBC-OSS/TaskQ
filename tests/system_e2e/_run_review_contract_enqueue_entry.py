"""Worker subprocess entry point for the enqueue contract scenario.

Mirrors the other system entries: production ``WorkerSettings.load()`` and
``_main`` bootstrap with the actor registry imported from the shared app
module.
"""

import faulthandler
import signal
import sys

from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit
from tests.system_e2e._run_review_contract_enqueue import ACTORS as REGISTRY

if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    try:
        sys.exit(run_worker_to_exit(_main(settings, actor_registry=REGISTRY)))
    except KeyboardInterrupt:
        sys.exit(0)

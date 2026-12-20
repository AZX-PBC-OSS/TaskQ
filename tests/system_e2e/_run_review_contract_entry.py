"""Worker subprocess entry point for the run review system scenarios.

The imported workflow app is the capability stamp: it registers the compiled
static DAG and projects its actor cohorts at boot, while the lineage actors
are served through the normal actor registry.
"""

import faulthandler
import signal
import sys

from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit
from tests.system_e2e import _run_review_contract_app as _contract_app_module
from tests.system_e2e._run_review_contract_lineage import ACTORS as LINEAGE_ACTORS

REGISTRY: dict[str, object] = dict(LINEAGE_ACTORS)

#: The app module is the workflow capability witness: importing it registers the app.
CONTRACT_APP_MODULE = _contract_app_module

if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    try:
        sys.exit(run_worker_to_exit(_main(settings, actor_registry=REGISTRY)))
    except KeyboardInterrupt:
        sys.exit(0)

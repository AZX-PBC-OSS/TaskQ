"""Worker subprocess entry point for the workflow recovery system scenarios.

Same shape as :mod:`tests.system_e2e._wf_entry`: the imported workflow app is
the workflow-execution capability stamp, the production bootstrap projects its
cohorts and reservations, and the actor registry stays empty because every
scenario body is a registered workflow body.
"""

import faulthandler
import signal
import sys

from taskq.settings import WorkerSettings
from taskq.worker.run import _main, run_worker_to_exit
from tests.system_e2e import _wf_recovery_app as _wf_recovery_app_module

REGISTRY: dict[str, object] = {}

#: The app module is the capability witness: importing it registers the app.
RECOVERY_APP_MODULE = _wf_recovery_app_module

if __name__ == "__main__":
    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    try:
        sys.exit(run_worker_to_exit(_main(settings, actor_registry=REGISTRY)))
    except KeyboardInterrupt:
        sys.exit(0)

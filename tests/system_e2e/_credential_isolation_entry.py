"""Worker entry for the live credential reload scenario.

Spawned as ``sys.executable -m tests.system_e2e._credential_isolation_entry``.
It mirrors the production ``taskq worker`` credential wiring: resolve the
configured ``TASKQ_PG_CREDENTIAL_PROVIDER`` reference, build the uniform
provider-backed ``WorkerConnections`` with ``build_worker_connections``, and
enter ``worker_main_async`` so logging, signal handlers, and the full
bootstrap are the production ones.

The Redis client is wrapped in a factory calling the same
``build_redis_client`` the DSN path uses, so SIGHUP replaces the Redis client
alongside every Postgres pool without coupling the scenario to Redis ACL
credentials.

The observation binding around ``open_worker_deps`` and
``MaintenanceLeader.run`` only records live objects in this worker process for
the test's observation actor; it does not change production behaviour.
"""

import asyncio
import contextlib
import faulthandler
import signal
import sys
from collections.abc import AsyncGenerator
from typing import Any

from taskq._cli_common import load_pg_credential_provider
from taskq._redis_client import build_redis_client
from taskq.auth import PgCredentialProvider, build_worker_connections
from taskq.connections import WorkerConnections
from taskq.settings import WorkerSettings
from taskq.worker import _bootstrap as bootstrap_module
from taskq.worker import leader as leader_module
from taskq.worker.deps import WorkerDeps
from taskq.worker.deps import open_worker_deps as real_open_worker_deps
from taskq.worker.run import worker_main_async
from tests.system_e2e import _credential_isolation_app as app_module

if __name__ == "__main__":

    @contextlib.asynccontextmanager
    async def _observing_open_worker_deps(
        settings: WorkerSettings, *, connections: WorkerConnections | None = None
    ) -> AsyncGenerator[WorkerDeps, None]:
        async with real_open_worker_deps(settings, connections=connections) as deps:
            app_module.bind_observed_deps(deps)
            try:
                yield deps
            finally:
                app_module.bind_observed_deps(None)

    _original_leader_run = leader_module.MaintenanceLeader.run

    async def _observing_leader_run(self: Any, shutdown: asyncio.Event) -> None:
        app_module.bind_observed_leader(self)
        try:
            await _original_leader_run(self, shutdown)
        finally:
            app_module.bind_observed_leader(None)

    # Test-only observation seams: the bootstrap imports open_worker_deps into
    # its own module namespace, and leader instances resolve run() on the class.
    bootstrap_module.open_worker_deps = _observing_open_worker_deps  # type: ignore[assignment]  # Why: replace the bootstrap module's imported binding with the observation wrapper for this test worker process.
    leader_module.MaintenanceLeader.run = _observing_leader_run  # type: ignore[method-assign]  # Why: observe the live leader instance through the class method for this test worker process.

    faulthandler.register(signal.SIGUSR2, all_threads=True)
    settings = WorkerSettings.load()
    pg_ref = settings.pg_credential_provider
    if pg_ref is None:
        raise RuntimeError("the credential reload worker requires TASKQ_PG_CREDENTIAL_PROVIDER")
    provider: PgCredentialProvider | None = load_pg_credential_provider(
        pg_ref, option="--pg-credential-provider"
    )
    if provider is None:
        raise RuntimeError(
            "the credential reload worker requires a credential provider, not static DSN auth"
        )
    connections: WorkerConnections = build_worker_connections(settings, pg_provider=provider)

    async def _redis_client_factory() -> Any:
        if settings.redis_url is None:
            raise RuntimeError("a Redis client factory needs TASKQ_REDIS_URL")
        return build_redis_client(
            str(settings.redis_url),
            protocol=settings.redis_protocol,
        )

    connections.redis_client_factory = _redis_client_factory

    try:
        with asyncio.Runner() as runner:
            code = runner.run(
                worker_main_async(
                    settings,
                    actor_registry=app_module.RELOAD_ACTORS,
                    cron_registry=[],
                    connections=connections,
                    pg_credential_provider=provider,
                    ignore_sigterm_on_exit=True,
                )
            )
        sys.exit(code)
    except KeyboardInterrupt:
        sys.exit(0)

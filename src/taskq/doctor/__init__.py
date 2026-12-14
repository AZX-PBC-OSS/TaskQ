"""``taskq doctor``: the read-only health report.

Three layers, one direction:

* :mod:`taskq.doctor.fetchers` — the bounded, SELECT-only database reads;
* :mod:`taskq.doctor.engine` (with :mod:`taskq.doctor.pg_engine`) — the pure
  analysis, one finding family per module-level function;
* :mod:`taskq.doctor.render` — the ``typer.echo`` formatting.

:func:`run` wires them in that order for the ``taskq doctor`` command, which
is left with the CLI's own concerns (option parsing, actor-registry loading,
settings, and the ``doctor failed:`` failure contract).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from taskq._close import registry_has_isolated_actors
from taskq.actor import ActorRef
from taskq.auth import PgCredentialProvider
from taskq.doctor.engine import (
    DoctorContext,
    doctor_report,
    scan_unknown_taskq_env_vars,
    unknown_taskq_env_vars,
)
from taskq.doctor.fetchers import collect
from taskq.doctor.render import render_report
from taskq.settings import WorkerSettings

__all__ = ["run", "unknown_taskq_env_vars"]


async def run(
    settings: WorkerSettings,
    registry: Mapping[str, ActorRef[Any, Any]],
    platform_grace_seconds: float | None = None,
    *,
    pg_provider: PgCredentialProvider | None = None,
) -> None:
    """Render the whole report for the connected deployment.

    ``platform_grace_seconds`` is the operator's orchestrator stop grace
    when they supplied one: it is the only input the worker itself cannot
    observe, so it is the only one the command cannot derive.

    ``pg_provider`` is the credential provider the command's
    ``--pg-credential-provider`` / ``TASKQ_PG_CREDENTIAL_PROVIDER``
    resolved; ``None`` keeps the DSN path (see
    :func:`taskq.doctor.fetchers.collect`).
    """
    reads = await collect(settings, pg_provider=pg_provider)
    has_isolated_actors = registry_has_isolated_actors(registry)
    context = DoctorContext(
        registry=registry,
        reads=reads,
        # Scanned across the process environment and .env* cascade according to
        # DOTENV_READ_*: the settings load cannot see a name it does not define,
        # which is why the scan is part of the report (see
        # scan_unknown_taskq_env_vars).
        unknown_env_vars=scan_unknown_taskq_env_vars(),
        timescaledb_flag=settings.timescaledb_hypertables,
        worst_case_shutdown_seconds=settings.worst_case_shutdown_seconds_for(
            has_isolated_actors=has_isolated_actors,
        ),
        platform_grace_seconds=platform_grace_seconds,
    )
    render_report(context, doctor_report(context))

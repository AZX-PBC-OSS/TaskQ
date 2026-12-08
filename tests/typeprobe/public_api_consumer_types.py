"""Consumer type checks for promoted backend, TimescaleDB, observability,
worker logging, and Redis-protocol public exports.

Executed under both pinned ``pyright`` (strict mode) and ``ty`` by
``tests/typeprobe/_gate.py``: documented consumer import paths and call shapes
must produce zero diagnostics, and the marked invalid Redis-protocol assignment
must fail on both checkers.
"""

from __future__ import annotations

from collections.abc import Coroutine
from datetime import datetime
from typing import Any

import asyncpg
import structlog

from taskq import JobRow, TaskQ, WorkerSettings, retention_policy_floor
from taskq.auth import RedisCredentialProvider, make_redis_client_factory
from taskq.backend import (
    JobRow as BackendJobRow,
)
from taskq.backend import (
    clear_timescaledb_availability_cache as backend_clear_cache,
)
from taskq.backend import (
    retention_policy_floor as backend_retention_policy_floor,
)
from taskq.connections import RedisFactory
from taskq.obs import (
    ExcInfoSafeBoundLogger,
    events_level_filter,
    get_events_level,
    install_events_level_filter,
    is_logging_configured,
    safe_exception_parts,
    set_events_level,
)
from taskq.settings import TaskQSettings
from taskq.timescale import (
    clear_timescaledb_availability_cache as timescale_clear_cache,
)
from taskq.timescale import (
    retention_policy_floor as timescale_retention_policy_floor,
)
from taskq.worker import (
    run_worker_to_exit,
    worker_main,
    worker_main_async,
)
from taskq.worker.health import check_live
from taskq.worker.run import (
    worker_main as run_worker_main,
)
from taskq.worker.run import (
    worker_main_async as run_worker_main_async,
)


def accept_job_row(row: JobRow) -> BackendJobRow:
    """``taskq.JobRow`` and ``taskq.backend.JobRow`` are interchangeable types."""
    return row


async def query_retention_floors(
    conn: asyncpg.Connection,
    now: datetime | None = None,
) -> tuple[datetime | None, datetime | None, datetime | None]:
    """All three public ``retention_policy_floor`` paths type-check cleanly."""
    floor_top: datetime | None = await retention_policy_floor(
        conn, "taskq", "job_events", "occurred_at", now=now
    )
    floor_backend: datetime | None = await backend_retention_policy_floor(
        conn, "taskq", "jobs_archive", "finished_at"
    )
    floor_timescale: datetime | None = await timescale_retention_policy_floor(
        conn, "taskq", "job_events", "occurred_at"
    )
    backend_clear_cache()
    timescale_clear_cache()
    return floor_top, floor_backend, floor_timescale


def configure_embedded_host_logging() -> tuple[str, bool, bool]:
    """Declarative and imperative ``taskq.obs`` host-logging APIs type-check cleanly."""

    def render_exc_info(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        parts = safe_exception_parts(event_dict.pop("exc_info", None))
        if parts is not None:
            event_dict.update(parts)
        return event_dict

    processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        events_level_filter,
        render_exc_info,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=processors,
        wrapper_class=ExcInfoSafeBoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
    )
    installed: bool = install_events_level_filter()
    set_events_level("warning")
    level: str = get_events_level()
    configured: bool = is_logging_configured()
    return level, installed, configured


def run_worker_sync_without_clobbering_logging(settings: WorkerSettings) -> tuple[int, int]:
    """Synchronous ``worker_main`` accepts keyword-only ``configure_logging``."""
    rc_pkg: int = worker_main(settings, configure_logging=False)
    rc_run: int = run_worker_main(settings, configure_logging=True)
    return rc_pkg, rc_run


async def run_worker_async_without_clobbering_logging(
    settings: WorkerSettings,
) -> tuple[int, int]:
    """Asynchronous ``worker_main_async`` accepts keyword-only ``configure_logging``."""
    rc_pkg: int = await worker_main_async(settings, configure_logging=False)
    rc_run: int = await run_worker_main_async(settings, configure_logging=True)
    return rc_pkg, rc_run


async def probe_event_loop_liveness() -> tuple[bool, str]:
    """The promoted ``check_live`` accepts its validated keyword-only timeout."""
    ok, reason = await check_live(timeout=5.0)
    return ok, reason


def exit_via_lazy_worker_reexport(coro: Coroutine[Any, Any, int]) -> int:
    """The lazy ``taskq.worker.run_worker_to_exit`` re-export has the run-module callable's shape."""
    return run_worker_to_exit(coro)


def redis_protocol_assigns_into_typed_redis_doors(
    settings: TaskQSettings,
    provider: RedisCredentialProvider,
) -> tuple[RedisFactory, TaskQ]:
    """``settings.redis_protocol`` assigns directly into both typed Redis doors.

    The settings field narrows to ``Literal[2, 3] | None`` statically (its
    validator enforces that closed set at runtime), so consumers pass it into
    ``make_redis_client_factory`` and ``TaskQ`` without re-validating or
    casting.
    """
    factory: RedisFactory = make_redis_client_factory(
        "redis://localhost:6379",
        provider,
        protocol=settings.redis_protocol,
    )
    client = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="redis://localhost:6379",
        redis_protocol=settings.redis_protocol,
    )
    return factory, client


def redis_protocol_field_rejects_unvalidated_integers(settings: TaskQSettings) -> None:
    """The settings field exposes only the validated RESP versions statically."""
    settings.redis_protocol = 4  # MUST_ERROR(reportAttributeAccessIssue, invalid-assignment): an arbitrary integer is outside Literal[2, 3] | None

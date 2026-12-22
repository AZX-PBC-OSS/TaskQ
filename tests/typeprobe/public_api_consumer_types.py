"""Consumer type checks for promoted backend, TimescaleDB, observability,
worker logging, Redis-protocol, and operational-read public exports.

Executed under both pinned ``pyright`` (strict mode) and ``ty`` by
``tests/typeprobe/_gate.py``: documented consumer import paths and call shapes
must produce zero diagnostics, and the marked invalid Redis-protocol assignment
must fail on both checkers.
"""

from __future__ import annotations

from collections.abc import Callable, Coroutine, Mapping, MutableMapping
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import structlog
from fastapi import Request
from pydantic import BaseModel

from taskq import (
    DeadLetterSummary,
    JobHandle,
    JobRow,
    JobsClient,
    JobStatus,
    NotFinished,
    PgCredential,
    ProgressEvent,
    ProgressTreeTooLargeError,
    QueueDepthSummary,
    QueueSummary,
    ReloadSchedule,
    TaskQ,
    WorkerFleetSummary,
    WorkerInfo,
    WorkerSettings,
    retention_policy_floor,
)
from taskq.aad import AadCredential, EntraIdPgProvider, EntraIdProvider, EntraIdRedisProvider
from taskq.auth import (
    PgCredentialProvider,
    RedisCredentialProvider,
    build_worker_connections,
    make_redis_client_factory,
)
from taskq.backend import (
    DeadLetterSummary as BackendDeadLetterSummary,
)
from taskq.backend import (
    JobRow as BackendJobRow,
)
from taskq.backend import (
    QueueDepthSummary as BackendQueueDepthSummary,
)
from taskq.backend import (
    QueueSummary as BackendQueueSummary,
)
from taskq.backend import (
    WorkerFleetSummary as BackendWorkerFleetSummary,
)
from taskq.backend import (
    WorkerInfo as BackendWorkerInfo,
)
from taskq.backend import (
    clear_timescaledb_availability_cache as backend_clear_cache,
)
from taskq.backend import (
    retention_policy_floor as backend_retention_policy_floor,
)
from taskq.backend._protocol import JobId
from taskq.client import NotFinished as ClientNotFinished
from taskq.client import worst_case_client_close_timeout
from taskq.connections import (
    CheckoutPool,
    PoolLifecycleKwargs,
    RedisFactory,
    WorkerConnections,
    pool_lifecycle_kwargs,
)
from taskq.migrate import apply_pending_locked
from taskq.obs import (
    ExcInfoSafeBoundLogger,
    events_level_filter,
    get_events_level,
    install_events_level_filter,
    is_logging_configured,
    otel_span_processor,
    safe_exception_parts,
    set_events_level,
)
from taskq.settings import TaskQSettings
from taskq.testing import PruneResult as TestingPruneResult
from taskq.testing.pg import prune_terminal_jobs
from taskq.timescale import (
    clear_timescaledb_availability_cache as timescale_clear_cache,
)
from taskq.timescale import (
    retention_policy_floor as timescale_retention_policy_floor,
)
from taskq.types import ArchiveExpiryResult, PruneResult
from taskq.web.admin import (
    AdminBlueprint,
    AdminBundle,
    AdminPoolUnavailableError,
    compile_admin_router,
    create_router,
    setup_admin_state,
    teardown_admin_state,
)
from taskq.web.progress import (
    AdminPoolUnavailableError as ProgressAdminPoolUnavailableError,
)
from taskq.web.progress import create_router as create_progress_router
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
from taskq.workflows import AggregateRead, read_map_aggregate
from taskq.workflows._sql import WorkflowSql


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


class _EmbeddedHostApp:
    """Minimal structural host app satisfying ``HostApplication`` without optional extras."""

    state: Any
    exception_handlers: MutableMapping[Any, Callable[..., Any]]
    middleware_stack: Any

    def add_exception_handler(
        self, exc_class_or_status_code: int | type[Exception], handler: Callable[..., Any]
    ) -> None: ...

    def build_middleware_stack(self) -> Any: ...


def tear_down_an_embedded_admin(app: _EmbeddedHostApp) -> None:
    """The admin lifecycle pair type-checks from its documented import path: a
    host application satisfying the structural contract is what the synchronous
    teardown boundary accepts, and it returns nothing to await."""
    teardown_admin_state(app)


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
        otel_span_processor,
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


def wire_live_progress_resolvers(pool: asyncpg.Pool, redis_client: Any) -> None:
    """Zero-argument and asynchronous live resource resolvers type-check."""

    def resolve_pool() -> asyncpg.Pool:
        return pool

    async def resolve_pool_async() -> asyncpg.Pool:
        return pool

    async def resolve_redis() -> Any:
        return redis_client

    create_progress_router(
        resolve_pg_pool=resolve_pool,
        resolve_redis_client=resolve_redis,
    )
    create_progress_router(
        resolve_pg_pool=resolve_pool_async,
        resolve_redis_client=resolve_redis,
    )


def wire_the_progress_router_from_a_held_client(
    client: TaskQ, request_dependency: Callable[..., Any]
) -> None:
    """A held ``TaskQ`` client supplies the progress routes' pool, Redis client,
    schema, and live resolvers, and composes with the auth and stream options."""
    create_progress_router(
        client=client,
        auth_dependency=request_dependency,
        sse_heartbeat_interval=timedelta(seconds=30),
        max_sse_connections=4,
        include_in_schema=True,
    )


def baseline_pool_unavailable_handler(
    exc: AdminPoolUnavailableError,
) -> tuple[type[Exception], str]:
    """A host's baseline 503 handler annotates the refusal from the public
    ``taskq.web.admin`` path and catches what the progress router raises via
    its own public path: one class, two documented import paths."""
    try:
        raise ProgressAdminPoolUnavailableError("no live pool serves this request")
    except AdminPoolUnavailableError as refusal:
        return type(refusal), str(refusal)


def wire_a_dedicated_admin_pool_beside_a_client(
    client: TaskQ,
    render_pool: asyncpg.Pool,
    stream_pool: asyncpg.Pool,
) -> AdminBundle:
    """``pg_pool=`` is the documented admin primary pool override beside
    ``client=``, and a dedicated ``stream_pool`` may ride the same wiring."""
    return create_router(client=client, pg_pool=render_pool, stream_pool=stream_pool)


def bind_the_admin_pool_override_at_readiness(
    app: _EmbeddedHostApp,
    bundle: AdminBundle,
    client: TaskQ,
    render_pool: asyncpg.Pool,
) -> None:
    """Readiness accepts the same pairing: the client owns the lifecycle and
    mutations, the pool serves every admin read."""
    setup_admin_state(app, bundle, client=client, pg_pool=render_pool)


async def grant_the_admin_sse_session(request: Request) -> bool:
    """A host session verifier with the documented SSE re-check shape."""
    return True


def compile_and_bind_the_admin_blueprint(
    pool: asyncpg.Pool,
    stream_pool: asyncpg.Pool,
    request_dependency: Callable[..., Any],
    settings: TaskQSettings,
) -> tuple[AdminBlueprint, AdminBundle, bool]:
    """The compile-once/bind-per-app API types from its documented import path."""
    blueprint: AdminBlueprint = compile_admin_router(
        enable_workflows=True,
        auth_dependency=request_dependency,
        base_path="/admin",
        include_in_schema=False,
        redirect_bare_prefix=True,
    )
    auth_required: bool = blueprint.auth_required
    bundle: AdminBundle = blueprint.bind(
        pool,
        schema="taskq",
        redis_client=None,
        backend=None,
        rate_limit_registry=None,
        actor_fire_policies=None,
        session_verifier=grant_the_admin_sse_session,
        workflow_app=None,
        login_url="/login",
        login_next_param="next",
        home_url="/home",
        client=None,
        stream_pool=stream_pool,
        settings=settings,
    )
    return blueprint, bundle, auth_required


def refuse_compiling_without_the_explicit_workflow_boolean() -> None:
    """The workflow surface is a compile-time choice, never read from settings."""
    compile_admin_router()  # MUST_ERROR(reportCallIssue, missing-argument): enable_workflows is required


def refuse_compiling_with_a_positional_workflow_boolean() -> None:
    """Every compile-time parameter is keyword-only."""
    compile_admin_router(
        True
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): enable_workflows is keyword-only


def refuse_reading_a_public_router_off_a_blueprint(blueprint: AdminBlueprint) -> object:
    """The router stays private: bind() returns the mountable AdminBundle."""
    return blueprint.router  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): a blueprint exposes no public router


def refuse_passing_a_blueprint_to_create_router(blueprint: AdminBlueprint) -> AdminBundle:
    """create_router accepts no blueprint= parameter."""
    return create_router(
        blueprint=blueprint
    )  # MUST_ERROR(reportCallIssue, unknown-argument): blueprint= is not a create_router parameter


def operational_read_dtos_resolve_to_one_class_on_every_import_path(
    queues: QueueSummary,
    depth: QueueDepthSummary,
    fleet: WorkerFleetSummary,
    worker: WorkerInfo,
    dead: DeadLetterSummary,
) -> tuple[
    BackendQueueSummary,
    BackendQueueDepthSummary,
    BackendWorkerFleetSummary,
    BackendWorkerInfo,
    BackendDeadLetterSummary,
]:
    """``taskq`` and ``taskq.backend`` name the same operational-read DTO types."""
    return queues, depth, fleet, worker, dead


async def read_operational_summaries_through_the_client(
    client: JobsClient,
) -> tuple[QueueSummary, WorkerFleetSummary, DeadLetterSummary]:
    """``JobsClient`` exposes all three bounded reads with their keyword bounds."""
    queues: QueueSummary = await client.queue_summary(limit=50, timeout=2.0)
    fleet: WorkerFleetSummary = await client.list_workers(
        liveness_seconds=45, limit=100, timeout=2.0
    )
    fleet_default: WorkerFleetSummary = await client.list_workers(liveness_seconds=None)
    del fleet_default
    dead: DeadLetterSummary = await client.dead_letter_summary(sample_cap=500, timeout=2.0)
    return queues, fleet, dead


async def read_operational_summaries_through_the_facade(
    taskq: TaskQ,
) -> tuple[QueueSummary, WorkerFleetSummary, DeadLetterSummary]:
    """The open ``TaskQ`` facade forwards the same three reads to its client."""
    return (
        await taskq.queue_summary(limit=25),
        await taskq.list_workers(limit=25),
        await taskq.dead_letter_summary(),
    )


def operational_read_fields_hold_the_documented_types(
    queues: QueueSummary,
    depth: QueueDepthSummary,
    worker: WorkerInfo,
    fleet: WorkerFleetSummary,
    dead: DeadLetterSummary,
) -> tuple[object, ...]:
    """Every operational-read field reads as the type the guide documents."""
    queue_page: tuple[QueueDepthSummary, ...] = queues.queues
    queue_fields: tuple[str, int, int, int, bool, int | None] = (
        depth.queue,
        depth.pending,
        depth.scheduled,
        depth.running,
        depth.paused,
        depth.max_concurrent,
    )
    worker_fields: tuple[
        UUID, str, int, tuple[str, ...], datetime, datetime, float, bool, bool, int, str | None
    ] = (
        worker.worker_id,
        worker.hostname,
        worker.pid,
        worker.queues,
        worker.started_at,
        worker.last_seen_at,
        worker.last_seen_age_seconds,
        worker.is_alive,
        worker.is_leader,
        worker.running_jobs,
        worker.worker_label,
    )
    queue_summary_fields: tuple[datetime, int, int, int, float | None, int, bool] = (
        queues.captured_at,
        queues.pending_jobs,
        queues.scheduled_jobs,
        queues.running_jobs,
        queues.oldest_due_age_seconds,
        queues.expired_lease_jobs,
        queues.truncated,
    )
    fleet_fields: tuple[datetime, tuple[WorkerInfo, ...], int, int, bool, int, bool] = (
        fleet.captured_at,
        fleet.workers,
        fleet.active_count,
        fleet.stale_count,
        fleet.has_live_leader,
        fleet.liveness_window_seconds,
        fleet.truncated,
    )
    dead_letter_fields: tuple[bool, int, bool, int, float | None] = (
        dead.installed,
        dead.open_count,
        dead.truncated,
        dead.sample_cap,
        dead.oldest_open_age_seconds,
    )
    return (
        queue_page,
        queue_fields,
        worker_fields,
        queue_summary_fields,
        fleet_fields,
        dead_letter_fields,
    )


def size_a_host_lifespan_around_the_client_close_bound(client: TaskQ) -> float:
    """A host sizes its shutdown deadline from the modelled close tail.

    Both documented doors read as ``float``: the live client's property and the
    ``taskq.client`` helper a host can call before it builds one.
    """
    per_client: float = client.worst_case_close_timeout
    before_a_client_exists: float = worst_case_client_close_timeout(close_providers=True)
    return max(per_client, before_a_client_exists) + 5.0


def token_derived_pg_credential() -> PgCredential:
    """A token-derived principal is a fallback: it fills a user-less DSN only."""
    return PgCredential(
        password="token",
        username="taskq-worker",
        static_username=True,
        override_dsn_username=False,
    )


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


# -- Root-tree progress streaming (``include_children``) --


async def stream_root_tree_progress(taskq: TaskQ, handle: JobHandle[None]) -> list[ProgressEvent]:
    """Both entry points accept ``include_children`` and yield ``ProgressEvent``."""
    events: list[ProgressEvent] = []
    async for event in taskq.progress_stream(handle.job_id, include_children=True):
        events.append(event)
    async for event in taskq.progress_stream(handle.job_id):
        events.append(event)
    async for event in handle.progress_stream(include_children=True):
        events.append(event)
    return events


async def stream_handle_tree_progress(handle: JobHandle[None]) -> tuple[int, int | None]:
    """The handle's tree mode, and the public error it can raise for an
    oversized tree, both type-check through the documented import path."""
    try:
        async for _event in handle.progress_stream(include_children=True):
            pass
    except ProgressTreeTooLargeError as exc:
        return exc.limit, exc.tracked
    return 0, None


async def pass_include_children_positionally(handle: JobHandle[None]) -> None:
    """``include_children`` is keyword-only: a positional bool must red."""
    async for _event in handle.progress_stream(
        True
    ):  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): include_children is keyword-only
        pass


async def pass_taskq_include_children_positionally(taskq: TaskQ, handle: JobHandle[None]) -> None:
    """The facade enforces the same keyword-only tree-mode switch."""
    async for _event in taskq.progress_stream(
        handle.job_id, True
    ):  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): include_children is keyword-only
        pass


# -- Testing terminal-job prune helper --


async def prune_terminal_jobs_through_the_testing_helper(
    conn: asyncpg.Connection,
    retention: timedelta | None = None,
    retention_per_status: Mapping[str, timedelta] | None = None,
) -> PruneResult:
    """Documented helper call shapes type-check from their public path, and
    the result's fields read as the types the guide documents."""
    result: PruneResult = await prune_terminal_jobs(
        conn,
        "taskq",
        retention=retention,
        retention_per_status=retention_per_status,
        archive_retention=timedelta(days=30),
        actor_overrides={"actor_a": timedelta(days=1)},
        batch_size=500,
        statement_timeout_ms=2_000,
        workflows_enabled=True,
    )
    deleted: int = result.total_deleted
    archived: int = result.archived
    by_status: dict[str, int] = result.by_status
    cutoffs: dict[str, datetime] = result.cutoffs
    assert deleted >= 0 and archived >= 0 and by_status is not None and cutoffs is not None
    return result


async def prune_terminal_jobs_with_only_the_defaults(
    conn: asyncpg.Connection,
) -> PruneResult:
    """The zero-boilerplate form: connection only, driver-free result type."""
    return await prune_terminal_jobs(conn)


def prune_results_are_one_class_on_every_import_path(
    from_testing: TestingPruneResult,
    from_types: PruneResult,
    expired: ArchiveExpiryResult,
) -> tuple[PruneResult, datetime]:
    """``taskq.testing``, ``taskq.testing.pg`` and ``taskq.types`` name the same
    result classes, and ``ArchiveExpiryResult`` is interchangeable too."""
    identical: PruneResult = from_testing
    authoritative: PruneResult = from_types
    expire_before: datetime = expired.expire_before
    assert identical is authoritative
    return authoritative, expire_before


# -- Bounded single-read result polling (``poll_result``) --


class _OrderResult(BaseModel):
    order_id: str


def poll_outcome_resolves_to_one_type(outcome: ClientNotFinished) -> NotFinished:
    """``taskq.client.NotFinished`` and ``taskq.NotFinished`` are one type."""
    return outcome


async def poll_result_narrows_a_typed_handle(handle: JobHandle[_OrderResult]) -> str | None:
    """Matching ``NotFinished`` narrows ``R | NotFinished`` to the validated model."""
    outcome = await handle.poll_result(read_timeout=2.0)
    if isinstance(outcome, NotFinished):
        return None
    return outcome.order_id


async def poll_result_narrows_a_none_handle(handle: JobHandle[None]) -> JobStatus | None:
    """After matching ``NotFinished``, the terminal arm is exactly ``None``."""
    outcome = await handle.poll_result()
    if isinstance(outcome, NotFinished):
        return outcome.status
    return outcome


async def poll_result_narrows_a_generic_handle[R: BaseModel | None](
    handle: JobHandle[R],
) -> R | JobStatus:
    """Matching ``NotFinished`` also narrows a generic terminal arm to ``R``."""
    outcome = await handle.poll_result()
    if isinstance(outcome, NotFinished):
        return outcome.status
    return outcome


async def poll_result_reports_the_non_terminal_status(
    handle: JobHandle[_OrderResult],
) -> JobStatus | None:
    """An HTTP poll endpoint reads the live status off the outcome."""
    outcome = await handle.poll_result()
    return outcome.status if isinstance(outcome, NotFinished) else None


async def pass_poll_result_read_timeout_positionally(handle: JobHandle[None]) -> None:
    """``read_timeout`` is keyword-only: a positional bound must red."""
    await handle.poll_result(
        2.0
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): read_timeout is keyword-only


async def pass_poll_result_read_timeout_as_text(handle: JobHandle[None]) -> None:
    """A text budget is not a delay: the checker refuses it before runtime validation."""
    await handle.poll_result(
        read_timeout="2.0"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): read_timeout is float | None


async def use_poll_result_without_narrowing(handle: JobHandle[_OrderResult]) -> str:
    """Reading the result field off the outcome union without narrowing must red."""
    outcome = await handle.poll_result()
    return outcome.order_id  # MUST_ERROR(reportAttributeAccessIssue, missing-union-attribute): NotFinished has no order_id


# -- Lease-capped reload scheduling on the client --


def build_a_lease_driven_reload_schedule() -> ReloadSchedule:
    """The lease-driven schedule is constructible from the top-level export."""
    return ReloadSchedule()


def read_a_capped_reload_schedule() -> tuple[float | None, bool]:
    """The opt-in ceiling and its public cadence reads type through the export."""
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    return schedule.configured, schedule.derived


def share_a_capped_reload_schedule(
    provider: PgCredentialProvider,
    settings: TaskQSettings,
) -> TaskQ:
    """The schedule and the pool lifecycle reach the sugar's factory unchanged.

    ``TaskQ``'s ``reload_schedule`` / ``lifecycle_kwargs`` doors take the same
    shapes ``make_pg_pool_factory`` does.
    """
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)

    def lifecycle() -> PoolLifecycleKwargs:
        return pool_lifecycle_kwargs(settings)

    return TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        pg_provider=provider,
        reload_schedule=schedule,
        lifecycle_kwargs=lifecycle,
    )


def reject_a_number_as_the_reload_schedule(provider: PgCredentialProvider) -> None:
    """The schedule door is typed: an interval number is not a schedule."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        pg_provider=provider,
        reload_schedule=3600.0,
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): reload_schedule is ReloadSchedule | None


def reject_a_mapping_as_the_lifecycle_hooks(provider: PgCredentialProvider) -> None:
    """The lifecycle door is typed: only a zero-arg callable is a factory hook."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        pg_provider=provider,
        lifecycle_kwargs={"max_queries": 10},
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): lifecycle_kwargs is Callable[[], PoolLifecycleKwargs] | None


# -- Client Redis dependency injection and Entra ID credential ownership --


def inject_redis_through_every_documented_client_door(
    factory: RedisFactory,
    provider: RedisCredentialProvider,
) -> tuple[TaskQ, TaskQ, TaskQ]:
    """A credential-backed factory, the provider sugar, and the opt-out all type-check.

    ``redis_factory`` is the same :data:`~taskq.connections.RedisFactory` the
    worker takes, ``redis_provider`` is the collapsed sugar, and
    ``enable_redis=False`` needs no companion Redis argument at all.
    """
    from_factory = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_factory=factory,
    )
    from_provider = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        redis_provider=provider,
    )
    postgres_only = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        enable_redis=False,
    )
    return from_factory, from_provider, postgres_only


def reject_a_url_as_the_redis_factory() -> None:
    """The factory door is typed: a URL string is not an async factory."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_factory="rediss://cache.test.invalid:6380/0",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): redis_factory is RedisFactory | None


def reject_a_plain_object_as_the_redis_provider() -> None:
    """The provider door is typed: only a RedisCredentialProvider is accepted."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        redis_provider=object(),
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): redis_provider is RedisCredentialProvider | None


def reject_a_string_as_the_redis_opt_out() -> None:
    """The opt-out is a bool, not a truthy environment string."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        enable_redis="false",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): enable_redis is bool


def defer_the_owned_redis_open_on_any_owned_door() -> tuple[TaskQ, TaskQ]:
    """The lazy-open flag is typed on either side of its boolean default."""
    lazy = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        lazy_redis_open=True,
    )
    eager = TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        lazy_redis_open=False,
    )
    return lazy, eager


def reject_a_string_as_the_redis_open_deferral() -> None:
    """The deferral is a bool, not a truthy environment string."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        lazy_redis_open="yes",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): lazy_redis_open is bool


def delegate_credential_provider_teardown(
    pg_provider: PgCredentialProvider, redis_provider: RedisCredentialProvider
) -> TaskQ:
    """Delegated provider teardown is typed on both doors.

    One instance may serve both stores; the client deduplicates it by identity
    at construction.
    """
    return TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        pg_provider=pg_provider,
        redis_url="rediss://cache.test.invalid:6380/0",
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )


def reject_a_string_as_the_pg_provider_ownership_flag(provider: PgCredentialProvider) -> None:
    """The ownership flags are bools, not truthy environment strings."""
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        pg_provider=provider,
        close_pg_provider="always",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): close_pg_provider is bool


def reject_a_string_as_the_redis_provider_ownership_flag(
    provider: RedisCredentialProvider,
) -> None:
    TaskQ(
        dsn="postgresql://taskq@localhost/taskq",
        redis_url="rediss://cache.test.invalid:6380/0",
        redis_provider=provider,
        close_redis_provider="always",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): close_redis_provider is bool


async def run_startup_migrations_through_a_credential_provider(
    provider: PgCredentialProvider,
) -> None:
    """The migrate entry point takes the same provider ownership doors as the client."""
    await apply_pending_locked(
        "postgresql://taskq@localhost/taskq",
        schema="taskq",
        pg_provider=provider,
        close_pg_provider=True,
    )


async def reject_a_string_as_the_migrate_provider_ownership_flag(
    provider: PgCredentialProvider,
) -> None:
    """The migrate ownership flag is a bool, not a truthy environment string."""
    await apply_pending_locked(
        "postgresql://taskq@localhost/taskq",
        schema="taskq",
        pg_provider=provider,
        close_pg_provider="always",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): close_pg_provider is bool


def build_entra_id_providers(
    credential: AadCredential,
) -> tuple[EntraIdPgProvider, EntraIdRedisProvider, EntraIdProvider]:
    """Delegated teardown is typed on every provider."""
    pg_only = EntraIdPgProvider(credential, close_credential=True)
    redis_only = EntraIdRedisProvider(credential, close_credential=True, username="oid")
    both = EntraIdProvider(
        credential,
        close_credential=True,
        pg_username="app_role",
        redis_username="oid",
    )
    return pg_only, redis_only, both


def build_entra_id_providers_for_a_user_assigned_identity() -> tuple[
    EntraIdPgProvider, EntraIdRedisProvider, EntraIdProvider
]:
    """Every provider accepts identity selection together with delegated teardown."""
    client_id = "00000000-0000-0000-0000-000000000000"
    return (
        EntraIdPgProvider(managed_identity_client_id=client_id, close_credential=True),
        EntraIdRedisProvider(managed_identity_client_id=client_id, close_credential=True),
        EntraIdProvider(managed_identity_client_id=client_id, close_credential=True),
    )


def reject_a_number_as_the_managed_identity_client_id() -> None:
    """The client ID door is typed: an identity is named by its client-id string."""
    EntraIdProvider(
        managed_identity_client_id=17,
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): managed_identity_client_id is str | None


def reject_a_string_as_the_close_credential_flag() -> None:
    """Ownership is a bool decision, not a truthy string."""
    EntraIdRedisProvider(
        close_credential="yes",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): close_credential is bool


def reject_a_positional_close_credential(credential: AadCredential) -> None:
    """The ownership flag is keyword-only, so a positional bool reds."""
    EntraIdProvider(
        credential,
        True,
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): close_credential is keyword-only


# -- Sharing a reload schedule with the worker's factories --


def share_a_capped_reload_schedule_with_the_worker(
    provider: PgCredentialProvider,
    settings: WorkerSettings,
) -> WorkerConnections:
    """``build_worker_connections`` takes the same schedule shape its
    factories do: a capped schedule reaches all five roles unchanged."""
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    return build_worker_connections(settings, pg_provider=provider, reload_schedule=schedule)


def reject_a_number_as_the_worker_reload_schedule(
    provider: PgCredentialProvider,
    settings: WorkerSettings,
) -> WorkerConnections:
    """The worker builder's schedule door is typed: an interval number is
    not a schedule."""
    return build_worker_connections(
        settings,
        pg_provider=provider,
        reload_schedule=3600.0,
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): reload_schedule is ReloadSchedule | None


# -- Workflow progress read surface (taskq.workflows) --


async def read_the_declared_map_aggregate(
    pool: CheckoutPool, wsql: WorkflowSql, flow_id: JobId, parent_id: JobId
) -> AggregateRead:
    """The declared ``aggregate=`` fn's public read door types like its
    siblings: a ``CheckoutPool`` (a bare ``asyncpg.Pool`` or a bounded
    adapter) and the runner's statement bag in, the ``AggregateRead``
    out (the declared fn omitted, the registered definition's own)."""
    return await read_map_aggregate(pool, wsql, flow_id, parent_id)

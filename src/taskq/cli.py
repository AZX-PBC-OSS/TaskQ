"""``taskq`` CLI entry point.

Usage::

    taskq migrate status
    taskq migrate up [--phase pre|post] [--target VERSION] [--max-steps N] [--ddl-lock-timeout SECS]
    taskq migrate disable-hypertables
    taskq worker --actors myapp.actors:registry
    taskq job show JOB_ID
    taskq job cancel JOB_ID [--reason TEXT]
    taskq job retry JOB_ID
    taskq job cancel-where [--queue NAME] [--status S]... [--dry-run]
    taskq insights [wait|balance|drain|cron|all] [--window 1h|6h|24h|7d] [--actor A] [--queue NAME]

The console script puts the current working directory on ``sys.path``
(see :func:`main`), so ``module:attr`` options resolve application modules
from the directory the operator ran the command in.
"""

import asyncio
import contextlib
import dataclasses
import importlib
import os
import signal
import sys
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Final, cast
from uuid import UUID

import asyncpg
import structlog
import typer
from asyncpg.exceptions import InvalidPasswordError

# Why: typer >=0.27 vendors click under typer._click and its group classes
# raise/annotate against the vendored module, not any site-packages click.
# _WorkerCommandGroup overrides resolve_command, so it must use the same
# Context/Command/UsageError objects the base class does.
from typer._click.core import Command, Context
from typer._click.exceptions import UsageError
from typer.core import TyperGroup

from taskq import doctor as doctor_mod
from taskq import migrate as migrate_mod
from taskq._advisory import DEADLINE_ERRORS
from taskq._bounded_open import open_within_connect_budget
from taskq._cli_common import (
    PgCredentialProviderOption,
    cli_client,
    cli_direct_dsn,
    cli_pg_connection,
    cli_pg_provider,
    cli_pg_target,
    duration_flag,
    format_max_attempts,
    load_cli_settings,
    load_di_registry,
    load_pg_credential_provider,
    load_redis_credential_provider,
    resolve_provider_ref,
)
from taskq._cli_common import (
    cli_principal as _cli_principal,
)
from taskq._cli_dlq import dlq_app
from taskq._cli_roles import roles_app
from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    close_pool_bounded,
    close_provider_bounded,
    close_redis_bounded,
)
from taskq._dsn import dsn_host
from taskq._forkguard import guarded_connection_class
from taskq._humantime import humanize_age
from taskq._json import dumps_str as json_dumps_str
from taskq._json import jsonb_values_equal, normalize_jsonb_value
from taskq._json import loads as json_loads
from taskq._reaper import reap_cancelled_child
from taskq._refs import RefResolutionError, resolve_ref, validate_ref_syntax
from taskq._text import (
    DI_REGISTRY_EXAMPLE,
    PG_CREDENTIAL_PROVIDER_FLAG,
    append_shell_option,
    bounded_line,
)
from taskq._verdicts import (  # pyright: ignore[reportPrivateUsage]  # Why: the CLI and both admin fleet views deliberately share one driver-free verdict contract.
    OVER_CAPACITY,
    PAUSED,
    PROMOTION_STALLED,
    UNSERVABLE,
    queue_verdicts,
)
from taskq.actor import ActorRef
from taskq.actor_config import CAPACITY_FIELDS
from taskq.actor_config_ops import (
    UNSET,
    ActorConfigRow,
    ActorQueueMoveResult,
    Unset,
    deregister_actor,
    get_actor_config,
    list_actor_configs,
    move_actor_queue,
    set_actor_config_capacity,
)
from taskq.auth import (
    PgCredentialProvider,
    RedisCredentialProvider,
    ReloadSchedule,
    build_worker_connections,
    dedup_providers_by_identity,
    make_dedicated_conn_factory,
    make_pg_pool_factory,
    make_redis_client_factory,
    release_active_lease,
    reload_schedule_of,
    rollback_unpublished_lease,
)
from taskq.backend._filter_sql import (
    build_filter_conditions,  # pyright: ignore[reportPrivateUsage]  # Why: the one filter-to-WHERE builder shared by the client's list and cancel_where; the cancel-where dry-run must preview the exact predicate set the write will apply, so re-deriving the conditions in the CLI would let the two drift.
)
from taskq.backend._pg_capabilities import probe_pg_capabilities, require_supported_pg
from taskq.backend._protocol import JobFilter, JobId
from taskq.backend._sql_fragments import (
    EFFECTIVE_ROUTING_QUEUE_SQL,
    WORKFLOW_CANCEL_EXCLUDED_ROW_SQL,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.client._taskq import _ClientSettings  # pyright: ignore[reportPrivateUsage]  # Why: the client's settings object is the one BackendSettings that carries a construction contract already proven against a client-built PostgresBackend; a CLI-local twin would drift from it field by field.
from taskq.connections import (
    _UI_POOL_COMMAND_TIMEOUT_SECS,  # pyright: ignore[reportPrivateUsage]  # Why: the shared UI pool bound also sizes fork lock waits; one owner prevents timeout-ordering drift.
    ConnFactory,
    PoolFactory,
    RedisFactory,
    WorkerConnections,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the bounded pool checkout (release carries the reset timeout and never raises); a copy here would drift from the discipline it documents.
    bounded_lock_budget_ms,
    clamp_pool_min_size,
    direct_tls_kwargs,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    statement_cache_kwargs,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex for defence-in-depth schema validation at this SQL interpolation site, the queue_ops convention.
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    MAX_QUEUE_MAX_CONCURRENT,
    NO_DI_REGISTRY_REF,
    QUEUE_PARTITION_DIGEST_LOG_CHARS,
    RECLAIM_EVENT_VISIBILITY_DELAY,
    UI_POOL_MAX,
)
from taskq.exceptions import (
    ActorConfigDriftList,
    ActorDeregistrationError,
    ActorMoveLockTimeoutError,
    ActorNotFoundError,
    DependencyCycle,
    DIError,
    EmptyFilterError,
    MissingProvider,
    QueueRetirementBlockedError,
    QueueRetirementSchemaError,
    QueueRetiringError,
    ScopeViolation,
    UnsupportedPostgresVersionError,
    WorkflowCancellationRequiredError,
    WorkflowRetryRequiredError,
)
from taskq.insights import (
    INSIGHTS_WINDOWS,
    QUEUE_PARTITIONS_DEFAULT_LIMIT,
    QUEUE_PARTITIONS_LIMIT_CEILING,
    QueuePartitionPage,
    fetch_cron_ledger,
    fetch_drain_estimates,
    fetch_queue_imbalance,
    fetch_queue_partitions,
    fetch_wait_distribution,
)
from taskq.obs import (
    OtelExporterConfigurationError,
    configure_exporters,
    safe_exception_message,
    setup_logging,
)
from taskq.obs._exporter import neutralize_prometheus_pull_env
from taskq.obs._structlog import configure_cli_logging_if_unconfigured
from taskq.queue_retirement import (
    QUEUE_RETIREMENT_BLOCKER_CAP,
    OverrideRetargetResult,
    QueueRetirementStatus,
    queue_retirement_status,
)
from taskq.settings import (
    SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
    ActorDefaultsMode,
    TaskQSettings,
    WorkerSettings,
)
from taskq.timescale import (
    TimescaleDBUnavailableError,
    disable_hypertables,
    enable_hypertables,
)
from taskq.types import BulkCancelResult
from taskq.worker.dev import dev_watch_loop
from taskq.worker.health import default_worker_health_socket_path
from taskq.worker.queue_ops import (
    QUEUE_MODES,
    QueueRow,
    get_queue,
    list_queues,
    retarget_queue_overrides,
    retire_queue,
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_paused,
    unretire_queue,
)
from taskq.worker.run import worker_main as _worker_main

logger: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.cli")

_BATCH_DEADLINE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    *DEADLINE_ERRORS,
    asyncpg.TransactionTimeoutError,
)
"""Statement, transaction, and client deadlines from a re-runnable bounded batch."""

# ── UI first-use bounds (client/CLI processes arm no watchdogs) ────────
#
# The worker sources these bounds from WorkerSettings
# (reload_factory_timeout, health_pg_ping_timeout,
# dispatcher_command_timeout), but `taskq ui serve` loads TaskQSettings ,
# the base class carries none of them. The literals mirror those defaults
# exactly; module-level so tests shrink them as seams (the
# CLOSE_TIMEOUT_SECS convention).
_UI_FACTORY_TIMEOUT_SECS: Final[float] = 30.0
"""Bounds the UI's first-use awaits, ``pool_factory()`` /
``redis_factory()`` (the AAD first token fetch lives inside them) and the
eager redis ``initialize()`` (the first broker round trip). Mirrors
``WorkerSettings.reload_factory_timeout``'s default, the SAME bound the
worker applies to every factory call it makes (worker/deps.py), not a
second mechanism. A hung dependency fails UI startup loudly instead of
parking the admin server forever."""

_UI_PG_PING_TIMEOUT_SECS: Final[float] = 0.2
"""Bounds the ``/jobs/health/ready`` PG probe (acquire + SELECT 1).
Mirrors ``WorkerSettings.health_pg_ping_timeout``'s default, the bound
the worker's readiness ping (worker/health.py) applies to the identical
probe; an unbounded probe turns a wedged PG into a wedged prober."""

app = typer.Typer(
    name="taskq",
    no_args_is_help=True,
    help="TaskQ, async Postgres-backed background jobs.",
)


class _WorkerCommandGroup(TyperGroup):
    """Teach the ``--queues`` contract when a bare token reaches command
    resolution.

    ``taskq worker`` declares no subcommands, so any bare token left after
    option parsing is a mis-parsed option value — overwhelmingly the
    space-separated queue list a fresh dev writes first
    (``--queues ingest review``). The default click error ("No such
    command 'review'") points at subcommands that do not exist; the
    replacement names the flag's real contract, repeat the flag once per
    queue, the same contract ``--queues``' own help and the CLI guide
    state.
    """

    def resolve_command(
        self,
        ctx: Context,  # Why: matches TyperGroup.resolve_command's vendored-click signature
        args: list[str],
    ) -> tuple[str | None, Command | None, list[str]]:
        stray = next((a for a in args if not a.startswith("-")), None)
        if stray is not None:
            raise UsageError(
                f"unexpected argument {stray!r} — `taskq worker` takes no subcommands."
                " Queue names go on the repeatable --queues flag, once per queue:"
                " --queues=ingest --queues=review (or TASKQ_QUEUES=ingest,review)."
            )
        return super().resolve_command(ctx, args)


migrate_app = typer.Typer(no_args_is_help=True, help="Apply or inspect schema migrations.")
app.add_typer(migrate_app, name="migrate")

worker_app = typer.Typer(help="Run a TaskQ worker.", cls=_WorkerCommandGroup)
app.add_typer(worker_app, name="worker")

health_app = typer.Typer(no_args_is_help=True, help="Probe the worker's health endpoints.")
app.add_typer(health_app, name="health")

ui_app = typer.Typer(no_args_is_help=True, help="Admin UI server.")
app.add_typer(ui_app, name="ui")

workgroup_app = typer.Typer(
    no_args_is_help=True,
    help="Manage a multi-worker process group (supervisor).",
)
app.add_typer(workgroup_app, name="workgroup")

actor_config_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and tune stored actor_config capacity fields on a live deployment.",
)
app.add_typer(actor_config_app, name="actor-config")

queues_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and configure queue dispatch mode and per-queue concurrency caps.",
)
app.add_typer(queues_app, name="queues")

# Queue-lifecycle operations. An operator moving an actor between queues is
# thinking about queues, not about the actor_config table the assignment
# happens to live in, so the move is reachable under this noun as well as
# under `actor-config`.
queue_app = typer.Typer(
    no_args_is_help=True,
    help="Queue lifecycle operations.",
)
app.add_typer(queue_app, name="queue")

job_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect individual jobs and operate on them (cancel, retry, bulk cancel).",
)
app.add_typer(job_app, name="job")

# The workflow-run surface: one question, one command — stuck →
# status, deliver → signal, reply → resolve, stop → cancel, retry-a-
# failed-node → retry, inventory → list. The analysis lives in
# taskq.workflows._cli (the doctor-package seam); the write verbs call the
# engine's module-level run-operator functions (one engine, two surfaces).
flows_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and operate on workflow runs (status, holds, resolve, cancel, retry).",
)
app.add_typer(flows_app, name="flows")

# The dead-letter operator surface: what is open, what happened to one
# episode, put it back, or close it for good. The group lives in its own
# module (taskq._cli_dlq) so this file stops growing per new command.
app.add_typer(dlq_app, name="dlq")

# The least-privilege database role surface: render, apply, and verify the
# packaged baseline. Like dlq, the group lives in its own module.
app.add_typer(roles_app, name="roles")


def _import_ref(ref: str, *, example: str) -> Any:
    """Resolve a ``module:attr`` reference and render a refusal on stderr.

    The single dotted-path CLI resolver (``--actors``, ``--app``). The import
    and its failure classification live in :func:`taskq._refs.resolve_ref`,
    shared with the Typer-free credential-provider resolver; this wrapper owns
    only the CLI's presentation contract. On any failure it prints the reason
    to stderr and raises ``typer.Exit(code=1)``: every caller wires a resource
    the process cannot run without, so a bad reference is fatal at startup
    rather than a degraded fallback.
    """
    try:
        return resolve_ref(ref, example=example)
    except RefResolutionError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None


def _load_actor_registry(actors: str) -> Mapping[str, ActorRef[Any, Any]]:
    """Resolve a ``module:attr`` reference to an actor registry.

    Accepts either ``Mapping[str, ActorRef]`` or an iterable of
    ``ActorRef`` (keyed by name). An iterable is materialized once,
    before the validation pass reads it: a one-shot iterator consumed
    by validation cannot then be rebuilt into the registry it proved it
    held. An empty registry is refused rather than returned, every
    downstream consumer checks ``is not None`` and cannot distinguish
    ``{}`` from a populated mapping, so a worker handed an empty
    registry boots and dispatches nothing. On any failure prints the
    reason to stderr and raises ``typer.Exit(code=1)``, shared by
    ``worker`` and ``actor-config diff``.

    That sharing is a deliberate trade-off for the read-only ``diff``
    command: it too exits 1 on an empty registry, because the shared
    loader cannot tell "an operator auditing stored rows against an
    intentionally empty registry" from "a misconfigured ``--actors``
    ref that resolved to nothing", and the second is far more likely.
    The workaround for a legitimate empty-registry audit: point
    ``--actors`` at a populated registry containing nothing of interest
    to the comparison, or read the stored rows directly
    (``taskq actor-config list``).
    """
    raw = _import_ref(actors, example="myapp.actors:registry")

    registry: Mapping[str, ActorRef[Any, Any]]
    if isinstance(raw, Mapping):
        registry = cast(Mapping[str, ActorRef[Any, Any]], raw)
    elif not isinstance(raw, (str, bytes)) and hasattr(raw, "__iter__"):
        # Unvalidated until the isinstance guard below passes, so the
        # element type is Any here, annotating ActorRef would make the
        # guard look dead to the type checker.
        items: list[Any] = list(raw)
        if not all(isinstance(r, ActorRef) for r in items):
            typer.echo(
                "expected Mapping[str, ActorRef] or Iterable[ActorRef] at "
                f"{actors}; got {type(raw).__name__}",
                err=True,
            )
            raise typer.Exit(code=1)
        # Duplicate names are refused, not collapsed. A dict comprehension
        # silently let the last duplicate win: two distinct handlers
        # registered under one name booted with actor_count == 1 and every
        # dispatch for the loser ran the winner's code, the worst failure
        # mode a registry can have (the wrong function executes, no
        # symptom anywhere). The duplicate name is a programming error,
        # refused at load: the message names the collision and both
        # registration sites (each handler's module + qualname), the same
        # loud-refusal contract as the empty-registry guard below. The
        # exact-same ActorRef object listed twice is not a collision: the
        # dispatch behavior is byte-identical (one function, one config),
        # so collapsing it preserves the behavior restart/registry-
        # rebuild flows that re-list an entry rely on.
        registry = {}
        for ref in items:
            existing = registry.get(ref.name)
            if existing is not None and existing is not ref:
                typer.echo(
                    f"duplicate actor name {ref.name!r} at {actors}: "
                    f"{existing.fn.__module__}.{existing.fn.__qualname__} and "
                    f"{ref.fn.__module__}.{ref.fn.__qualname__} both register it; "
                    "dispatch would silently run one of them for the other's "
                    "jobs, refusing to boot",
                    err=True,
                )
                raise typer.Exit(code=1)
            registry[ref.name] = ref
    else:
        typer.echo(
            "expected Mapping[str, ActorRef] or Iterable[ActorRef] at "
            f"{actors}; got {type(raw).__name__}",
            err=True,
        )
        raise typer.Exit(code=1)

    if not registry:
        from taskq.workflows._worker_execution import (
            WorkflowActorCapacityConflictError,
            WorkflowActorQueueConflictError,
            iter_imported_apps,
            project_with_failures,
        )

        try:
            cohorts, failures = project_with_failures()
        except (WorkflowActorCapacityConflictError, WorkflowActorQueueConflictError) as exc:
            # two healthy declarations fighting over one actor's queue or
            # capacity is the drift the projection refuses — the operator reads
            # the reason and exits, never a traceback.
            typer.echo(
                f"the workflow declarations at {actors} conflict, refusing to boot: {exc}",
                err=True,
            )
            raise typer.Exit(code=1) from exc
        if cohorts:
            typer.echo(
                f"actor registry at {actors} is empty; the imported "
                "WorkflowApp mounts runnable workflow cohorts, so the "
                "worker dispatches workflow steps only",
                err=True,
            )
            return {}
        if iter_imported_apps():
            # An app is mounted and nothing runnable projects: name the
            # defects (the compile failures; the empty graphs) — the
            # operator is never told to import what already imported.
            reasons = failures or [
                "the app declares no runnable workflow (the app is empty, "
                "or its builders wire no nodes)"
            ]
            typer.echo(
                f"nothing to dispatch at {actors}: the actor registry is "
                "empty and the imported WorkflowApp projects no runnable "
                "workflow; refusing to boot. The defects:\n  " + "\n  ".join(reasons),
                err=True,
            )
        else:
            typer.echo(
                f"nothing to dispatch at {actors}: the actor registry is "
                "empty and no WorkflowApp is imported in the module — a "
                "worker with no actors and no workflows dispatches "
                "nothing; refusing to boot",
                err=True,
            )
        raise typer.Exit(code=1)
    return registry


def _redacted_dsn(settings: WorkerSettings) -> str:
    """The resolved Postgres DSN(s) with credentials masked, for error faces."""
    from taskq.obs._redact_exc import mask_credentials

    direct = mask_credentials(str(settings.resolved_pg_dsn_direct))
    pooled = mask_credentials(str(settings.resolved_pg_dsn_pooled))
    if direct == pooled:
        return direct
    return f"direct={direct}, pooled={pooled}"


_PROVIDER_EXAMPLE: Final[str] = "myapp.auth:make_provider"


def _close_resolved_providers(*providers: object | None) -> None:
    """Release providers this command resolved but never handed to a service.

    Runs its own loop: every caller fails before ownership transfers, so none
    of these providers has been used yet (an Entra ID provider creates its
    aiohttp session lazily, on the first credential fetch) and none is bound to
    a live loop. Bounded and never raising, exactly like the teardown close the
    long-lived consumers (worker, ``ui serve``, doctor) apply.
    """
    resolved = [provider for provider in providers if provider is not None]
    if not resolved:
        return

    async def _close_all() -> None:
        for provider in dedup_providers_by_identity(resolved):
            await close_provider_bounded(provider, "cli-startup", CLOSE_TIMEOUT_SECS)

    asyncio.run(_close_all())


def _credential_connections(
    settings: WorkerSettings,
    pg_ref: str | None,
    redis_ref: str | None,
) -> tuple[WorkerConnections | None, PgCredentialProvider | None, RedisCredentialProvider | None]:
    """Build the worker's provider-backed connections, or ``None`` when unset.

    ``None`` keeps the DSN path exactly as it was, so the hook is purely
    additive; a misconfiguration on either side exits non-zero at startup
    instead of starting a worker whose SIGHUP rotates nothing.

    A ref that resolves to :data:`taskq.auth.USE_STATIC_CREDENTIALS` leaves
    that service on the DSN/URL path, and the two services are independent:
    both static returns no connections at all (``build_worker_connections``
    refuses a call with neither provider), while one real provider plus one
    static service builds only the real provider's connections.

    Every provider resolved here is returned alongside, because this command
    owns them until :func:`_worker_main` does. The Postgres one is also handed
    to the worker separately so the per-slot transaction pool authenticates as
    the identical instance ``connections`` declares - resolving the ref twice
    would build two provider sessions for one credential, and the slot pool
    would not recognise the schedule its own factories share.
    """
    pg_provider = (
        load_pg_credential_provider(pg_ref, option="--pg-credential-provider")
        if pg_ref is not None
        else None
    )
    redis_provider: RedisCredentialProvider | None = None
    try:
        if redis_ref is not None:
            redis_provider = load_redis_credential_provider(
                redis_ref, option="--redis-credential-provider"
            )
        if pg_provider is None and redis_provider is None:
            return None, None, None
        conns = build_worker_connections(
            settings, pg_provider=pg_provider, redis_provider=redis_provider
        )
    except ValueError as exc:
        # build_worker_connections' own refusal (a Redis provider with no URL,
        # ambiguous endpoints): report it the way every CLI refusal is, after
        # releasing the providers already resolved here.
        _close_resolved_providers(pg_provider, redis_provider)
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    except BaseException:
        # Redis resolution refused, or the build raised: the worker never ran,
        # so nothing else will release the providers resolved before it.
        _close_resolved_providers(pg_provider, redis_provider)
        raise
    return conns, pg_provider, redis_provider


def _di_validation_message(
    exc: MissingProvider | DependencyCycle | ScopeViolation | DIError,
    *,
    di_registry_configured: bool,
) -> str:
    """The stderr line for a DI startup-validation refusal.

    An actor whose provider nothing registered is usually a deployment that
    never handed its registry over. When no ``--di-registry`` /
    ``TASKQ_DI_REGISTRY`` is configured at all, the message names the setting
    that would have supplied it; when one *was* configured the refusal is
    about that registry's graph, so the operator is not told to set what is
    already set.
    """
    if isinstance(exc, MissingProvider) and not di_registry_configured:
        return (
            f"{exc}\n"
            "No --di-registry / TASKQ_DI_REGISTRY is configured for this worker, so "
            "only TaskQ's built-in providers are registered. If the missing provider "
            "is one your application supplies, register it in a "
            "taskq.di.ProviderRegistry and name that registry with --di-registry "
            "module:attr or TASKQ_DI_REGISTRY."
        )
    return str(exc)


@worker_app.callback(invoke_without_command=True)
def worker(
    actors: str = typer.Option(
        ...,
        "--actors",
        help="Module:attr reference to the actor registry (e.g. myapp.actors:registry). "
        "Resolves at startup to a Mapping[str, ActorRef] or Iterable[ActorRef].",
    ),
    force_update_actor_config: bool = typer.Option(
        False,
        "--force-update-actor-config",
        help="Allow sync_actor_config to overwrite a stored actor_config row whose "
        "metadata differs from the registered value. Use for one deploy to "
        "deliberately adopt a code-side metadata change, then unset. The queue "
        "assignment is unaffected, boots never rewrite it; move an actor with "
        "`taskq actor-config move-queue`. Capacity fields (max_concurrent / "
        "max_pending / result_ttl) are likewise unaffected, use `taskq "
        "actor-config set` for those. Equivalent to env var "
        "TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true.",
    ),
    queues: list[str] | None = typer.Option(
        None,
        "--queues",
        help="Queue names to consume from (repeat the flag once per queue). Overrides TASKQ_QUEUES.",
    ),
    max_concurrency: int | None = typer.Option(
        None,
        "--max-concurrency",
        help="Upper bound on concurrent jobs. Overrides TASKQ_MAX_CONCURRENCY.",
    ),
    queue_concurrency_reserved: str | None = typer.Option(
        None,
        "--queue-concurrency-reserved",
        help="JSON object mapping subscribed queue names to non-borrowable reserved "
        "slot counts (>= 1). Overrides TASKQ_QUEUE_CONCURRENCY_RESERVED.",
    ),
    queue_concurrency_weights: str | None = typer.Option(
        None,
        "--queue-concurrency-weights",
        help="JSON object mapping subscribed queue names to elastic-pool DRR weights "
        "(>= 1). Overrides TASKQ_QUEUE_CONCURRENCY_WEIGHTS.",
    ),
    poll_interval: float | None = typer.Option(
        None,
        "--poll-interval",
        help="Producer loop fallback polling cadence in seconds. Overrides TASKQ_POLL_INTERVAL.",
    ),
    worker_group: str | None = typer.Option(
        None,
        "--worker-group",
        help="Consumer group name for observability spans. Overrides TASKQ_WORKER_GROUP.",
    ),
    worker_label: str | None = typer.Option(
        None,
        "--worker-label",
        help="Human-readable label stored in the workers table for correlation "
        "with workgroup supervisors and external monitoring.",
    ),
    workgroup_instance: str | None = typer.Option(
        None,
        "--workgroup-instance",
        help="UUIDv7 identifying the workgroup orchestrator that launched "
        "this worker. Used for cross-process correlation and health checking.",
    ),
    health_socket_path: str | None = typer.Option(
        None,
        "--health-socket-path",
        help="Unix socket path for the health server. Overrides TASKQ_HEALTH_SOCKET_PATH. "
        "Use unique paths when running multiple workers on the same host.",
    ),
    no_health_tcp: bool = typer.Option(
        False,
        "--no-health-tcp",
        help="Disable the worker's TCP health listener (clears health_port after loading "
        "settings). Overrides TASKQ_HEALTH_PORT and .env files.",
    ),
    no_metrics_tcp: bool = typer.Option(
        False,
        "--no-metrics-tcp",
        help="Disable the worker's standalone Prometheus TCP scrape listener (clears "
        "metrics_port and neutralizes inherited OTEL_METRICS_EXPORTER=prometheus / "
        "OTEL_EXPORTER_PROMETHEUS_* while preserving other OTel exporters). "
        "Overrides TASKQ_METRICS_PORT and .env files. Mutually exclusive with --metrics-port.",
    ),
    metrics_port: int | None = typer.Option(
        None,
        "--metrics-port",
        help="TCP port (1-65535) for the worker's standalone Prometheus scrape listener "
        "(applied after loading settings). Overrides TASKQ_METRICS_PORT and .env files. "
        "Mutually exclusive with --no-metrics-tcp.",
    ),
    until_idle: bool = typer.Option(
        False,
        "--until-idle",
        help="Run until all subscribed queues are drained, then exit. "
        "Exit 0 if all jobs succeeded, 3 if any failed, 4 if idle-max-runtime "
        "was exceeded. Incompatible with cron-driven workloads.",
    ),
    idle_settle_window: float | None = typer.Option(
        None,
        "--idle-settle-window",
        help="Seconds to wait after queues appear empty before declaring "
        "drained. Overrides TASKQ_IDLE_SETTLE_WINDOW. Default 2.0. "
        "Only used with --until-idle.",
    ),
    idle_poll_interval: float | None = typer.Option(
        None,
        "--idle-poll-interval",
        help="How often to check queue depth. Overrides TASKQ_IDLE_POLL_INTERVAL. "
        "Default 1.0. Only used with --until-idle.",
    ),
    idle_max_runtime: float | None = typer.Option(
        None,
        "--idle-max-runtime",
        help="Maximum wall-clock seconds before forcing exit (code 4). "
        "Overrides TASKQ_IDLE_MAX_RUNTIME. Only used with --until-idle.",
    ),
    pg_credential_provider: str | None = typer.Option(
        None,
        "--pg-credential-provider",
        help="Module:attr reference to a PgCredentialProvider (e.g. "
        f"{_PROVIDER_EXAMPLE}), an instance, a zero-arg factory returning one, "
        "or the provider class. Every Postgres pool and dedicated connection is "
        "then built through it, so SIGHUP / TASKQ_RELOAD_INTERVAL rotate real "
        "credentials. Use taskq.auth:USE_STATIC_CREDENTIALS to select static "
        "DSN authentication for this service deliberately. Overrides "
        "TASKQ_PG_CREDENTIAL_PROVIDER (inherited by "
        "workgroup-supervised workers) via dotenvmodel.",
    ),
    redis_credential_provider: str | None = typer.Option(
        None,
        "--redis-credential-provider",
        help="Module:attr reference to a RedisCredentialProvider, in the same "
        "shapes as --pg-credential-provider. Requires TASKQ_REDIS_URL unless the "
        "ref resolves to taskq.auth:USE_STATIC_CREDENTIALS, directly or from a "
        "factory. Overrides TASKQ_REDIS_CREDENTIAL_PROVIDER via dotenvmodel.",
    ),
    di_registry: str | None = typer.Option(
        None,
        "--di-registry",
        help="Module:attr reference to this worker's ProviderRegistry (e.g. "
        f"{DI_REGISTRY_EXAMPLE}): an instance, or a synchronous zero-arg factory "
        "returning one, that the application has not validated yet. The worker "
        "registers its own providers and validates the result, so the "
        "application's Clock, asyncpg pools, ErrorReporter, and RateLimitRegistry "
        "take precedence over the built-in defaults. Use "
        f"{NO_DI_REGISTRY_REF} to declare that no application providers exist. "
        "Overrides TASKQ_DI_REGISTRY; an empty value is refused rather than "
        "treated as unset.",
    ),
) -> None:
    """Start a TaskQ worker consuming from the given actor registry."""
    if no_metrics_tcp and metrics_port is not None:
        typer.echo("--metrics-port and --no-metrics-tcp are mutually exclusive", err=True)
        raise typer.Exit(code=1)
    if metrics_port is not None and not (1 <= metrics_port <= 65535):
        typer.echo(
            f"--metrics-port must be between 1 and 65535, got {metrics_port}",
            err=True,
        )
        raise typer.Exit(code=1)

    registry = _load_actor_registry(actors)

    cli_overrides: dict[str, str] = {}
    if queues is not None:
        cli_overrides["queues"] = ",".join(queues)
    if max_concurrency is not None:
        cli_overrides["max_concurrency"] = str(max_concurrency)
    if queue_concurrency_reserved is not None:
        cli_overrides["queue_concurrency_reserved"] = queue_concurrency_reserved
    if queue_concurrency_weights is not None:
        cli_overrides["queue_concurrency_weights"] = queue_concurrency_weights

    settings = load_cli_settings(
        WorkerSettings,
        pg_provider_ref=pg_credential_provider,
        overrides=cli_overrides or None,
    )
    if force_update_actor_config:
        settings.force_update_actor_config = True
    if poll_interval is not None:
        settings.poll_interval = poll_interval
    if worker_group is not None:
        settings.worker_group = worker_group
    if worker_label is not None:
        settings.worker_label = worker_label
    if workgroup_instance is not None:
        settings.workgroup_instance = workgroup_instance
    if health_socket_path is not None:
        settings.health_socket_path = health_socket_path
    elif "health_socket_path" not in settings.fields_set:
        # No explicit configuration anywhere (this option, the process
        # environment, the .env cascade): the worker binds the
        # per-worker-unique default instead of the static
        # ``/tmp/taskq_health.sock``. That static value was a global
        # collision point: two workers on one host left the second with no
        # socket at all (its ``health-server-unavailable`` warning, boot
        # continuing) while ``taskq health`` silently answered with the
        # first worker's state, the cross-report that made the worker that
        # just warned look healthy. A pid-unique path makes every
        # co-located worker own its socket; an explicit value here or in
        # the cascade stays authoritative verbatim, including one spelled
        # as the static shared path (that operator asked for the shared
        # path and keeps its collision warning). ``fields_set`` is the
        # provenance test rather than a second cascade read: the load above
        # already resolved the field, and the flag option is handled by its
        # own branch because assigning it here does not add it to
        # ``fields_set``.
        settings.health_socket_path = default_worker_health_socket_path()
    if no_health_tcp:
        settings.health_port = None

    # Resolved outside dotenvmodel on purpose: an empty optional value coerces
    # to None on the way through the cascade, which would silently drop a
    # `--di-registry ""` (e.g. an unset shell variable) instead of refusing it.
    # The explicit flag is written back so WorkerSettings injected into
    # application code reflects the winning ref; _worker_main receives the
    # resolved ProviderRegistry via di_registry=.
    effective_di_ref = resolve_provider_ref(di_registry, settings.di_registry)
    if di_registry is not None:
        settings.di_registry = di_registry
    # Before any credential provider is opened or OTel state changes: a bad DI
    # ref must exit 1 without fetching a token, configuring an exporter, or
    # neutralizing Prometheus environment variables this process would then
    # have to restore.
    resolved_di_registry = (
        load_di_registry(effective_di_ref, option="--di-registry")
        if effective_di_ref is not None
        else None
    )

    # Applied after WorkerSettings.load() (and before configure_exporters /
    # worker bootstrap) so neither inherited env vars, .env files,
    # DOTENV_OVERRIDE=true, nor OTel-native Prometheus pull env vars can
    # re-enable a colliding child TCP listener.
    if no_metrics_tcp:
        settings.metrics_port = None
        neutralize_prometheus_pull_env(os.environ, strip_exporter=True)
    elif metrics_port is not None:
        settings.metrics_port = metrics_port
        neutralize_prometheus_pull_env(os.environ, strip_exporter=False)
    connections, pg_provider, redis_provider = _credential_connections(
        settings,
        resolve_provider_ref(pg_credential_provider, settings.pg_credential_provider),
        resolve_provider_ref(redis_credential_provider, settings.redis_credential_provider),
    )

    # Exporters are wired here, before worker_main records anything:
    # measurements a proxy instrument takes before an SDK provider exists
    # are dropped, not replayed. Logging is configured first (the same
    # idempotent setup worker_main repeats) so the wiring's startup line
    # renders in the operator's configured format.
    try:
        setup_logging(
            level=settings.log_level,
            log_format=settings.log_format,
            events_level=settings.log_events_level,
        )
        configure_exporters(settings)
    except OtelExporterConfigurationError as exc:
        # The worker never starts, so this command still owns the providers it
        # resolved; nothing downstream will release them.
        _close_resolved_providers(pg_provider, redis_provider)
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    except BaseException:
        # Any other refusal (logging configuration, cancellation) is also
        # before _worker_main owns them.
        _close_resolved_providers(pg_provider, redis_provider)
        raise

    try:
        code = _worker_main(
            settings,
            actor_registry=registry,
            di_registry=resolved_di_registry,
            connections=connections,
            pg_credential_provider=pg_provider,
            until_idle=until_idle,
            idle_settle_window=idle_settle_window,
            idle_poll_interval=idle_poll_interval,
            idle_max_runtime=idle_max_runtime,
            # This process's next act is its own exit, so the worker's
            # teardown may ignore SIGTERM: a supervisor's redundant stop
            # signal landing after a clean drain must not erase the
            # drain's exit status with -15 (worker_main's docstring has
            # the mechanism and the library-caller constraint).
            ignore_sigterm_on_exit=True,
        )
    except ActorConfigDriftList as e:
        # Why: the remedy hint is folded into ActorConfigDriftList.__str__
        # itself (see exceptions.py), don't print it a second time here.
        typer.echo(str(e), err=True)
        raise typer.Exit(code=1) from None
    except (MissingProvider, DependencyCycle, ScopeViolation, DIError) as e:
        typer.echo(
            _di_validation_message(e, di_registry_configured=effective_di_ref is not None), err=True
        )
        raise typer.Exit(code=1) from None
    except InvalidPasswordError as e:
        # The default DSN points at localhost:5432 (quick-start.md); a
        # worker that forgot its Postgres DSN env var on a machine where
        # something else (or nothing) listens there crashes with asyncpg's
        # "password authentication failed" — which teaches "wrong
        # password", not "wrong server". Name the resolved DSN(s) (password
        # redacted) and the env vars that control them.
        typer.echo(
            f"{e}\nThe worker connected to the resolved DSN: {_redacted_dsn(settings)}."
            " If that host/port is not your TaskQ database, check"
            " TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED (or TASKQ_PG_DSN,"
            " default postgresql://taskq:taskq@localhost:5432/taskq).",
            err=True,
        )
        raise typer.Exit(code=1) from None
    raise typer.Exit(code=code)


@app.command("dev", help="Development utilities.")
def dev_watch(
    actors: Annotated[str, typer.Argument(help="Import path: dotted.module:attr")],
    watch: Annotated[
        list[str] | None,
        typer.Option("--watch", help="Path to watch (repeatable). Default: cwd."),
    ] = None,
    grace_period: Annotated[
        int,
        typer.Option("--grace-period", min=0, help="Seconds before SIGKILL. Default: 5."),
    ] = 5,
    di_registry: Annotated[
        str | None,
        typer.Option(
            "--di-registry",
            help="Module:attr reference to the worker's ProviderRegistry (e.g. "
            f"{DI_REGISTRY_EXAMPLE}) forwarded to every spawned child worker. "
            "Syntax-checked here without importing it; the child resolves it. "
            f"Use {NO_DI_REGISTRY_REF} to declare that no application providers "
            "exist. Overrides the child's TASKQ_DI_REGISTRY.",
        ),
    ] = None,
) -> None:
    """Run a worker in dev mode with auto-reload on file changes."""
    module_name, sep, attr_name = actors.partition(":")
    if not sep or not module_name or not attr_name:
        typer.echo(
            f"expected module:attr syntax (e.g. myapp.actors:registry); got {actors!r}",
            err=True,
        )
        raise typer.Exit(code=1)

    # Syntax-only guard: refuse a malformed ref before any child spawns. The
    # referenced registry is resolved by each child worker in its fresh
    # interpreter; importing it here would defeat dev-mode reload semantics.
    if di_registry is not None:
        try:
            validate_ref_syntax(di_registry, example=DI_REGISTRY_EXAMPLE)
        except RefResolutionError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None

    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError:
        typer.echo(f"Error: cannot import '{module_name}', module not found", err=True)
        raise typer.Exit(code=1) from None
    except Exception as exc:
        typer.echo(f"Error: cannot import '{module_name}', {exc}", err=True)
        raise typer.Exit(code=1) from None

    try:
        getattr(module, attr_name)
    except AttributeError:
        typer.echo(
            f"Error: attribute {attr_name!r} not found in module {module_name}",
            err=True,
        )
        raise typer.Exit(code=1) from None

    watch_paths: list[str] = list(watch) if watch else [str(Path.cwd())]

    watch_display = ", ".join(str(p) for p in watch_paths)
    typer.echo(f"TaskQ dev mode, watching {watch_display}. Press Ctrl-C to stop.", err=True)

    with asyncio.Runner() as runner:
        runner.run(
            dev_watch_loop(
                actors,
                watch_paths=watch_paths,
                grace_period=float(grace_period),
                di_registry=di_registry,
            )
        )


_CONNECT_TIMEOUT_S: Final[float] = 0.1
_REQUEST_TIMEOUT_S: Final[float] = 2.0


@migrate_app.command("status")
def migrate_status(
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Show applied and pending migrations."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _configure_migrate_logging()
    asyncio.run(_status(settings, pg_provider_ref=pg_credential_provider))


@migrate_app.command("up")
def migrate_up(
    phase: migrate_mod.Phase | None = typer.Option(
        None, "--phase", help="Restrict to 'pre' or 'post'."
    ),
    target: str | None = typer.Option(
        None,
        "--target",
        help="Stop after this version (inclusive), e.g. 01.00.00_01. A version "
        "with both pre and post files includes both unless --phase narrows it; "
        "an already-applied target applies nothing beyond it.",
    ),
    max_steps: int | None = typer.Option(None, "--max-steps", help="Cap number of applies."),
    ddl_lock_timeout: float = typer.Option(
        migrate_mod.DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT,
        "--ddl-lock-timeout",
        min=0.0,
        help="Seconds a migration's DDL waits for a table lock before giving up "
        "(SET LOCAL lock_timeout for transactional migrations; scoped session "
        "lock_timeout around regular-table CONCURRENTLY index DDL). 0 waits "
        "indefinitely, parking conflicting statements behind queued DDL.",
    ),
    allow_checksum_drift: bool = typer.Option(
        False,
        "--allow-checksum-drift",
        help="Proceed past a drifted checksum ledger: an APPLIED migration's "
        "ledger checksum differs from the bundled file, which refuses the run "
        "by default. Verify the edit is safe first; the drift is still logged "
        "as a warning on every run and the ledger keeps the stored checksum.",
    ),
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Apply pending migrations."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _up(
            settings,
            phase=phase,
            target=target,
            max_steps=max_steps,
            ddl_lock_timeout=ddl_lock_timeout,
            allow_checksum_drift=allow_checksum_drift,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _status(settings: TaskQSettings, *, pg_provider_ref: str | None = None) -> None:
    invalid_indexes: list[str] = []
    invalid_indexes_error: str | None = None
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="migrate-status",
        allow_pooled_fallback=True,
    ) as conn:
        applied = await migrate_mod.list_applied(conn, settings.schema_name)
        # checksum_drifts' docstring promises status shares the drift report
        # with migrate up's refusal — an operator checking a drifted ledger
        # must see it here, not discover it as a deploy-time refusal. The
        # connection is the one this command owns; the call is read-only.
        drifts = await migrate_mod.checksum_drifts(conn, schema=settings.schema_name)
        try:
            invalid_indexes = await migrate_mod.list_invalid_indexes(conn, settings.schema_name)
        except Exception as exc:
            invalid_indexes_error = safe_exception_message(exc) or type(exc).__name__
            logger.warning(
                "migrate-status-invalid-index-check-failed",
                schema=settings.schema_name,
                error_type=type(exc).__name__,
                error=invalid_indexes_error,
            )
    typer.echo(f"schema: {settings.schema_name}")
    typer.echo(f"applied: {len(applied)}")
    for migration in migrate_mod.discover():
        marker = "✔" if migration.key in applied else " "
        suffix = "" if migration.use_transaction else " (no transaction)"
        if migration.key in drifts:
            drift = drifts[migration.key]
            marker = "✗"
            suffix += (
                f"  CHECKSUM DRIFT: ledger {drift.stored[:12]} != file {drift.current[:12]}"
                " — the next migrate up will refuse; see upgrading.md"
            )
        typer.echo(f"  [{marker}] {migration.filename}{suffix}")
    if drifts:
        typer.echo(
            f"CHECKSUM DRIFT: {len(drifts)} applied migration(s) no longer match the bundled files"
        )
        for key, drift in sorted(drifts.items()):
            typer.echo(f"  {key}: ledger {drift.stored[:12]} != file {drift.current[:12]}")
    if invalid_indexes:
        names = ", ".join(invalid_indexes)
        typer.echo(f'INVALID index(es) in schema "{settings.schema_name}": {names}')
        typer.echo(
            "Action: run `taskq migrate up` to drop and rebuild any pending concurrent "
            "index migration, or drop orphaned INVALID indexes with "
            "`DROP INDEX CONCURRENTLY`."
        )
    elif invalid_indexes_error is not None:
        typer.echo(
            f"Note: could not inspect INVALID indexes ({invalid_indexes_error}); "
            "applied, pending, and checksum status above are unaffected.",
            err=True,
        )
    if drifts or invalid_indexes:
        raise typer.Exit(code=1)


def _configure_migrate_logging() -> None:
    """Configure structured logging for migration CLI commands when unconfigured.

    Resolves only ``TASKQ_LOG_LEVEL``, ``TASKQ_LOG_FORMAT``, and
    ``TASKQ_LOG_EVENTS_LEVEL`` so migration progress events
    (``migration-starting``, ``migration-concurrent-index-started``,
    ``migration-concurrent-index-completed``,
    ``migration-concurrent-index-failed``, ``migration-advisory-lock-waiting``,
    ``migrate-status-invalid-index-check-failed``)
    are visible on stderr during deploy and status runs without loading unrelated
    worker-only settings or replacing a host/test logging configuration.
    """
    log_settings = load_cli_settings(
        WorkerSettings,
        field_names=("log_level", "log_format", "log_events_level"),
    )
    configure_cli_logging_if_unconfigured(
        level=log_settings.log_level,
        log_format=log_settings.log_format,
        events_level=log_settings.log_events_level,
    )


async def _up(
    settings: TaskQSettings,
    *,
    phase: migrate_mod.Phase | None,
    target: str | None,
    max_steps: int | None,
    ddl_lock_timeout: float = migrate_mod.DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT,
    allow_checksum_drift: bool = False,
    pg_provider_ref: str | None = None,
) -> None:
    if (
        not settings.is_dsn_configured()
        and pg_provider_ref is None
        and settings.pg_credential_provider is None
    ):
        typer.echo(
            "No PostgreSQL DSN configured; skipping migrations. "
            "Configure TASKQ_PG_DSN, TASKQ_PG_DSN_DIRECT, or TASKQ_PG_DSN_POOLED to run them."
        )
        return
    _configure_migrate_logging()
    # Why locked: the readme names `taskq migrate up` as the deploy step, and a
    # container platform will start two replicas or retry a failed job, so "run
    # it once, sequentially" is not something the caller can guarantee.
    # Unlocked, the loser of a concurrent race against a virgin schema hits a
    # bare CREATE TABLE (the pre-initial migration has no IF NOT EXISTS) and
    # crash-loops on DuplicateTableError.
    #
    # Why the lock is taken here rather than by delegating to
    # apply_pending_locked: this path owns the connection so it can run
    # _report_up_failure diagnostics on it after a failure, and
    # apply_pending_locked converts failures into SystemExit before that could
    # run. Both paths serialize on the same advisory lock via the shared
    # migration_advisory_lock helper, so there is no second lock protocol.
    #
    # conn mirrors apply_pending_locked's conn-or-None pattern: connect
    # failures land in the same guarded region as apply failures, so both
    # get the report, and the report is skipped when no conn was acquired.
    #
    # Why the outer exit stack: the connection's bounded close must run
    # after the failure report has read the catalog on the still-open
    # connection, so the whole try/except sits inside it.
    conn: asyncpg.Connection | None = None
    async with AsyncExitStack() as stack:
        try:
            conn = await stack.enter_async_context(
                cli_pg_connection(
                    settings, pg_provider_ref=pg_provider_ref, close_label="migrate-up"
                )
            )
            async with migrate_mod._migration_advisory_lock_with_capabilities(  # pyright: ignore[reportPrivateUsage]  # Why: the CLI shares the migration runner's single-probe lock boundary; the exported wrapper preserves its None-yield contract for external callers.
                conn,
                schema=settings.schema_name,
                prefer_sql=role_reaches_pooler(settings, direct_role=True),
            ) as capabilities:
                applied = await migrate_mod.apply_pending(
                    conn,
                    schema=settings.schema_name,
                    phase=phase,
                    target=target,
                    max_steps=max_steps,
                    ddl_lock_timeout=ddl_lock_timeout,
                    allow_checksum_drift=allow_checksum_drift,
                    _pg_capabilities=capabilities,
                )
                # The optional hypertable conversion rides the same deploy step
                # and the same lock: after migrations, before the connection
                # closes. With TASKQ_TIMESCALEDB_HYPERTABLES false (the default)
                # this is a zero-statement gate; with it true, enable_hypertables
                # refuses loudly when the server cannot honor the feature.
                # The retention intervals are worker-scoped fields, so the deploy
                # step re-reads their cascade with the same provider override.
                if settings.timescaledb_hypertables:
                    await enable_hypertables(
                        conn,
                        schema=settings.schema_name,
                        settings=load_cli_settings(
                            WorkerSettings,
                            pg_provider_ref=pg_provider_ref,
                            field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
                        ),
                    )
        except TimescaleDBUnavailableError as exc:
            # A capability refusal, not a migration failure: _report_up_failure
            # would misfile it as broken schema state. The error already names
            # the setting and what the server is missing.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except migrate_mod._CapabilityProbeTimeoutError as exc:  # pyright: ignore[reportPrivateUsage]  # Why: the CLI distinguishes the pre-lock probe timeout from later migration timeouts; the shared typed failure prevents diagnostics on the wedged connection.
            # A probe timeout means this connection is wedged. Do not run schema
            # diagnostics on it and recreate the hang the probe bound just ended.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except UnsupportedPostgresVersionError as exc:
            # Same shape: a server below TaskQ's PostgreSQL floor needs an
            # upgrade, not schema diagnostics. The message names the detected
            # version, the floor, and the upgrade path.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except SystemExit as exc:
            # Lock contention. Already a precise message; reporting it through
            # _report_up_failure would misfile a queueing problem as a broken
            # migration and print schema diagnostics for a schema that is fine.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except typer.Exit:
            # The credential-provider refusal already printed its operator-facing
            # line; diagnosing it as a failed apply would bury it under a schema
            # report for a schema nothing reached.
            raise
        except Exception as exc:
            # Why diagnose here: both apply paths leave the connection reusable
            # (a transactional failure rolls back; the no-transaction path never
            # opened one), so the CLI reports what failed and the schema state
            # on the same conn instead of escaping a raw traceback.
            await _report_up_failure(conn, settings.schema_name, exc)
            raise typer.Exit(code=1) from None
    if not applied:
        typer.echo("no pending migrations")
        return
    typer.echo(f"applied {len(applied)} migration(s):")
    for migration in applied:
        typer.echo(f"  {migration.filename}")


@migrate_app.command("disable-hypertables")
def migrate_disable_hypertables(
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Convert the TimescaleDB hypertables back to plain vanilla tables.

    The disable mirror of the ``migrate up`` deploy step's conversion: every
    registered retention/compression policy is removed, and per hypertable the
    rows return into a table whose shape is the bundled migrations' own output
    (count- and twin-verified at every hand-off; see
    ``docs/guides/timescaledb.md``). Flip ``TASKQ_TIMESCALEDB_HYPERTABLES``
    off first: with the flag still true this refuses loudly (the library-level
    gate is a zero-statement no-op; the CLI does not let a mistyped invocation
    look like a completed disable). Refuses with exit code 1 and prints cleanup
    SQL before changing the schema if parentless archived job attempts exist
    (see ``docs/guides/timescaledb.md``). A crashed run converges on the
    re-run.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    if settings.timescaledb_hypertables:
        typer.echo(
            "TASKQ_TIMESCALEDB_HYPERTABLES is still true: disabling now would be a "
            "zero-statement no-op. Flip the flag off (and roll the workers, so they "
            "stop expecting the hypertable schema) before running this.",
            err=True,
        )
        raise typer.Exit(code=1)
    asyncio.run(_disable_hypertables(settings, pg_provider_ref=pg_credential_provider))


async def _disable_hypertables(
    settings: TaskQSettings,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    """The ``migrate disable-hypertables`` body: the same advisory-lock and
    settings flow as ``migrate up`` (the deploy step's conversion and this
    disable serialize on the same migration advisory lock; WorkerSettings
    re-reads the same cascade the workers run with), with ``migrate up``'s
    loud-error exit discipline."""
    _configure_migrate_logging()
    conn: asyncpg.Connection | None = None
    async with AsyncExitStack() as stack:
        try:
            conn = await stack.enter_async_context(
                cli_pg_connection(
                    settings,
                    pg_provider_ref=pg_provider_ref,
                    close_label="migrate-disable-hypertables",
                )
            )
            async with migrate_mod._migration_advisory_lock_with_capabilities(  # pyright: ignore[reportPrivateUsage]  # Why: share the single pre-lock capability probe with disable_hypertables' scratch rebuild.
                conn,
                schema=settings.schema_name,
                prefer_sql=role_reaches_pooler(settings, direct_role=True),
            ) as capabilities:
                report = await disable_hypertables(
                    conn,
                    schema=settings.schema_name,
                    settings=load_cli_settings(
                        WorkerSettings,
                        pg_provider_ref=pg_provider_ref,
                        field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
                    ),
                    _pg_capabilities=capabilities,
                )
        except TimescaleDBUnavailableError as exc:
            # The refusal already carries its operator-facing cause and
            # remediation, whether it is a capability gap or an archive census.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except migrate_mod._CapabilityProbeTimeoutError as exc:  # pyright: ignore[reportPrivateUsage]  # Why: same pre-lock probe failure as migrate up; later timeouts keep the ordinary diagnostics path.
            # As in migrate up, a wedged probe connection cannot serve diagnostics.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except SystemExit as exc:
            # Lock contention. Already a precise message.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        except typer.Exit:
            # As in migrate up: a credential-provider refusal is already the
            # operator-facing answer, not a schema failure to diagnose.
            raise
        except Exception as exc:
            # The same self-diagnosing report migrate up prints: the schema
            # state on the still-open connection, never a raw traceback.
            await _report_up_failure(conn, settings.schema_name, exc)
            raise typer.Exit(code=1) from None
    if not report.converted:
        if report.archive_foreign_key_restored:
            typer.echo(
                "retention tables were already plain; restored and validated archive foreign key: "
                "job_attempts_archive_job_id_fkey"
            )
            return
        typer.echo("no hypertables to disable: the retention tables are already plain")
        return
    typer.echo(f"disabled hypertables on {len(report.converted)} table(s):")
    for table in report.converted:
        typer.echo(f"  restored to plain: {table}")
    for entry in report.retention_policies:
        typer.echo(f"  removed retention policy: {entry}")
    for table in report.compression_policies:
        typer.echo(f"  removed compression policy: {table}")
    if report.archive_foreign_key_restored:
        typer.echo("  restored archive foreign key: job_attempts_archive_job_id_fkey")


_UNSYNCED_ACTOR_DEFAULT: Final[str] = "<unsynced>"


def _format_actor_default(value: object) -> object:
    """Render SQL ``NULL`` distinctly from an authoritative ``0`` / ``()``.

    Every row synced before the actor-default columns existed carries ``NULL``
    in both, while an empty tag tuple or a zero priority is a real declaration
    the stored mode applies, so the two states must not print alike.
    """
    return _UNSYNCED_ACTOR_DEFAULT if value is None else value


def _print_actor_config_row(row: ActorConfigRow) -> None:
    typer.echo(
        f"  {row.actor}: max_concurrent={row.max_concurrent} "
        f"max_pending={row.max_pending} queue={row.queue} "
        f"result_ttl={row.result_ttl} "
        f"default_priority={_format_actor_default(row.default_priority)} "
        f"actor_tags={_format_actor_default(row.actor_tags)} "
        f"updated_at={row.updated_at}"
    )


@actor_config_app.command("list")
def actor_config_list(
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """List every stored actor_config row."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_actor_config_list(settings, pg_provider_ref=pg_credential_provider))


async def _actor_config_list(
    settings: TaskQSettings, *, pg_provider_ref: str | None = None
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-list",
        allow_pooled_fallback=True,
    ) as conn:
        rows = await list_actor_configs(conn, schema=settings.schema_name)
    if not rows:
        typer.echo("no actor_config rows")
        return
    for row in rows:
        _print_actor_config_row(row)


@actor_config_app.command("get")
def actor_config_get(
    actor: Annotated[str, typer.Argument(help="Actor name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Show the stored actor_config row for one actor."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_actor_config_get(settings, actor, pg_provider_ref=pg_credential_provider))


async def _actor_config_get(
    settings: TaskQSettings, actor: str, *, pg_provider_ref: str | None = None
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-get",
        allow_pooled_fallback=True,
    ) as conn:
        row = await get_actor_config(conn, actor, schema=settings.schema_name)
    if row is None:
        typer.echo(f"no stored actor_config row for actor {actor!r}", err=True)
        raise typer.Exit(code=1)
    _print_actor_config_row(row)


@actor_config_app.command("set")
def actor_config_set(
    actor: Annotated[str, typer.Argument(help="Actor name.")],
    max_concurrent: Annotated[
        int | None,
        typer.Option(
            "--max-concurrent",
            min=0,
            help="New fleet-wide concurrency cap. Takes effect on the next dispatch cycle "
            "(no worker restart), the dispatch query re-reads this column every cycle.",
        ),
    ] = None,
    clear_max_concurrent: Annotated[
        bool, typer.Option("--clear-max-concurrent", help="Set max_concurrent back to unlimited.")
    ] = False,
    max_pending: Annotated[
        int | None,
        typer.Option(
            "--max-pending",
            min=0,
            help="New queue-depth backpressure cap. Takes effect within seconds on every "
            "enqueue-side process (bounded by each client's capacity-cache TTL, default 5s) "
            ", no redeploy, no worker restart.",
        ),
    ] = None,
    clear_max_pending: Annotated[
        bool,
        typer.Option(
            "--clear-max-pending",
            help="Clear the stored override; enforcement reverts to the @actor(max_pending=...) literal.",
        ),
    ] = False,
    result_ttl: Annotated[
        float | None,
        typer.Option(
            "--result-ttl",
            min=0,
            help="New result TTL in seconds. Takes effect for jobs completing after this "
            "change (no worker restart), the terminal-write UPDATE re-reads this column "
            "for every job.",
        ),
    ] = None,
    clear_result_ttl: Annotated[
        bool, typer.Option("--clear-result-ttl", help="Set result_ttl back to unset.")
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Update capacity fields on an existing actor_config row.

    Only flags actually passed are changed. An actor must already have a
    stored row (created by a worker startup that registered it) before
    its capacity can be tuned here.

    All three fields are live: ``--max-concurrent`` is re-read by the
    dispatch query every cycle and ``--result-ttl`` by the terminal-write
    path on every job completion (both immediate); ``--max-pending`` is
    re-read by every enqueue-side process through a TTL-bounded cache
    (default 5s staleness). No redeploy and no worker restart for any of
    them. Use ``taskq actor-config diff`` to see the stored value, the
    code literal, and which one the engine currently enforces.
    """
    if max_concurrent is not None and clear_max_concurrent:
        typer.echo("--max-concurrent and --clear-max-concurrent are mutually exclusive", err=True)
        raise typer.Exit(code=1)
    if max_pending is not None and clear_max_pending:
        typer.echo("--max-pending and --clear-max-pending are mutually exclusive", err=True)
        raise typer.Exit(code=1)
    if result_ttl is not None and clear_result_ttl:
        typer.echo("--result-ttl and --clear-result-ttl are mutually exclusive", err=True)
        raise typer.Exit(code=1)

    mc: int | Unset | None = UNSET
    if clear_max_concurrent:
        mc = None
    elif max_concurrent is not None:
        mc = max_concurrent

    mp: int | Unset | None = UNSET
    if clear_max_pending:
        mp = None
    elif max_pending is not None:
        mp = max_pending

    rt: float | Unset | None = UNSET
    if clear_result_ttl:
        rt = None
    elif result_ttl is not None:
        rt = result_ttl

    if isinstance(mc, Unset) and isinstance(mp, Unset) and isinstance(rt, Unset):
        typer.echo(
            "nothing to change, pass at least one --max-concurrent/--max-pending/--result-ttl "
            "or --clear-* flag",
            err=True,
        )
        raise typer.Exit(code=1)

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _actor_config_set(settings, actor, mc, mp, rt, pg_provider_ref=pg_credential_provider)
    )


async def _actor_config_set(
    settings: TaskQSettings,
    actor: str,
    max_concurrent: int | Unset | None,
    max_pending: int | Unset | None,
    result_ttl: float | Unset | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-set",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await set_actor_config_capacity(
                conn,
                actor,
                max_concurrent=max_concurrent,
                max_pending=max_pending,
                result_ttl=result_ttl,
                schema=settings.schema_name,
            )
        except ValueError as exc:
            # Validation failures (negative, NaN/±inf, bool) are operator
            # errors, print the reason, not a traceback.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
    if row is None:
        typer.echo(
            f"no stored actor_config row for actor {actor!r}, it must be registered by a "
            "worker startup first",
            err=True,
        )
        raise typer.Exit(code=1)
    _print_actor_config_row(row)


@actor_config_app.command("deregister")
def actor_config_deregister(
    actor: Annotated[str, typer.Argument(help="Actor name to deregister.")],
    force: Annotated[
        bool,
        typer.Option(
            "--force",
            help="Cancel pending/scheduled jobs and disable enabled cron schedules"
            " instead of refusing. Running jobs still block deregistration.",
        ),
    ] = False,
    purge_queue: Annotated[
        bool,
        typer.Option(
            "--purge-queue",
            help="Also delete the orphaned queues row if no actor assignment, hot job,"
            " or in-flight actor queue move references the same queue.",
        ),
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Deregister an actor: delete its actor_config row with safety checks.

    By default refuses if non-terminal jobs or enabled cron schedules
    reference the actor. Use --force to cancel pending/scheduled jobs and
    disable schedules. Running jobs always block (force or not). Use
    --purge-queue to also delete the queues row if no actor assignment, hot
    job, or in-flight actor queue move still references it; when a move onto
    the queue is mid-flight the deregistration completes and reports
    queue_purged=false instead.

    Exit codes: 0 success, 2 refusal (active jobs/schedules or invalid
    schema), 3 not found.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _actor_config_deregister(
            settings, actor, force, purge_queue, pg_provider_ref=pg_credential_provider
        )
    )


async def _actor_config_deregister(
    settings: TaskQSettings,
    actor: str,
    force: bool,
    purge_queue: bool,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-deregister",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            if force:
                # --force executes RETURNING OLD in _DEREGISTER_CANCEL_PENDING_SQL;
                # enforce the PG 18.6+ floor before writing.
                async with asyncio.timeout(settings.pg_connect_timeout):
                    require_supported_pg(
                        await probe_pg_capabilities(
                            conn, prefer_sql=role_reaches_pooler(settings, direct_role=True)
                        ),
                        context="during actor-config deregister --force",
                    )
            result = await deregister_actor(
                conn,
                actor,
                force=force,
                purge_queue=purge_queue,
                schema=settings.schema_name,
            )
        except ActorNotFoundError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=3) from None
        except (ActorDeregistrationError, ValueError) as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from None

    typer.echo(
        f"Deregistered actor {result.actor!r}:"
        f" actor_config_deleted={result.actor_config_deleted}"
        f" queue={result.queue!r}"
        f" schedules_disabled={result.schedules_disabled}"
        f" jobs_cancelled={result.jobs_cancelled}"
        f" terminal_jobs_remaining={result.terminal_jobs_remaining}"
        f" queue_purged={result.queue_purged}"
    )
    typer.echo(
        f"WARNING: Actor {result.actor!r} is now unregistered. Any future enqueue()"
        f" to this actor name will create a stranded pending job that will never"
        f" be dispatched. Stop enqueuing before deregistering.",
        err=True,
    )


@actor_config_app.command("move-queue")
def actor_config_move_queue(
    actor: Annotated[str, typer.Argument(help="Actor name to move.")],
    new_queue: Annotated[str, typer.Argument(help="Target queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Move an actor to a different queue in one operator action.

    Carries the old queue's mode, max_concurrent, max_concurrent_per_key, and
    pause state to the target when the target has no row of its own, moves
    the actor's non-override pending/scheduled backlog onto the target
    (bounded batches, then one final transaction for the flip), and rewrites
    the stored queue assignment, so the moved backlog and re-pended running
    rows drain through the target's consumers. Running jobs finish on the
    workers that claimed them;
    any non-override row that re-pends instead (failure retry, crash reclaim,
    operator retry) keeps its old queue label as an audit trail but is ROUTED
    at dispatch by the actor's current assignment, so the tail drains through
    the target queue's consumers and is never stranded on the retired source
    queue. Durable override rows are not moved: they stay pinned to the source
    queue and are reported as `override_jobs_on_old_queue` for
    `taskq queues retarget-overrides` or `--clear` to handle. Cron fires follow
    the moved assignment from the flip on.

    A retiring target queue refuses the move with `QueueRetiringError`.

    Workers boot on either side of the matching code deploy, in any order:
    a stale `@actor(queue=...)` literal logs `actor-config-queue-override`
    and adopts the stored assignment instead of refusing boot.

    The command dials the direct Postgres DSN only: a session-scoped move
    lock cannot follow a connection through a transaction-mode pooler, so a
    pooled-only configuration is refused before connecting.

    Exit codes: 0 moved, 1 direct Postgres DSN unavailable, 2 refusal (invalid
    queue name, the actor is already on that queue, the target is retiring,
    the assignment changed concurrently, move-lock contention timed out,
    stranded rows remain on an abandoned target, or a drain batch timed out),
    3 no stored row.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _actor_config_move_queue(settings, actor, new_queue, pg_provider_ref=pg_credential_provider)
    )


async def _actor_config_move_queue(
    settings: TaskQSettings,
    actor: str,
    new_queue: str,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-move-queue",
        allow_pooled_fallback=False,
    ) as conn:
        try:
            result = await move_actor_queue(
                conn,
                actor,
                new_queue,
                schema=settings.schema_name,
            )
        except ActorMoveLockTimeoutError as exc:
            typer.echo(
                f"move-queue of actor {actor!r} onto {new_queue!r} could not acquire "
                f"the {exc.lock} lock within {exc.timeout_ms:g} ms: another "
                "operator action holds it or the holder is wedged. Nothing was "
                "written; wait for the holder to finish or release the lock, "
                "then retry.",
                err=True,
            )
            raise typer.Exit(code=2) from None
        except ActorNotFoundError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=3) from None
        except QueueRetiringError as exc:
            # The refusal is safe to echo: the typed message carries only
            # queue names and committed counts, never the server's DETAIL
            # (which can quote row values). A mid-run refusal's message
            # already names the committed rows, batches, and carried queue
            # row; the move-specific guidance below names what the shared
            # error cannot: the assignment was not flipped, and the same
            # command re-runs from the committed progress.
            if exc.has_committed_progress:
                typer.echo(str(exc), err=True)
                typer.echo(
                    "The actor's assignment was NOT flipped. Unretire the "
                    "target queue or choose another one, then re-run the "
                    "same command to continue from the committed progress.",
                    err=True,
                )
            elif exc.committed_batches == 0:
                typer.echo(
                    f"move-queue of actor {actor!r} onto {new_queue!r} refused "
                    "before any write: the target queue is retiring. Unretire "
                    "it or choose another queue.",
                    err=True,
                )
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from None
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from None
        except _BATCH_DEADLINE_ERRORS:
            # A drain batch ran out of its deadline, server-side
            # (statement_timeout or transaction_timeout) or client-side (dropped
            # connection, cancelled await). All are the same fact to an operator:
            # this batch did not land. Catching the named family rather than
            # spelling each class here keeps every half from escaping untyped.
            # The batches that
            # committed before it are real progress and the drain's queue
            # predicate skips rows already moved, so the only action is to run
            # the command again, which is a refusal to report, not a crash.
            # The error text is not echoed: the server appends detail quoting
            # row values, which must not cross this boundary.
            typer.echo(
                f"move-queue of actor {actor!r} onto {new_queue!r} aborted: a drain batch "
                "exceeded its deadline. Batches committed before the abort are "
                "kept, as is the target queue's configuration row if the "
                "carry already wrote it, so the move is incomplete and safe "
                "to re-run, re-run the same command to continue from where "
                "it stopped.",
                err=True,
            )
            raise typer.Exit(code=2) from None

    _report_queue_move(result)


@queue_app.command("migrate")
def queue_migrate(
    actor: Annotated[str, typer.Argument(help="Actor name to move.")],
    to: Annotated[
        str,
        typer.Option(
            "--to",
            help="Target queue name. Required, the target is never defaulted.",
        ),
    ],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Move an actor onto a different queue, and report the residual.

    Carries the source's mode, both concurrency caps, and pause to an
    unconfigured target before rewriting the actor's non-override
    pending/scheduled backlog in bounded committed batches, then flips the
    stored assignment in one final transaction. Durable override rows stay
    pinned and are reported separately. A retiring target refuses the move.
    An abort leaves the carried row and committed batches in place;
    re-running the command continues from that durable progress.

    The target is named by `--to` rather than positionally: the two
    arguments of a move are an actor and a queue, both plain strings, and
    two bare positionals are the shape an operator transposes under
    pressure, with the consequence that the backlog drains onto a queue
    that was never the target.

    Reports how many pending and scheduled jobs still carry the source queue label.
    Producers still running the old literal keep placing jobs there, and
    those stay served by the source queue's consumers, so that count is
    what tells the operator when the retired queue can stop being consumed.

    The command dials the direct Postgres DSN only, because the per-actor
    move lock is session-scoped outside a caller transaction.

    Exit codes: 0 moved, 1 direct Postgres DSN unavailable, 2 refusal (invalid
    queue name, the actor is already on that queue, the target is retiring,
    the assignment changed concurrently, move-lock contention timed out,
    stranded rows remain on an abandoned target, or a drain batch timed out
    and the move is re-runnable), 3 no stored row.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _actor_config_move_queue(settings, actor, to, pg_provider_ref=pg_credential_provider)
    )


def _report_queue_move(result: ActorQueueMoveResult) -> None:
    """Print one completed move, and its residual to stderr.

    The residual goes to stderr because it drives the operator's next
    action while it is non-zero (keep the source queue's consumers up
    until it drains), not part of the move's result record, the move
    itself succeeded.
    """
    typer.echo(
        f"Moved actor {result.actor!r}: {result.from_queue!r} -> {result.to_queue!r}"
        f" jobs_moved={result.jobs_moved}"
        f" running_jobs_left={result.running_jobs_left}"
        f" queues_row_carried={result.queues_row_carried}"
        f" override_jobs_on_old_queue={result.override_jobs_on_old_queue}"
    )
    override_residual = result.override_jobs_on_old_queue
    override_line = (
        f"{override_residual} job(s) carry a durable queue override pinned to "
        f"{result.from_queue!r} (an actor move never rewrites or carries an override)."
    )
    if override_residual > 0:
        override_line += (
            f" Retarget or clear them with 'taskq queues retarget-overrides --from "
            f"{result.from_queue} --to NEW' (or --clear), then prove the queue safe with "
            f"'taskq queues retirement-status {result.from_queue}'."
        )
    typer.echo(override_line, err=True)
    residual = result.pending_jobs_on_old_queue
    residual_line = (
        f"{residual} pending/scheduled job(s) still carry queue {result.from_queue!r} "
        "(placed there by producers still running the old literal)."
    )
    if residual > 0:
        # The operator's next action is only advice while there is a
        # residual to drain, at zero the condition is already met and
        # repeating it reads as an outstanding action.
        residual_line += (
            " Keep that queue's consumers running until every producer carries "
            "the new literal and this count reaches zero."
        )
    typer.echo(residual_line, err=True)
    typer.echo(
        f"NOTE: ensure workers consume {result.to_queue!r} now, and keep "
        f"consuming {result.from_queue!r} until every producer runs the "
        f"matching literal, stale producers keep enqueueing to "
        f"{result.from_queue!r}, and those strays stay served by "
        f"{result.from_queue!r}'s consumers. Left-behind running jobs "
        f"(running_jobs_left={result.running_jobs_left}) finish on their "
        f"claiming workers; any that re-pend route to {result.to_queue!r}'s "
        f"consumers via the assignment, so they drain even after "
        f"{result.from_queue!r} is retired.",
        err=True,
    )


def _literal_for_field(ref: ActorRef[Any, Any], field: str) -> object:
    if field == "max_concurrent":
        return ref.declared_max_concurrent
    if field == "max_pending":
        return ref.declared_max_pending
    value: object = getattr(ref, field)
    if field == "result_ttl" and value is not None:
        # The stored column is float seconds; show the literal in the same unit.
        return cast("timedelta", value).total_seconds()
    return value


def _format_literal(literal: object) -> object:
    """Render an omitted ``UNSET`` declaration distinctly from explicit ``None``."""
    return "<unset>" if isinstance(literal, Unset) else literal


#: ``(stored column, @actor(...) declaration attribute)`` for each actor
#: default, in the order `diff` reports them. The names differ: the columns are
#: named for their role on the row, the declaration for the enqueue argument.
_ACTOR_DEFAULT_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("default_priority", "priority"),
    ("actor_tags", "tags"),
)

#: Label column width for the `diff` report: the longest field name it prints
#: (``default_priority``), so every line's values start in the same column.
_DIFF_LABEL_WIDTH: Final[int] = 16


def _effective_capacity(field: str, literal: object, row: ActorConfigRow) -> tuple[object, str]:
    """The value the engine enforces for one capacity field, and its source.

    Mirrors the enforcement semantics field by field: ``max_concurrent``
    is read by the dispatch SQL, which cannot see the code literal, once
    a row exists, the stored column is fully authoritative and NULL means
    unlimited. ``max_pending`` / ``result_ttl`` fall back to the literal
    when the stored value is NULL (clearing reverts to the code default; an
    omitted ``UNSET`` falls back to ``None``).
    """
    stored = getattr(row, field)
    if field == "max_concurrent":
        return ("unlimited" if stored is None else stored, "stored")
    if stored is not None:
        return (stored, "stored")
    fallback = None if isinstance(literal, Unset) else literal
    return (fallback, "literal")


def _effective_actor_default(
    stored: object, literal: object, actor_defaults: ActorDefaultsMode
) -> tuple[object, str]:
    """The actor default client enqueue paths apply, and its source.

    Mirrors :meth:`taskq.client._capacity.ActorCapacityCache.peek_actor_defaults`:
    ``literal`` always applies the ``@actor(...)`` declaration; ``stored``
    prefers a non-NULL stored value (including ``0`` and ``()``) and falls back
    to the declaration on SQL ``NULL`` or a missing row.
    """
    if actor_defaults == "stored" and stored is not None:
        return (stored, "stored")
    return (literal, "literal")


def _print_actor_default_diff(
    ref: ActorRef[Any, Any], row: ActorConfigRow | None, *, actor_defaults: ActorDefaultsMode
) -> None:
    """Print one actor's ``default_priority`` / ``actor_tags`` diff lines.

    Reports both effective scopes explicitly: ``client`` follows
    ``TASKQ_ACTOR_DEFAULTS`` while ``fire`` (cron, DST ``allof`` twins, and
    Admin run-now) always prefers a non-NULL stored value over the literal.
    A differing non-NULL stored value is not gate-failing drift: startup
    converges both columns from the declaration on every boot, so the line
    just names the convergence and the event it logs.
    """
    for column, declared in _ACTOR_DEFAULT_FIELDS:
        literal = getattr(ref, declared)
        stored = None if row is None else getattr(row, column)
        client_eff, client_src = _effective_actor_default(stored, literal, actor_defaults)
        fire_eff, fire_src = (stored, "stored") if stored is not None else (literal, "literal")
        convergence = (
            "  drift, the next worker boot converges it (actor-config-defaults-change)"
            if stored is not None and stored != literal
            else ""
        )
        typer.echo(
            f"  {column:<{_DIFF_LABEL_WIDTH}} literal={literal}  "
            f"stored={_format_actor_default(stored)}  "
            f"client={client_eff} ({client_src})  "
            f"fire={fire_eff} ({fire_src}){convergence}"
        )


def _print_actor_diff(
    name: str,
    ref: ActorRef[Any, Any] | None,
    row: ActorConfigRow | None,
    *,
    actor_defaults: ActorDefaultsMode,
    pg_provider_ref: str | None = None,
) -> bool:
    """Print one actor's diff; return whether its state fails the gate.

    Three states fail: a queue mismatch (assignment drift, boot adopts the
    stored queue, but the cron leader's fires follow it while producers
    enqueue by their own literal, so the two routing halves disagree until
    the move or the deploy completes), a metadata mismatch (the next worker
    startup raises ActorConfigDriftList), and a registry actor with no
    stored row (the dispatch capacity gate reads only actor_config rows, so
    the actor does not dispatch until a row is seeded). Capacity and
    actor-default differences never fail (stored capacity is operator-owned,
    and both actor-default columns are code-owned: the next boot converges
    them), and neither does a leftover row for an actor that is no longer
    registered: it only serves already-queued jobs.
    """
    typer.echo(f"{name}:")
    if row is None:
        # Registry-only actor: nothing has ever seeded a row. Enforcement
        # differs per field: the dispatch CTE builds its candidate gate
        # FROM actor_config (inner join), so with no row the actor is
        # never dispatched, max_concurrent is effectively 0, not the
        # literal. max_pending / result_ttl enforcement can see the code
        # literal, so those fall back to it.
        assert ref is not None  # row is None only when the name came from the registry
        typer.echo(
            "  no stored row, never synced; the row is seeded at the next "
            "worker startup. Until then the actor DOES NOT DISPATCH (the "
            "dispatch capacity gate reads only actor_config rows)."
        )
        typer.echo(f"  {'capacity_owner':<{_DIFF_LABEL_WIDTH}} {ref.capacity_owner}")
        for field in CAPACITY_FIELDS:
            literal = _literal_for_field(ref, field)
            literal_display = _format_literal(literal)
            if field == "max_concurrent":
                typer.echo(
                    f"  {field:<{_DIFF_LABEL_WIDTH}} literal={literal_display}  effective=0 "
                    "(no stored row, actor cannot dispatch)"
                )
            else:
                effective = None if isinstance(literal, Unset) else literal
                typer.echo(
                    f"  {field:<{_DIFF_LABEL_WIDTH}} literal={literal_display}  "
                    f"effective={effective} (literal)"
                )
        _print_actor_default_diff(ref, None, actor_defaults=actor_defaults)
        typer.echo(f"  {'queue':<{_DIFF_LABEL_WIDTH}} literal={ref.queue}")
        return True
    if ref is None:
        typer.echo(
            "  stored row's actor is not in the registry, leftover row; "
            "only already-queued jobs can still reference it"
        )
        _print_actor_config_row(row)
        return False
    typer.echo(f"  {'capacity_owner':<{_DIFF_LABEL_WIDTH}} {ref.capacity_owner}")
    for field in CAPACITY_FIELDS:
        literal = _literal_for_field(ref, field)
        literal_display = _format_literal(literal)
        stored = getattr(row, field)
        effective, source = _effective_capacity(field, literal, row)
        typer.echo(
            f"  {field:<{_DIFF_LABEL_WIDTH}} literal={literal_display}  stored={stored}  "
            f"effective={effective} ({source})"
        )
    _print_actor_default_diff(ref, row, actor_defaults=actor_defaults)
    queue_mismatch = ref.queue != row.queue
    if queue_mismatch:
        move_command = append_shell_option(
            "taskq actor-config move-queue ACTOR NEW_QUEUE",
            PG_CREDENTIAL_PROVIDER_FLAG,
            pg_provider_ref,
        )
        typer.echo(
            f"  {'queue':<{_DIFF_LABEL_WIDTH}} literal={ref.queue}  stored={row.queue}  "
            "MISMATCH, assignment drift: boot adopts the stored queue "
            "(actor-config-queue-override) and cron fires follow it while producers "
            f"enqueue by their own literal. Reconcile with `{move_command}` or "
            "deploy the matching literal."
        )
    else:
        typer.echo(f"  {'queue':<{_DIFF_LABEL_WIDTH}} {row.queue} (match)")
    registered_metadata = normalize_jsonb_value(dict(ref.metadata))
    metadata_mismatch = not jsonb_values_equal(registered_metadata, row.metadata)
    if metadata_mismatch:
        typer.echo(
            f"  {'metadata':<{_DIFF_LABEL_WIDTH}} literal={dict(ref.metadata)}  "
            f"stored={row.metadata}  MISMATCH, structural drift; the next worker "
            "startup raises ActorConfigDriftList unless run with "
            "--force-update-actor-config"
        )
    else:
        typer.echo(f"  {'metadata':<{_DIFF_LABEL_WIDTH}} (match)")
    return queue_mismatch or metadata_mismatch


@actor_config_app.command("diff")
def actor_config_diff(
    actors: Annotated[
        str,
        typer.Option(
            "--actors",
            help="Module:attr reference to the actor registry (e.g. myapp.actors:registry). "
            "Stored rows are compared against these code literals.",
        ),
    ],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Diff stored actor_config rows against the code literals in a registry.

    Per actor and field, shows the @actor(...) literal, the stored value,
    and the value the engine actually enforces right now ("effective").
    Reach for this when debugging "why is my change not taking effect":
    the stored row is what dispatch reads, so an operator-owned (the
    default) capacity literal that differs from it is never applied, while
    a `capacity_owner="code"` actor's explicit literal converges on its
    next boot and an omitted one preserves the stored value. Tune it with
    `taskq actor-config set`, and a queue mismatch means the two routing
    halves disagree (boot adopts the stored queue and cron fires follow it
    while producers enqueue by their own literal); reconcile with `taskq
    actor-config move-queue`. A metadata mismatch still refuses the next
    worker startup with ActorConfigDriftList.

    `default_priority` and `actor_tags` are reported alongside capacity, with
    a stored SQL NULL rendered `<unsynced>` and an empty tag tuple `()`. A
    header line states the assumed `TASKQ_ACTOR_DEFAULTS` mode, and each
    field prints both `client` (resolved under `TASKQ_ACTOR_DEFAULTS` for
    client enqueues) and `fire` (resolved for server-side fires, which always
    prefer a non-NULL stored value over the literal). A stored row that
    differs from the literal converges on the next worker boot.

    Exit codes: 0 no gate-failing drift; 1 at least one actor fails the
    gate, a registry actor with no stored row (it does not dispatch until
    one is seeded), a queue assignment mismatch (producer literals and
    cron routing disagree), or a metadata mismatch (startup-blocking).
    Capacity-only and actor-defaults-only differences never affect the
    exit code: capacity convergence is non-blocking under either owner and
    both actor-default columns are code-owned, so these are reportable
    differences, not gate-failing drift.
    """
    registry = _load_actor_registry(actors)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_actor_config_diff(settings, registry, pg_provider_ref=pg_credential_provider))


async def _actor_config_diff(
    settings: TaskQSettings,
    registry: Mapping[str, ActorRef[Any, Any]],
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="actor-config-diff",
        allow_pooled_fallback=True,
    ) as conn:
        rows = await list_actor_configs(conn, schema=settings.schema_name)
    stored_by_actor = {row.actor: row for row in rows}

    names = sorted(set(registry) | set(stored_by_actor))
    if not names:
        typer.echo("no actors in the registry and no stored actor_config rows")
        return
    effective_provider_ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    typer.echo(
        f"actor_defaults={settings.actor_defaults} "
        "(from TASKQ_ACTOR_DEFAULTS; client enqueues only; "
        "server-side fires always prefer non-NULL stored)"
    )
    blocking = False
    for name in names:
        if _print_actor_diff(
            name,
            registry.get(name),
            stored_by_actor.get(name),
            actor_defaults=settings.actor_defaults,
            pg_provider_ref=effective_provider_ref,
        ):
            blocking = True
    # The whole report prints before this exit: the output is the diagnosis,
    # the exit code is the signal a CI gate checks.
    if blocking:
        raise typer.Exit(code=1)


@app.command("doctor")
def doctor(
    actors: Annotated[
        str,
        typer.Option(
            "--actors",
            help="Module:attr reference to the actor registry (e.g. myapp.actors:registry). "
            "Stored rows are read against these registered actors.",
        ),
    ],
    platform_grace_seconds: Annotated[
        float | None,
        typer.Option(
            "--platform-grace-seconds",
            help="The orchestrator's stop grace for this deployment (Kubernetes "
            "terminationGracePeriodSeconds, ACA/ECS stop timeout, compose "
            "stop_grace_period, systemd TimeoutStopSec). When given, doctor compares "
            "it against the worker's modelled worst-case shutdown and reports the "
            "shortfall: a platform grace below it SIGKILLs the worker mid-teardown "
            "and in-flight work re-runs.",
        ),
    ] = None,
    pg_credential_provider: str | None = typer.Option(
        None,
        "--pg-credential-provider",
        help="Module:attr reference to a PgCredentialProvider (e.g. "
        f"{_PROVIDER_EXAMPLE}). The report's connection authenticates through "
        "it instead of the DSN's static password. Use "
        "taskq.auth:USE_STATIC_CREDENTIALS to keep the static DSN deliberately. "
        "Overrides TASKQ_PG_CREDENTIAL_PROVIDER.",
    ),
) -> None:
    """Report capacity and configuration conditions that fail silently.

    TaskQ refuses boot only on structural stored-config drift, so a whole
    family of misconfigurations produces no error at all: an actor with no
    stored row never dispatches, a leftover `queues` row caps an actor
    nobody thinks is capped, a stored `max_concurrent=0` drains an
    actor that looks configured, and a job already pending for an actor
    nothing consumes waits forever. Each one's only symptom is work that
    does not happen. This is the one command that names them together.

    The report leads with the DETECTED storage mode (vanilla,
    timescale-apache, or timescale-tsl - detected from the server, not
    read from settings) and that mode's capability consequences in one
    glance. The PostgreSQL engine family follows: the detected server
    version and the capability it selects, the hot tables' write and vacuum
    state, the MVCC horizon, and the three server settings whose TaskQ
    consequence is measured.

    Read-only: it issues no writing statement, so it is safe to run
    against production mid-incident. Every read is bounded (a per-statement
    driver timeout and one wall-clock budget for the whole read set), so a
    catalog read parked behind a lock is reported as a failure instead of
    hanging the terminal.

    Exit code: 0 when the report rendered (every condition reported here
    is one a worker keeps running through; a diagnostic that fails the
    shell gets wrapped in `|| true` and then ignored). A connection
    failure prints `doctor failed: <cause>` plus an Action line to
    stderr and exits 1, migrate up's failure pattern. Gating CI on
    drift is `taskq actor-config diff`, which exits non-zero by design.
    """
    registry = _load_actor_registry(actors)
    settings = load_cli_settings(
        WorkerSettings,
        pg_provider_ref=pg_credential_provider,
        field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS,
    )
    pg_ref = resolve_provider_ref(pg_credential_provider, settings.pg_credential_provider)
    pg_provider = (
        load_pg_credential_provider(pg_ref, option="--pg-credential-provider")
        if pg_ref is not None
        else None
    )

    async def _run_with_provider_cleanup() -> None:
        try:
            await doctor_mod.run(
                settings, registry, platform_grace_seconds, pg_provider=pg_provider
            )
        finally:
            # The command loaded and owns this provider. Close it in the same
            # event loop as the report (an Entra provider's aiohttp session is
            # loop-bound), on both the rendered and failed paths.
            if pg_provider is not None:
                await close_provider_bounded(pg_provider, "doctor", CLOSE_TIMEOUT_SECS)

    try:
        asyncio.run(_run_with_provider_cleanup())
    except (SystemExit, typer.Exit):
        raise
    except Exception as exc:
        # An unreachable Postgres, or a catalog read past doctor's budget, is a
        # rendered answer, never a raw traceback: the report's own contract is
        # a rendered answer, so the failure gets the same treatment every other
        # CLI failure gets: migrate up's two-line pattern, the cause's headline
        # and the one action to take, no traceback.
        typer.echo(f"doctor failed: {migrate_mod._exception_headline(exc)}", err=True)  # pyright: ignore[reportPrivateUsage]  # Why: the headline rule (first line, else type name) is migrate's own; sharing the helper keeps the two surfaces from drifting.
        typer.echo("Action: fix the error and re-run `taskq doctor`.", err=True)
        raise typer.Exit(code=1) from None


async def _report_up_failure(conn: asyncpg.Connection | None, schema: str, exc: Exception) -> None:
    """Print a self-diagnosing ``migrate up`` failure report to stderr.

    TaskQ users must never inspect catalog state by hand, so this reports ,
    gathered on the still-open connection, what failed, what state the
    schema is in (INVALID indexes included), and the single action to take.
    The diagnosis lives in :mod:`taskq.migrate` (shared with the
    worker/startup path).

    The report must never mask the original error: when the conn was never
    acquired (connect itself failed) or the diagnosis itself raises, the
    fallback is the generic two-line report, the original error's headline
    and the fix-and-re-run action.
    """
    diagnosis: migrate_mod.ApplyFailureDiagnosis | None = None
    if conn is not None:
        with contextlib.suppress(Exception):
            diagnosis = await migrate_mod.diagnose_apply_failure(conn, schema, exc)
    if diagnosis is None:
        diagnosis = migrate_mod.ApplyFailureDiagnosis(
            headline=migrate_mod._exception_headline(exc),  # pyright: ignore[reportPrivateUsage]  # Why: the headline rule (first line, else type name) must match diagnose_apply_failure exactly; sharing the helper keeps the two from drifting.
            failed_filename=None,
            use_transaction=None,
            invalid_indexes=(),
            schema=schema,
        )
    for line in migrate_mod.render_apply_failure_lines(diagnosis):
        typer.echo(line, err=True)


async def _health_request(settings: WorkerSettings, path: str) -> int:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_unix_connection(settings.health_socket_path),
            timeout=_CONNECT_TIMEOUT_S,
        )
    except (TimeoutError, FileNotFoundError, ConnectionRefusedError, OSError) as exc:
        typer.echo(f"health socket unreachable: {exc}", err=True)
        if "health_socket_path" not in settings.fields_set:
            # The probe ran with no explicit path anywhere in the cascade
            # (``fields_set`` records what the load actually resolved), so it
            # aimed at the static fallback that an unconfigured worker no
            # longer binds (it mints /tmp/taskq_health_<pid>.sock at boot).
            # The unreachable line alone would send the operator hunting for a
            # worker that is perfectly healthy; the hint is the per-pid
            # discovery contract's other half. An operator who did set an
            # explicit path (here or in the cascade) gets the plain line:
            # their value was honored verbatim.
            typer.echo(
                "hint: with no explicit path an unconfigured worker binds a "
                "per-process default (/tmp/taskq_health_<pid>.sock — the path its "
                "boot logs as health-server-started's socket_path); point "
                "TASKQ_HEALTH_SOCKET_PATH at that file and re-run.",
                err=True,
            )
        return 1
    try:
        async with asyncio.timeout(_REQUEST_TIMEOUT_S):
            writer.write(b"GET %s HTTP/1.0\r\nHost: localhost\r\n\r\n" % path.encode("ascii"))
            await writer.drain()
            status_line = await reader.readline()
            while True:
                line = await reader.readline()
                if line == b"\r\n" or not line:
                    break
            body = await reader.read()
        parts = status_line.decode("ascii", errors="replace").split(" ", 2)
        status_code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
        typer.echo(body.decode("utf-8"))
        return 0 if 200 <= status_code < 300 else 1
    except TimeoutError:
        typer.echo("health request timed out", err=True)
        return 1
    finally:
        writer.close()
        with contextlib.suppress(OSError, TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), timeout=1.0)


@health_app.command("live")
def health_live() -> None:
    settings = load_cli_settings(
        WorkerSettings, field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS
    )
    with asyncio.Runner() as runner:
        code = runner.run(_health_request(settings, "/live"))
    raise typer.Exit(code=code)


@health_app.command("ready")
def health_ready() -> None:
    settings = load_cli_settings(
        WorkerSettings, field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS
    )
    with asyncio.Runner() as runner:
        code = runner.run(_health_request(settings, "/ready"))
    raise typer.Exit(code=code)


@health_app.command("metrics")
def health_metrics() -> None:
    settings = load_cli_settings(
        WorkerSettings, field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS
    )
    with asyncio.Runner() as runner:
        code = runner.run(_health_request(settings, "/metrics"))
    raise typer.Exit(code=code)


def _build_sso_bundle(settings: TaskQSettings, base_path: str) -> Any | None:
    """Build an SSO ``AuthBundle`` from settings, or ``None`` when SSO is disabled.

    Returns ``None`` when ``TASKQ_SSO_BACKEND=none`` (the default), preserving
    the existing unauthenticated/BYO-auth behavior.
    """
    backend = settings.sso_backend.lower()
    secure = not settings.is_dev_environment
    if backend == "oidc":
        from taskq.web.admin.auth import OIDCAuthConfig, create_oidc_auth

        oidc = settings.oidc
        config = OIDCAuthConfig(
            issuer=oidc.issuer,
            client_id=oidc.client_id,
            # Unwrap at the boundary: the settings layer keeps these as
            # SecretStr so a settings repr can never leak them; the runtime
            # auth config is the one place they must exist as plain strings.
            client_secret=oidc.client_secret.get_secret_value(),
            redirect_uri=oidc.redirect_uri,
            session_secret=oidc.session_secret.get_secret_value(),
            session_max_age_seconds=oidc.session_max_age_seconds,
            secure_cookie=secure,
            scope=oidc.scope,
            group_claim=oidc.group_claim,
            allowed_groups=oidc.allowed_groups_set,
        )
        return create_oidc_auth(config, base_path=base_path)
    if backend == "saml":
        from taskq.web.admin.auth import SAMLAuthConfig, create_saml_auth

        saml = settings.saml
        config = SAMLAuthConfig(
            entity_id=saml.entity_id,
            acs_url=saml.acs_url,
            idp_entity_id=saml.idp_entity_id,
            idp_sso_url=saml.idp_sso_url,
            idp_x509_cert=saml.idp_x509_cert,
            sp_x509_cert=saml.sp_x509_cert,
            # Unwrap at the boundary (same rationale as the OIDC branch).
            sp_private_key=(
                saml.sp_private_key.get_secret_value() if saml.sp_private_key is not None else None
            ),
            session_secret=saml.session_secret.get_secret_value(),
            # Must be threaded through explicitly, exactly as the OIDC branch above does:
            # SAMLAuthConfig carries its own 28800 default, so omitting this silently pinned
            # every saml deployment to 8h and made TASKQ_SAML_SESSION_MAX_AGE_SECONDS, a
            # documented, `ge=60`-validated knob, a no-op. It bounds the itsdangerous
            # signature max_age (auth/_session.py), i.e. how long a stolen admin cookie stays
            # valid, so an operator shortening it must actually take effect.
            session_max_age_seconds=saml.session_max_age_seconds,
            secure_cookie=secure,
            group_attribute=saml.group_attribute,
            allowed_groups=saml.allowed_groups_set,
            # Threaded explicitly (same rationale as session_max_age_seconds):
            # SAMLAuthConfig carries its own default, so a missed pass-through
            # would silently pin the flag off and make
            # TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK a no-op.
            allow_cookieless_fallback=saml.allow_cookieless_fallback,
        )
        return create_saml_auth(config, base_path=base_path)
    return None


async def _build_ui_pool(pool_factory: PoolFactory) -> asyncpg.Pool:
    """Invoke *pool_factory* under the UI's first-use bound.

    Why bounded: UI startup arms no watchdog, a hung token endpoint inside
    the factory would park `taskq ui serve` forever before any request is
    served, and a hung rotation would park the reload loop with the old
    pool still serving and nothing reporting it. _UI_FACTORY_TIMEOUT_SECS
    is the same bound the worker applies to its bootstrap and reload
    factory calls (worker/deps.py).
    """
    try:
        pool = await asyncio.wait_for(pool_factory(), timeout=_UI_FACTORY_TIMEOUT_SECS)
    except TimeoutError as exc:
        raise TimeoutError(
            f"taskq ui serve: pool_factory did not return within "
            f"{_UI_FACTORY_TIMEOUT_SECS}s, the credential "
            "provider behind it (e.g. a token endpoint) is "
            "black-holed. UI startup fails loudly instead of "
            "parking forever."
        ) from exc
    assert pool is not None, "pool_factory returned None"
    return pool


def _ui_live_pool(application: Any) -> asyncpg.Pool:
    """The admin pool currently serving requests.

    ``app.state.taskq_pg_pool`` is the single live reference — the same
    key every admin route resolves per request through ``get_pg_pool``:
    a credential rotation replaces it there, so anything that runs across
    a rotation (the readiness probe, the shutdown close) reads it here
    instead of capturing the pool it started with.
    """
    pool: asyncpg.Pool = application.state.taskq_pg_pool
    return pool


class _UiBackendDeps:
    """The live resources the standalone admin UI's Backend resolves.

    ``worker_pool`` and ``heartbeat_pool`` are the same admin pool, read
    through :func:`_ui_live_pool` on every access, so a mutation checkout
    follows a ``_ui_credential_rotation`` swap of
    ``app.state.taskq_pg_pool`` without the backend being rebuilt. Nothing
    here caches a pool reference: a captured pool would outlive its lease
    and fail authentication one rotation later.

    ``dispatcher_pool`` and ``pg_capabilities`` stay ``None`` on purpose.
    The UI never dispatches, so the backend's session-sensitive fallback is
    the worker pool it already has. Capabilities are not cached either:
    startup and every rotation attest the PostgreSQL floor through
    :func:`_probe_pg_floor`, and the backend's floor defaults are the safe
    answer for a surface that runs single-row mutations and bounded batch
    writes (an identity-key enqueue here takes the same conservative SQL
    form a pooled DSN selects).
    """

    __slots__ = ("_application", "settings")

    dispatcher_pool: None = None
    pg_capabilities: None = None

    def __init__(self, application: Any, settings: _ClientSettings) -> None:
        self._application = application
        self.settings = settings

    @property
    def worker_pool(self) -> asyncpg.Pool:
        return _ui_live_pool(self._application)

    @property
    def heartbeat_pool(self) -> asyncpg.Pool:
        return _ui_live_pool(self._application)


def _ui_mutation_backend(application: Any, schema: str, settings: TaskQSettings) -> PostgresBackend:
    """The one Backend this UI process serves admin mutations through.

    Built on :class:`_UiBackendDeps`, so cancel, retry, snooze, run-now, and
    the dead-letter mutations all reach whichever pool is serving at the
    moment they run. The grace periods and the visibility margin mirror a
    client-built backend (``taskq.client._taskq``): this surface runs
    single-row mutations and bounded batch writes, never a reclaim sweep, so
    those values are carried to satisfy the constructor, not tuned per role.

    The settings object is the client's: the operator's enqueue lock budgets
    clamped against this pool's per-query bound exactly as the client clamps
    its own (a lock budget the connection will not wait out can never produce
    its typed refusal), and the pooler declaration this pool's DSN actually
    gets. The event-writer knobs keep the client's defaults because this is
    not a worker role to tune separately; bulk cancel reads them live so its
    batches retain the same row and statement-time bounds as every other writer.
    """
    deps = _UiBackendDeps(
        application,
        _ClientSettings(
            schema_name=schema,
            max_pending_lock_timeout_ms=bounded_lock_budget_ms(
                settings.max_pending_lock_timeout_ms, _UI_POOL_COMMAND_TIMEOUT_SECS
            ),
            unique_for_lock_timeout_ms=bounded_lock_budget_ms(
                settings.unique_for_lock_timeout_ms, _UI_POOL_COMMAND_TIMEOUT_SECS
            ),
            idempotency_lock_timeout_ms=bounded_lock_budget_ms(
                settings.idempotency_lock_timeout_ms, _UI_POOL_COMMAND_TIMEOUT_SECS
            ),
            pg_is_pooled=role_reaches_pooler(settings, direct_role=True),
        ),
    )
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=10),
        reclaim_event_visibility_delay=RECLAIM_EVENT_VISIBILITY_DELAY,
    )


@contextlib.asynccontextmanager
async def _ui_credential_rotation(
    application: Any, pool_factory: PoolFactory, settings: TaskQSettings
) -> AsyncGenerator[None]:
    """Rebuild the admin pool on SIGHUP and on its :class:`ReloadSchedule`.

    The UI's counterpart of the worker's reload coordinator. A provider
    that issues a username-bearing pair (Vault dynamic credentials) pins
    the pool to that pair for its life - the ``password=`` callable can
    refresh a token per connection but never a username - so without a
    rebuild every connection recycled after the lease expires fails
    authentication and the admin UI dies quietly one lease after deploy.
    The cadence is the operator's ``TASKQ_RELOAD_INTERVAL`` when set,
    otherwise derived from the lease the factory was granted (half the
    TTL, see :class:`taskq.auth.ReloadSchedule`); a factory whose schedule
    can derive nothing only rotates on SIGHUP, and has already warned.
    The UI always uses the default legacy schedule
    (``ReloadSchedule(configured=settings.reload_interval)``).

    A rebuild builds the new pool first and swaps it into
    ``app.state.taskq_pg_pool`` only once it exists, so a failed factory call
    leaves the live pool serving; the old pool is then closed with the
    same bounded drain the shutdown uses. SIGHUP is registered on the
    running loop where the platform allows it (not Windows, not a
    non-main thread); elsewhere the schedule alone drives rotation and the
    absence is logged once.
    """
    from taskq._reload_loop import run_reload_schedule

    declared = reload_schedule_of(pool_factory)
    schedule = ReloadSchedule(
        configured=settings.reload_interval,
        sources=(declared,) if declared is not None else (),
    )
    trigger = asyncio.Event()

    async def _rebuild() -> None:
        # Until the replacement is published, the lease the factory recorded
        # belongs to a pool that may still be refused (below the floor) or
        # abandoned to cancellation: roll it back rather than letting it
        # replace the live pool's active lease.
        with rollback_unpublished_lease(pool_factory):
            new_pool = await _build_ui_pool(pool_factory)
            # The replacement may reach a different server (a failover target, a
            # cluster rolled back a major). Probe it BEFORE publishing: a
            # below-floor server is refused while the live pool keeps serving, and
            # the refused replacement is closed rather than leaked.
            try:
                await _probe_pg_floor(new_pool, settings)
            except BaseException:
                await close_pool_bounded(new_pool, "ui-admin-reload", CLOSE_TIMEOUT_SECS)
                raise
            old_pool = _ui_live_pool(application)
            application.state.taskq_pg_pool = new_pool
        await close_pool_bounded(old_pool, "ui-admin-reload", CLOSE_TIMEOUT_SECS)

    loop = asyncio.get_running_loop()
    sighup_registered = False
    if hasattr(signal, "SIGHUP"):
        try:
            loop.add_signal_handler(signal.SIGHUP, trigger.set)
            sighup_registered = True
        except (NotImplementedError, RuntimeError, ValueError):
            # Not the main thread (a test client's portal) or a platform
            # without loop signal handlers: the schedule still rotates.
            logger.warning("sighup-handler-unavailable", role="ui-admin", os_name=os.name)
    logger.info(
        "ui-credential-rotation-armed",
        reload_interval=schedule.interval,
        derived_from_lease=schedule.derived,
        lease_duration=schedule.lease_duration,
        sighup=sighup_registered,
    )
    task = asyncio.create_task(
        run_reload_schedule(schedule, _rebuild, trigger=trigger, role="ui-admin"),
        name="ui.credential_rotation",
    )
    try:
        yield
    finally:
        if sighup_registered:
            loop.remove_signal_handler(signal.SIGHUP)
        task.cancel()
        await reap_cancelled_child(task)


async def _apply_pre_phase_migrations(
    *,
    conn_factory: ConnFactory | None,
    pg_dsn: str,
    schema: str,
    direct_tls: bool,
    connect_timeout: float,
    prefer_sql: bool = False,
) -> None:
    """Apply the pre-phase migrations for a migrate-on-start UI process.

    A server below the floor is refused the way ``taskq migrate up`` refuses
    it: the typed message on stderr and a non-zero exit, because the lifespan
    it runs in has no CLI frame to render the error and an escaping
    ``UnsupportedPostgresVersionError`` reaches the operator as a uvicorn
    startup traceback that names neither the detected version nor the upgrade.

    *prefer_sql* asks the server for its version instead of trusting the
    startup packet's (see ``probe_pg_capabilities``): the one-shot migration
    connection dials the configured DSN, which the operator's ``pg_is_pooled``
    declaration says may be a transaction-mode pooler.
    """
    _configure_migrate_logging()
    try:
        if conn_factory is not None:
            await migrate_mod.apply_pending_locked(
                conn_factory=conn_factory,
                schema=schema,
                phase="pre",
                prefer_sql=prefer_sql,
            )
        else:
            await migrate_mod.apply_pending_locked(
                pg_dsn,
                schema=schema,
                phase="pre",
                direct_tls=direct_tls,
                connect_timeout=connect_timeout,
                prefer_sql=prefer_sql,
            )
    except UnsupportedPostgresVersionError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None


async def _probe_pg_floor(
    pool: asyncpg.Pool, settings: TaskQSettings, *, direct_role: bool = True
) -> None:
    """Refuse a below-floor server for a CLI-owned pool.

    The admin UI's and the flows commands' statements both assume PG 18+ SQL,
    and nothing else probes these pools (a flows command never migrates), so
    this is where the floor is enforced for them. ``prefer_sql`` follows the
    operator's pooler declaration: a pool that terminates at a pooler cannot
    trust the startup version answer. Bounded by the pool's own per-query
    bound: a wedged server must not turn CLI startup into an unbounded wait.

    :raises UnsupportedPostgresVersionError: with the detected version, the
        floor, and the remedy.
    """
    async with asyncio.timeout(float(_UI_POOL_COMMAND_TIMEOUT_SECS)):
        async with _bounded_checkout(pool, "pg-capabilities") as conn:
            require_supported_pg(
                await probe_pg_capabilities(
                    conn, prefer_sql=role_reaches_pooler(settings, direct_role=direct_role)
                )
            )


class _UiProviderOwnership:
    """Who releases the credential providers a ``ui serve`` process loaded.

    The command owns them until the admin app's lifespan starts; the
    lifespan's ``AsyncExitStack`` owns them from then on, because they must
    close in the loop that used them. An explicit hand-over keeps exactly one
    owner on every exit: a failure before the lifespan (a missing extra, an
    SSO misconfiguration) releases them instead of leaking, and a failure
    inside it is released by the stack rather than closed a second time here.
    """

    def __init__(self, providers: Sequence[object] = ()) -> None:
        self.providers: list[object] = list(providers)
        self._handed_over = False

    def hand_over(self) -> None:
        self._handed_over = True

    def release_if_not_handed_over(self) -> None:
        if self._handed_over:
            return
        self._handed_over = True
        _close_resolved_providers(*self.providers)


def _ui_serve(
    pg_dsn: str,
    schema: str,
    redis_url: str | None,
    host: str,
    port: int,
    run_migrate: bool,
    settings: TaskQSettings,
    pool_factory: PoolFactory | None = None,
    conn_factory: ConnFactory | None = None,
    redis_factory: RedisFactory | None = None,
    providers: Sequence[object] = (),
    on_providers_owned: Callable[[], None] | None = None,
) -> None:
    """Serve the admin UI.

    *providers* are the credential providers behind the factories - loaded by
    this process, so this process releases what they hold (an Entra ID
    provider's lazily created credential keeps an aiohttp session open) at
    lifespan exit, bounded like every other teardown close.

    *on_providers_owned* is called once those providers are on the lifespan's
    exit stack, i.e. when this server has taken ownership of them. The command
    that resolved them uses it to stop being responsible for their release.
    """
    from contextlib import asynccontextmanager

    try:
        from fastapi import APIRouter, Depends, FastAPI, Response
        from fastapi.responses import RedirectResponse
    except ImportError as exc:
        raise ImportError(
            "the admin UI requires the [fastapi] extra. "
            "Install it with: pip install 'taskq-py[fastapi]'"
        ) from exc

    from taskq.web._routing import HeadForGetRoute
    from taskq.web.admin import create_router, setup_admin_state, teardown_admin_state

    sso_bundle = _build_sso_bundle(settings, base_path="/admin")
    auth_dependency = sso_bundle.dependency if sso_bundle is not None else None

    health_deps: list[Any] = []
    # A SecretStr is falsy when the secret itself is empty, and an unset field
    # loads as None, so this one test covers both no-token shapes without
    # unwrapping the plaintext. A whitespace-only token stays truthy here on
    # purpose: it must reach token_auth, whose validation rejects it, instead
    # of being mistaken for an absent token.
    if settings.health_token:
        from taskq.web.admin.auth import token_auth

        try:
            health_deps = [
                Depends(
                    token_auth(
                        settings.health_token.get_secret_value(),
                        field_name="TASKQ_HEALTH_TOKEN",
                    )
                )
            ]
        except ValueError as exc:
            typer.echo(f"Error: {exc}", err=True)
            raise typer.Exit(code=1) from None
    elif not settings.is_dev_environment:
        if settings.health_require_token:
            raise RuntimeError(
                "health/metrics endpoints require TASKQ_HEALTH_TOKEN in non-dev "
                "environments (set TASKQ_HEALTH_REQUIRE_TOKEN=false to disable)"
            )
        logger.warning("health-metrics-no-auth", environment=settings.environment)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        import time
        from contextlib import AsyncExitStack

        from taskq import _json
        from taskq.connections import statement_cache_kwargs
        from taskq.worker.health import check_live

        async with AsyncExitStack() as stack:
            # Pushed first, so it unwinds last of all: after the pool close and
            # any pending credential rotation below, both of which resolve the
            # live pool from app.state. It also runs when startup fails
            # partway, so a half-wired app never carries admin state into a
            # restart.
            stack.callback(teardown_admin_state, application)
            # Pushed after the admin teardown, so they unwind before it: the
            # pool and Redis client built through them close before the
            # credential they used.
            for provider in providers:
                stack.push_async_callback(
                    close_provider_bounded, provider, "ui-admin", CLOSE_TIMEOUT_SECS
                )
            # Armed before anything below can fail: from here the stack releases
            # the providers on every exit, including a refused migration, so
            # the command that loaded them must not close them again.
            if on_providers_owned is not None:
                on_providers_owned()

            if run_migrate:
                # Pre phase only. This path fires on process lifecycle events
                # nobody sequences, a pod restart, a rollout, an autoscale
                # event, not on an operator's decision. Post-phase migrations
                # exist to be withheld until the whole fleet is confirmed
                # upgraded, so applying them here would let an unrelated
                # restart close a rolling-deploy overlap window mid-rollout.
                # They stay behind an explicit `taskq migrate up --phase post`.
                await _apply_pre_phase_migrations(
                    conn_factory=conn_factory,
                    pg_dsn=pg_dsn,
                    schema=schema,
                    direct_tls=settings.pg_direct_tls,
                    connect_timeout=settings.pg_connect_timeout,
                    prefer_sql=role_reaches_pooler(settings, direct_role=True),
                )

            # A credential-provider pool passes password= as an async
            # callable, so every physical connection this long-lived UI
            # process opens re-authenticates with a fresh token; the DSN
            # path is unchanged.
            if pool_factory is not None:
                pg_pool = await _build_ui_pool(pool_factory)
            else:
                # settings (the TaskQSettings this UI was launched with) is
                # in scope, so the pair resolves through statement_cache_kwargs;
                # forwarded explicitly so pyright can trace types through
                # asyncpg.create_pool.
                stmt_kwargs = statement_cache_kwargs(settings, direct_role=True)
                # Why command_timeout: every admin-page query runs on this
                # pool, the pool-level per-query bound that closes all of
                # the sweep's admin query sites at once (a black-holed PG
                # wedges each request forever without it). Mirrors
                # dispatcher_command_timeout's default, the per-query bound
                # on every other pool the repo builds.
                pg_pool = await asyncpg.create_pool(
                    pg_dsn,
                    command_timeout=_UI_POOL_COMMAND_TIMEOUT_SECS,
                    statement_cache_size=stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                    init=pool_connection_init(
                        label="ui-admin",
                        keepalive=settings.pg_tcp_keepalive,
                        pooler=role_reaches_pooler(settings, direct_role=True),
                        probe_timeout=settings.pg_connect_timeout,
                    ),
                    connection_class=guarded_connection_class(),
                    **pool_lifecycle_kwargs(settings),
                    **pool_size_kwargs(
                        1,
                        UI_POOL_MAX,
                        min_size=clamp_pool_min_size(
                            resolve_pool_min_size(settings.pool_min_size, provider_backed=False),
                            UI_POOL_MAX,
                            pool_name="ui-admin",
                        ),
                    ),
                    **direct_tls_kwargs(settings.pg_direct_tls, dsn=pg_dsn),
                )
            assert pg_pool is not None, "asyncpg.create_pool returned None"
            # application.state.taskq_pg_pool is the one live pool — the same
            # key every admin route resolves per request (get_pg_pool), so a
            # credential rotation swaps it there and nothing holds a stale
            # reference. Publish and register its close before probing: a
            # refused or otherwise failed startup must not leak the
            # TaskQ-built pool.
            application.state.taskq_pg_pool = pg_pool

            async def _close_ui_pool() -> None:
                # Why module-global reads at call time: tests monkeypatch
                # close_pool_bounded / CLOSE_TIMEOUT_SECS as
                # observation and timeout-shrink seams (same convention as
                # taskq.worker.deps). Read off app.state, not the local: a
                # rotation may have replaced the pool built above.
                try:
                    await close_pool_bounded(
                        application.state.taskq_pg_pool, "ui-admin", CLOSE_TIMEOUT_SECS
                    )
                finally:
                    # The schedule can be shared with other in-process consumers;
                    # the pool closed by final teardown no longer caps their cadence.
                    if pool_factory is not None:
                        release_active_lease(pool_factory)

            # Why a pushed callback instead of stack.enter_async_context(pool):
            # Pool.__aexit__ closes unbounded, a dead PG would wedge UI
            # shutdown. The bounded helper terminates the pool on
            # timeout and never raises.
            stack.push_async_callback(_close_ui_pool)

            # The UI's own statements assume PG 18+ SQL. `--migrate` refuses a
            # below-floor server while applying the pre phase, but a UI started
            # against an already-migrated schema probes nothing else, so this
            # pool is the one place the floor can be enforced for that shape.
            try:
                await _probe_pg_floor(pg_pool, settings)
            except UnsupportedPostgresVersionError as exc:
                # Same typed refusal the CLI's migrate path renders: the
                # detected version, the floor, and the remedy, on stderr.
                typer.echo(str(exc), err=True)
                raise typer.Exit(code=1) from None
            except (TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
                # The version check could not complete, so the server's floor
                # is unknown. Starting the admin pool anyway would let
                # un-attested checkouts run PG 18 statements; refuse startup
                # after the bound instead. A credential rotation keeps the old,
                # already-attested pool serving on this same failure class.
                typer.echo(
                    f"PostgreSQL capability probe failed during admin UI startup: {exc!r}",
                    err=True,
                )
                raise typer.Exit(code=1) from exc

            redis_client: object | None = None
            if redis_url is not None:
                if redis_factory is not None:
                    # Why bounded: same first-use factory discipline as the
                    # pool factory above, the worker's reload bounds its
                    # identical redis factory call with reload_factory_timeout
                    # (worker/deps.py); a hung Redis credential provider must
                    # fail UI startup loudly, not park it forever.
                    try:
                        client = await asyncio.wait_for(
                            redis_factory(), timeout=_UI_FACTORY_TIMEOUT_SECS
                        )
                    except TimeoutError as exc:
                        raise TimeoutError(
                            f"taskq ui serve: redis_factory did not return "
                            f"within {_UI_FACTORY_TIMEOUT_SECS}s, the Redis "
                            "credential provider is black-holed. UI startup "
                            "fails loudly instead of parking forever."
                        ) from exc
                else:
                    from taskq._redis_client import build_redis_client

                    try:
                        client = build_redis_client(redis_url, protocol=settings.redis_protocol)
                    except ImportError as exc:
                        raise ImportError(
                            "redis_url is configured but the [redis] extra is not installed. "
                            "Install it with: pip install 'taskq-py[redis]'"
                        ) from exc

                # Why not stack.enter_async_context(client): Redis.__aexit__
                # calls aclose() unbounded (and shielded), a hung broker
                # would wedge UI shutdown. initialize()
                # preserves __aenter__'s eager-setup semantics; the pushed
                # callback bounds the close instead (taskq._close
                # pattern; redis has no terminate(), so it is
                # log-and-continue).
                async def _close_ui_redis() -> None:
                    # Why module-global reads at call time: tests monkeypatch
                    # close_redis_bounded / CLOSE_TIMEOUT_SECS as
                    # observation and timeout-shrink seams (same convention as
                    # the pool close above).
                    await close_redis_bounded(client, "ui-admin", CLOSE_TIMEOUT_SECS)

                # Why push before initialize(): from_url() has already
                # allocated the connection pool, so if initialize() raises
                # (broker down) the failed eager setup must still release it
                # , the unwind runs the pushed callback through the bounded
                # close (never raises; aclose() on a never-initialized client
                # is a no-op).
                stack.push_async_callback(_close_ui_redis)
                # Why bounded: initialize() is the eager first broker round
                # trip, a black-holed Redis would park UI startup forever,
                # and the UI process arms no watchdog. Same wait_for
                # discipline as JobsClient._open_redis; the pushed callback
                # above already bounds the unwind's close.
                try:
                    await asyncio.wait_for(client.initialize(), timeout=_UI_FACTORY_TIMEOUT_SECS)
                except TimeoutError as exc:
                    raise TimeoutError(
                        f"taskq ui serve: Redis initialize() did not complete "
                        f"within {_UI_FACTORY_TIMEOUT_SECS}s, the broker at "
                        f"{dsn_host(redis_url)} is unreachable or black-holed. UI "
                        "startup fails loudly instead of parking forever."
                    ) from exc
                redis_client = client

            # Backend-mediated mutations (job cancel, retry, snooze,
            # schedule run-now, and the dead-letter redrive/discard routes)
            # need a Backend, and only a deployment that enabled admin
            # actions gets one: on a read-only deployment the routes keep
            # answering their actions-disabled 403 rather than carrying a
            # mutation surface nothing asked for. The backend is built on
            # live dependencies, so it follows credential rotations.
            mutation_backend = (
                _ui_mutation_backend(application, schema, settings)
                if settings.admin_actions_enabled
                else None
            )
            bundle = create_router(
                application.state.taskq_pg_pool,
                schema=schema,
                redis_client=redis_client,
                auth_dependency=auth_dependency,
                base_path="/admin",
                backend=mutation_backend,
                # This command already loaded the settings it resolved every
                # other option from; handing them over keeps one instance as
                # the source of truth and costs no second full load.
                settings=settings,
            )

            setup_admin_state(application, bundle)
            # Armed only now: setup_admin_state publishes the bundle's pool on
            # app.state, so a rotation running before this point could be
            # undone by that write.
            if pool_factory is not None:
                await stack.enter_async_context(
                    _ui_credential_rotation(application, pool_factory, settings)
                )
            application.include_router(bundle.router, prefix="/admin")
            if sso_bundle is not None:
                application.include_router(sso_bundle.router, prefix="/admin")

            health_router = APIRouter(
                prefix="/jobs/health",
                tags=["health"],
                dependencies=health_deps,
                # Ensure monitors' HEAD checks against the health endpoints
                # answer 200/503 rather than 405 Method Not Allowed.
                route_class=HeadForGetRoute,
            )

            @health_router.get("/live")
            async def _health_live() -> Response:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
                ok, _msg = await check_live()
                body_dict: dict[str, str] = {"status": "ok"} if ok else {"status": "unresponsive"}
                return Response(
                    content=_json.dumps(body_dict),
                    media_type="application/json",
                    status_code=200 if ok else 503,
                )

            @health_router.get("/ready")
            async def _health_ready() -> Response:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
                t0 = time.perf_counter()
                try:
                    # Why bounded: the worker's readiness ping bounds the
                    # identical probe (acquire + SELECT 1) with
                    # health_pg_ping_timeout (worker/health.py); an
                    # unbounded probe turns a wedged pool or a black-holed
                    # PG into a wedged prober. Resolved per probe: the pool
                    # is replaced by a credential rotation.
                    pool = _ui_live_pool(application)
                    async with pool.acquire(timeout=_UI_PG_PING_TIMEOUT_SECS) as conn:
                        await asyncio.wait_for(
                            conn.execute("SELECT 1"),
                            timeout=_UI_PG_PING_TIMEOUT_SECS,
                        )
                    ok = True
                    reasons: list[str] = []
                except TimeoutError:
                    ok = False
                    reasons = ["pg_ping_timeout"]
                except Exception:
                    ok = False
                    reasons = ["pg_connection_error"]
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                ready_body: dict[str, object] = {
                    "ready": ok,
                    "reasons": reasons,
                    "pg_ping_ok": ok,
                    "pg_ping_latency_ms": latency_ms,
                    "redis_configured": redis_url is not None,
                }
                return Response(
                    content=_json.dumps(ready_body),
                    media_type="application/json",
                    status_code=200 if ok else 503,
                )

            application.include_router(health_router)

            try:
                from taskq.contrib.prometheus import (
                    create_metrics_router,  # pyright: ignore[reportUnknownVariableType]  # Why: prometheus_client ships no type stubs; the function signature includes registry: CollectorRegistry with unknown type.
                )

                metrics_router = create_metrics_router(None)  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # Why: _deps is unused by create_metrics_router (signature parity with create_health_router only); the standalone UI server has no WorkerDeps to pass.
                application.include_router(
                    metrics_router,
                    prefix="/jobs/health",
                    dependencies=health_deps,
                )
            except ImportError:
                pass

            yield

    app = FastAPI(lifespan=lifespan)
    from taskq.web.admin._factory import GZipStaticOnly

    app.add_middleware(GZipStaticOnly, minimum_size=500)

    @app.get("/", include_in_schema=False)
    def _root_redirect() -> RedirectResponse:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        return RedirectResponse(url="/admin/", status_code=307)

    import uvicorn

    uvicorn.run(app, host=host, port=port)


def _load_ui_settings(cli_dsn: str | None, cli_provider: str | None) -> TaskQSettings:
    """Load UI settings with the command-line endpoint and auth applied together."""
    return load_cli_settings(TaskQSettings, pg_provider_ref=cli_provider, pg_dsn=cli_dsn)


@ui_app.command("serve")
def ui_serve(
    pg_dsn: str | None = typer.Option(
        None,
        "--pg-dsn",
        help="Postgres DSN. Overrides TASKQ_PG_DSN, TASKQ_PG_DSN_DIRECT, and TASKQ_PG_DSN_POOLED.",
    ),
    schema: str | None = typer.Option(
        None,
        "--schema",
        help="Postgres schema name. Falls back to TASKQ_SCHEMA_NAME via dotenvmodel.",
    ),
    redis_url: str | None = typer.Option(
        None,
        "--redis-url",
        help="Redis URL for real-time mode. Falls back to TASKQ_REDIS_URL via dotenvmodel.",
    ),
    host: str | None = typer.Option(
        None,  # pyright: ignore[reportArgumentType]  # Why: None signals "use settings default"; resolved below before passing to uvicorn.
        "--host",
        help="Bind address. Falls back to TASKQ_ADMIN_HOST via dotenvmodel.",
    ),
    port: int | None = typer.Option(
        None,  # pyright: ignore[reportArgumentType]  # Why: None signals "use settings default"; resolved below before passing to uvicorn.
        "--port",
        help="Bind port. Falls back to TASKQ_ADMIN_PORT via dotenvmodel.",
    ),
    run_migrate: bool = typer.Option(
        False,
        "--migrate",
        help="Apply pending migrations before starting. Aborts startup if migrations fail.",
    ),
    pg_credential_provider: str | None = typer.Option(
        None,
        "--pg-credential-provider",
        help="Module:attr reference to a PgCredentialProvider (e.g. "
        f"{_PROVIDER_EXAMPLE}). The admin pool (and --migrate) authenticate "
        "through it instead of the DSN's static password. Use "
        "taskq.auth:USE_STATIC_CREDENTIALS to keep the static DSN deliberately. "
        "Overrides TASKQ_PG_CREDENTIAL_PROVIDER.",
    ),
    redis_credential_provider: str | None = typer.Option(
        None,
        "--redis-credential-provider",
        help="Module:attr reference to a RedisCredentialProvider for the real-time "
        "mode client. Requires a Redis URL unless the ref resolves to "
        "taskq.auth:USE_STATIC_CREDENTIALS, directly or from a factory. "
        "Overrides TASKQ_REDIS_CREDENTIAL_PROVIDER.",
    ),
) -> None:
    """Start the admin UI server on the given host:port."""
    settings = _load_ui_settings(pg_dsn, pg_credential_provider)

    resolved_dsn = cli_direct_dsn(settings)
    resolved_schema = schema if schema is not None else settings.schema_name
    resolved_redis = (
        redis_url
        if redis_url is not None
        else (str(settings.redis_url) if settings.redis_url is not None else None)
    )
    resolved_host = host if host is not None else settings.admin_host
    resolved_port = port if port is not None else settings.admin_port
    resolved_migrate = run_migrate or settings.migrate_on_start

    resolved_pg_provider_ref = resolve_provider_ref(
        pg_credential_provider, settings.pg_credential_provider
    )
    resolved_redis_provider_ref = resolve_provider_ref(
        redis_credential_provider, settings.redis_credential_provider
    )

    pool_factory: PoolFactory | None = None
    conn_factory: ConnFactory | None = None
    redis_factory: RedisFactory | None = None
    providers: list[object] = []
    try:
        if resolved_pg_provider_ref is not None:
            pg_provider = load_pg_credential_provider(
                resolved_pg_provider_ref, option="--pg-credential-provider"
            )
            if pg_provider is not None:
                providers.append(pg_provider)
                # Why command_timeout: this factory builds the UI's admin pool ,
                # the factory-path twin of the create_pool bound in the lifespan,
                # or the credential-provider deployment would be the one unbounded
                # admin pool left standing. (The migrate conn_factory below has
                # no per-query command timeout: DDL may legitimately outlast one;
                # its open still gets the connect budget.)
                # The DSN path's cache and lifecycle treatment, so switching
                # authentication does not switch pool behaviour.
                _ui_stmt_kwargs = statement_cache_kwargs(settings, direct_role=True)
                pool_factory = make_pg_pool_factory(
                    resolved_dsn,
                    pg_provider,
                    max_size=UI_POOL_MAX,
                    # Provider-backed: 'auto' keeps the maintained floor at 0 so
                    # idle connections keep rotating onto fresh credentials.
                    pool_min_size=resolve_pool_min_size(
                        settings.pool_min_size, provider_backed=True
                    ),
                    command_timeout=_UI_POOL_COMMAND_TIMEOUT_SECS,
                    statement_cache_size=_ui_stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=_ui_stmt_kwargs["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=_ui_stmt_kwargs["max_cacheable_statement_size"],
                    lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
                    init=pool_connection_init(
                        label="ui-admin",
                        keepalive=settings.pg_tcp_keepalive,
                        pooler=role_reaches_pooler(settings, direct_role=True),
                        probe_timeout=settings.pg_connect_timeout,
                    ),
                    direct_tls=settings.pg_direct_tls,
                    # The cadence the lifespan's rotation loop rebuilds this pool
                    # on: TASKQ_RELOAD_INTERVAL when set, else derived from the
                    # lease the provider grants (see ReloadSchedule).
                    reload_schedule=ReloadSchedule(configured=settings.reload_interval),
                )
                # One-shot: the migration connection is opened, used and closed at
                # startup, so it declares no long-lived schedule. Its provider fetch
                # runs before asyncpg's own timeout, so the whole open needs the same
                # outer connect budget as the standalone migration command.
                migration_conn_factory = make_dedicated_conn_factory(
                    resolved_dsn,
                    pg_provider,
                    connect_timeout=settings.pg_connect_timeout,
                    direct_tls=settings.pg_direct_tls,
                )

                async def _open_migration_conn() -> asyncpg.Connection:
                    return await open_within_connect_budget(
                        migration_conn_factory(), budget=settings.pg_connect_timeout
                    )

                conn_factory = _open_migration_conn

        if resolved_redis_provider_ref is not None:
            # Resolved before the URL check, so a reference that opts this
            # environment into static Redis credentials needs no URL at all,
            # while a real Redis provider without one still refuses startup.
            redis_provider = load_redis_credential_provider(
                resolved_redis_provider_ref, option="--redis-credential-provider"
            )
            if redis_provider is not None:
                providers.append(redis_provider)
                if resolved_redis is None:
                    typer.echo(
                        "--redis-credential-provider was given but no Redis URL is set - "
                        "set TASKQ_REDIS_URL (or --redis-url), or drop the Redis provider.",
                        err=True,
                    )
                    raise typer.Exit(code=1)
                redis_factory = make_redis_client_factory(
                    resolved_redis,
                    redis_provider,
                    protocol=settings.redis_protocol,
                )
    except BaseException:
        # Startup refused before the app's lifespan owns them; nothing else
        # will release the providers this command already resolved.
        _close_resolved_providers(*providers)
        raise

    # One instance may serve both roles (EntraIdProvider); closed once, and
    # identity - not equality - is what decides that.
    ownership = _UiProviderOwnership(dedup_providers_by_identity(providers))
    try:
        _ui_serve(
            resolved_dsn,
            resolved_schema,
            resolved_redis,
            resolved_host,
            resolved_port,
            resolved_migrate,
            settings,
            pool_factory=pool_factory,
            conn_factory=conn_factory,
            redis_factory=redis_factory,
            providers=ownership.providers,
            on_providers_owned=ownership.hand_over,
        )
    except BaseException:
        # A failure before the lifespan started (a missing extra, an SSO
        # misconfiguration) leaves the providers with this command.
        ownership.release_if_not_handed_over()
        raise


def _ensure_cwd_on_sys_path() -> None:
    """Put the current working directory on ``sys.path`` if it is absent.

    A console script starts with a ``sys.path`` that excludes the cwd, so
    ``taskq worker --actors myapp.actors:registry`` could not resolve the
    application's modules when run from its own project directory.
    ``python -m taskq`` prepends the cwd itself; inserting it here gives
    the console script the same import semantics any ``python -m``
    invocation gets before any ``module:attr`` resolution runs.
    """
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)


def main() -> None:
    """Console-script entry point."""
    _ensure_cwd_on_sys_path()
    app()


@workgroup_app.command("start")
def workgroup_start(
    config: Annotated[
        Path,
        typer.Argument(help="Path to the workgroup TOML configuration file."),
    ],
) -> None:
    """Start a workgroup supervisor that manages multiple worker processes.

    The supervisor spawns one ``taskq worker`` subprocess per ``[[workers]]``
    entry in the config file, monitors their health, restarts them on crash,
    and propagates shutdown signals.
    """
    if not config.exists():
        typer.echo(f"config file not found: {config}", err=True)
        raise typer.Exit(code=1)

    from dotenvmodel import DotEnvModelError

    from taskq.worker.health import HealthTcpBindError
    from taskq.worker.workgroup import (
        WorkgroupStartupError,
        load_workgroup_config,
        resolve_workgroup_runtime,
        run_forever,
    )

    try:
        log_settings = WorkerSettings.load_with_overrides(
            {},
            field_names=("log_level", "log_format", "log_events_level"),
        )
        setup_logging(
            level=log_settings.log_level,
            log_format=log_settings.log_format,
            events_level=log_settings.log_events_level,
        )
    except (ValueError, DotEnvModelError) as e:
        typer.echo(f"workgroup failed to start: {e}", err=True)
        raise typer.Exit(code=1) from None

    try:
        loaded_config = load_workgroup_config(config)
    except OSError as e:
        typer.echo(f"failed to read config: {e}", err=True)
        raise typer.Exit(code=1) from None
    except ValueError as e:
        typer.echo(f"workgroup failed to start: {e}", err=True)
        raise typer.Exit(code=1) from None

    try:
        resolve_workgroup_runtime(loaded_config)
    except (ValueError, WorkgroupStartupError, DotEnvModelError) as e:
        typer.echo(f"workgroup failed to start: {e}", err=True)
        raise typer.Exit(code=1) from None

    try:
        asyncio.run(run_forever(loaded_config))
    except (WorkgroupStartupError, HealthTcpBindError) as e:
        typer.echo(f"workgroup failed to start: {e}", err=True)
        raise typer.Exit(code=1) from None


@workgroup_app.command("validate")
def workgroup_validate(
    config: Annotated[
        Path,
        typer.Argument(help="Path to the workgroup TOML configuration file."),
    ],
) -> None:
    """Validate a workgroup TOML config without starting any workers."""
    if not config.exists():
        typer.echo(f"config file not found: {config}", err=True)
        raise typer.Exit(code=1)

    from dotenvmodel import DotEnvModelError

    from taskq.worker.workgroup import (
        WorkgroupStartupError,
        load_workgroup_config,
        resolve_workgroup_runtime,
        validate_worker_di_registries,
    )

    try:
        cfg = load_workgroup_config(config)
    except ValueError as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None
    except OSError as e:
        typer.echo(f"failed to read config: {e}", err=True)
        raise typer.Exit(code=1) from None

    try:
        runtime = resolve_workgroup_runtime(cfg)
        di_registry_refs = validate_worker_di_registries(cfg)
    except (ValueError, WorkgroupStartupError, DotEnvModelError) as e:
        typer.echo(f"invalid config: {e}", err=True)
        raise typer.Exit(code=1) from None

    # Non-inheritable [defaults] keys and unknown keys are load-time warnings,
    # not failures: the same entries `workgroup start` logs reach the validating
    # operator here, and stderr stays empty when the config names none.
    if cfg.non_inheritable_defaults_keys:
        typer.echo(
            "warning: non-inheritable worker-only key(s) in defaults: "
            f"{', '.join(cfg.non_inheritable_defaults_keys)}"
            " (ignored under [defaults]; configure on each [[workers]] entry instead)",
            err=True,
        )
    for section, keys in cfg.unknown_config_keys:
        typer.echo(
            f"warning: unknown config key(s) in {section}: {', '.join(keys)}"
            " (unknown keys are ignored; check for typos)",
            err=True,
        )
    typer.echo(f"config OK, {len(cfg.workers)} worker(s), actors={cfg.actors!r}")
    hc = runtime.health_config
    if not hc.enabled:
        if hc.suppressed_port is not None:
            typer.echo(
                "  supervisor health: disabled "
                f"(TASKQ_HEALTH_ENABLED=false; configured port {hc.suppressed_port} ignored)"
            )
        else:
            typer.echo("  supervisor health: disabled (TASKQ_HEALTH_ENABLED=false)")
    elif hc.port is not None:
        host_display = f"[{hc.host}]" if ":" in hc.host and not hc.host.startswith("[") else hc.host
        port_display = "0 (ephemeral)" if hc.port == 0 else str(hc.port)
        typer.echo(f"  supervisor health: http://{host_display}:{port_display}")
    else:
        typer.echo("  supervisor health: off (no port configured)")
    for w in cfg.workers:
        health = "health=on" if w.health.enabled else "health=off"
        metrics = f" metrics_port={w.metrics_port}" if w.metrics_port is not None else ""
        di_registry = (
            f" di_registry={di_registry_refs[w.name]}" if w.name in di_registry_refs else ""
        )
        typer.echo(
            f"  {w.name}: queues={w.queues} "
            f"poll={w.poll_interval}s concurrency={w.max_concurrency} {health}{metrics}{di_registry}"
        )


# ── queues ─────────────────────────────────────────────────────────────


def _print_queue_row(row: QueueRow) -> None:
    cap = "unlimited" if row.max_concurrent is None else str(row.max_concurrent)
    per_key = "unlimited" if row.max_concurrent_per_key is None else str(row.max_concurrent_per_key)
    state = "running" if row.paused_at is None else f"paused_since={row.paused_at.isoformat()}"
    retiring = "-" if row.retiring_at is None else row.retiring_at.isoformat()
    typer.echo(
        f"{row.name}  mode={row.mode}  max_concurrent={cap}  "
        f"max_concurrent_per_key={per_key}  state={state}  retiring_at={retiring}"
    )


# Every default-state line names all defaults, so "the queue runs on the
# defaults" is a complete answer rather than a pointer to the docs.
_QUEUE_DEFAULTS = (
    "mode=strict_fifo, max_concurrent=unlimited, max_concurrent_per_key=unlimited, "
    "not paused, not retiring"
)


@queues_app.command("list")
def queues_list(
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """List every configured queue row.

    Queues absent from this list are not missing -- queues are implicit and
    are created by enqueueing onto them. An absent queue runs on the
    defaults: strict_fifo ordering (so `fairness_key` has no effect) and no
    concurrency cap.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_list(settings, pg_provider_ref=pg_credential_provider))


async def _queues_list(settings: TaskQSettings, *, pg_provider_ref: str | None = None) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-list",
        allow_pooled_fallback=True,
    ) as conn:
        rows = await list_queues(conn, schema=settings.schema_name)
    if not rows:
        typer.echo(f"no configured queues (all queues run on defaults: {_QUEUE_DEFAULTS})")
        return
    for row in rows:
        _print_queue_row(row)


@queues_app.command("get")
def queues_get(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Show one queue's stored configuration."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_get(settings, name, pg_provider_ref=pg_credential_provider))


async def _queues_get(
    settings: TaskQSettings, name: str, *, pg_provider_ref: str | None = None
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-get",
        allow_pooled_fallback=True,
    ) as conn:
        row = await get_queue(conn, name, schema=settings.schema_name)
    if row is None:
        typer.echo(
            f"queue {name!r} has no stored row; it runs on defaults "
            f"({_QUEUE_DEFAULTS}). "
            "fairness_key has NO effect on a strict_fifo queue."
        )
        return
    _print_queue_row(row)


@queues_app.command("set-mode")
def queues_set_mode(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    mode: Annotated[
        str,
        typer.Argument(help=f"Dispatch ordering mode. One of: {', '.join(QUEUE_MODES)}."),
    ],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Set a queue's dispatch ordering mode, creating the row if needed.

    `round_robin` is what makes `fairness_key` do anything: on the default
    `strict_fifo` the key is accepted, stored, and ignored. Takes effect on
    the next dispatch cycle -- no worker restart.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_set_mode(settings, name, mode, pg_provider_ref=pg_credential_provider))


async def _queues_set_mode(
    settings: TaskQSettings,
    name: str,
    mode: str,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-set-mode",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await set_queue_mode(conn, name, mode, schema=settings.schema_name)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
    _print_queue_row(row)


@queues_app.command("set-max-concurrent")
def queues_set_max_concurrent(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    max_concurrent: Annotated[
        int | None,
        typer.Option(
            "--max-concurrent",
            min=1,
            max=MAX_QUEUE_MAX_CONCURRENT,
            help=(
                f"New per-queue leased-slot cap "
                f"(1..{MAX_QUEUE_MAX_CONCURRENT}; pass --clear for uncapped)."
            ),
        ),
    ] = None,
    clear: Annotated[bool, typer.Option("--clear", help="Remove the cap (unlimited).")] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Set or clear a queue's fleet-wide leased-slot concurrency cap.

    Live: the write commits the `queues` row and the queue's slot bucket in
    one transaction, and the queue-control notification it fires makes every
    worker serving the queue re-read it. A shrink or clear marks the surplus
    slots `draining`, so a worker that has not refreshed yet still cannot
    serve them. There is no 0 state: NULL (via --clear) is uncapped, and an
    emergency drain to 0 belongs to `actor-config set --max-concurrent 0`,
    which is per-actor.
    """
    if clear and max_concurrent is not None:
        typer.echo("pass either --max-concurrent or --clear, not both", err=True)
        raise typer.Exit(code=1)
    if not clear and max_concurrent is None:
        typer.echo("pass --max-concurrent N or --clear", err=True)
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _queues_set_max_concurrent(
            settings,
            name,
            None if clear else max_concurrent,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _queues_set_max_concurrent(
    settings: TaskQSettings,
    name: str,
    max_concurrent: int | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-set-max-concurrent",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await set_queue_max_concurrent(
                conn, name, max_concurrent, schema=settings.schema_name
            )
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
    _print_queue_row(row)


@queues_app.command("set-max-concurrent-per-key")
def queues_set_max_concurrent_per_key(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    max_concurrent_per_key: Annotated[
        int | None,
        typer.Option(
            "--max-concurrent-per-key",
            min=1,
            max=MAX_QUEUE_MAX_CONCURRENT,
            help=(
                f"New per-partition leased-slot budget (1..{MAX_QUEUE_MAX_CONCURRENT}; "
                "pass --clear for no per-partition budget)."
            ),
        ),
    ] = None,
    clear: Annotated[
        bool, typer.Option("--clear", help="Remove the per-partition budget (unlimited per key).")
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Set or clear a round-robin queue's per-partition (per fairness key)
    concurrency budget.

    The budget bounds how many leased slots ONE fairness-key partition (one
    tenant) of the queue may hold at once; it is not the queue's own cap,
    which `set-max-concurrent` owns and which a partition budget below it
    still binds under. A partition appears the first time one of its jobs is
    admitted and is materialised lazily, so setting this writes no slot rows
    and touches no tenant's bucket: `set-max-concurrent` on a shrink marks the
    surplus free slots draining, while a partition budget change is picked up
    the next time a partition is admitted.

    Only a queue that already has a `queues` row in `round_robin` mode can
    carry one: an absent queue runs `strict_fifo`, where fairness keys are
    inert, so setting a budget there fails with the fix in the message rather
    than silently configuring nothing. Clear it before switching a queue back
    to `strict_fifo`. Clearing a queue that has no row at all is a no-op: it
    already runs with no budget.
    """
    if clear and max_concurrent_per_key is not None:
        typer.echo("pass either --max-concurrent-per-key or --clear, not both", err=True)
        raise typer.Exit(code=1)
    if not clear and max_concurrent_per_key is None:
        typer.echo("pass --max-concurrent-per-key N or --clear", err=True)
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _queues_set_max_concurrent_per_key(
            settings,
            name,
            None if clear else max_concurrent_per_key,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _queues_set_max_concurrent_per_key(
    settings: TaskQSettings,
    name: str,
    max_concurrent_per_key: int | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-set-max-concurrent-per-key",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await set_queue_max_concurrent_per_key(
                conn, name, max_concurrent_per_key, schema=settings.schema_name
            )
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
    _print_queue_row(row)


@queues_app.command("partitions")
def queues_partitions(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    limit: Annotated[
        int,
        typer.Option(
            "--limit",
            min=1,
            max=QUEUE_PARTITIONS_LIMIT_CEILING,
            help=(
                f"Partitions to print per page (1..{QUEUE_PARTITIONS_LIMIT_CEILING}). "
                "A partition is never split across pages."
            ),
        ),
    ] = QUEUE_PARTITIONS_DEFAULT_LIMIT,
    after: Annotated[
        str | None,
        typer.Option(
            "--after",
            help="Resume at the page boundary the previous run printed (its cursor line).",
        ),
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """List the partitions of a round-robin queue that are holding slots now.

    One row per fairness-key partition with live worker-held leases: the
    digest its log lines carry (so a denial or a reconciliation event can be
    traced to it), every live slot it holds, the live slots below the current
    budget (`in_cap`, the occupancy the claim damper charges), and the queue's
    stored per-partition budget. `-` in the budget column means the queue
    carries none, so the partition is bounded only by the queue's own cap.

    The population is the partitions holding work this instant, never every
    partition the queue has ever seen: an idle partition's bucket is reclaimed
    and holds nothing to report. Read-only, and bounded per page: the last
    line prints the cursor for the next page when one exists.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _queues_partitions(settings, name, limit, after, pg_provider_ref=pg_credential_provider)
    )


async def _queues_partitions(
    settings: TaskQSettings,
    name: str,
    limit: int,
    after: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-partitions",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            page = await fetch_queue_partitions(
                conn, schema=settings.schema_name, queue=name, limit=limit, after=after
            )
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
    _print_queue_partitions(
        page,
        queue=name,
        limit=limit,
        resumed=after is not None,
        pg_provider_ref=resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider),
    )


def _print_queue_partitions(
    page: QueuePartitionPage,
    *,
    queue: str,
    limit: int,
    resumed: bool,
    pg_provider_ref: str | None,
) -> None:
    """Render one page of partition occupancy, plus the next page's cursor."""
    if not page.partitions:
        if resumed:
            typer.echo("no partitions holding slots remain after this cursor")
        else:
            typer.echo(
                f"no partition of queue {queue!r} is holding slots right now "
                "(a partition appears here on its first admitted claim)"
            )
        return
    digest_width = max(
        len("partition"),
        max(len(p.partition_digest[:QUEUE_PARTITION_DIGEST_LOG_CHARS]) for p in page.partitions),
    )
    header = f"{'partition':{digest_width}}  held  in_cap  max_per_key"
    typer.echo(header)
    for partition in page.partitions:
        budget = (
            "-"
            if partition.max_concurrent_per_key is None
            else str(partition.max_concurrent_per_key)
        )
        digest = partition.partition_digest[:QUEUE_PARTITION_DIGEST_LOG_CHARS]
        typer.echo(
            f"{digest:{digest_width}}  {partition.held_slots:>4}  "
            f"{partition.occupied_in_cap:>6}  {budget}"
        )
    if page.next_after is not None:
        next_command = append_shell_option(
            f"taskq queues partitions {queue} --limit {limit} --after {page.next_after}",
            PG_CREDENTIAL_PROVIDER_FLAG,
            pg_provider_ref,
        )
        typer.echo("")
        typer.echo(f"next page: {next_command}")


@queues_app.command("pause")
def queues_pause(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Pause a queue: stop new claims, leave running jobs alone.

    Paused work stays queued (cron keeps producing onto a paused queue), so a
    long pause grows the backlog rather than dropping it. Takes effect on the
    next dispatch round in every worker: the claim statement reads the pause
    column itself, and the queue-control notification empties each worker's
    cached view immediately. Creates the queue's row if it has none.

    Re-asserting a pause is harmless and keeps the original pause instant, so
    the reported pause age stays truthful under a controller that keeps the
    state applied.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_set_paused(settings, name, True, pg_provider_ref=pg_credential_provider))


@queues_app.command("resume")
def queues_resume(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Resume a paused queue: claiming restarts after the state propagates.

    Every worker listening on the schema's queue-control channel wakes as the
    resume commits, so draining starts within the notification's latency
    rather than at the next poll interval. A missed notification falls back to
    the 30-second queue-state cache TTL.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_set_paused(settings, name, False, pg_provider_ref=pg_credential_provider))


async def _queues_set_paused(
    settings: TaskQSettings,
    name: str,
    paused: bool,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-pause" if paused else "queues-resume",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await set_queue_paused(conn, name, paused, schema=settings.schema_name)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
    _print_queue_row(row)


@queues_app.command("retire")
def queues_retire(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Mark a queue retiring so it refuses new placements while rows drain.

    Refuses while any actor is still assigned to the queue; move those actors
    first. Also refuses until the 01.00.61 post phase has applied the
    assignment fence (see `taskq migrate up --phase post`): before that, a
    rolling deploy's previous-release workers write assignments no proof can
    see. A repeated retirement keeps the original instant. Prove the queue
    safe to stop consuming with `taskq queues retirement-status NAME`.

    Exit codes: 0 retired (or already retiring), 2 refusal (invalid name,
    actors still assigned, or the schema predates the assignment fence).
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_retire(settings, name, pg_provider_ref=pg_credential_provider))


async def _queues_retire(
    settings: TaskQSettings,
    name: str,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-retire",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await retire_queue(conn, name, schema=settings.schema_name)
        except (ValueError, QueueRetirementBlockedError, QueueRetirementSchemaError) as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from exc
    _print_queue_row(row)
    typer.echo(
        f"NOTE: placements into {name!r} are now refused; prove the queue drained with "
        f"'taskq queues retirement-status {name}' before stopping its consumers.",
        err=True,
    )


@queues_app.command("unretire")
def queues_unretire(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Clear a queue's retirement state so it accepts placements again."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_unretire(settings, name, pg_provider_ref=pg_credential_provider))


async def _queues_unretire(
    settings: TaskQSettings,
    name: str,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-unretire",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            row = await unretire_queue(conn, name, schema=settings.schema_name)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from exc
    _print_queue_row(row)


@queues_app.command("retirement-status")
def queues_retirement_status(
    name: Annotated[str, typer.Argument(help="Queue name.")],
    json_output: Annotated[
        bool, typer.Option("--json", help="Print one JSON document on stdout instead of text.")
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Report whether a retiring queue is safe to stop consuming.

    Prints the bounded blocker breakdown (actor assignments, hot override rows
    by status, non-override producer strays, assignment-routed rows, and the
    live effective-routed total). Exits 0 (and reports `safe_to_stop_consumers:
    true` in `--json`) only when the queue is retiring (`retiring_at` set) and
    no blocker remains; exits 1 when the queue is not retiring (it is still
    accepting new placements, so stopping consumers would strand them) or while
    any blocker remains. Exits 2 on an invalid queue name or a read deadline:
    the reason goes to stderr, no status document is printed, nothing changed,
    and the read is safe to re-run.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _queues_retirement_status(
            settings,
            name,
            json_output=json_output,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _queues_retirement_status(
    settings: TaskQSettings,
    name: str,
    *,
    json_output: bool,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-retirement-status",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            status = await queue_retirement_status(conn, name, schema=settings.schema_name)
        except ValueError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from exc
        except _BATCH_DEADLINE_ERRORS:
            typer.echo(
                f"retirement-status for {name!r} exceeded its read deadline; "
                "nothing was changed and it is safe to re-run.",
                err=True,
            )
            raise typer.Exit(code=2) from None
    _render_retirement_status(status, json_output=json_output)
    if not status.safe_to_stop_consumers:
        raise typer.Exit(code=1)


def _retirement_status_document(status: QueueRetirementStatus) -> dict[str, object]:
    document = dataclasses.asdict(status)
    document["override_rows"] = status.override_rows
    document["blocking"] = status.blocking
    # The stop-safe verdict is retiring-only (the property's own gate): an
    # open queue with zero blockers is still accepting new placements, so
    # stopping its consumers would strand them. The raw retiring_at and
    # blocking fields above stay un-gated so a script can tell the two
    # zero-blocker states apart.
    document["safe_to_stop_consumers"] = status.safe_to_stop_consumers
    return document


def _render_retirement_status(status: QueueRetirementStatus, *, json_output: bool) -> None:
    if json_output:
        typer.echo(json_dumps_str(_retirement_status_document(status)))
        return
    retiring = "not retiring" if status.retiring_at is None else status.retiring_at.isoformat()
    typer.echo(f"queue={status.queue}  retiring_at={retiring}  capped={status.capped}")
    typer.echo(
        f"blocking={status.blocking}  actor_assignments={status.actor_assignments}  "
        f"override_pending_scheduled={status.override_pending_scheduled}  "
        f"override_running={status.override_running}  "
        f"override_terminal_retryable={status.override_terminal_retryable}  "
        f"producer_pending_scheduled={status.producer_pending_scheduled}  "
        f"assignment_pending_scheduled={status.assignment_pending_scheduled}  "
        f"assignment_running={status.assignment_running}  "
        f"active_routed_rows={status.active_routed_rows}"
    )
    if status.retiring_at is None:
        typer.echo(
            f"OPEN: {status.queue!r} is not retiring and still accepts new placements; "
            f"run 'taskq queues retire {status.queue}' before stopping its consumers.",
            err=True,
        )
        return
    if status.safe_to_stop_consumers:
        typer.echo("SAFE TO STOP CONSUMING")
        return
    typer.echo(
        f"BLOCKED: {status.blocking} blocker(s) remain. Move assigned actors with "
        "'taskq actor-config move-queue ACTOR NEW_QUEUE', retarget pinned overrides with "
        f"'taskq queues retarget-overrides --from {status.queue} --to NEW' (or --clear), "
        "and keep consumers running until this command exits 0.",
        err=True,
    )


@queues_app.command("retarget-overrides")
def queues_retarget_overrides(
    from_queue: Annotated[
        str,
        typer.Option("--from", help="Queue whose durable override rows to retarget or clear."),
    ],
    to_queue: Annotated[
        str | None,
        typer.Option("--to", help="New target queue for the durable override rows."),
    ] = None,
    clear: Annotated[
        bool,
        typer.Option(
            "--clear",
            help="Set queue_override to NULL so rows return to ordinary label/assignment routing.",
        ),
    ] = False,
    batch_size: Annotated[
        int,
        typer.Option("--batch-size", min=1, help="Rows per committed batch."),
    ] = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Retarget or clear durable overrides pinned to a queue in bounded batches.

    Pass exactly one of `--to NEW` (rewrite queue_override only, waking NEW)
    or `--clear` (return rows to ordinary routing with a broadcast wake).
    Each batch commits independently under a per-batch statement timeout, so
    an aborted run keeps committed progress and is safe to re-run.

    Exit codes: 0 completed, 1 flag misuse, 2 refusal or an aborted batch
    (incomplete and safe to re-run).
    """
    if clear and to_queue is not None:
        typer.echo("pass either --to or --clear, not both", err=True)
        raise typer.Exit(code=1)
    if not clear and to_queue is None:
        typer.echo("pass --to NEW or --clear", err=True)
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _queues_retarget_overrides(
            settings,
            from_queue,
            to_queue,
            clear,
            batch_size,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _queues_retarget_overrides(
    settings: TaskQSettings,
    from_queue: str,
    to_queue: str | None,
    clear: bool,
    batch_size: int,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-retarget-overrides",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            result = await retarget_queue_overrides(
                conn,
                from_queue,
                to_queue=to_queue,
                clear=clear,
                schema=settings.schema_name,
                batch_size=batch_size,
            )
        except (ValueError, QueueRetiringError) as exc:
            if isinstance(exc, QueueRetiringError) and exc.committed_rows > 0:
                # A mid-run refusal: earlier batches are durable partial
                # progress. The typed message already names the committed
                # rows and batches; this adds the retarget-specific
                # recovery: re-run the same command once the target is
                # unretired or changed, and it continues from there.
                typer.echo(str(exc), err=True)
                typer.echo(
                    "The retarget is incomplete. Re-run the same command "
                    "after unretiring the target or choosing another one; "
                    "committed batches keep their progress and the re-run "
                    "continues from where it stopped.",
                    err=True,
                )
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from exc
        except _BATCH_DEADLINE_ERRORS:
            typer.echo(
                f"retarget-overrides from {from_queue!r} aborted: a batch exceeded its "
                "deadline. Batches committed before the abort are kept, so the run "
                "is incomplete and safe to re-run, run the same command again to continue "
                "from where it stopped.",
                err=True,
            )
            raise typer.Exit(code=2) from None
    _report_override_retarget(result)


def _report_override_retarget(result: OverrideRetargetResult) -> None:
    action = (
        f"cleared durable overrides pinned to {result.from_queue!r}"
        if result.cleared
        else f"retargeted durable overrides {result.from_queue!r} -> {result.to_queue!r}"
    )
    typer.echo(
        f"{action}: taken={result.taken} retargeted={result.retargeted} "
        f"remaining={result.remaining} batches={result.batches}"
    )
    if result.remaining > 0:
        remaining = (
            f"at least {result.remaining}"
            if result.remaining >= QUEUE_RETIREMENT_BLOCKER_CAP
            else str(result.remaining)
        )
        typer.echo(
            f"NOTE: {remaining} row(s) still carry queue_override={result.from_queue!r}; "
            "re-run the same command to continue from where it stopped.",
            err=True,
        )


_DEPTH_SQL_TEMPLATE = (
    "SELECT CASE WHEN j.status IN ('pending', 'scheduled', 'running') THEN "
    "{effective_routing_queue}"
    " ELSE j.queue END AS queue, "
    "count(*) FILTER (WHERE j.status = 'pending')::int AS pending, "
    "count(*) FILTER (WHERE j.status = 'scheduled')::int AS scheduled, "
    "count(*) FILTER (WHERE j.status = 'running')::int AS running, "
    "count(*) FILTER (WHERE j.status = 'failed')::int AS failed, "
    "EXTRACT(EPOCH FROM (clock_timestamp() "
    "- MIN(j.created_at) FILTER (WHERE j.status = 'pending')))::float8 AS oldest_pending_age "
    'FROM "{schema}".jobs AS j '
    'LEFT JOIN "{schema}".actor_config AS ac ON ac.actor = j.actor '
    "GROUP BY 1 "
    "ORDER BY max(j.created_at) DESC, 1 ASC"
)
"""One grouped pass over jobs, per effective queue: the four depth counts plus the
oldest pending row's age.

Live statuses (pending/scheduled/running) group by the shared effective routing
expression, so override rows and assignment-routed rows appear under the queue
that will actually serve them. Terminal statuses keep the recorded placement
label because a historical attempt's queue cannot be reconstructed after an
actor move. The age arithmetic is done server-side (``clock_timestamp()``),
never by subtracting this process's clock from a database timestamp. ``failed``
is the one deliberate widening beyond the sampler's live-status set: the sample
read must not grow with terminal history, while this command runs on demand and
an operator reading depth wants the failure signal next to the backlog.
Ordering is newest activity first (the queue with the most recent job on top),
queue name breaking ties."""


@queues_app.command("depth")
def queues_depth(
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Per-queue depth: pending/scheduled/running/failed counts and the
    age of the oldest pending job, newest activity first."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_queues_depth(settings, pg_provider_ref=pg_credential_provider))


async def _queues_depth(settings: TaskQSettings, *, pg_provider_ref: str | None = None) -> None:
    if not _IDENT_RE.match(settings.schema_name):
        # Defence in depth: the queue_ops convention, re-checked at the
        # SQL interpolation site.
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)
    sql = _DEPTH_SQL_TEMPLATE.format(
        schema=settings.schema_name, effective_routing_queue=EFFECTIVE_ROUTING_QUEUE_SQL
    )
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="queues-depth",
        allow_pooled_fallback=True,
    ) as conn:
        rows = await conn.fetch(
            sql
        )  # Why: sql is a rendered constant, the schema the only interpolation, identifier-validated above.
    if not rows:
        typer.echo(f"no jobs in {settings.schema_name}.jobs; nothing to report")
        return
    name_width = max(len("queue"), max(len(str(row["queue"])) for row in rows))
    header = f"{'queue':{name_width}}  pending  scheduled  running  failed  oldest_pending"
    typer.echo(header)
    for row in rows:
        age = "-" if row["oldest_pending_age"] is None else _format_age(row["oldest_pending_age"])
        typer.echo(
            f"{row['queue']:{name_width}}  {row['pending']:>7}  {row['scheduled']:>9}  "
            f"{row['running']:>7}  {row['failed']:>6}  {age:>14}"
        )


def _format_age(seconds: float) -> str:
    """Humanize a server-computed age for the depth table.

    The CLI's presentation contract over the shared
    :func:`taskq._humantime.humanize_age` split — one cascade, this
    surface's compact no-space shape on top.
    """
    return humanize_age(seconds)


def _format_insights_duration(seconds: float | None) -> str:
    """Humanize an insights duration (a wait percentile, an eta, an age).

    Sub-10-second values keep one decimal — a p50 of 0.4s is the healthy
    shape and rounding it to ``0s`` would erase the signal; ``-`` renders
    the NULL case (no observation), never a zero that would read as
    "instant".
    """
    if seconds is None:
        return "-"
    if seconds < 10:
        return f"{seconds:.1f}s"
    return _format_age(seconds)


# ── insights ───────────────────────────────────────────────────────────
#
# The terminal surface for taskq.insights (the pure-read SQL layer over
# the job ledger). no hand-written SQL here: every row the command prints
# comes from the module's fetchers, so the CLI and any other consumer of
# the layer answer the operator's question with one definition. The
# doctor's read-only discipline holds: the fetchers are SELECT-only, the
# command exits 0 whether or not there is anything to report, and the
# confounds the module documents in its docstrings are carried into the
# rendered tables and into this command's --help.

_INSIGHTS_SURFACES: Final = ("wait", "balance", "drain", "cron", "all")
"""The surface argument's closed set; ``all`` (the default) renders every one."""

_INSIGHTS_NO_CAPACITY_MARKER: Final[str] = "!! no capacity"
_INSIGHTS_OVER_THRESHOLD_MARKER: Final[str] = "!! over threshold"
_INSIGHTS_PROMOTION_STALLED_MARKER: Final[str] = "!! promotion stalled"
_INSIGHTS_BALANCE_MARKERS: Final[dict[str, str]] = {
    PROMOTION_STALLED: _INSIGHTS_PROMOTION_STALLED_MARKER,
    UNSERVABLE: _INSIGHTS_NO_CAPACITY_MARKER,
    OVER_CAPACITY: _INSIGHTS_OVER_THRESHOLD_MARKER,
}
_INSIGHTS_RUNAWAY_MARKER: Final[str] = "!! runaway trending"
_INSIGHTS_NO_TRAFFIC_ETA: Final[str] = "no traffic in window"


@app.command("insights")
def insights(
    surface: Annotated[
        str,
        typer.Argument(
            help=f"Which insight to render: one of {', '.join(_INSIGHTS_SURFACES)}. Default: all."
        ),
    ] = "all",
    window: Annotated[
        str,
        typer.Option(
            "--window",
            help=f"Trailing window for the windowed reads (wait, drain, cron). One of: "
            f"{', '.join(INSIGHTS_WINDOWS)}. A window older than the archive retention "
            "answers over the surviving chunks — the retention floor is the analytics floor.",
        ),
    ] = "1h",
    actor: Annotated[
        str | None,
        typer.Option(
            "--actor",
            help="wait only: switch the wait distribution to the per-(actor, queue) grouping "
            "and keep this actor's rows. The plain per-queue read folds every actor's "
            "attempts together; the actor view separates them.",
        ),
    ] = None,
    queue: Annotated[
        str | None,
        typer.Option(
            "--queue",
            help="Keep only this queue's rows (wait, balance, drain). Refused on cron: the "
            "fan-out ledger is per schedule and has no queue dimension.",
        ),
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Render the operational-insights SQL layer as operator tables.

    Read-only like `taskq doctor`: every statement is a SELECT over both
    retention tiers (live `jobs` + `jobs_archive`), the command issues no
    write, and it exits 0 whether or not there is anything to report.
    Safe to run against production mid-incident.

    The surfaces and their columns:

    * `wait` — how long terminalised attempts WAITED before their claim,
      per queue. Columns: `count` (terminalised attempts in the window),
      `p50`/`p95`/`max` (the wait distribution), `segment`. Wait per
      attempt is `started_at - scheduled_at` (the dispatch claim
      latency). `segment` = `clean` for first-delivery attempts
      (`snooze_count = 0` and `rate_limit_blocked_count = 0`), the
      subset a queue-latency SLO is written against; `segment` =
      `deferred` for rows carrying a deferral counter (an actor's own
      `Snooze`, or a rate-limit / reservation denial). Both segments
      measure only the final leg, so deferred time is excluded from
      either percentile. Actor and rate-limit RESCHEDULES stay out of
      the clean percentiles; an operator snooze moves `scheduled_at`
      the same way but leaves `snooze_count` untouched, so such a row
      stays `clean` with its deferred time still excluded.
      `--actor` switches to the per-(actor, queue) grouping and keeps
      one actor's rows.

    * `balance`: is the fleet imbalanced, per queue. Columns: `depth`
      (pending rows due now, the work a worker could claim this
      instant), `live` (workers subscribed to the queue and heartbeating
      in the last 30s), `effective_capacity` (the routed actors'
      summed `max_concurrent` x live workers: the queue's in-flight
      ceiling under the current fleet), `utilization` (depth ÷
      effective capacity; `-` when undefined), `oldest_due` (age of the
      oldest due job: a large depth with a tiny age is a burst, a small
      depth with a large age is a strand), `flag`. Active fault markers
      render in triage order (comma-separated when more than one fires):
      `!! promotion stalled` when due `scheduled` rows have waited more
      than 300s without promotion; `!! no capacity` when due pending
      work has no live worker, no routed actor, or every routed actor
      capped at 0; `!! over threshold` when utilization > 1 (more due
      work than one wave of capacity can absorb). A queue with a live
      worker routed only by uncapped actors has undefined utilization
      (`-`), not starvation, so it earns no capacity flag; a paused
      queue suppresses all flags because pausing is intentional.

    * `drain` — seconds-to-drain, per queue: due depth ÷ completions
      per second over the window. This is a THROUGHPUT extrapolation,
      not a promise: it assumes the next window looks like the last
      one, that the queue's workers stay up, and that nothing enqueues
      behind the current depth. A queue whose window carried no
      completions has no estimate: its eta renders `no traffic in
      window` — never 0, which would read as "already drained". Widen
      `--window` (up to the archive retention floor) before trusting
      anything else.

    * `cron` — the per-schedule fan-out ledger. Columns: `schedule`
      (the schedule id, shortened), `actor`, `cron`, `fires` (jobs the
      schedule enqueued in the window), `cleared` (of those,
      terminalised), `outstanding` (the schedule's non-terminal backlog
      right now, windowless), `verdict`. `!! runaway trending` marks
      fires > cleared in both the current and the prior equal window —
      two consecutive windows of fan-out outrunning clearance is the
      runaway shape; one window is a burst. Confounds: a DST `allof`
      schedule legitimately doubles a fire in the overlap hour (read
      the verdict against the schedule's dst_strategy), and a
      budget-deferred fire enqueues no row, so a deferral reads as zero
      fires here — its record is the `taskq.cron.budget_deferrals`
      counter, not this ledger.

    * `all` (the default) — every surface, in the order above.
    """
    if surface not in _INSIGHTS_SURFACES:
        typer.echo(
            f"unknown insights surface: {surface!r} "
            f"(expected one of: {', '.join(_INSIGHTS_SURFACES)})",
            err=True,
        )
        raise typer.Exit(code=1)
    window_delta = INSIGHTS_WINDOWS.get(window)
    if window_delta is None:
        typer.echo(
            f"invalid --window: {window!r} (expected one of: {', '.join(INSIGHTS_WINDOWS)})",
            err=True,
        )
        raise typer.Exit(code=1)
    if actor is not None and surface not in ("wait", "all"):
        typer.echo(
            "--actor applies to the wait surface only: the wait distribution is the "
            "one read with an actor dimension",
            err=True,
        )
        raise typer.Exit(code=1)
    if queue is not None and surface == "cron":
        typer.echo(
            "--queue does not apply to the cron surface: the fan-out ledger is per "
            "schedule and has no queue dimension",
            err=True,
        )
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _insights(
            settings,
            surface,
            window,
            window_delta,
            actor,
            queue,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _insights(
    settings: TaskQSettings,
    surface: str,
    window_name: str,
    window_delta: timedelta,
    actor: str | None,
    queue: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    """Run the requested surfaces on one connection and render each.

    The schema identifier is re-checked at this boundary (the queue_ops
    convention: TaskQSettings validates at load, the SQL site re-checks);
    below this check the insights module's own fetchers own every
    statement, so no hand-written SQL exists on this path.
    """
    if not _IDENT_RE.match(settings.schema_name):
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="insights",
        allow_pooled_fallback=True,
    ) as conn:
        first = True
        if surface in ("wait", "all"):
            await _insights_wait(
                conn,
                schema=settings.schema_name,
                window=window_delta,
                window_name=window_name,
                actor=actor,
                queue=queue,
            )
            first = False
        if surface in ("balance", "all"):
            if not first:
                typer.echo("")
            await _insights_balance(conn, schema=settings.schema_name, queue=queue)
            first = False
        if surface in ("drain", "all"):
            if not first:
                typer.echo("")
            await _insights_drain(
                conn,
                schema=settings.schema_name,
                window=window_delta,
                window_name=window_name,
                queue=queue,
            )
            first = False
        if surface in ("cron", "all"):
            if not first:
                typer.echo("")
            await _insights_cron(
                conn, schema=settings.schema_name, window=window_delta, window_name=window_name
            )


def _insights_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> None:
    """Render one insights table: first column left-aligned, the rest
    right-aligned, two-space gutters (the `queues depth` table's idiom,
    generalized over the four surfaces' column sets)."""
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    def line(cells: Sequence[str]) -> str:
        first = cells[0].ljust(widths[0])
        rest = "  ".join(cell.rjust(widths[i]) for i, cell in enumerate(cells[1:], start=1))
        return f"{first}  {rest}" if rest else first

    typer.echo(line(headers))
    for row in rows:
        typer.echo(line(row))


async def _insights_wait(
    conn: Any,
    *,
    schema: str,
    window: timedelta,
    window_name: str,
    actor: str | None,
    queue: str | None,
) -> None:
    """The `wait` surface: the module's wait distribution, one row per
    (queue, segment) — or per (actor, queue, segment) under --actor."""
    rows = await fetch_wait_distribution(
        conn, schema=schema, window=window, per_actor=actor is not None
    )
    if actor is not None:
        rows = [r for r in rows if r["actor"] == actor]
    if queue is not None:
        rows = [r for r in rows if r["queue"] == queue]
    typer.echo(
        f"wait (window {window_name}): how long terminalised attempts waited before "
        "their claim (started_at - scheduled_at)"
    )
    if not rows:
        typer.echo("  no terminal job activity in the window; nothing to report")
        return
    headers = (
        ["queue", "actor", "segment", "count", "p50", "p95", "max"]
        if actor is not None
        else ["queue", "segment", "count", "p50", "p95", "max"]
    )
    table: list[list[str]] = []
    for r in rows:
        cells = [str(r["queue"])]
        if actor is not None:
            cells.append(str(r["actor"]))
        cells += [
            str(r["segment"]),
            str(r["count"]),
            _format_insights_duration(r["p50_wait_s"]),
            _format_insights_duration(r["p95_wait_s"]),
            _format_insights_duration(r["max_wait_s"]),
        ]
        table.append(cells)
    _insights_table(headers, table)
    typer.echo(
        "  segment clean = zero deferral counters; deferred = an actor Snooze or "
        "a rate-limit / reservation denial. Both measure only the final leg."
    )
    typer.echo(
        "  An operator snooze leaves both counters untouched and stays clean; "
        "its deferred time is still excluded."
    )


async def _insights_balance(conn: Any, *, schema: str, queue: str | None) -> None:
    """The `balance` surface: the module's per-queue fleet imbalance, with
    over-threshold, no-capacity, and promotion-stalled faults marked."""
    rows = await fetch_queue_imbalance(conn, schema=schema)
    if queue is not None:
        rows = [r for r in rows if r["queue"] == queue]
    typer.echo("balance: per-queue fleet imbalance (live = workers heartbeating in the last 30s)")
    if not rows:
        typer.echo("  no queues with jobs, workers, or actor capacity; nothing to report")
        return
    table: list[list[str]] = []
    for r in rows:
        utilization = r["utilization"]
        verdicts = queue_verdicts(
            paused_at=r["paused_at"],
            due_pending_count=int(r["depth"]),
            due_scheduled_count=int(r["due_scheduled_count"]),
            oldest_due_scheduled_age_s=r["oldest_due_scheduled_age_s"],
            live_workers=int(r["live_workers"]),
            routed_actor_count=int(r["routed_actor_count"]),
            uncapped_actor_count=int(r["uncapped_actor_count"]),
            actor_capacity=r["actor_capacity"],
            utilization=utilization,
        )
        util_text = "-" if utilization is None else f"{utilization:.2f}"
        flag = ", ".join(
            _INSIGHTS_BALANCE_MARKERS.get(v, f"! {v}") for v in verdicts if v != PAUSED
        )
        age = (
            "-"
            if r["oldest_due_age_s"] is None
            else _format_insights_duration(r["oldest_due_age_s"])
        )
        table.append(
            [
                str(r["queue"]),
                str(r["depth"]),
                str(r["live_workers"]),
                str(r["effective_capacity"]),
                util_text,
                age,
                flag,
            ]
        )
    _insights_table(
        ["queue", "depth", "live", "effective_capacity", "utilization", "oldest_due", "flag"],
        table,
    )


async def _insights_drain(
    conn: Any,
    *,
    schema: str,
    window: timedelta,
    window_name: str,
    queue: str | None,
) -> None:
    """The `drain` surface: the module's seconds-to-drain estimate, with
    the no-traffic caveat rendered honestly (never an eta of 0)."""
    rows = await fetch_drain_estimates(conn, schema=schema, window=window)
    if queue is not None:
        rows = [r for r in rows if r["queue"] == queue]
    typer.echo(
        f"drain (window {window_name}): seconds-to-drain, due depth over the window's "
        "realized throughput (a throughput extrapolation, not a promise)"
    )
    if not rows:
        typer.echo("  no queues with jobs; nothing to report")
        return
    table: list[list[str]] = []
    for r in rows:
        eta = (
            _format_insights_duration(r["eta_seconds"])
            if r["has_traffic"]
            else _INSIGHTS_NO_TRAFFIC_ETA
        )
        table.append([str(r["queue"]), str(r["depth"]), eta])
    _insights_table(["queue", "depth", "eta"], table)


async def _insights_cron(
    conn: Any,
    *,
    schema: str,
    window: timedelta,
    window_name: str,
) -> None:
    """The `cron` surface: the module's per-schedule fan-out ledger, with
    the two-consecutive-windows runaway verdict marked."""
    rows = await fetch_cron_ledger(conn, schema=schema, window=window)
    typer.echo(
        f"cron (window {window_name}): per-schedule fan-out ledger (cleared lags "
        "fires at the window's right edge; the verdict is a trend, not an instant)"
    )
    if not rows:
        typer.echo("  no cron schedules; nothing to report")
        return
    table: list[list[str]] = []
    for r in rows:
        verdict = _INSIGHTS_RUNAWAY_MARKER if r["runaway_trending"] else "ok"
        table.append(
            [
                str(r["schedule_id"])[:8],
                str(r["actor"]),
                str(r["cron_expr"]),
                str(r["fires_window"]),
                str(r["cleared_window"]),
                str(r["outstanding"]),
                verdict,
            ]
        )
    _insights_table(
        ["schedule", "actor", "cron", "fires", "cleared", "outstanding", "verdict"], table
    )


# ── job ────────────────────────────────────────────────────────────────

_JOB_SHOW_COLUMNS: Final = (
    "id",
    "actor",
    "queue",
    "status",
    "priority",
    "attempt",
    "max_attempts",
    "retry_kind",
    "created_at",
    "scheduled_at",
    "started_at",
    "finished_at",
    "error_class",
    "error_message",
    "idempotency_key",
    "tags",
    # The 3am faces: the lease columns
    # (the lost-worker probe's "the worker died" vs "the work is slow"
    # distinction — the reclaim sweep's input is lock_expires_at) + the
    # metadata jsonb (the cross-run cache hit's receipt lives at
    # metadata.wf_cache_hit; the provenance face). The
    # render stays conditional: a terminal row's lease face is history,
    # not liveness, and only the receipt is ever printed from metadata.
    "locked_by_worker",
    "last_heartbeat_at",
    "lock_expires_at",
    "metadata",
)
"""The operator-facing columns ``taskq job show`` prints by default.

Explicit, not ``SELECT *``: the printed set is the contract, and leaving
``payload``/``result``/``progress_state``/``error_traceback`` out keeps a
terminal-friendly read from dragging arbitrarily large blobs onto the
wire. Both ``jobs`` and ``jobs_archive`` carry every column listed.
``error_traceback`` and ``payload`` join the SELECT only under the
opt-in ``--traceback``/``--payload`` flags (see ``job_show``): the
default output stays blob-free, the flags are the operator asking for
the blob by name.
"""


def _format_max_attempts(max_attempts: int, retry_kind: str) -> str:
    """The ``max_attempts`` display for a job row (shared with ``taskq dlq show``)."""
    return format_max_attempts(max_attempts, retry_kind)


@job_app.command("show")
def job_show(
    job_id: Annotated[str, typer.Argument(help="Job id (UUID).")],
    show_traceback: Annotated[
        bool,
        typer.Option("--traceback", help="Also print the stored error_traceback (can be large)."),
    ] = False,
    show_payload: Annotated[
        bool,
        typer.Option("--payload", help="Also print the stored payload jsonb (can be large)."),
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Show one job's stored row, from `jobs` or `jobs_archive`."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _job_show(
            settings,
            job_id,
            show_traceback=show_traceback,
            show_payload=show_payload,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _job_show(
    settings: TaskQSettings,
    job_id: str,
    *,
    show_traceback: bool = False,
    show_payload: bool = False,
    pg_provider_ref: str | None = None,
) -> None:
    try:
        parsed = UUID(job_id)
    except ValueError:
        typer.echo(f"invalid job id (expected a UUID): {job_id!r}", err=True)
        raise typer.Exit(code=1) from None
    if not _IDENT_RE.match(settings.schema_name):
        # Defence in depth: TaskQSettings validates schema_name at load;
        # re-check at the SQL interpolation site (the queue_ops convention).
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)
    columns = ", ".join(_JOB_SHOW_COLUMNS)
    # Opt-in columns only: the default SELECT stays blob-free (see
    # _JOB_SHOW_COLUMNS), the flags add the named blob to the same probe.
    extra_columns = ""
    if show_traceback:
        extra_columns += ", error_traceback"
    if show_payload:
        extra_columns += ", payload"
    columns += extra_columns
    archived = False
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="job-show",
        allow_pooled_fallback=True,
    ) as conn:
        row = await conn.fetchrow(
            f'SELECT {columns} FROM "{settings.schema_name}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is identifier-validated above; asyncpg cannot bind identifiers.
            parsed,
        )
        if row is None:
            row = await conn.fetchrow(
                f'SELECT {columns} FROM "{settings.schema_name}".jobs_archive WHERE id = $1',  # noqa: S608  # Why: schema is identifier-validated above; asyncpg cannot bind identifiers.
                parsed,
            )
            archived = row is not None
    if row is None:
        typer.echo(
            f"no job {parsed} in {settings.schema_name}.jobs or "
            f"{settings.schema_name}.jobs_archive",
            err=True,
        )
        raise typer.Exit(code=1)

    typer.echo(f"id: {row['id']}")
    typer.echo(f"actor: {row['actor']}")
    typer.echo(f"queue: {row['queue']}")
    typer.echo(f"status: {row['status']}")
    typer.echo(f"priority: {row['priority']}")
    typer.echo(f"attempt: {row['attempt']}")
    typer.echo(f"max_attempts: {_format_max_attempts(row['max_attempts'], row['retry_kind'])}")
    typer.echo(f"retry_kind: {row['retry_kind']}")
    typer.echo(f"created_at: {row['created_at']}")
    typer.echo(f"scheduled_at: {row['scheduled_at']}")
    typer.echo(f"started_at: {row['started_at']}")
    typer.echo(f"finished_at: {row['finished_at']}")
    _render_lease_face(
        row,
        pg_provider_ref=resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider),
    )
    _render_cache_hit(row)
    if row["error_class"] is not None:
        # error_class is written by the ladder/reaper paths as a class name,
        # but the column is text — a hand-crafted or legacy row's value flows
        # to the tty here raw (multi-line, ansi-carrying, unbounded). The
        # shared `bounded_line` rule (collapse + the 60-class bound).
        typer.echo(f"error_class: {bounded_line(row['error_class'], 60)}")
        # the DB-SOURCED text's discipline (the class seat: the job-show's
        # own face) — the collapse + the bound, never a raw multi-line or
        # escape-carrying blob in a line-oriented shell surface.
        typer.echo(f"error_message: {_format_event_detail(row['error_message'])}")
    if row["idempotency_key"] is not None:
        typer.echo(f"idempotency_key: {row['idempotency_key']}")
        # tags are the operator's grouping/filtering surface everywhere else (the
    # cancel-where/gin-index face), so the pointed read names them too — an
    # absent set prints `(none)`, distinguishable from silence. The text[]
    # column's decode shape is annotated at the row read (the Any-contract
    # walk's boundary: asyncpg's accessor hands back Any; the annotation + the
    # isinstance guard below bound the walk's input).
    tags_row: list[object] | None = row["tags"]
    tags: list[str] = [str(member) for member in tags_row] if isinstance(tags_row, list) else []
    typer.echo("tags: " + (", ".join(tags) if tags else "(none)"))
    if show_traceback:
        _print_blob_field("error_traceback", row["error_traceback"])
    if show_payload:
        _print_blob_field("payload", row["payload"])
    if archived:
        typer.echo("archived: yes")


def _as_aware_dt(value: Any) -> datetime | None:
    """A timestamptz column's value as an AWARE datetime (asyncpg returns
    aware datetimes; a test double may hand a string) — None for NULL,
    naive values read as UTC (the DB clock's own zone)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    parsed = datetime.fromisoformat(str(value))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


_LEASE_LIVE_STATUSES: Final[frozenset[str]] = frozenset({"pending", "scheduled", "running"})


def _render_lease_face(row: Any, *, pg_provider_ref: str | None = None) -> None:
    """the LEASE FACE (the lost-worker probe's fix — ``job show``'s
    liveness section): who holds the row, when the holder last breathed,
    when the lease lapses — and, past the lapse, the LAPSED verdict: the
    holder is presumed dead and the reclaim sweep repends the row within
    ``TASKQ_SWEEP_INTERVAL`` (default 30 s) once a leader is up. This is
    the operator's "the worker died" vs "the work is slow" distinction,
    which the row has always carried and the CLI never printed.

    A terminal row's lease columns are HISTORY (the lease lapsed because
    the work finished) — the face renders for the live statuses only."""
    if str(row["status"]) not in _LEASE_LIVE_STATUSES:
        return
    holder = row.get("locked_by_worker") if hasattr(row, "get") else None
    heartbeat = _as_aware_dt(row.get("last_heartbeat_at") if hasattr(row, "get") else None)
    expires = _as_aware_dt(row.get("lock_expires_at") if hasattr(row, "get") else None)
    if holder is not None:
        typer.echo(f"locked_by_worker: {holder}")
    if heartbeat is not None:
        typer.echo(f"last_heartbeat_at: {heartbeat}")
    if expires is not None:
        typer.echo(f"lock_expires_at: {expires}")
        if expires < datetime.now(UTC):
            lapsed_s = int((datetime.now(UTC) - expires).total_seconds())
            events_command = append_shell_option(
                f"taskq job events {row['id']}",
                PG_CREDENTIAL_PROVIDER_FLAG,
                pg_provider_ref,
            )
            typer.echo(
                f"lease: LAPSED ({lapsed_s}s ago) — the holder is presumed DEAD: this is "
                "'the worker died', not 'the work is slow'. The reclaim sweep repends "
                "the row (or crashes it past the attempt budget) within "
                "TASKQ_SWEEP_INTERVAL (default 30s) — but only while a leader is up: "
                "a lapsed lease with no live worker stays running until one returns. "
                f"Confirm the death: {events_command}"
            )
        else:
            typer.echo("lease: held (the heartbeat renews it while the holder lives)")


def _render_cache_hit(row: Any) -> None:
    """the CACHE-HIT RECEIPT (the provenance face — the provenance
    face): the cross-run step cache's hit stamp (metadata.wf_cache_hit:
    the address + the producing run's id + the store instant) printed
    when present. A step that never executed must not read like one that
    did: this line is the difference between 'the body ran' and 'an
    earlier run's result was delivered'. Only the receipt is ever
    printed from metadata (the rest of the jsonb stays row-only)."""
    meta: object = row.get("metadata") if hasattr(row, "get") else None
    if isinstance(meta, str):
        try:
            meta = json_loads(meta)
        except ValueError:
            return
    if not isinstance(meta, dict):
        return
    # The jsonb boundary's declared contract (RFC 8259: the wire's object
    # keys are strings) — the decode's shape, never an inferred Unknown.
    fields = cast("dict[str, object]", meta)
    receipt: object = fields.get("wf_cache_hit")
    if isinstance(receipt, dict):
        rec = cast("dict[str, object]", receipt)
        typer.echo(
            "cache_hit: the body did NOT run — an earlier run's cached result was "
            "delivered (source: the jobs row's metadata.wf_cache_hit)"
        )
        typer.echo(f"  producing run: {rec.get('run_id')}")
        typer.echo(f"  address: {rec.get('address')}")
        typer.echo(f"  stored_at: {rec.get('stored_at')}")


def _print_blob_field(name: str, value: Any) -> None:
    """Print one opt-in blob field (``--traceback`` / ``--payload``).

    A ``(none)`` placeholder rather than silence: the operator asked this
    field by name, so an absent value must be distinguishable from a flag
    that did nothing. The value is printed in full and unbounded -- the
    flags exist to surface the blob, truncating it here would send the
    operator to SQL for the rest, the failure the admin UI's bounded
    render accepts for a page but a pointed ask does not need.
    """
    if value is None:
        typer.echo(f"{name}: (none)")
        return
    typer.echo(f"{name}:")
    for line in str(value).splitlines() or [""]:
        typer.echo(f"  {line}")


# ── job write path ─────────────────────────────────────────────────────
#
# The write commands (cancel, retry, cancel-where) talk to Postgres
# through the same Backend the admin UI's POST routes call, so a CLI
# cancel and an admin-UI cancel are one mechanism, not two write paths
# that can drift: write_cancel_request / retry_job / cancel_where carry
# the epq guards, the job_events writes, and the cooperative-cancel
# signalling. A short-lived TaskQ client (the public facade that owns
# the pool + PostgresBackend + JobsClient wiring) is the connection
# lifecycle here -- a bare asyncpg connection cannot run the backend's
# pooled drain machinery. The lifecycle itself is shared with the
# `taskq dlq` commands (see taskq._cli_common.cli_client).

_job_ops_client = cli_client


@job_app.command("cancel")
def job_cancel(
    job_id: Annotated[str, typer.Argument(help="Job id (UUID).")],
    reason: Annotated[
        str | None,
        typer.Option("--reason", help="Recorded on the job's cancel_request event."),
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Cancel one job: pending/scheduled goes straight to terminal
    `cancelled`; running gets a cooperative cancel request the worker's
    cancel controller acts on."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_job_cancel(settings, job_id, reason, pg_provider_ref=pg_credential_provider))


async def _job_cancel(
    settings: TaskQSettings,
    job_id: str,
    reason: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    try:
        parsed = UUID(job_id)
    except ValueError:
        typer.echo(f"invalid job id (expected a UUID): {job_id!r}", err=True)
        raise typer.Exit(code=1) from None

    async with _job_ops_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        # The admin route's pre-checks (web/admin/jobs.py job_cancel): a
        # missing id is a clean not-found, and a job already at rest is a
        # conflict named before any write -- a cancel that "succeeds"
        # against a terminal row would read as an action taken when the
        # write applied to nothing.
        row = await tq.get_row(JobId(parsed))
        if row is None:
            typer.echo(f"no job {parsed} in {settings.schema_name}.jobs", err=True)
            raise typer.Exit(code=1)
        if row.status in TERMINAL_STATUSES:
            retry_command = _command_with_pg_provider(
                f"taskq job retry {parsed}", settings, pg_provider_ref
            )
            typer.echo(
                f"job {parsed} is already in a terminal state (status: {row.status}); "
                f"use `{retry_command}` to re-pend a resting job",
                err=True,
            )
            raise typer.Exit(code=1)
        try:
            result = await tq.cancel(JobId(parsed), reason)
        except WorkflowCancellationRequiredError as exc:
            # A workflow row is cancelled as a run, never as a node: print the
            # refusal's own guidance (it names the run and the verb) and exit
            # non-zero, so a scripted cancel cannot read the refusal as done.
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
    typer.echo(f"job: {result.job_id}")
    typer.echo(f"previous_status: {result.previous_status}")
    typer.echo(f"new_status: {result.new_status}")
    typer.echo(f"cancellation_initiated: {'yes' if result.cancellation_initiated else 'no'}")
    if result.new_status == "cancelled":
        typer.echo("outcome: cancelled directly (the job was not running)")
    elif result.cancellation_initiated:
        # The running row stays 'running' until the worker's heartbeat-
        # driven cancel controller observes cancel_phase=1 and the actor's
        # cancel_event produces the terminal write; the CLI cannot wait
        # for that (the actor owns the transition), so the honest print is
        # "requested", not "cancelled".
        typer.echo(
            "outcome: cooperative cancel requested (cancel_phase=1); the worker "
            "running the job will stop it at its next cancellation checkpoint"
        )
    else:
        typer.echo("outcome: no cancel was initiated (the job reached a terminal state first)")


@job_app.command("retry")
def job_retry(
    job_id: Annotated[str, typer.Argument(help="Job id (UUID).")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Re-pend a resting generic job (every terminal status, including
    `succeeded` and `abandoned`). Failed workflow graph nodes in non-cancelled
    runs use `taskq flows retry`; other terminal graph nodes, cancelled runs,
    and roots require a new run. A job that already has a redriven dead-letter
    episode is refused (exit 1): its redrive clone is the re-run. The attempt
    counter is not reset."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_job_retry(settings, job_id, pg_provider_ref=pg_credential_provider))


async def _job_retry(
    settings: TaskQSettings, job_id: str, *, pg_provider_ref: str | None = None
) -> None:
    try:
        parsed = UUID(job_id)
    except ValueError:
        typer.echo(f"invalid job id (expected a UUID): {job_id!r}", err=True)
        raise typer.Exit(code=1) from None

    async with _job_ops_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        # The admin route's pre-checks (web/admin/ops.py job_retry): 404
        # on a missing row, 409 on a non-terminal status -- retrying a
        # running job would race that attempt's terminal write and can
        # execute the job twice concurrently, so the refusal is the
        # feature, not a limitation.
        row = await tq.get_row(JobId(parsed))
        if row is None:
            typer.echo(f"no job {parsed} in {settings.schema_name}.jobs", err=True)
            raise typer.Exit(code=1)
        if row.status not in TERMINAL_STATUSES:
            typer.echo(
                f"job {parsed} is not in a retryable state (status: {row.status}); "
                "a job is retryable only from a terminal status "
                "(succeeded, failed, cancelled, crashed, abandoned)",
                err=True,
            )
            raise typer.Exit(code=1)
        # The read above is only a pre-check: the write's own guard is the
        # arbiter (the admin route's wording). False means the row left a
        # retryable state between the two reads, the attempt ceiling cannot
        # rise, or the source already has a redriven dead-letter episode (the
        # redrive clone is the re-run), so the write applied to nothing. A
        # workflow graph node or `__flow__` root is a refusal with an owner:
        # print the refusal's own guidance (it names the run and the verb) and
        # exit non-zero, so a scripted retry cannot read the refusal as done.
        try:
            retried = await tq.retry_job(JobId(parsed))
        except WorkflowRetryRequiredError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        if not retried:
            typer.echo(
                f"job {parsed} is not in a retryable state (it left a terminal status "
                "between the pre-check and the write, its attempt ceiling cannot rise, "
                "or it already has a redriven dead-letter clone); no rows were changed",
                err=True,
            )
            raise typer.Exit(code=1)
        new_row = await tq.get_row(JobId(parsed))

    typer.echo(f"job: {parsed}")
    typer.echo(f"previous_status: {row.status}")
    typer.echo(f"new_status: {new_row.status if new_row is not None else '(gone)'}")
    typer.echo("outcome: re-pended (the attempt counter was not reset)")


def _parse_older_than(text: str) -> timedelta:
    """Parse a ``--older-than`` duration: ``45`` (seconds), ``30m``, ``2h``,
    ``7d``, ``2w``."""
    return duration_flag(text, flag="--older-than")


def _cancel_where_predicates_text() -> str:
    return "--queue, --status, --actor, --tag, or --older-than"


@job_app.command("cancel-where")
def job_cancel_where(
    queue: Annotated[
        str | None, typer.Option("--queue", help="Cancel only jobs on this queue.")
    ] = None,
    status: Annotated[
        list[str] | None,
        typer.Option(
            "--status",
            help="Cancel only jobs in this status. Repeatable. "
            "Valid: pending, scheduled, running, succeeded, failed, cancelled, "
            "crashed, abandoned.",
        ),
    ] = None,
    actor: Annotated[
        str | None, typer.Option("--actor", help="Cancel only jobs for this actor name.")
    ] = None,
    tag: Annotated[
        list[str] | None,
        typer.Option("--tag", help="Cancel only jobs carrying this tag. Repeatable."),
    ] = None,
    older_than: Annotated[
        str | None,
        typer.Option(
            "--older-than",
            help="Only jobs enqueued before now minus this duration (e.g. 45, 30m, 2h, 7d, 2w).",
        ),
    ] = None,
    reason: Annotated[
        str | None,
        typer.Option("--reason", help="Recorded on every matched job's cancel_request event."),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Print the matching count and sample ids; write nothing."),
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Bulk cancel eligible jobs matching the given filters in bounded committed batches.

    Under concurrent churn a residual may remain after a normal return;
    re-running converges once churn subsides. Refuses to run with no filter at
    all: a naked full-table cancel is the one mistake this command cannot walk
    back.
    """
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _job_cancel_where(
            settings,
            queue=queue,
            status=tuple(status) if status else None,
            actor=actor,
            tags=tuple(tag) if tag else None,
            older_than=older_than,
            reason=reason,
            dry_run=dry_run,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _job_cancel_where(
    settings: TaskQSettings,
    *,
    queue: str | None,
    status: tuple[str, ...] | None,
    actor: str | None,
    tags: tuple[str, ...] | None,
    older_than: str | None,
    reason: str | None,
    dry_run: bool,
    pg_provider_ref: str | None = None,
) -> None:
    # The empty-filter guard fires here, before any connection is opened,
    # with the backend's EmptyFilterError as the semantic twin: the client
    # layer raises the same refusal a call further down would, but failing
    # before the pool exists keeps the loud guardrail from costing a
    # round trip, and the CLI offers no allow_empty_filter bypass -- a
    # shell one-liner is exactly the context a naked full-table cancel
    # comes from.
    created_before: datetime | None = None
    if older_than is not None:
        # The cutoff comes from this process's clock while created_at is
        # stamped by the database's; the skew that mixes is ntp-scale, and
        # --dry-run re-derives the same cutoff, so the preview answers for
        # the write that follows it.
        created_before = datetime.now(UTC) - _parse_older_than(older_than)

    try:
        job_filter = JobFilter(
            queue=queue,
            status=status,  # pyright: ignore[reportArgumentType]  # Why: validated one step down; JobFilter.__post_init__ rejects unknown statuses with the full valid list.
            actor=actor,
            tags=tags,
            created_before=created_before,
        )
    except ValueError as exc:
        # Unknown --status values land here, named with the valid set, the
        # same failure the backend's filter validation raises.
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None

    if not job_filter.has_predicates():
        typer.echo(
            "cancel-where requires at least one filter predicate "
            f"({_cancel_where_predicates_text()}); a filter with no predicates "
            "would cancel the entire table. The CLI offers no bypass for this "
            "guardrail.",
            err=True,
        )
        raise typer.Exit(code=1)

    if dry_run:
        await _cancel_where_dry_run(settings, job_filter, pg_provider_ref=pg_provider_ref)
        return

    try:
        result = await _cancel_where_write(
            settings, job_filter, reason, pg_provider_ref=pg_provider_ref
        )
    except EmptyFilterError as exc:
        # Unreachable via this command (the guard above runs first), but
        # caught rather than trusted: the backend's guardrail is the
        # authority on what an empty filter is, and the CLI must surface
        # its refusal, not assume its own copy stays in sync.
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None

    typer.echo(f"cancelled directly: {result.cancelled_directly} (pending/scheduled -> cancelled)")
    typer.echo(
        f"cooperative cancel requested: {result.cancel_requested} (running -> cancel_phase=1, "
        "the workers running them will stop them at their next cancellation checkpoint)"
    )
    typer.echo(f"total affected: {result.total_affected}")
    for label, ids in (
        ("cancelled", result.cancelled_ids),
        ("cancel requested", result.cancel_requested_ids),
    ):
        sample = ids[:5]
        display = ", ".join(str(i) for i in sample)
        if len(ids) > len(sample):
            display += f", and {len(ids) - len(sample)} more"
        if display:
            typer.echo(f"{label}: {display}")


async def _cancel_where_write(
    settings: TaskQSettings,
    job_filter: JobFilter,
    reason: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> BulkCancelResult:
    async with _job_ops_client(settings, pg_provider_ref=pg_provider_ref) as tq:
        return await tq.cancel_where(job_filter, reason)


async def _cancel_where_dry_run(
    settings: TaskQSettings,
    job_filter: JobFilter,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    """Print the matching count and a few sample ids, write nothing.

    The conditions come from ``build_filter_conditions`` -- the same
    builder ``cancel_where`` itself will apply -- so the preview can
    never describe a match set the write disagrees with. The ownership
    partition is part of that predicate set: a workflow graph node or
    ``__flow__`` root is never a match for a generic cancel, so the
    preview must not count one.
    """
    if not _IDENT_RE.match(settings.schema_name):
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)
    filter_sql = build_filter_conditions(job_filter)
    conditions_str = " AND ".join(filter_sql.conditions) if filter_sql.conditions else "TRUE"
    count_sql = (
        "WITH matching AS MATERIALIZED ( "  # noqa: S608  # Why: schema is identifier-validated above; the conditions are the shared bound-parameter filter builder's output, every value bound by asyncpg.
        f'SELECT id, created_at FROM "{settings.schema_name}".jobs '
        f"WHERE {conditions_str} AND NOT {WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}"
        " ) "
        "SELECT (SELECT count(*)::int FROM matching) AS total, "
        "(SELECT array_agg(id ORDER BY created_at DESC, id) "
        "FROM (SELECT id, created_at FROM matching "
        "ORDER BY created_at DESC, id LIMIT 5) sample) AS sample_ids"
    )
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="job-cancel-where-dry-run",
        allow_pooled_fallback=True,
    ) as conn:
        row = await conn.fetchrow(count_sql, *filter_sql.params)
    total = int(row["total"]) if row is not None else 0
    sample_ids: list[UUID] = list(row["sample_ids"] or []) if row is not None else []
    typer.echo(f"dry run (nothing written): {total} matching job(s)")
    for job_id in sample_ids:
        typer.echo(f"  {job_id}")
    if total > len(sample_ids):
        typer.echo(f"  ... and {total - len(sample_ids)} more")


@job_app.command("events")
def job_events(
    job_id: Annotated[str, typer.Argument(help="Job id (UUID).")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """List one job's job_events timeline (kind, occurred_at, detail)."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_job_events(settings, job_id, pg_provider_ref=pg_credential_provider))


async def _job_events(
    settings: TaskQSettings, job_id: str, *, pg_provider_ref: str | None = None
) -> None:
    try:
        parsed = UUID(job_id)
    except ValueError:
        typer.echo(f"invalid job id (expected a UUID): {job_id!r}", err=True)
        raise typer.Exit(code=1) from None
    if not _IDENT_RE.match(settings.schema_name):
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)

    archived = False
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="job-events",
        allow_pooled_fallback=True,
    ) as conn:
        # Existence probe first (the show command's jobs -> jobs_archive
        # fallback): an unknown id must read as "no such job", not as the
        # empty timeline a bare events query would return for it.
        exists = await conn.fetchval(
            f'SELECT EXISTS (SELECT 1 FROM "{settings.schema_name}".jobs WHERE id = $1) '  # noqa: S608  # Why: schema is identifier-validated above; asyncpg cannot bind identifiers, the id is a bound parameter.
            f'OR EXISTS (SELECT 1 FROM "{settings.schema_name}".jobs_archive WHERE id = $1)',
            parsed,
        )
        if not exists:
            typer.echo(
                f"no job {parsed} in {settings.schema_name}.jobs or "
                f"{settings.schema_name}.jobs_archive",
                err=True,
            )
            raise typer.Exit(code=1)
        rows = await conn.fetch(
            f'SELECT occurred_at, kind, detail FROM "{settings.schema_name}".job_events '  # noqa: S608  # Why: schema is identifier-validated above; asyncpg cannot bind identifiers, the job id is a bound parameter.
            "WHERE job_id = $1 ORDER BY occurred_at, id",
            parsed,
        )
        if not rows:
            archived_row = await conn.fetchval(
                f'SELECT EXISTS (SELECT 1 FROM "{settings.schema_name}".jobs_archive WHERE id = $1)',  # noqa: S608  # Why: schema is identifier-validated above.
                parsed,
            )
            archived = bool(archived_row)

    if not rows:
        if archived:
            typer.echo(f"job {parsed} (archived) has no job_events rows")
        else:
            typer.echo(f"job {parsed} has no job_events rows")
        return
    for event in rows:
        detail = _format_event_detail(event["detail"])
        typer.echo(f"{event['occurred_at']}  {event['kind']}  {detail}")


_EVENT_DETAIL_LINE_LIMIT: Final[int] = 120
"""One-line cap for a ``job events`` detail render. The detail jsonb is
free-form; a timeline read must stay a timeline, so a long detail is
truncated with the dropped-character count named, the admin UI's
traceback-truncation convention at timeline scale."""


def _format_event_detail(detail: Any) -> str:
    """Render an event's detail jsonb as one bounded line: whitespace
    collapsed, terminal escape sequences (CSI/ESC/BEL, OSC included)
    neutralised, and truncated with the dropped-character count named."""
    return bounded_line(detail, _EVENT_DETAIL_LINE_LIMIT)


# ── flows: the workflow-run surface ───────────────────────────────
#
# One question, one command: stuck → status, deliver → signal, reply →
# resolve, abandon-a-wait → abandon, stop → cancel,
# retry-a-failed-node → retry, inventory → list.
# The analysis lives in taskq.workflows._cli (the doctor-package seam); the
# write verbs call the engine's module-level run-operator functions — the
# same functions the FlowRunner methods delegate to, never a second write
# path. Every write rides its engine-owned audit row (the same-tx
# guarantee); the CLI names its principal explicitly (``cli:<user>``) —
# "who did this" is a row for every surface, the shell included.

_FLOWS_LIST_LIMIT: Final[int] = 20


def _flows_guard(settings: TaskQSettings) -> None:
    """The shared pre-flight: the schema identifier re-checked at the
    interpolation site (the job-show convention). Prints the reason and
    exits 1 — never a traceback."""
    if not _IDENT_RE.match(settings.schema_name):
        typer.echo(f"invalid schema name: {settings.schema_name!r}", err=True)
        raise typer.Exit(code=1)


def _command_with_pg_provider(
    command: str, settings: TaskQSettings, pg_provider_ref: str | None
) -> str:
    """Make a recovery command re-select the authentication its caller used."""
    return append_shell_option(
        command,
        PG_CREDENTIAL_PROVIDER_FLAG,
        resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider),
    )


def _workflow_migration_command(settings: TaskQSettings, *, pg_provider_ref: str | None) -> str:
    """The executable migration remedy, carrying the command's selected auth."""
    return _command_with_pg_provider("taskq migrate up", settings, pg_provider_ref)


def _parse_run_id(run_id: str) -> UUID:
    """The run id's parse (the guard's other half): a non-UUID is the
    named error + exit 1."""
    try:
        return UUID(run_id)
    except ValueError:
        typer.echo(f"invalid run id (expected a UUID): {run_id!r}", err=True)
        raise typer.Exit(code=1) from None


@contextlib.asynccontextmanager
async def _flows_pool(
    settings: TaskQSettings,
    *,
    pg_provider_ref: str | None = None,
    allow_pooled_fallback: bool = False,
) -> AsyncGenerator[asyncpg.Pool, None]:
    """A short-lived pool for one flows command (the job write path's
    lifecycle convention — the engine's operators are pool-shaped).

    It is a real TaskQ pool in every respect the engine depends on: the fork
    guard's ``connection_class`` (the same class every other TaskQ pool
    installs, so a preload-then-fork host cannot use this pool from a child),
    the tuned statement cache, the lifecycle bounds, and the PostgreSQL floor
    check below — the engine's statements assume PG 18+, and a flows command
    against an older server must say so instead of failing on the first
    syntax difference.

    The one deliberate difference: ``min_size=0``. ``TASKQ_POOL_MIN_SIZE``
    exists to keep a long-lived fleet warm, and these pools live for exactly
    one command, so a maintained floor would only delay the close.

    *pg_provider_ref* is the command's ``--pg-credential-provider`` value,
    falling back to ``TASKQ_PG_CREDENTIAL_PROVIDER``; a ref resolving to
    ``taskq.auth:USE_STATIC_CREDENTIALS`` (deliberately) or no ref at all
    keeps the static DSN pool. A provider-backed pool fetches the credential
    inside the factory, before asyncpg sees the DSN, so its open is bounded by
    ``pg_connect_timeout`` — the same budget the TCP/TLS handshake gets.

    *allow_pooled_fallback* permits read-only flow commands (``flows holds``)
    to fall back to ``resolved_pg_dsn_pooled`` with pooler-safe statement
    cache and capability-probe settings in pooled-only deployments; session-
    or mutation-scoped flow commands keep the default strict-direct routing.

    Teardown is LIFO on the calling loop: the pool closes first (registered
    after the provider, before the floor probe), the provider last. The
    :class:`~contextlib.AsyncExitStack` is what holds that order on all four
    exits — success, a below-floor refusal or command exception, a
    ``typer.Exit`` refusal, and cancellation.
    """
    _flows_guard(settings)
    dsn, used_direct = cli_pg_target(settings, allow_pooled_fallback=allow_pooled_fallback)
    stmt_kwargs = statement_cache_kwargs(settings, direct_role=used_direct)
    # Same per-connection setup on both arms: the fork guard's connection class
    # and this hook are what make the pool a TaskQ pool, not a bare asyncpg one.
    per_connection_init = pool_connection_init(
        label="flows",
        keepalive=settings.pg_tcp_keepalive,
        pooler=role_reaches_pooler(settings, direct_role=used_direct),
        probe_timeout=settings.pg_connect_timeout,
    )
    provider = cli_pg_provider(settings, pg_provider_ref)
    async with AsyncExitStack() as stack:
        # Pushed first, so it unwinds last: the pool built through the
        # provider is down before the credential source is released.
        if provider is not None:
            stack.push_async_callback(close_provider_bounded, provider, "flows", CLOSE_TIMEOUT_SECS)
            pool = await open_within_connect_budget(
                make_pg_pool_factory(
                    dsn,
                    provider,
                    # Provider-backed pools keep no maintained floor: idle
                    # connections must recycle onto a fresh credential.
                    init_size=1,
                    max_size=2,
                    pool_min_size=0,
                    # The admin pool's per-query bound: this CLI runs the same
                    # engine statements the admin UI does, and TaskQSettings
                    # carries no dispatcher knob.
                    command_timeout=_UI_POOL_COMMAND_TIMEOUT_SECS,
                    statement_cache_size=stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                    init=per_connection_init,
                    connection_class=guarded_connection_class(),
                    direct_tls=settings.pg_direct_tls,
                    lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
                )(),
                budget=settings.pg_connect_timeout,
            )
        else:
            pool = await asyncpg.create_pool(
                dsn,
                # Same per-query bound and cache treatment as every other
                # TaskQ-built pool: a black-holed PG must not wedge a flows
                # command, and the workflow engine's statements are textually
                # stable, so they belong in the cache.
                command_timeout=_UI_POOL_COMMAND_TIMEOUT_SECS,
                statement_cache_size=stmt_kwargs["statement_cache_size"],
                max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                init=per_connection_init,
                connection_class=guarded_connection_class(),
                **pool_lifecycle_kwargs(settings),
                **pool_size_kwargs(1, 2, min_size=0),
                **direct_tls_kwargs(settings.pg_direct_tls, dsn=dsn),
            )
        # Registered second, so it unwinds first: the floor probe and the
        # command body both run inside this scope, and the pool is down before
        # the provider is released.
        stack.push_async_callback(close_pool_bounded, pool, "flows", CLOSE_TIMEOUT_SECS)
        await _probe_pg_floor(pool, settings, direct_role=used_direct)
        yield pool


# The cross-run step cache's operator surface (the cache's
# round's fix 5, the poison pill door): a well-shaped lie at a known
# address serves every future run until TTL — with no verb, no endpoint,
# and no hit log, the operator's only face was the lie itself. This is
# the door: `taskq wf cache list` shows the rows and the hits' receipts
# (the observability), `taskq wf cache evict` takes rows out (dry-run by
# default — the operator sees what would go before it goes).
wf_app = typer.Typer(
    no_args_is_help=True,
    help="Operate on the workflow engine's cross-run state (the step cache).",
)
cache_app = typer.Typer(
    no_args_is_help=True,
    help="Inspect and evict the cross-run step cache.",
)
wf_app.add_typer(cache_app, name="cache")
app.add_typer(wf_app, name="wf")


def _cache_row_select_sql(where: str) -> str:
    """The cache rows' SELECT with the caller's WHERE arm (the schema is
    the identifier-validated settings boundary; every value is $-bound)."""
    return f"""
        SELECT content_address, result, run_id, created_at, expires_at,
               expires_at > clock_timestamp() AS fresh
        FROM "{{schema}}".wf_step_cache
        {where}
        ORDER BY created_at DESC
        LIMIT ${{limit}}
    """  # noqa: S608


async def _cache_matching_addresses(
    conn: asyncpg.Connection, schema: str, *, step_key: str | None, flow: str | None
) -> list[str]:
    """The addresses the filters name: --step reads the step's own
    wf_cache_hit receipts (the node rows' metadata — the only place the
    address ↔ step-key pairing exists), --flow the producing run's rows
    (the cache row's run_id IS the producing run's id)."""
    if step_key is not None:
        rows = await conn.fetch(
            f"""
            SELECT DISTINCT metadata->'wf_cache_hit'->>'address' AS address
            FROM "{schema}".jobs
            WHERE metadata ? 'wf_cache_hit'
              AND step_key = $1
              AND metadata->'wf_cache_hit'->>'address' IS NOT NULL
            """,  # noqa: S608
            step_key,
        )
        return [str(r["address"]) for r in rows]
    if flow is not None:
        rows = await conn.fetch(
            # S608: the schema identifier is the settings boundary the
            # guard re-checked; the value is $-bound.
            f'SELECT content_address FROM "{schema}".wf_step_cache WHERE run_id = $1::uuid',  # noqa: S608
            flow,
        )
        return [str(r["content_address"]) for r in rows]
    return []


@cache_app.command("list")
def cache_list(
    address_prefix: Annotated[
        str,
        typer.Option("--address-prefix", help="Only rows whose address starts with this prefix."),
    ] = "",
    limit: Annotated[int, typer.Option("--limit", help="How many rows to show.")] = 50,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """The step cache's rows and the hits' receipts — the cache's
    observability face (the poison-pill door's first half)."""
    if limit < 1:
        typer.echo(f"invalid --limit {limit}: the limit counts rows and must be >= 1", err=True)
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    asyncio.run(
        _cache_list(settings, address_prefix, limit, pg_provider_ref=pg_credential_provider)
    )


async def _cache_list(
    settings: TaskQSettings,
    address_prefix: str,
    limit: int,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    schema = settings.schema_name
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="wf-cache-list",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            where = ""
            params: list[Any] = []
            if address_prefix:
                where = f"WHERE content_address LIKE ${len(params) + 1}"
                params.append(address_prefix + "%")
            rows = await conn.fetch(
                _cache_row_select_sql(where).format(schema=schema, limit=len(params) + 1),
                *params,
                limit,
            )
            receipts = await conn.fetch(
                f"""
                SELECT id, step_key, metadata->'wf_cache_hit'->>'address' AS address,
                       metadata->'wf_cache_hit'->>'run_id' AS produced_by,
                       metadata->'wf_cache_hit'->>'stored_at' AS stored_at
                FROM "{schema}".jobs
                WHERE metadata ? 'wf_cache_hit'
                  AND ($1::text = '' OR metadata->'wf_cache_hit'->>'address' LIKE $1)
                ORDER BY created_at DESC
                LIMIT $2
                """,  # noqa: S608
                address_prefix + "%" if address_prefix else "",
                limit,
            )
        except asyncpg.exceptions.UndefinedTableError:
            remedy = _workflow_migration_command(settings, pg_provider_ref=pg_provider_ref)
            typer.echo(
                f"the schema {schema!r} has no workflow tables yet — "
                f"the surface needs the migrations: run `{remedy}` against this "
                "database, then retry",
                err=True,
            )
            raise typer.Exit(code=1) from None

    if not rows and not receipts:
        typer.echo("(no cache rows, no hit receipts)")
        return
    typer.echo(f"cache rows ({len(rows)}):")
    for row in rows:
        state = "fresh" if row["fresh"] else "EXPIRED"
        typer.echo(
            f"  {row['content_address']}  {state}  produced_by={row['run_id']}  "
            f"stored_at={row['created_at']}  expires_at={row['expires_at']}"
        )
    typer.echo(f"hit receipts ({len(receipts)}):")
    for row in receipts:
        typer.echo(
            f"  run {row['id']}  step {row['step_key']}  address={row['address']}  "
            f"produced_by={row['produced_by']}  stored_at={row['stored_at']}"
        )


@cache_app.command("evict")
def cache_evict(
    address_prefix: Annotated[
        str,
        typer.Option("--address-prefix", help="Evict rows whose address starts with this prefix."),
    ] = "",
    flow: Annotated[
        str | None,
        typer.Option("--flow", help="Evict the rows the producing run (its id) filled."),
    ] = None,
    step_key: Annotated[
        str | None,
        typer.Option(
            "--step",
            help="Evict the addresses the step's wf_cache_hit receipts name.",
        ),
    ] = None,
    all_rows: Annotated[
        bool, typer.Option("--all", help="Evict EVERY row (fresh and expired).")
    ] = False,
    yes: Annotated[
        bool,
        typer.Option("--yes", help="Delete. Without this flag the command is a DRY RUN."),
    ] = False,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Evict cache rows — DRY-RUN by default: the command prints what
    WOULD go and touches nothing; pass --yes to delete. The poison-pill
    door: a well-shaped lie at a known address serves every future run
    until TTL — this is the way it comes out early."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    if not (address_prefix or flow or step_key or all_rows):
        typer.echo(
            "refusing to evict with no selector: pass --address-prefix, --flow, "
            "--step, or --all (a bare evict that deletes everything is a footgun)",
            err=True,
        )
        raise typer.Exit(code=1)
    if flow is not None:
        _parse_run_id(flow)
    asyncio.run(
        _cache_evict(
            settings,
            address_prefix,
            flow,
            step_key,
            all_rows,
            yes,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _cache_evict(
    settings: TaskQSettings,
    address_prefix: str,
    flow: str | None,
    step_key: str | None,
    all_rows: bool,
    yes: bool,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    schema = settings.schema_name
    clauses: list[str] = []
    params: list[Any] = []

    def bind(clause: str, value: Any) -> str:
        params.append(value)
        return clause.replace("$N", f"${len(params)}")

    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="wf-cache-evict",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            if all_rows:
                pass
            else:
                if address_prefix:
                    clauses.append(bind("content_address LIKE $N", address_prefix + "%"))
                if step_key is not None:
                    addresses = await _cache_matching_addresses(
                        conn, schema, step_key=step_key, flow=None
                    )
                    if not addresses:
                        typer.echo(
                            f"no wf_cache_hit receipts name step {step_key!r} — nothing "
                            "known to evict for it (the receipts are the only address "
                            "↔ step pairing); use --address-prefix for a manual target",
                            err=True,
                        )
                        raise typer.Exit(code=1)
                    placeholders = ", ".join(
                        f"${len(params) + 1 + i}" for i in range(len(addresses))
                    )
                    params.extend(addresses)
                    clauses.append(f"content_address IN ({placeholders})")
                if flow is not None:
                    clauses.append(bind("run_id = $N::uuid", flow))
            where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
            count_rows = await conn.fetch(
                f"""
                SELECT content_address, expires_at > clock_timestamp() AS fresh, run_id
                FROM "{schema}".wf_step_cache
                {where}
                ORDER BY content_address
                """,  # noqa: S608
                *params,
            )
            if not count_rows:
                typer.echo("(nothing matches — no rows would be evicted)")
                return
            for row in count_rows:
                state = "fresh" if row["fresh"] else "expired"
                typer.echo(f"  {row['content_address']}  {state}  produced_by={row['run_id']}")
            if not yes:
                typer.echo(
                    f"DRY RUN — {len(count_rows)} row(s) WOULD be evicted; pass --yes to evict them"
                )
                return
            deleted = await conn.execute(
                # S608: the schema identifier is the settings boundary the
                # guard re-checked; the WHERE's values are $-bound.
                f'DELETE FROM "{schema}".wf_step_cache {where}',  # noqa: S608
                *params,
            )
            typer.echo(f"evicted: {deleted.split('=')[-1]} row(s)")
        except asyncpg.exceptions.UndefinedTableError:
            remedy = _workflow_migration_command(settings, pg_provider_ref=pg_provider_ref)
            typer.echo(
                f"the schema {schema!r} has no workflow tables yet — "
                f"the surface needs the migrations: run `{remedy}` against this "
                "database, then retry",
                err=True,
            )
            raise typer.Exit(code=1) from None


@flows_app.command("list")
def flows_list(
    limit: Annotated[
        int, typer.Option("--limit", help="How many recent runs to show.")
    ] = _FLOWS_LIST_LIMIT,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Which runs exist, newest first, with their derived statuses."""
    if limit < 1:
        # A negative/zero limit is a named refusal (the SQL's LIMIT clause
        # rejects it as a bare InvalidRowCountInLimitClauseError traceback
        # otherwise).
        typer.echo(f"invalid --limit {limit}: the limit counts runs and must be >= 1", err=True)
        raise typer.Exit(code=1)
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(_flows_list(settings, limit, pg_provider_ref=pg_credential_provider))


async def _flows_list(
    settings: TaskQSettings, limit: int, *, pg_provider_ref: str | None = None
) -> None:
    from taskq.workflows._cli import (
        FLOW_ROOT_STEP_KEY,
        FlowListRow,
        FlowNodeRow,
        derive_flow_status,
        format_flow_list,
    )
    from taskq.workflows._sql_status import absorbed_projection, ordinary_member_predicate

    _flows_guard(settings)
    # The projection's EXISTS carries the schema token; render it once here
    # (the surrounding statement's other braces are f-string fields).
    absorbed_sql = absorbed_projection("n").format(schema=settings.schema_name)
    # The run's ORDINARY graph members only: a post-terminal obligation leaf
    # (a terminal effect, a loop escalation) belongs to the run's aftermath, and
    # letting it into the list derived its status over rows the run's own
    # members never produced.
    ordinary_sql = ordinary_member_predicate("n")

    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="flows-list",
        allow_pooled_fallback=True,
    ) as conn:
        try:
            rows = await conn.fetch(
                f"""
                WITH runs AS (
                    SELECT id, actor, status, created_at, metadata->>'workflow' AS workflow
                    FROM "{settings.schema_name}".jobs
                    WHERE step_key = '{FLOW_ROOT_STEP_KEY}'
                    ORDER BY created_at DESC
                    LIMIT $1
                )
                SELECT r.id, r.workflow, r.actor, r.status AS root_status, r.created_at,
                       n.status AS node_status, n.deps_pending,
                       n.metadata->>'blocking_reason' AS blocking_reason,
                       n.step_key,
                       {absorbed_sql} AS absorbed,
                       s.id AS hold_id, s.signal_name, s.map_index AS hold_map_index,
                       s.expires_at AS hold_expires_at
                FROM runs r
                LEFT JOIN "{settings.schema_name}".jobs n
                  ON (n.metadata->>'flow_id')::uuid = r.id
                 AND n.metadata ? 'flow_id'
                 AND n.step_key <> '{FLOW_ROOT_STEP_KEY}'
                 AND {ordinary_sql}
                LEFT JOIN "{settings.schema_name}".wf_signals s
                  ON s.workflow_id = r.id AND s.status = 'held' AND s.node_key = n.step_key
                ORDER BY r.created_at DESC, r.id, n.id
                """,  # noqa: S608  # Why: only the identifier-validated schema and the constant root key interpolate; the limit is a bound parameter.
                limit,
            )
        except asyncpg.exceptions.UndefinedTableError:
            # The schema was never migrated — the named remedy, never a
            # traceback.
            remedy = _workflow_migration_command(settings, pg_provider_ref=pg_provider_ref)
            typer.echo(
                f"the schema {settings.schema_name!r} has no workflow tables yet — "
                f"the surface needs the migrations: run `{remedy}` against this "
                "database, then retry",
                err=True,
            )
            raise typer.Exit(code=1) from None

    by_run: dict[Any, dict[str, Any]] = {}
    for row in rows:
        entry = by_run.setdefault(
            row["id"],
            {
                "workflow": row["workflow"] or row["actor"],
                "root_status": row["root_status"],
                "created_at": row["created_at"],
                "nodes": [],
            },
        )
        if row["node_status"] is not None:
            hold = None
            if row["hold_id"] is not None:
                from taskq.workflows.api._hitl import HoldContext

                hold = HoldContext(
                    hold_id=str(row["hold_id"]),
                    run_id=str(row["id"]),
                    node_key=row["step_key"],
                    signal_name=row["signal_name"],
                    hold_epoch=0,
                    map_index=row["hold_map_index"],
                    call_id="",
                    payload={},
                    payload_schema=None,
                    reason=None,
                    created_at=None,
                    expires_at=row["hold_expires_at"],
                    status="held",
                )
            entry["nodes"].append(
                FlowNodeRow(
                    step_key="",
                    status=row["node_status"],
                    deps_pending=row["deps_pending"],
                    blocking_reason=row["blocking_reason"],
                    absorbed=row["absorbed"] or False,
                    hold=hold,
                )
            )
    list_rows = [
        FlowListRow(
            run_id=str(run_id),
            workflow=entry["workflow"],
            root_status=entry["root_status"],
            derived=derive_flow_status(entry["nodes"]),
            nodes_total=len(entry["nodes"]),
            created_at=entry["created_at"],
        )
        for run_id, entry in by_run.items()
    ]
    for line in format_flow_list(list_rows):
        typer.echo(line)


@flows_app.command("status")
def flows_status(
    run_id: Annotated[str, typer.Argument(help="The workflow run's id (UUID).")],
    app_ref: Annotated[
        str | None,
        typer.Option(
            "--app",
            help="The WorkflowApp module (module:attr) to check the run's "
            "nodes against — the current registry's graph; without it no "
            "versioning-drift line renders.",
        ),
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """What happened / where is it blocked / what happens next."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    asyncio.run(
        _flows_status(settings, run_id, app_ref=app_ref, pg_provider_ref=pg_credential_provider)
    )


async def _flows_status(
    settings: TaskQSettings,
    run_id: str,
    *,
    app_ref: str | None = None,
    pg_provider_ref: str | None = None,
) -> None:
    from taskq.workflows._cli import FlowNodeRow, FlowRunHoldRow, format_flow_status
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows.api._validate import WorkflowValidationError

    _flows_guard(settings)
    parsed = _parse_run_id(run_id)
    effective_provider_ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    wsql = WorkflowSql.build(settings.schema_name)
    async with cli_pg_connection(
        settings,
        pg_provider_ref=pg_provider_ref,
        close_label="flows-status",
        allow_pooled_fallback=True,
    ) as conn:
        root = await conn.fetchrow(
            f"SELECT status, actor, metadata->>'workflow' AS workflow, "  # noqa: S608  # Why: schema identifier-validated above.
            "cancel_requested_at, "
            "CASE WHEN jsonb_typeof(metadata->'run_reservations') = 'array' "
            "THEN ARRAY(SELECT jsonb_array_elements_text(metadata->'run_reservations')) "
            "END AS run_reservations "
            f"FROM \"{settings.schema_name}\".jobs WHERE id = $1 AND step_key = '__flow__'",
            parsed,
        )
        if root is None:
            typer.echo(f"no run {parsed} (source: jobs where step_key = '__flow__')", err=True)
            list_command = append_shell_option(
                "taskq flows list", PG_CREDENTIAL_PROVIDER_FLAG, effective_provider_ref
            )
            typer.echo(f"Action: {list_command} shows the recent runs.", err=True)
            raise typer.Exit(code=1)
        node_rows = await conn.fetch(wsql.workflow_nodes, parsed)
        # The 3am columns ride the engine query — WORKFLOW_NODES_SQL
        # selects started_at + the failed_parent stamp + the lease
        # face's columns at the source; one read per run, no CLI-owned
        # supplement fetch. The drift face's stamps ride the same read:
        # WORKFLOW_NODES_SQL carries j.code_version, so the drift face
        # derives from the node rows themselves (a run redeployed
        # mid-flight carries >1 distinct stamp on its rows — the rows
        # are the truth, one read).
        stamps = [
            (str(r["step_key"]), r["code_version"])
            for r in node_rows
            if r["code_version"] is not None
        ]
        held = await conn.fetch(
            f"SELECT id, node_key, signal_name, hold_epoch, map_index, payload, payload_schema, "  # noqa: S608  # Why: schema identifier-validated above.
            "created_at, expires_at FROM "
            f'"{settings.schema_name}".wf_signals '
            "WHERE workflow_id = $1 AND status = 'held'",
            parsed,
        )
        # The run's own seats are read ONLY for a run that adopted
        # run_reservations: an ordinary run's status pays no extra round trip.
        run_reservations = list(root["run_reservations"] or ())
        run_holds: list[Any] = []
        if run_reservations:
            run_holds = await conn.fetch(
                "SELECT bucket_name, slot_index, acquired_at FROM "  # noqa: S608  # Why: schema identifier-validated above.
                f'"{settings.schema_name}".reservation_slots '
                "WHERE job_id = $1 "
                "AND held_by_worker_id IS NULL AND lease_expires_at IS NULL "
                "ORDER BY bucket_name, slot_index",
                parsed,
            )

    holds_by_key = {row["node_key"]: row for row in held}
    nodes = [
        FlowNodeRow(
            step_key=row["step_key"],
            status=row["status"],
            deps_pending=row["deps_pending"],
            blocking_reason=row["blocking_reason"],
            absorbed=row["absorbed"],
            error_class=row["error_class"],
            error_message=row["error_message"],
            # the dataclass defaults (0 / 3) made every failed row report
            # "ladder headroom 3" — the read must carry the row's own counters.
            max_attempts=row["max_attempts"],
            attempt=row["attempt"],
            # the row id + started_at + the failed_parent stamp + the lease
            # face's columns.
            job_id=str(row["id"]),
            started_at=row["started_at"],
            map_index=row["map_index"],
            failed_parent=row["failed_parent"],
            failed_step=row["failed_step"],
            cancelled_parent=row["cancelled_parent"],
            cancelled_step=row["cancelled_step"],
            post_barrier=bool(row["post_barrier"]),
            post_barrier_keys=tuple(row["post_barrier_keys"] or ()),
            barrier_source=row["barrier_source"],
            barrier_step_keys=tuple(row["barrier_step_keys"] or ()),
            lock_expires_at=row["lock_expires_at"],
            last_heartbeat_at=row["last_heartbeat_at"],
            hold=(
                _held_context(run_id, holds_by_key[row["step_key"]])
                if row["step_key"] in holds_by_key
                else None
            ),
        )
        for row in node_rows
    ]
    # with --app, the run's node inventory is checked against the current
    # registry's compiled graph — a node the current code no longer declares
    # cannot make progress, and the status output flags the drift. Without
    # --app, no drift check runs (nothing to compare against).
    registry_node_keys: list[str] | None = None
    if app_ref is not None and root["workflow"]:
        app_obj = _load_flows_app(app_ref)
        try:
            compiled = app_obj.get(str(root["workflow"]))
        except KeyError:
            typer.echo(
                f"versioning drift: the run's workflow {str(root['workflow'])!r} "
                "is not declared on this app at all (the --app module predates "
                "or postdates the run — every node of this run is stranded on "
                "THIS app; pass the module that declares the run's workflow, "
                "or cancel + re-run)",
                err=True,
            )
            compiled = None
        except WorkflowValidationError as exc:
            typer.echo(
                f"the run's workflow {str(root['workflow'])!r} does not validate on "
                f"this app — {exc} (fix the definition and redeploy; the drift "
                "check cannot run on an invalid graph)",
                err=True,
            )
            compiled = None
        if compiled is not None:
            registry_node_keys = list(compiled.nodes)
    for line in format_flow_status(
        run_id=run_id,
        workflow=root["workflow"] or root["actor"],
        root_status=root["status"],
        nodes=nodes,
        cancel_in_flight=root["cancel_requested_at"] is not None,
        registry_node_keys=registry_node_keys,
        # the run's own rows' stamps — one coherent drift section with the
        # stranded face above.
        code_version_stamps=stamps,
        # the run's strict-exclusion declaration and its live seats (empty for
        # every run that declared none, which then renders no section at all).
        run_reservations=run_reservations,
        run_holds=[
            FlowRunHoldRow(
                bucket_name=row["bucket_name"],
                slot_index=int(row["slot_index"]),
                acquired_at=row["acquired_at"],
            )
            for row in run_holds
        ],
        pg_provider_ref=effective_provider_ref,
    ):
        typer.echo(line)


def _held_context(run_id: str, signal_row: Any) -> Any:
    """The held node's context from the JOINED signal row (the status
    read is one round trip; the context's fields are the HoldContext
    contract's — the payload's reason/tool/args ride the row)."""
    from taskq.workflows.api._hitl import HoldContext

    payload: object = signal_row["payload"]
    if isinstance(payload, str):
        payload = json_loads(payload)
    # The row's jsonb decodes to a json dict; the reason/tool/args keys
    # ride inside it until the deliver overwrites the payload (the hold
    # deliver-no-drop shape).
    doc = cast(dict[str, object], payload) if isinstance(payload, dict) else {}
    raw_reason = doc.get("reason")
    reason = raw_reason if isinstance(raw_reason, str) else None
    return HoldContext(
        hold_id=str(signal_row["id"]),
        run_id=run_id,
        node_key=signal_row["node_key"],
        signal_name=signal_row["signal_name"],
        hold_epoch=signal_row["hold_epoch"],
        map_index=signal_row["map_index"],
        call_id="",
        payload=payload,
        payload_schema=signal_row["payload_schema"],
        reason=reason,
        created_at=signal_row["created_at"],
        expires_at=signal_row["expires_at"],
        status="held",
    )


@flows_app.command("holds")
def flows_holds(
    run_id: Annotated[str, typer.Argument(help="The workflow run's id (UUID).")],
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """What is this run waiting on (the pending HITL holds)."""
    from taskq.workflows._cli import format_holds
    from taskq.workflows.api._hitl import HitlClient

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    parsed = _parse_run_id(run_id)
    effective_provider_ref = resolve_provider_ref(
        pg_credential_provider, settings.pg_credential_provider
    )

    async def run() -> None:
        async with _flows_pool(
            settings,
            pg_provider_ref=pg_credential_provider,
            allow_pooled_fallback=True,
        ) as pool:
            try:
                holds = await HitlClient(pool, schema=settings.schema_name).list(str(parsed))
            except asyncpg.exceptions.UndefinedTableError:
                # The schema never grew the workflow tables — the named remedy,
                # never the traceback.
                remedy = _workflow_migration_command(
                    settings, pg_provider_ref=pg_credential_provider
                )
                typer.echo(
                    f"the schema {settings.schema_name!r} has no wf_signals table yet — "
                    f"the holds surface needs the migrations: run `{remedy}` "
                    "against this database, then retry",
                    err=True,
                )
                raise typer.Exit(code=1) from None
            for line in format_holds(holds, run_id=run_id, pg_provider_ref=effective_provider_ref):
                typer.echo(line)

    asyncio.run(run())


def _load_flows_app(app_ref: str) -> Any:
    """The typed door's source: the operator's WorkflowApp module
    (``--app myapp.workflows:app``), loaded through the shared
    ``module:attr`` resolver."""
    app_obj = _import_ref(app_ref, example="myapp.workflows:app")
    if not hasattr(app_obj, "get"):
        typer.echo(
            f"--app must name a WorkflowApp (a module:attr whose object has "
            f"`.get(workflow)`); {app_ref} does not",
            err=True,
        )
        raise typer.Exit(code=1)
    return app_obj


def _validate_through_gate(
    app_obj: Any,
    workflow: str,
    node_key: str,
    signal_name: str,
    payload: dict[str, object],
) -> dict[str, object]:
    """the TYPED DOOR (the bound gates; the send
    boundary): the shell's JSON payload re-validates against the gate's
    declared models before any row moves. A wrong payload answers the
    NAMED pydantic error and nothing is delivered — no untyped deliver
    surface ships. The validation core is the shared
    ``validate_gate_payload`` (the admin's twin body); the resolution
    and the refusal rendering are this surface's own."""
    from taskq.workflows._cli import gate_models_for, validate_gate_payload
    from taskq.workflows.api._validate import WorkflowValidationError

    try:
        models = gate_models_for(app_obj, workflow, node_key)
    except KeyError as exc:
        # the stale-deploy world — the run's workflow is not declared on this
        # app (the --app module predates the run, or the node key does not
        # exist on the declared workflow). The admin's twin catches KeyError;
        # the CLI's contract is the same: the named error + exit 1, never a
        # rich traceback.
        typer.echo(
            f"{exc.args[0] if exc.args else exc!r} — the typed door cannot "
            f"validate signal {signal_name!r} against this app; pass the "
            "--app module that declares the run's workflow (the stale-"
            "deploy shape: the app moved since the run started)",
            err=True,
        )
        raise typer.Exit(code=1) from None
    except WorkflowValidationError as exc:
        # The registration door's CLI face: app.get() validates, so an
        # invalid graph's compile error surfaces here; render the door's
        # own validation report rather than a rich traceback. The report
        # names the rule and the fix; the operator's terminal carries
        # it, exit 1.
        typer.echo(
            f"the run's workflow {workflow!r} does not validate on this "
            f"app — {exc} (fix the definition and redeploy; the typed "
            "door cannot resolve its gates on an invalid graph)",
            err=True,
        )
        raise typer.Exit(code=1) from None
    if not models:
        typer.echo(
            f"node {node_key!r} of workflow {workflow!r} declares no gate — "
            f"signal {signal_name!r} cannot be delivered through it",
            err=True,
        )
        raise typer.Exit(code=1)
        # fallback_all=False. the gates resolved for the named workflow; no
    # candidate naming the signal is the shapes-cannot-match refusal, never a
    # validate-everything fallback.
    dumped, refusal = validate_gate_payload(models, signal_name, payload, fallback_all=False)
    if dumped is None:
        assert refusal is not None  # the shared core always states its reason
        typer.echo(refusal, err=True)
        raise typer.Exit(code=1)
    return dumped


async def _workflow_name_of(
    pool: asyncpg.Pool,
    schema: str,
    run_id: UUID,
    *,
    pg_provider_ref: str | None = None,
) -> tuple[str, str, str]:
    """The run's (workflow name, node_key-source, root status) — the
    minimal root read the write verbs need to address the typed door."""
    root = await pool.fetchval(
        f"SELECT COALESCE(metadata->>'workflow', actor) FROM \"{schema}\".jobs "  # noqa: S608  # Why: schema identifier-validated by the caller's guard.
        "WHERE id = $1 AND step_key = '__flow__'",
        run_id,
    )
    if root is None:
        typer.echo(f"no run {run_id} (source: jobs where step_key = '__flow__')", err=True)
        list_command = append_shell_option(
            "taskq flows list", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
        )
        typer.echo(f"Action: {list_command} shows the recent runs.", err=True)
        raise typer.Exit(code=1)
    return str(root), "", ""


@flows_app.command("signal")
def flows_signal(
    run_id: Annotated[str, typer.Argument(help="The workflow run's id (UUID).")],
    node: Annotated[str, typer.Argument(help="The node key that holds.")],
    payload: Annotated[str, typer.Argument(help="The payload, as a JSON object.")],
    app_ref: Annotated[
        str,
        typer.Option(
            "--app",
            help="Module:attr reference to the WorkflowApp (e.g. myapp.workflows:app) — "
            "the bound gates' source; the payload validates through them.",
        ),
    ],
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why — recorded on the audit row.")
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Deliver a typed signal to a held node (by run + node)."""
    from taskq.workflows._cli import parse_decision

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    parsed = _parse_run_id(run_id)
    try:
        decision = parse_decision(payload)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    app_obj = _load_flows_app(app_ref)
    asyncio.run(
        _flows_signal(
            settings,
            parsed,
            node,
            decision,
            app_obj,
            reason,
            pg_provider_ref=pg_credential_provider,
        )
    )


async def _flows_signal(
    settings: TaskQSettings,
    run_id: UUID,
    node: str,
    decision: dict[str, object],
    app_obj: Any,
    reason: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    from taskq.workflows.api._hitl import HitlClient

    effective_provider_ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    async with _flows_pool(settings, pg_provider_ref=pg_provider_ref) as pool:
        client = HitlClient(pool, schema=settings.schema_name)
        held = [h for h in await client.list(str(run_id)) if h.node_key == node]
        if not held:
            typer.echo(
                f"node {node!r} of run {run_id} holds nothing "
                "(source: wf_signals rows with status = 'held')",
                err=True,
            )
            holds_command = append_shell_option(
                f"taskq flows holds {run_id}",
                PG_CREDENTIAL_PROVIDER_FLAG,
                effective_provider_ref,
            )
            typer.echo(f"Action: {holds_command} shows what IS pending.", err=True)
            raise typer.Exit(code=1)
        if len(held) > 1:
            resolve_command = append_shell_option(
                "taskq flows resolve <hold_id> <decision>",
                PG_CREDENTIAL_PROVIDER_FLAG,
                effective_provider_ref,
            )
            typer.echo(
                f"node {node!r} holds {len(held)} signals "
                f"({', '.join(h.signal_name for h in held)}) — address one BY ID: "
                f"{resolve_command}",
                err=True,
            )
            raise typer.Exit(code=1)
        hold = held[0]
        workflow = (
            await _workflow_name_of(
                pool,
                settings.schema_name,
                run_id,
                pg_provider_ref=effective_provider_ref,
            )
        )[0]
        validated = _validate_through_gate(app_obj, workflow, node, hold.signal_name, decision)
        result = await client.resolve(
            hold.hold_id, validated, reason=reason, principal=_cli_principal()
        )
        _echo_delivery(result, hold.hold_id)


def _echo_delivery(result: Any, hold_id: str) -> None:
    """The DeliveryResult's one rendering (the exit-code contract:
    delivered → 0, no-op → 0 with the note, refused → 1)."""
    from taskq.workflows.api._hitl import DeliveryResult

    assert isinstance(result, DeliveryResult)
    if result.status == "delivered":
        typer.echo(f"delivered: hold {hold_id} — the node resumes on its next drive")
    elif result.status == "no-op":
        typer.echo(f"no-op: hold {hold_id} — {result.reason}")
    else:
        typer.echo(f"refused: {result.reason}", err=True)
        raise typer.Exit(code=1)


def _echo_abandon(result: Any, hold_id: str) -> None:
    """The abandon's DeliveryResult rendering (the same exit-code
    contract the resolve verb keeps: delivered → 0, no-op → 0 with the
    note, refused → 1) — the delivered arm's own line: the wait fails
    closed on its next drive, the body sees ``Expired``."""
    from taskq.workflows.api._hitl import DeliveryResult

    assert isinstance(result, DeliveryResult)
    if result.status == "delivered":
        typer.echo(
            f"abandoned: hold {hold_id} — the wait fails closed on its next "
            "drive (the body sees Expired)"
        )
    elif result.status == "no-op":
        typer.echo(f"no-op: hold {hold_id} — {result.reason}")
    else:
        typer.echo(f"refused: {result.reason}", err=True)
        raise typer.Exit(code=1)


@flows_app.command("resolve")
def flows_resolve(
    hold_id: Annotated[str, typer.Argument(help="The hold's id (the reply handle).")],
    decision: Annotated[str, typer.Argument(help="The decision, as a JSON object.")],
    app_ref: Annotated[
        str,
        typer.Option(
            "--app",
            help="Module:attr reference to the WorkflowApp (e.g. myapp.workflows:app) — "
            "the bound gates' source; the decision validates through them.",
        ),
    ],
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why — recorded on the audit row.")
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Reply to a hold BY ID (the reply handle every surface shows)."""
    from taskq.workflows._cli import parse_decision

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    try:
        parsed = UUID(hold_id)
    except ValueError:
        typer.echo(f"invalid hold id (expected a UUID): {hold_id!r}", err=True)
        raise typer.Exit(code=1) from None
    try:
        decision_dict = parse_decision(decision)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    app_obj = _load_flows_app(app_ref)
    asyncio.run(
        _flows_resolve(
            settings,
            parsed,
            decision_dict,
            app_obj,
            reason,
            pg_provider_ref=pg_credential_provider,
        )
    )


@contextlib.contextmanager
def _handle_flows_write_race(
    subject: str, action: str, *, include_status_hint: bool = True
) -> Generator[None]:
    """Translate PostgreSQL deadlock/serialization errors into an actionable CLI exit."""
    try:
        yield
    except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
        hint = " (or `taskq flows status`)" if include_status_hint else ""
        typer.echo(
            f"{subject}'s writers raced and PG resolved the "
            f"deadlock in another writer's favour — {action} by the winner; "
            f"re-run this verb{hint} to see the settled state",
            err=True,
        )
        raise typer.Exit(code=1) from None


async def _flows_resolve(
    settings: TaskQSettings,
    hold_id: UUID,
    decision: dict[str, object],
    app_obj: Any,
    reason: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    from taskq.workflows.api._hitl import HitlClient

    effective_provider_ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    async with _flows_pool(settings, pg_provider_ref=pg_provider_ref) as pool:
        client = HitlClient(pool, schema=settings.schema_name)
        hold = await client.get(str(hold_id))
        if hold is None:
            typer.echo(
                f"no hold {hold_id} (source: wf_signals by id) — the reply handle is "
                "on every surface that shows the hold",
                err=True,
            )
            raise typer.Exit(code=1)
        root_name = (
            await _workflow_name_of(
                pool,
                settings.schema_name,
                UUID(hold.run_id),
                pg_provider_ref=effective_provider_ref,
            )
        )[0]
        validated = _validate_through_gate(
            app_obj, root_name, hold.node_key, hold.signal_name, decision
        )
        with _handle_flows_write_race(
            f"the hold {hold_id}", "the hold is being resolved OR the run cancelled"
        ):
            result = await client.resolve(
                str(hold_id), validated, reason=reason, principal=_cli_principal()
            )
        _echo_delivery(result, str(hold_id))


@flows_app.command("abandon")
def flows_abandon(
    hold_id: Annotated[str, typer.Argument(help="The hold's id (the reply handle).")],
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why — recorded on the audit row.")
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Abandon a hold by id (the operator door: the wait fails closed on
    its next drive — the body sees ``Expired``). Timer holds refuse: the
    clock is their only resolver."""
    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    try:
        parsed = UUID(hold_id)
    except ValueError:
        typer.echo(f"invalid hold id (expected a UUID): {hold_id!r}", err=True)
        raise typer.Exit(code=1) from None
    asyncio.run(_flows_abandon(settings, parsed, reason, pg_provider_ref=pg_credential_provider))


async def _flows_abandon(
    settings: TaskQSettings,
    hold_id: UUID,
    reason: str | None,
    *,
    pg_provider_ref: str | None = None,
) -> None:
    from taskq.workflows.api._hitl import HitlClient

    async with _flows_pool(settings, pg_provider_ref=pg_provider_ref) as pool:
        client = HitlClient(pool, schema=settings.schema_name)
        with _handle_flows_write_race(
            f"the hold {hold_id}", "the hold is being abandoned OR resolved/cancelled"
        ):
            result = await client.abandon(str(hold_id), reason=reason, principal=_cli_principal())
        _echo_abandon(result, str(hold_id))


@flows_app.command("cancel")
def flows_cancel(
    run_id: Annotated[str, typer.Argument(help="The workflow run's id (UUID).")],
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why — recorded on the audit row.")
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Stop a workflow run (the engine's cancel cascade)."""
    from taskq.workflows import cancel_workflow_run

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    parsed = _parse_run_id(run_id)

    async def run() -> None:
        try:
            async with _flows_pool(settings, pg_provider_ref=pg_credential_provider) as pool:
                # Distinguish a nonexistent run id from an already-terminal run:
                # return rc=1 (matching `flows status`) instead of a silent rc=0 no-op.
                async with pool.acquire(timeout=settings.admin_acquire_timeout) as conn:
                    exists = await conn.fetchval(
                        f'SELECT 1 FROM "{settings.schema_name}".jobs '  # noqa: S608  # Why: schema identifier-validated above.
                        "WHERE id = $1 AND step_key = '__flow__'",
                        parsed,
                    )
                if exists is None:
                    typer.echo(
                        f"no run {parsed} (source: jobs where step_key = '__flow__') — "
                        "nothing to cancel",
                        err=True,
                    )
                    raise typer.Exit(code=1)
                with _handle_flows_write_race(
                    f"the run {parsed}",
                    "the run is being cancelled OR resolved",
                    include_status_hint=False,
                ):
                    stopped = await cancel_workflow_run(
                        pool,
                        schema=settings.schema_name,
                        flow_id=JobId(parsed),
                        reason=reason,
                        principal=_cli_principal(),
                        acquire_timeout=settings.admin_acquire_timeout,
                    )
        except TimeoutError:
            typer.echo(
                f"timed out waiting for a database connection or query "
                f"(TASKQ_ADMIN_ACQUIRE_TIMEOUT={settings.admin_acquire_timeout:g}s)",
                err=True,
            )
            raise typer.Exit(code=1) from None
        if stopped:
            typer.echo(
                f"cancelled: run {parsed} (the cascade landed; "
                f"{stopped - 1} held signal(s) resolved)"
            )
        else:
            typer.echo(f"no-op: run {parsed} is already terminal — nothing cancelled")

    asyncio.run(run())


@flows_app.command("retry")
def flows_retry(
    run_id: Annotated[str, typer.Argument(help="The workflow run's id (UUID).")],
    node: Annotated[str, typer.Argument(help="The node key to re-run.")],
    reason: Annotated[
        str | None, typer.Option("--reason", help="Why — recorded on the audit row.")
    ] = None,
    pg_credential_provider: PgCredentialProviderOption = None,
) -> None:
    """Re-run a failed node and re-open its blocked closure."""
    from taskq.workflows import retry_workflow_node

    settings = load_cli_settings(TaskQSettings, pg_provider_ref=pg_credential_provider)
    _flows_guard(settings)
    parsed = _parse_run_id(run_id)

    async def run() -> None:
        from taskq.workflows import WorkflowRunError

        with _handle_flows_write_race(
            f"the run {parsed}", "the node is being re-opened OR the run cancelled"
        ):
            try:
                async with _flows_pool(settings, pg_provider_ref=pg_credential_provider) as pool:
                    reopened = await retry_workflow_node(
                        pool,
                        schema=settings.schema_name,
                        flow_id=JobId(parsed),
                        node_key=node,
                        reason=reason,
                        principal=_cli_principal(),
                        acquire_timeout=settings.admin_acquire_timeout,
                    )
            except WorkflowRunError as exc:
                typer.echo(str(exc), err=True)
                raise typer.Exit(code=1) from None
            except TimeoutError:
                typer.echo(
                    f"timed out waiting for a database connection or query "
                    f"(TASKQ_ADMIN_ACQUIRE_TIMEOUT={settings.admin_acquire_timeout:g}s)",
                    err=True,
                )
                raise typer.Exit(code=1) from None
        if reopened:
            typer.echo(
                f"re-opened {reopened} row(s): node {node!r} re-pends, its blocked "
                "closure clears — the run resumes on its next drive"
            )
        else:
            typer.echo(
                f"nothing re-opened: node {node!r} is not a re-armable "
                f"terminal ('failed' is the only status this verb re-opens — a "
                "succeeded/cancelled/crashed/abandoned or still-live row is "
                f"left as it is), unknown to run {parsed}, or is the run's own "
                "root — the root key "
                "'__flow__' is refused; re-run the flow instead of the root node",
                err=True,
            )
            status_command = _command_with_pg_provider(
                f"taskq flows status {parsed}", settings, pg_credential_provider
            )
            typer.echo(f"Action: {status_command} shows the node's current state.", err=True)
            raise typer.Exit(code=1)

    asyncio.run(run())


if __name__ == "__main__":
    main()

"""Workgroup supervisor, spawns and manages multiple TaskQ worker processes.

A workgroup is a single-process orchestrator that manages N child ``taskq worker``
subprocesses, each with potentially different queues, poll intervals, concurrency
caps, etc.  The supervisor restarts children that crash, optionally health-checks
them via the database, and cleanly propagates shutdown signals.

Config format (TOML)::

    actors = "myapp.actors:registry"

    [defaults]
    poll_interval = 1.0
    max_concurrency = 4

    [supervisor]
    shutdown_grace = 100.0
    backoff_initial = 0.5
    backoff_max = 30.0
    backoff_factor = 2.0
    burst_limit = 10
    burst_window = 60.0

    [[workers]]
    name = "api"
    queues = ["default"]
    max_concurrency = 8
    poll_interval = 0.5
    pg_credential_provider = "infra.identity:pg_credentials"
    redis_credential_provider = "infra.identity:redis_credentials"
    di_registry = "myapp.di:build_registry"

    [workers.health]
    enabled = true
    check_interval = 15
    stale_after = 60
    startup_grace = 15.0
    consecutive_failure_limit = 3

A ``pg_credential_provider`` (or ``redis_credential_provider``) set at the
``[defaults]`` level applies to every worker that does not override it. A
worker can deliberately opt back into static credentials with
``"taskq.auth:USE_STATIC_CREDENTIALS"``; another per-worker ref replaces
the default for that worker alone. ``di_registry`` resolves the same way, and
``"taskq.di:NO_DI_REGISTRY"`` deliberately gives that worker no application
providers at all.

``[supervisor].health_pg_credential_provider`` authenticates the
supervisor's own health-check pool; unset, it follows
``TASKQ_PG_CREDENTIAL_PROVIDER`` like the workers do, and
``"taskq.auth:USE_STATIC_CREDENTIALS"`` deliberately keeps that pool on the
static DSN of a split endpoint.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import os
import re
import signal
import sys
import time
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from dataclasses import fields as dataclass_fields
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, TypeGuard, cast
from uuid import UUID

import asyncpg
import structlog

from taskq._close import registry_has_isolated_actors
from taskq._ids import new_uuid
from taskq._json import dumps_str
from taskq._reaper import cancel_and_reap_tasks, reap_cancelled_child
from taskq._refs import RefResolutionError, validate_ref_syntax
from taskq._shield import shield_until_complete
from taskq.constants import (
    _IDENT_RE as _SCHEMA_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining; same pattern as run.py.
)
from taskq.constants import (
    require_schema,
)
from taskq.obs import get_logger
from taskq.obs._exporter import neutralize_prometheus_pull_env
from taskq.queue_capacity import QueueCapacityPolicy, validate_queue_int_mapping
from taskq.worker._supervisor_health_pool import (
    SupervisorHealthPool,
    open_supervisor_health_pool,
)
from taskq.worker._workgroup_health import (
    ResolvedSupervisorHealthConfig,
    WorkgroupHealthServer,
    WorkgroupStartupError,
    resolve_supervisor_health_config,
    validate_optional_port,
    validate_worker_metrics_ports,
)

if TYPE_CHECKING:
    from taskq._di.scope import Scope
    from taskq.actor import ActorRef
    from taskq.settings import WorkerSettings

__all__ = [
    "DEFAULT_SHUTDOWN_GRACE_SECS",
    "ResolvedWorkgroupRuntime",
    "SupervisorConfig",
    "WorkerHealthConfig",
    "WorkerSpec",
    "WorkgroupConfig",
    "WorkgroupStartupError",
    "load_workgroup_config",
    "resolve_workgroup_runtime",
    "run_forever",
    "validate_worker_di_registries",
    "worst_case_shutdown_seconds",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_STREAM_LIMIT: int = 1 << 20
"""Default per-line buffer for a child's stdout/stderr (1 MiB).

Per-worker override: ``WorkerSpec.stream_limit``. A line longer than this
is truncated and reported (see :func:`_read_line`), never fatal.
"""

_HEALTH_QUERY_TIMEOUT_SECS: float = 2.0
"""Client-side deadline on the health-check query itself.

Why a bound: the pool acquire beside it is already bounded (2.0 s), but
the query was not, a server that accepts the query and never answers
parked the health loop inside the child's ``restart_lock``, and because
the liveness monitor and the shutdown path acquire the same locks
sequentially, one black-holed query froze restart scheduling for every
child and wedged the supervisor's SIGTERM forwarding, bounded only by
TCP keepalives (minutes).

Why client-side rather than a session ``statement_timeout``: the batch
paths bind theirs with ``SET LOCAL`` inside a transaction
(taskq.backend._sweeps), a scope an autocommit pool check does not
have, and capture/restore on a pooled session adds round trips that can
themselves hang. Why 2.0: consistent with the neighboring pool-acquire
bound, the query is an indexed LIMIT-1 lookup, so 2.0 s is already
generous. A timeout is a client-side deadline, transient per
``taskq.worker._transient``, so it lands in the existing
``consecutive_failure_limit`` accounting, which errs on the healthy
side for exactly the DB-outage case where killing children would be
wrong.
"""


# ── Child health socket path ──────────────────────────────────────────────


def _health_socket_path(name: str, instance_id: UUID) -> str:
    """The child worker's mandatory health socket path.

    The single construction of the path: both the spawn command line and
    the config validator's worker-name budget derive from it, so the
    budget and the built path cannot drift apart.
    """
    return f"/tmp/taskq_health_{name}_{instance_id}.sock"  # noqa: S108  # Why: workgroup-child socket files live in /tmp, the shortest prefix that keeps the full path inside every platform's AF_UNIX budget; handed to the child via --health-socket-path.


_SUN_PATH_BUDGET: int = 104 - 1
"""Usable ``sockaddr_un.sun_path`` chars on the tightest supported
platform (macOS/BSD: 104 bytes including the NUL terminator). Budgeted
for the tightest platform rather than the local one, a config authored
on a Linux host (107 usable chars) must still bind on a macOS deploy."""


_WORKER_NAME_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9._-]+")
"""Allowed single-segment characters for ``WorkerSpec.name`` so
:func:`_health_socket_path` stays a safe filename directly inside ``/tmp``
and ASCII byte length equals character length."""


_MAX_WORKER_NAME_LEN: int = _SUN_PATH_BUDGET - len(_health_socket_path("", UUID(int=0)))
"""Longest worker name whose health socket path still binds on every
supported platform. With the name empty the path is exactly its fixed
overhead, prefix, separator, instance-id uuid, suffix, so the name
budget is the platform budget minus that overhead, derived from the real
construction rather than restated beside it."""


# ── Config model ──────────────────────────────────────────────────────────

DEFAULT_SHUTDOWN_GRACE_SECS: float = 100.0
"""Default for ``[supervisor].shutdown_grace``, the supervisor's
SIGTERM-to-SIGKILL window for its children.

Why 100.0: the window must cover a child's modelled worst-case clean
exit, ``WorkerSettings.worst_case_shutdown_seconds`` = cancellation
grace (30s) + cleanup grace (10s) + the bounded-close teardown tail
(8 sequential closes x 5s + 2s publish drain = 42s) + the rate-limit
cancellation-cleanup tail (5s) = 87s (91s when hosting
``@actor(isolate=True)`` actors at the default 2s kill grace), plus
margin for loop jitter and the shutdown watchdog's non-instantaneous
deadline trip (the dump interval and bounded metrics flush land inside
the tail, but the tail is a model, not a bound the supervisor enforces).
The old 30.0 default sat below even the children's 40s release floor
(cancellation + cleanup graces): the supervisor SIGKILLed children
before a held release could land, and every interrupted job rode the
lease-expiry crash path instead. Operators who want the tighter,
release-floor-only window can still set it explicitly; the startup
warning names the numbers rather than refusing.
"""


@dataclass(slots=True)
class SupervisorConfig:
    """Global supervisor behaviour tunables."""

    shutdown_grace: float = (
        DEFAULT_SHUTDOWN_GRACE_SECS  # seconds to wait for children during shutdown
    )
    backoff_initial: float = 0.5  # first restart delay (seconds)
    backoff_max: float = 30.0  # ceiling on restart delay
    backoff_factor: float = 2.0  # multiplier per successive crash
    burst_limit: int = 10  # max restarts within burst_window before giving up
    burst_window: float = 60.0  # rolling window for burst counting (seconds)
    health_pg_dsn: str | None = (
        None  # override PG DSN for health checks (falls back to TASKQ_PG_DSN_DIRECT)
    )
    health_pg_schema: str | None = (
        None  # override PG schema for health checks (falls back to TASKQ_SCHEMA_NAME)
    )
    health_pg_direct_tls: bool | None = (
        None  # explicit health_pg_dsn override; unset follows TASKQ_PG_DIRECT_TLS
    )
    health_pg_credential_provider: str | None = (
        None  # module:attr auth for the health pool; unset follows TASKQ_PG_CREDENTIAL_PROVIDER
    )
    health_port: int | None = (
        None  # TCP port for supervisor aggregate /live & /ready (0..65535; 0 = ephemeral)
    )
    health_host: str | None = (
        None  # Bind address for supervisor aggregate TCP health listener; unset follows TASKQ_HEALTH_HOST
    )


@dataclass(slots=True)
class WorkerHealthConfig:
    """Per-worker health-check configuration.

    The freshness verdict is server-side and exclusive at the boundary:
    a worker whose server-measured age equals ``stale_after`` exactly is
    already stale (the predicate is ``last_seen_at > now() - stale_after``,
    strict ``>``).
    """

    enabled: bool = False
    check_interval: float = 15.0  # seconds between DB checks
    stale_after: float = 60.0  # seconds before a worker is considered hung
    startup_grace: float = 15.0  # grace period after spawn before first health check
    consecutive_failure_limit: int = 3  # consecutive DB query failures before declaring dead


@dataclass(slots=True)
class WorkerSpec:
    """Configuration for a single worker process managed by the workgroup."""

    name: str
    queues: list[str]
    poll_interval: float = 1.0
    max_concurrency: int = 8
    worker_group: str = "default"
    force_update_actor_config: bool = False
    pg_credential_provider: str | None = None  # module:attr, forwarded to the child CLI
    stream_limit: int = _STREAM_LIMIT  # per-line stdout/stderr buffer (bytes)
    health: WorkerHealthConfig = field(default_factory=WorkerHealthConfig)
    redis_credential_provider: str | None = None  # module:attr, forwarded to the child CLI
    metrics_port: int | None = None  # per-worker Prometheus scrape port (1..65535; never inherited)
    queue_concurrency_reserved: dict[str, int] = field(default_factory=dict[str, int])
    queue_concurrency_weights: dict[str, int] = field(default_factory=dict[str, int])
    di_registry: str | None = None  # module:attr DI registry, forwarded to the child CLI

    def cli_args(self) -> list[str]:
        """Build the CLI argument list for this worker."""
        args: list[str] = []
        for q in self.queues:
            args.extend(["--queues", q])
        args.extend(["--poll-interval", str(self.poll_interval)])
        args.extend(["--max-concurrency", str(self.max_concurrency)])
        args.extend(["--worker-group", self.worker_group])
        if self.force_update_actor_config:
            args.append("--force-update-actor-config")
        if self.pg_credential_provider is not None:
            args.extend(["--pg-credential-provider", self.pg_credential_provider])
        if self.redis_credential_provider is not None:
            args.extend(["--redis-credential-provider", self.redis_credential_provider])
        # Forwarded verbatim (including taskq.di:NO_DI_REGISTRY) so a worker's
        # own choice overrides both [defaults] and any ambient TASKQ_DI_REGISTRY
        # the child inherits.
        if self.di_registry is not None:
            args.extend(["--di-registry", self.di_registry])
        if self.metrics_port is not None:
            args.extend(["--metrics-port", str(self.metrics_port)])
        else:
            args.append("--no-metrics-tcp")
        # Always forward both JSON maps (including '{}') so ambient
        # TASKQ_QUEUE_CONCURRENCY_* env vars in the supervisor's environment
        # cannot silently inject an unvalidated capacity policy into a child.
        args.extend(
            [
                "--queue-concurrency-reserved",
                dumps_str(self.queue_concurrency_reserved, sort_keys=True),
                "--queue-concurrency-weights",
                dumps_str(self.queue_concurrency_weights, sort_keys=True),
            ]
        )
        return args


#: Accepted TOML keys per table, derived from the dataclasses that own each
#: table so a field added to a config dataclass is accepted in TOML the same
#: day. The top-level set stays explicit: it is the TOML surface, not the
#: ``WorkgroupConfig`` dataclass surface (which carries internal fields like
#: ``unknown_config_keys`` no TOML file may name).
_SUPERVISOR_TABLE_KEYS: frozenset[str] = frozenset(
    f.name for f in dataclass_fields(SupervisorConfig)
)
_WORKER_TABLE_KEYS: frozenset[str] = frozenset(f.name for f in dataclass_fields(WorkerSpec))
_WORKER_HEALTH_TABLE_KEYS: frozenset[str] = frozenset(
    f.name for f in dataclass_fields(WorkerHealthConfig)
)
#: Worker-only keys that cannot be inherited via ``[defaults]``: the worker's
#: unique identity (``name``), its nested table (``health``), and unique
#: per-worker scrape ports (``metrics_port``).
_NON_INHERITABLE_DEFAULTS_KEYS: frozenset[str] = frozenset({"name", "health", "metrics_port"})
#: ``[defaults]`` holds the inheritable ``WorkerSpec`` fields.
_DEFAULTS_TABLE_KEYS: frozenset[str] = _WORKER_TABLE_KEYS - _NON_INHERITABLE_DEFAULTS_KEYS
_TOP_LEVEL_TABLE_KEYS: frozenset[str] = frozenset({"actors", "defaults", "supervisor", "workers"})


def _collect_unknown_keys(
    found: list[tuple[str, tuple[str, ...]]],
    table: Mapping[str, Any],
    accepted: frozenset[str],
    section: str,
) -> None:
    """Record *table*'s keys outside *accepted*, under *section*.

    The accepted set and the section label are named per call site so a
    warning names exactly where a typo lives (``worker['api'].health``),
    not just that one exists somewhere in the file.
    """
    unknown = tuple(sorted(key for key in table if key not in accepted))
    if unknown:
        found.append((section, unknown))


@dataclass(slots=True)
class WorkgroupConfig:
    """Top-level workgroup configuration loaded from TOML.

    ``unknown_config_keys`` carries what :meth:`from_toml` detected but did
    not recognise: one ``(section, keys)`` pair per table with unknown keys,
    so a consumer that owns a readable surface (``workgroup validate``)
    can surface them without re-parsing the file. Empty for a
    hand-constructed config, and loading stays non-breaking - unknown keys
    warn, they never refuse.
    """

    actors: str
    supervisor: SupervisorConfig = field(default_factory=SupervisorConfig)
    workers: list[WorkerSpec] = field(default_factory=list[WorkerSpec])
    defaults: dict[str, Any] = field(default_factory=dict[str, Any])
    unknown_config_keys: tuple[tuple[str, tuple[str, ...]], ...] = ()
    non_inheritable_defaults_keys: tuple[str, ...] = ()
    has_isolated_actors: bool = False

    @classmethod
    def from_toml(cls, path: Path) -> WorkgroupConfig:
        """Load and validate the workgroup TOML configuration.

        Unknown keys are a warning, never a refusal: a config written for a
        newer TaskQ must still start, and a typo'd key (``check_intervl``)
        must not vanish silently when it reads as configured. The warning
        names the table and its unknown key(s) so the operator can find the
        typo, and :attr:`unknown_config_keys` carries the same entries for
        ``workgroup validate`` to print. Known worker-only keys placed under
        ``[defaults]`` (``name``, ``health``, ``metrics_port``) emit a
        dedicated non-inheritable warning and populate
        :attr:`non_inheritable_defaults_keys`.
        """
        raw: dict[str, Any] = tomllib.loads(path.read_text())
        unknown_keys: list[tuple[str, tuple[str, ...]]] = []

        actors: Any = raw.get("actors")
        if not actors or not isinstance(actors, str):
            raise ValueError("workgroup config must define 'actors' (str)")
        if ":" not in actors:
            raise ValueError(f"actors must be module:attr syntax, got {actors!r}")
        _collect_unknown_keys(unknown_keys, raw, _TOP_LEVEL_TABLE_KEYS, "top-level")

        defaults: dict[str, Any] = dict(raw.get("defaults", {}))
        non_inheritable_defaults = tuple(
            sorted(key for key in defaults if key in _NON_INHERITABLE_DEFAULTS_KEYS)
        )
        _collect_unknown_keys(
            unknown_keys,
            defaults,
            _DEFAULTS_TABLE_KEYS | _NON_INHERITABLE_DEFAULTS_KEYS,
            "defaults",
        )
        default_reserved = _optional_queue_int_map(
            defaults,
            "queue_concurrency_reserved",
            fallback={},
            where="defaults.queue_concurrency_reserved",
        )
        default_weights = _optional_queue_int_map(
            defaults,
            "queue_concurrency_weights",
            fallback={},
            where="defaults.queue_concurrency_weights",
        )

        sup_raw: dict[str, Any] = raw.get("supervisor", {})
        _collect_unknown_keys(unknown_keys, sup_raw, _SUPERVISOR_TABLE_KEYS, "supervisor")
        supervisor = SupervisorConfig(
            shutdown_grace=float(sup_raw.get("shutdown_grace", DEFAULT_SHUTDOWN_GRACE_SECS)),
            backoff_initial=float(sup_raw.get("backoff_initial", 0.5)),
            backoff_max=float(sup_raw.get("backoff_max", 30.0)),
            backoff_factor=float(sup_raw.get("backoff_factor", 2.0)),
            burst_limit=int(sup_raw.get("burst_limit", 10)),
            burst_window=float(sup_raw.get("burst_window", 60.0)),
            health_pg_dsn=sup_raw.get("health_pg_dsn"),
            health_pg_schema=sup_raw.get("health_pg_schema"),
            health_pg_direct_tls=(
                bool(sup_raw["health_pg_direct_tls"]) if "health_pg_direct_tls" in sup_raw else None
            ),
            health_pg_credential_provider=_optional_str(
                sup_raw, "health_pg_credential_provider", None
            ),
            health_port=_optional_port(
                sup_raw,
                "health_port",
                min_port=0,
                max_port=65535,
                where="supervisor.health_port",
            ),
            health_host=_optional_str(sup_raw, "health_host", None),
        )

        raw_workers: list[dict[str, Any]] = raw.get("workers", [])
        if not raw_workers:
            raise ValueError("workgroup config must define at least one [[workers]] entry")

        names: set[str] = set()
        workers: list[WorkerSpec] = []
        for i, w in enumerate(raw_workers):
            name: Any = w.get("name")
            if not name or not isinstance(name, str):
                raise ValueError(f"workers[{i}] must have a 'name' (str)")
            if name in names:
                raise ValueError(f"duplicate worker name: {name!r}")
            names.add(name)
            _collect_unknown_keys(unknown_keys, w, _WORKER_TABLE_KEYS, f"worker[{name!r}]")

            health_raw: dict[str, Any] = w.get("health", {})
            _collect_unknown_keys(
                unknown_keys, health_raw, _WORKER_HEALTH_TABLE_KEYS, f"worker[{name!r}].health"
            )
            health = WorkerHealthConfig(
                enabled=bool(health_raw.get("enabled", False)),
                check_interval=float(health_raw.get("check_interval", 15.0)),
                stale_after=float(health_raw.get("stale_after", 60.0)),
                startup_grace=float(health_raw.get("startup_grace", 15.0)),
                consecutive_failure_limit=int(health_raw.get("consecutive_failure_limit", 3)),
            )

            workers.append(
                WorkerSpec(
                    name=name,
                    queues=_require_list_str(w, "queues", defaults.get("queues", ["default"])),
                    poll_interval=float(w.get("poll_interval", defaults.get("poll_interval", 1.0))),
                    max_concurrency=int(
                        w.get("max_concurrency", defaults.get("max_concurrency", 8))
                    ),
                    worker_group=str(
                        w.get("worker_group", defaults.get("worker_group", "default"))
                    ),
                    force_update_actor_config=bool(
                        w.get(
                            "force_update_actor_config",
                            defaults.get("force_update_actor_config", False),
                        )
                    ),
                    pg_credential_provider=_optional_str(
                        w, "pg_credential_provider", defaults.get("pg_credential_provider")
                    ),
                    redis_credential_provider=_optional_str(
                        w, "redis_credential_provider", defaults.get("redis_credential_provider")
                    ),
                    di_registry=_optional_str(w, "di_registry", defaults.get("di_registry")),
                    metrics_port=_optional_port(
                        w,
                        "metrics_port",
                        min_port=1,
                        max_port=65535,
                        where=f"worker[{name!r}].metrics_port",
                    ),
                    stream_limit=int(
                        w.get("stream_limit", defaults.get("stream_limit", _STREAM_LIMIT))
                    ),
                    health=health,
                    queue_concurrency_reserved=_optional_queue_int_map(
                        w,
                        "queue_concurrency_reserved",
                        fallback=default_reserved,
                        where=f"worker[{name!r}].queue_concurrency_reserved",
                    ),
                    queue_concurrency_weights=_optional_queue_int_map(
                        w,
                        "queue_concurrency_weights",
                        fallback=default_weights,
                        where=f"worker[{name!r}].queue_concurrency_weights",
                    ),
                )
            )

        cfg = cls(
            actors=actors,
            supervisor=supervisor,
            workers=workers,
            defaults=defaults,
            unknown_config_keys=tuple(unknown_keys),
            non_inheritable_defaults_keys=non_inheritable_defaults,
        )
        if non_inheritable_defaults:
            logger.warning(
                "workgroup.non_inheritable_defaults_keys",
                section="defaults",
                keys=list(non_inheritable_defaults),
                note=(
                    "worker-only keys under [defaults] are ignored because they cannot be "
                    "shared across workers; configure them on each [[workers]] entry instead"
                ),
            )
        for section, keys in unknown_keys:
            logger.warning(
                "workgroup.unknown_config_keys",
                section=section,
                keys=list(keys),
                note="unknown config keys are ignored; a typo'd key reads as configured "
                "but never reaches the setting it resembles",
            )
        _validate_config(cfg)
        return cfg


def _require_list_str(cfg: dict[str, Any], key: str, fallback: list[str]) -> list[str]:
    """Extract a list[str] from config or fallback; validate types."""
    val: Any = cfg.get(key, fallback)
    if not _is_str_list(val):
        raise ValueError(f"{key!r} must be a list of strings, got {val!r}")
    return val


def _is_str_list(val: object) -> TypeGuard[list[str]]:
    """Narrow a TOML-decoded value to ``list[str]``: a real ``list`` whose
    every element is a ``str``."""
    if not isinstance(val, list):
        return False
    # Why: a bare-list isinstance on `object` narrows only to list[Unknown],
    # which pyright strict still reports at the iteration; the element check
    # below is what actually establishes list[str].
    items = cast("list[object]", val)
    return all(isinstance(v, str) for v in items)


def _optional_str(cfg: dict[str, Any], key: str, fallback: str | None) -> str | None:
    """Extract an optional str from config or fallback; validate the type."""
    val: Any = cfg.get(key, fallback)
    if val is not None and not isinstance(val, str):
        raise ValueError(f"{key!r} must be a string, got {val!r}")
    return val


def _optional_port(
    cfg: dict[str, Any],
    key: str,
    *,
    min_port: int,
    max_port: int = 65535,
    where: str,
) -> int | None:
    """Extract an optional strict non-bool integer TCP port from *cfg*."""
    if key not in cfg:
        return None
    return validate_optional_port(
        cfg[key],
        min_port=min_port,
        max_port=max_port,
        where=where,
    )


def _optional_queue_int_map(
    cfg: dict[str, Any],
    key: str,
    *,
    fallback: Mapping[str, int],
    where: str,
) -> dict[str, int]:
    """Extract a TOML table mapping queue names to positive integers.

    Worker-level maps replace defaults-level maps wholesale (no per-key merge),
    and every returned dict is a fresh copy.
    """
    if key not in cfg:
        return dict(fallback)
    raw: object = cfg[key]
    if not isinstance(raw, Mapping):
        raise ValueError(
            f"{where} must be a TOML table mapping queue names to integers, got {raw!r}"
        )
    try:
        return validate_queue_int_mapping(cast("Mapping[object, object]", raw), field_name=key)
    except ValueError as exc:
        raise ValueError(f"{where}: {exc}") from exc


_CREDENTIAL_PROVIDER_EXAMPLE: Final[str] = "infra.identity:pg_credentials"
_DI_REGISTRY_EXAMPLE: Final[str] = "myapp.di:build_registry"


def _reject_unusable_ref(value: str | None, *, where: str, example: str) -> None:
    """Refuse a ``module:attr`` ref a consumer could never resolve.

    Both the config loader (for the workgroup's own fields) and the child CLI
    resolve these refs the same way, so a value that fails the reference
    syntax is certainly broken. Load time is the only moment the operator
    still has the
    file open: forwarded as-is, a supervised child fails at ref resolution
    before it registers a heartbeat, and the supervisor restart-loops it
    against the burst budget with the real reason buried in the child's
    stderr stream.

    The guard is the shared :func:`taskq._refs.validate_ref_syntax` the child
    CLI's resolver uses, so the loader refuses exactly what the child would.
    """
    if value is None:
        return
    try:
        validate_ref_syntax(value, example=example)
    except RefResolutionError as exc:
        raise ValueError(f"{where} {exc}") from exc


def load_workgroup_config(path: Path) -> WorkgroupConfig:
    """Load a workgroup configuration from a TOML file."""
    cfg = WorkgroupConfig.from_toml(path)
    registry = _resolve_actor_registry(cfg.actors)
    cfg.has_isolated_actors = registry_has_isolated_actors(registry)
    _warn_on_actor_queues_no_child_consumes(cfg, registry)
    return cfg


def _resolve_actor_registry(ref: str) -> Mapping[str, object]:
    """Import ``module:attr`` and return the actor registry it names.

    Resolved once here, by the supervisor, because the alternative is
    silent: every child imports the same reference the moment it is
    spawned, so an unresolvable one crashes each of them at import. The
    supervisor sees only a run of child exits and restarts them on
    backoff until the burst budget is spent, burying the single real
    cause under a cascade of respawns. This is a structural error the
    supervisor can decide locally, so it refuses at load with a message
    naming the reference.
    """
    module_name, _, attr_name = ref.partition(":")
    try:
        # Why no bound on this call: importing the actors module is not an
        # I/O wait on an external party but in-process execution of the
        # application's own module top-level, the same code every child
        # runs at spawn and the worker CLI runs at startup. Python has no
        # safe preemption for module execution: a thread-based deadline
        # cannot interrupt it and would leak a thread still holding the
        # import lock, a strictly worse failure than a hung load. A module
        # whose top-level hangs breaks the application's own startup
        # identically, so this is the explicit exception to the
        # bounded-wait rule.
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise ValueError(
            f"actors reference {ref!r} is unresolvable: cannot import "
            f"{module_name!r} ({exc}). Every child would crash on import at "
            "spawn; fix the reference or the module's own import errors."
        ) from exc
    try:
        registry: Any = getattr(module, attr_name)
    except AttributeError as exc:
        raise ValueError(
            f"actors reference {ref!r} is unresolvable: module "
            f"{module_name!r} has no attribute {attr_name!r}. Every child "
            "would crash on import at spawn."
        ) from exc
    if not isinstance(registry, Mapping):
        raise ValueError(
            f"actors reference {ref!r} must name a mapping of actor name to "
            f"actor, got {type(registry).__name__}"
        )
    return cast(Mapping[str, object], registry)


def _warn_on_actor_queues_no_child_consumes(
    cfg: WorkgroupConfig, registry: Mapping[str, Any]
) -> None:
    """Warn, loudly, once, about actors no child of this workgroup serves.

    Never refuses. A workgroup is not the whole fleet: another workgroup,
    another deployment, or a worker started by hand may consume the
    queue, so this supervisor can prove only that *it* does not serve it.
    Refusing would stop a set of children that can do real work over a
    condition the process cannot decide, and a worker able to do work
    never fails to start.

    That makes the log line the only diagnosis there is, which is why it
    names each affected actor and its queue: without it, jobs for that
    actor enqueue successfully and pend forever with no signal anywhere.
    One aggregated event rather than one per actor, the whole registry
    is imported by every child, so per-actor lines would storm exactly
    the split-queue deployments this blesses.
    """
    consumed = {queue for worker in cfg.workers for queue in worker.queues}
    stranded = {
        name: queue
        for name, actor_ref in sorted(registry.items())
        if isinstance(queue := getattr(actor_ref, "queue", None), str) and queue not in consumed
    }
    if not stranded:
        return
    logger.warning(
        "actor-queues-no-child-consumes",
        actors=stranded,
        queues=sorted(set(stranded.values())),
        child_queues=sorted(consumed),
        note=(
            "no child in this workgroup consumes these actors' queues, so "
            "their jobs enqueue and stay pending here. Intended when another "
            "workgroup or deployment consumes the queue, no single supervisor "
            "can know the whole fleet, which is why this never refuses to "
            "start. If nothing consumes it, those jobs never run: add the "
            "queue to some [[workers]] entry's queues."
        ),
    )


def worst_case_shutdown_seconds(
    settings: WorkerSettings,
    *,
    has_isolated_actors: bool = False,
) -> float:
    """The children's modelled worst-case wall clock from SIGTERM to exit.

    Delegates to ``WorkerSettings.worst_case_shutdown_seconds_for``
    (cancellation grace + cleanup grace + the bounded-close teardown tail +
    the rate-limit cancellation-cleanup tail, plus the isolated process pool
    teardown envelope when *has_isolated_actors* is ``True``) so the
    supervisor surface and the worker's own model stay one number, no
    drift. Exposed here so the supervisor's startup grace check and
    operators' sizing scripts can compare a config's ``shutdown_grace``
    against the floor it must cover, without importing worker bootstrap
    internals.
    """
    return settings.worst_case_shutdown_seconds_for(
        has_isolated_actors=has_isolated_actors,
    )


def _log_workgroup_isolated_pool_sizing(
    config: WorkgroupConfig,
    settings: WorkerSettings,
) -> None:
    """Emit startup sizing visibility for per-worker isolated-pool fan-out.

    Each worker process in a workgroup imports the shared ``actors`` registry
    and pre-warms its own isolated process pool whenever any ``isolate=True``
    actor is registered, regardless of queue subscription. Logging the
    per-worker and aggregate child counts makes total process fan-out visible
    at startup without applying an unsafe boot-time queue filter.
    """
    per_worker_pool_sizes = {
        w.name: settings.resolved_isolate_pool_size_for(max_concurrency=w.max_concurrency)
        for w in config.workers
    }
    logger.info(
        "workgroup-isolated-pool-sizing",
        worker_count=len(config.workers),
        per_worker_pool_sizes=per_worker_pool_sizes,
        total_isolated_children=sum(per_worker_pool_sizes.values()),
        isolate_pool_size_configured=settings.isolate_pool_size,
    )


def _warn_shutdown_grace_window(
    scfg: SupervisorConfig,
    settings: WorkerSettings,
    *,
    has_isolated_actors: bool = False,
) -> None:
    """Warn when the workgroup's SIGTERM-to-SIGKILL window is too short for
    the children's held release or their clean exit.

    The workgroup forwards SIGTERM to its children, waits
    ``shutdown_grace``, then SIGKILLs. The children spend
    ``cancellation_grace + cleanup_grace`` in the shutdown phases before
    the RELEASING release write: a window shorter than that SIGKILLs the
    child before its held release lands, and the interrupted row rides the
    lease-expiry crash path instead (slower, and it spends the attempt the
    release would have refunded). The floor for a CLEAN child exit is the
    whole ``worst_case_shutdown_seconds`` (graces + bounded-close tail +
    rate-limit cancellation-cleanup tail, plus isolated-pool teardown when
    *has_isolated_actors* is ``True``);
    between the two floors the release lands but the SIGKILL truncates the
    exit unwind. The ceiling matters only when the children run with the
    watchdog disabled (no deadline trip bounds their exit): then the
    platform SIGKILL must land by ``termination_grace + exit tail`` or a
    lingering executor thread can outlive a released row's hold: see
    docs/guides/workers.md's platform-grace window.

    Both warnings print the computed numbers (current grace vs the floor
    they miss) so the remedy is a sizing decision, not a research project.
    """
    release_floor = settings.cancellation_grace_period + settings.cleanup_grace_period
    clean_exit_floor = worst_case_shutdown_seconds(
        settings, has_isolated_actors=has_isolated_actors
    )
    if scfg.shutdown_grace >= clean_exit_floor:
        return
    if scfg.shutdown_grace >= release_floor:
        logger.warning(
            "workgroup.shutdown_grace_below_clean_exit_floor",
            shutdown_grace=scfg.shutdown_grace,
            release_floor_seconds=release_floor,
            clean_exit_floor_seconds=clean_exit_floor,
            has_isolated_actors=has_isolated_actors,
            remedy=(
                f"shutdown_grace {scfg.shutdown_grace}s lets a child's held release land "
                f"(release floor {release_floor}s) but still SIGKILLs it before its clean "
                f"exit completes (clean-exit floor {clean_exit_floor}s, the graces plus "
                "the bounded-close and rate-limit cleanup tails): the SIGKILL truncates "
                "the child's exit "
                "unwind, so terminal writes that needed the tail land via the "
                "lease-expiry crash path instead. Raise supervisor.shutdown_grace to at "
                f"least {clean_exit_floor}s."
            ),
        )
        return
    logger.warning(
        "workgroup.shutdown_grace_below_release_floor",
        shutdown_grace=scfg.shutdown_grace,
        cancellation_grace_period=settings.cancellation_grace_period,
        cleanup_grace_period=settings.cleanup_grace_period,
        release_floor_seconds=release_floor,
        clean_exit_floor_seconds=clean_exit_floor,
        has_isolated_actors=has_isolated_actors,
        remedy=(
            f"raise supervisor.shutdown_grace to at least {release_floor}s so a "
            "child's held release lands before the SIGKILL (its clean exit "
            f"needs {clean_exit_floor}s (the graces plus the bounded-close "
            "tail); below the floor every interrupted job "
            "rides the lease-expiry crash path and spends the attempt the "
            "release would have refunded"
        ),
    )


def _validate_config(cfg: WorkgroupConfig) -> None:
    """Validate numeric domains and invariants; raise ValueError on misconfiguration."""
    scfg = cfg.supervisor

    if scfg.shutdown_grace <= 0:
        raise ValueError(f"supervisor.shutdown_grace must be > 0, got {scfg.shutdown_grace}")
    if scfg.backoff_initial <= 0:
        raise ValueError(f"supervisor.backoff_initial must be > 0, got {scfg.backoff_initial}")
    if scfg.backoff_max < scfg.backoff_initial:
        raise ValueError(
            f"supervisor.backoff_max ({scfg.backoff_max}) must be >= "
            f"backoff_initial ({scfg.backoff_initial})"
        )
    if scfg.backoff_factor < 1.0:
        raise ValueError(f"supervisor.backoff_factor must be >= 1.0, got {scfg.backoff_factor}")
    if scfg.burst_limit <= 0:
        raise ValueError(f"supervisor.burst_limit must be > 0, got {scfg.burst_limit}")
    if scfg.burst_window <= 0:
        raise ValueError(f"supervisor.burst_window must be > 0, got {scfg.burst_window}")
    if scfg.health_pg_schema is not None and not _SCHEMA_RE.match(scfg.health_pg_schema):
        raise ValueError(
            f"supervisor.health_pg_schema {scfg.health_pg_schema!r} is not a valid "
            f"schema identifier (must match {_SCHEMA_RE.pattern})"
        )
    _reject_unusable_ref(
        scfg.health_pg_credential_provider,
        where="supervisor.health_pg_credential_provider",
        example=_CREDENTIAL_PROVIDER_EXAMPLE,
    )
    # Checked on the raw [defaults] value, not only the per-worker result: an
    # explicit `di_registry = ""` must fail closed rather than read as
    # configured once a worker overrides the default.
    _reject_unusable_ref(
        _optional_str(cfg.defaults, "di_registry", None),
        where="defaults.di_registry",
        example=_DI_REGISTRY_EXAMPLE,
    )
    validate_optional_port(
        scfg.health_port,
        min_port=0,
        max_port=65535,
        where="supervisor.health_port",
    )
    if scfg.health_host is not None and not scfg.health_host.strip():
        raise ValueError(
            f"supervisor.health_host must be a non-empty string, got {scfg.health_host!r}"
        )

    seen_worker_names: set[str] = set()
    for w in cfg.workers:
        if w.name in seen_worker_names:
            raise ValueError(f"duplicate worker name: {w.name!r}")
        seen_worker_names.add(w.name)

    validate_worker_metrics_ports(
        {w.name: w.metrics_port for w in cfg.workers},
        supervisor_health_port=scfg.health_port,
        supervisor_port_label="supervisor.health_port",
    )
    for w in cfg.workers:
        if not w.name or w.name in (".", "..") or _WORKER_NAME_RE.fullmatch(w.name) is None:
            raise ValueError(
                f"worker[{w.name!r}].name must be a safe single path segment "
                "(ASCII letters, digits, '.', '_', or '-'; not '.' or '..')"
            )
        if len(w.name) > _MAX_WORKER_NAME_LEN:
            raise ValueError(
                f"worker[{w.name!r}].name must be <= {_MAX_WORKER_NAME_LEN} chars: the "
                "child's health socket path (fixed-length prefix + name + instance-id "
                f"uuid + suffix) must stay within the {_SUN_PATH_BUDGET}-char AF_UNIX "
                "sun_path budget of the tightest supported platform"
            )
        if not w.queues:
            raise ValueError(
                f"worker[{w.name!r}].queues must list at least one queue, a worker "
                "that consumes no queue dispatches nothing; omit the key to fall back "
                "to [defaults].queues, or ['default'] when no default is set"
            )
        _reject_unusable_ref(
            w.pg_credential_provider,
            where=f"worker[{w.name!r}].pg_credential_provider",
            example=_CREDENTIAL_PROVIDER_EXAMPLE,
        )
        _reject_unusable_ref(
            w.redis_credential_provider,
            where=f"worker[{w.name!r}].redis_credential_provider",
            example=_CREDENTIAL_PROVIDER_EXAMPLE,
        )
        _reject_unusable_ref(
            w.di_registry,
            where=f"worker[{w.name!r}].di_registry",
            example=_DI_REGISTRY_EXAMPLE,
        )
        if w.poll_interval <= 0:
            raise ValueError(f"worker[{w.name!r}].poll_interval must be > 0, got {w.poll_interval}")
        if w.max_concurrency <= 0:
            raise ValueError(
                f"worker[{w.name!r}].max_concurrency must be > 0, got {w.max_concurrency}"
            )
        if w.stream_limit <= 0:
            raise ValueError(f"worker[{w.name!r}].stream_limit must be > 0, got {w.stream_limit}")
        try:
            QueueCapacityPolicy.from_values(
                queues=w.queues,
                max_concurrency=w.max_concurrency,
                reserved=w.queue_concurrency_reserved,
                weights=w.queue_concurrency_weights,
            )
        except ValueError as exc:
            raise ValueError(f"worker[{w.name!r}]: {exc}") from exc
        if w.health.enabled:
            if w.health.check_interval <= 0:
                raise ValueError(
                    f"worker[{w.name!r}].health.check_interval must be > 0, "
                    f"got {w.health.check_interval}"
                )
            if w.health.stale_after <= 0:
                raise ValueError(
                    f"worker[{w.name!r}].health.stale_after must be > 0, got {w.health.stale_after}"
                )
            if w.health.check_interval >= w.health.stale_after:
                raise ValueError(
                    f"worker[{w.name!r}].health.check_interval "
                    f"({w.health.check_interval}) must be < stale_after "
                    f"({w.health.stale_after})"
                )
            if w.health.startup_grace < 0:
                raise ValueError(
                    f"worker[{w.name!r}].health.startup_grace must be >= 0, "
                    f"got {w.health.startup_grace}"
                )
            if w.health.consecutive_failure_limit <= 0:
                raise ValueError(
                    f"worker[{w.name!r}].health.consecutive_failure_limit must be > 0, "
                    f"got {w.health.consecutive_failure_limit}"
                )


def validate_worker_di_registries(cfg: WorkgroupConfig) -> dict[str, str]:
    """Validate each worker's effective DI registry; return the ref per worker.

    A child resolves its own registry at startup, registers the providers it
    owns, then validates the graph. ``taskq workgroup validate`` owns the
    one-shot pre-flight, so this runs the same graph check without performing
    any registration: the resolved registry is left unsealed and its caches
    untouched, because this process may also hold the application's
    module-level registry and sealing it would make a later in-process worker
    unable to register the providers it owns.

    The effective reference per worker is its own ``[[workers]].di_registry``
    (the TOML loader has already folded ``[defaults]`` in) or, when unset, the
    ``TASKQ_DI_REGISTRY`` the child inherits from this process's environment
    and ``.env`` cascade. A worker with neither is skipped, so env-less CI
    validation of a config whose registry is supplied at deploy time does not
    false-fail.

    Returns the effective reference for every worker that has one, so the
    caller's summary can show which registry each child will use. Raises
    ``ValueError`` naming the worker and reference when a registry cannot be
    resolved or fails the child's own validation.
    """
    from taskq._di._resolve import DIRegistryResolutionError, resolve_di_registry
    from taskq._di.registry import ProviderRegistry
    from taskq.exceptions import DependencyCycle, DIError, MissingProvider, ScopeViolation
    from taskq.settings import WorkerSettings
    from taskq.worker._bootstrap import (  # pyright: ignore[reportPrivateUsage]  # Why: the child's own bootstrap helpers are the single source of truth for what it injects and refuses; a copy here could drift from the worker this check is predicting.
        _redis_extra_installed,
        _resolve_rl_registry,
        _served_redis_rate_limits,
        _validate_clock_scope,
        _validate_error_reporter_scope,
        _validate_redis_rate_limit_scope,
        _validate_transaction_connection_scope,
    )

    cascade = WorkerSettings.resolve_cascade_values(("TASKQ_DI_REGISTRY", "TASKQ_REDIS_URL"))
    ambient_ref = cascade.get("TASKQ_DI_REGISTRY") or None
    redis_configured = bool(cascade.get("TASKQ_REDIS_URL"))

    refs = {
        worker.name: worker.di_registry if worker.di_registry is not None else ambient_ref
        for worker in cfg.workers
    }
    if not any(refs.values()):
        return {}

    redis_extra_installed = _redis_extra_installed()
    extra_provided = _worker_injected_providers(
        redis_available=redis_configured and redis_extra_installed
    )
    resolved: dict[str, ProviderRegistry | None] = {}
    actors: list[ActorRef[Any, Any]] | None = None
    for worker in cfg.workers:
        ref = refs[worker.name]
        if ref is None:
            continue
        try:
            if ref not in resolved:
                resolved[ref] = resolve_di_registry(ref)
            registry = resolved[ref]
            if actors is None:
                actors = _resolve_actor_refs(cfg.actors)
            if registry is None:
                # The opt-out selects an empty application registry; the child
                # still validates its actors against the worker-injected providers.
                registry = ProviderRegistry()
            # Apply the child's custom rate-limit registry kind/scope guard
            # without registering or mutating the resolved instance.
            try:
                rate_limit_registry = _resolve_rl_registry(None, registry)
            except TypeError as exc:
                raise DIError(str(exc)) from exc
            application_redis = False
            if redis_extra_installed:
                import redis.asyncio as redis_async

                application_redis = registry.has_provider(redis_async.Redis)
            redis_backed = _served_redis_rate_limits(
                {actor.name: actor for actor in actors}, rate_limit_registry
            )
            if redis_backed:
                _validate_redis_rate_limit_scope(registry)
            if not redis_configured and not application_redis and redis_backed:
                raise DIError(
                    "Redis-backed rate limit(s) declared by served actors but no "
                    f"Redis is configured: {', '.join(redis_backed)}. Set "
                    "TASKQ_REDIS_URL or register a redis.asyncio.Redis DI provider."
                )
            _validate_clock_scope(registry)
            _validate_transaction_connection_scope(registry, max_concurrency=worker.max_concurrency)
            registry.check_valid(
                actors=actors,
                extra_provided=extra_provided,
                rate_limit_registry=rate_limit_registry,
            )
            _validate_error_reporter_scope(registry)
        except (
            DIRegistryResolutionError,
            MissingProvider,
            DependencyCycle,
            ScopeViolation,
            DIError,
        ) as exc:
            raise ValueError(f"worker[{worker.name!r}].di_registry ({ref}): {exc}") from exc

    return {name: ref for name, ref in refs.items() if ref is not None}


def _worker_injected_providers(*, redis_available: bool) -> dict[type, Scope]:
    """The providers a child worker registers before validating its graph.

    Mirrors ``worker._bootstrap``'s auto-registration: ``WorkerSettings`` and
    ``Clock`` at PROCESS scope, ``asyncpg.Pool`` and ``RateLimitRegistry`` at
    LOOP scope, and ``redis.asyncio.Redis`` at LOOP scope only when the
    ``[redis]`` extra is installed and ``TASKQ_REDIS_URL`` gives the child a
    client to register. A type the application registered itself is not
    overridden: ``check_valid`` keeps the caller's entry.
    """
    from taskq._di.scope import Scope
    from taskq.backend.clock import Clock
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.settings import WorkerSettings

    provided: dict[type, Scope] = {
        WorkerSettings: Scope.PROCESS,
        Clock: Scope.PROCESS,
        asyncpg.Pool: Scope.LOOP,
        RateLimitRegistry: Scope.LOOP,
    }
    if redis_available:
        import redis.asyncio as redis_async

        provided[redis_async.Redis] = Scope.LOOP
    return provided


def _resolve_actor_refs(ref: str) -> list[ActorRef[Any, Any]]:
    """Import the ``actors`` reference as the ``ActorRef`` handlers it names.

    Reuses the config load's own resolution, then insists every value is a
    handler: ``ProviderRegistry.check_valid`` walks handler signatures, and a
    mapping of anything else would fail deep inside that walk instead of
    naming the config mistake.
    """
    from taskq.actor import ActorRef

    registry = _resolve_actor_registry(ref)
    actors: list[ActorRef[Any, Any]] = []
    not_handlers: list[str] = []
    for name, value in registry.items():
        if isinstance(value, ActorRef):
            # Why: the registry is heterogeneous, and ActorRef[Any, Any] is the
            # sanctioned erasure boundary (the same one validate() accepts).
            actors.append(cast("ActorRef[Any, Any]", value))
        else:
            not_handlers.append(name)
    if not_handlers:
        raise ValueError(
            f"actors reference {ref!r} maps {sorted(not_handlers)} to values that are not "
            "ActorRef handlers; every child would fail to load this registry"
        )
    return actors


# ── Supervisor runtime ────────────────────────────────────────────────────


@dataclass
class _ChildState:
    """Runtime state for one managed child process."""

    spec: WorkerSpec
    process: asyncio.subprocess.Process | None = None
    restart_count: int = 0
    restart_times: list[float] = field(default_factory=list[float])
    instance_id: UUID = field(default_factory=new_uuid)
    backoff: float = 0.0
    restart_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    spawned_at: float = 0.0
    health_failures: int = 0
    stdout_task: asyncio.Task[None] | None = None
    stderr_task: asyncio.Task[None] | None = None
    respawn_task: asyncio.Task[None] | None = None
    """The child's in-flight backoff-then-respawn, run detached so one
    child's backoff cannot pin the monitor's tick (a crash-looping child
    would otherwise blind the monitor to every sibling for up to
    ``backoff_max`` per cycle). The reference prevents garbage collection
    of the detached task."""
    gave_up: bool = False
    """Set when the burst budget is exhausted. The monitor stops
    scheduling this child entirely, the give-up critical fires once,
    never per tick (a 2 Hz critical flood would drown every other
    signal on the box), and a supervisor restart is the operator's
    remedy. Never reset in-process: the window-clearing revival in
    ``_prune_burst`` applies to children still being scheduled."""


def _health_check_sql(schema: str) -> str:
    """Build the health-check query for a worker.

    Freshness is decided server-side, ``last_seen_at`` is written by PG
    (``clock_timestamp()``), so only the server clock can measure its age
    without mixing clock domains; a skewed supervisor clock must not be
    able to read a healthy child as stale (the verdict kills processes).

    The *schema* parameter is validated against _IDENT_RE inline (defence-in-depth
    even though WorkerSettings already constrains it via the regex Field).
    """
    require_schema(schema)
    return (
        f"SELECT pid, "  # noqa: S608  # Why: schema validated against _SCHEMA_RE immediately above.
        f"(last_seen_at > clock_timestamp() - $3::interval) AS fresh, "
        f"EXTRACT(EPOCH FROM (clock_timestamp() - last_seen_at)) AS age_s "
        f'FROM "{schema}".workers '
        "WHERE workgroup_instance = $1 AND worker_label = $2 "
        "ORDER BY last_seen_at DESC LIMIT 1"
    )


async def _child_health_check(
    child: _ChildState,
    pg_pool: asyncpg.Pool,
    schema: str,
    cfg: WorkerHealthConfig,
    wg_instance: UUID,
) -> bool:
    """Return True if the child appears healthy (recent DB heartbeat).

    Errors on the healthy side for transient DB blips, but after
    ``consecutive_failure_limit`` consecutive query failures the check returns
    False to prevent a persistent DB outage from masking hung workers.
    The query is bounded by :data:`_HEALTH_QUERY_TIMEOUT_SECS`; a timeout
    counts as one query failure (a client-side deadline is transient ,
    ``taskq.worker._transient``, not evidence the child is hung).
    """
    sql = _health_check_sql(schema)
    try:
        async with pg_pool.acquire(timeout=2.0) as conn:
            # Why wait_for: the query must carry the deadline the acquire
            # already has, without it a black-holed server holds the
            # caller's restart_lock past every other bound in the file.
            # A timeout lands in the except below like any other
            # transient DB failure: logged, counted, healthy until the
            # limit.
            row = await asyncio.wait_for(
                conn.fetchrow(
                    sql, wg_instance, child.spec.name, timedelta(seconds=cfg.stale_after)
                ),
                timeout=_HEALTH_QUERY_TIMEOUT_SECS,
            )
    except Exception as exc:
        child.health_failures += 1
        logger.warning(
            "workgroup.health_query_failed",
            worker=child.spec.name,
            error=str(exc),
            consecutive_failures=child.health_failures,
        )
        return child.health_failures < cfg.consecutive_failure_limit

    child.health_failures = 0

    if row is None:
        logger.warning(
            "workgroup.health_row_missing",
            worker=child.spec.name,
            instance_id=str(child.instance_id),
        )
        return False

    pid: int = row["pid"]
    if pid != (child.process.pid if child.process else None):
        logger.debug(
            "workgroup.health_pid_mismatch",
            worker=child.spec.name,
            db_pid=pid,
            local_pid=child.process.pid if child.process else None,
        )
        return False

    fresh: bool | None = row["fresh"]
    if fresh is None:  # last_seen_at is NULL, never registered a beat
        return False
    if not fresh:
        logger.warning(
            "workgroup.health_stale",
            worker=child.spec.name,
            age_seconds=round(float(row["age_s"] or 0.0), 1),
            stale_after=cfg.stale_after,
        )
        return False

    return True


async def _kill_child(child: _ChildState) -> None:
    """Force-kill a child (SIGTERM + 5 s grace, then SIGKILL)."""
    proc = child.process
    if proc is None or proc.returncode is not None:
        return
    with contextlib.suppress(ProcessLookupError):
        proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
                await proc.wait()


async def _spawn_child(
    child: _ChildState,
    actors: str,
    wg_instance: UUID,
) -> None:
    """Spawn a child worker subprocess.

    Sets ``child.process``, ``child.instance_id``, ``child.spawned_at``,
    ``child.stdout_task``, and ``child.stderr_task``.  The caller owns the
    task lifecycle (cancellation, awaiting) via those fields.
    """
    child.instance_id = new_uuid()
    child.spawned_at = time.monotonic()
    child.health_failures = 0
    health_path = _health_socket_path(child.spec.name, child.instance_id)

    cmd = [
        sys.executable,
        "-m",
        "taskq",
        "worker",
        "--actors",
        actors,
        "--worker-label",
        child.spec.name,
        "--workgroup-instance",
        str(wg_instance),
        "--health-socket-path",
        health_path,
        "--no-health-tcp",
        *child.spec.cli_args(),
    ]

    # Belt-and-suspenders alongside post-load CLI overrides (--no-health-tcp and
    # --metrics-port / --no-metrics-tcp): strip ambient TaskQ and OTel Prometheus
    # pull-reader port env vars so child processes never inherit colliding TCP
    # ports from the supervisor, while preserving non-prometheus OTel exporters.
    child_env = os.environ.copy()
    child_env.pop("TASKQ_HEALTH_PORT", None)
    child_env.pop("TASKQ_METRICS_PORT", None)
    neutralize_prometheus_pull_env(
        child_env,
        strip_exporter=child.spec.metrics_port is None,
    )

    logger.info(
        "workgroup.spawn",
        worker=child.spec.name,
        instance_id=str(child.instance_id),
        health_socket=health_path,
        queues=child.spec.queues,
        poll_interval=child.spec.poll_interval,
        max_concurrency=child.spec.max_concurrency,
    )

    child.process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        limit=child.spec.stream_limit,
        env=child_env,
    )

    child.stdout_task = asyncio.create_task(
        _stream_output(child.process.stdout, child.spec.name, "info")
    )
    child.stderr_task = asyncio.create_task(
        _stream_output(child.process.stderr, child.spec.name, "warning")
    )


async def _read_line(stream: asyncio.StreamReader) -> tuple[bytes, bool]:
    """Read one line, truncating it if it exceeds the reader's limit.

    Returns ``(line, truncated)``; an empty line means EOF.

    Why not ``stream.readline()``: past the limit it raises ``ValueError``
    *and* clears the whole buffer on the way out. Uncaught, that kills
    ``_stream_output`` and with it every subsequent line from that child
    for the rest of the process's life, one 1 MiB JSON log line or a deep
    traceback is enough. ``readuntil()`` reports the same condition as
    ``LimitOverrunError`` while leaving the buffer intact, so the overlong
    line can be drained deliberately (``consumed`` bytes at a time, up to
    the newline) and the lines after it still arrive. Losing one line is
    acceptable; losing the stream is not.
    """
    head = b""
    truncated = False
    while True:
        try:
            line = await stream.readuntil(b"\n")
        except asyncio.IncompleteReadError as exc:  # EOF without a trailing newline
            return (head if truncated else exc.partial), truncated
        except asyncio.LimitOverrunError as exc:
            chunk = await stream.read(exc.consumed) if exc.consumed > 0 else b""
            if not truncated:
                head = chunk
                truncated = True
            # read(n>0) returns empty only at EOF, so this is the "child died
            # mid-line" exit, and it also makes the loop unable to spin.
            if not chunk:
                return head, truncated
        else:
            return (head if truncated else line), truncated


async def _stream_output(
    stream: asyncio.StreamReader | None,
    name: str,
    level: Literal["info", "warning"],
) -> None:
    """Forward child process output lines to the supervisor logger.

    Total by design: an unexpected failure in the pump (transport error,
    decoder fault) is logged loudly, the child's output is a
    supervisor's primary diagnostic surface, and the alternative is an
    unretrieved task exception plus silently lost output for the rest
    of the child's life. Cancellation still propagates: it is the
    shutdown/restart control path, not a failure.
    """
    if stream is None:
        return
    log_fn: Callable[[str], object] = logger.warning if level == "warning" else logger.info
    while True:
        try:
            line, truncated = await _read_line(stream)
            if not line:
                break
            log_fn(
                "workgroup.child_output",
                worker=name,
                line=line.decode(errors="replace").rstrip(),
                truncated=truncated,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "workgroup.stream_pump_failed",
                worker=name,
                level=level,
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
            return


def _prune_burst(child: _ChildState, cfg: SupervisorConfig) -> bool:
    """Prune expired restart-times and check the burst limit.

    Returns True if restarts are still allowed.  Resets backoff to initial
    when the burst window clears after a stable period.
    """
    now = time.monotonic()
    before = len(child.restart_times)
    child.restart_times = [t for t in child.restart_times if now - t < cfg.burst_window]
    if before > 0 and len(child.restart_times) == 0:
        child.backoff = cfg.backoff_initial
        child.restart_count = 0
    child.restart_times.append(now)
    return len(child.restart_times) <= cfg.burst_limit


def _schedule_restart(
    child: _ChildState,
    scfg: SupervisorConfig,
    *,
    actors: str,
    wg_instance: UUID,
    reason: str,
) -> float | None:
    """Burst-budget check and backoff schedule for one restart attempt.

    Shared by the exit path and the spawn-failure path so a child that
    cannot start at all consumes the same restart budget as one that
    keeps dying, without this, a permanently broken command line would
    retry forever at monitor-tick cadence. Must be called with
    ``child.restart_lock`` held.

    Returns the delay to sleep before the spawn attempt, or ``None`` if
    the burst budget is exhausted and no restart is permitted. Budget
    exhaustion latches ``gave_up``, the caller must not schedule this
    child again (the monitor skips given-up children), so the critical
    fires exactly once per child.
    """
    if not _prune_burst(child, scfg):
        child.gave_up = True
        logger.critical(
            "workgroup-burst-limit-exceeded",
            worker=child.spec.name,
            restarts=len(child.restart_times),
            window_s=scfg.burst_window,
            actors=actors,
            instance_id=str(wg_instance),
        )
        return None
    delay = min(child.backoff, scfg.backoff_max)
    child.backoff = min(child.backoff * scfg.backoff_factor, scfg.backoff_max)
    child.restart_count += 1
    logger.info(
        "workgroup.restart_scheduled",
        worker=child.spec.name,
        delay_s=round(delay, 1),
        attempt=child.restart_count,
        actors=actors,
        instance_id=str(wg_instance),
        reason=reason,
    )
    return delay


async def _handle_child_exit(
    child: _ChildState,
    actors: str,
    wg_instance: UUID,
    scfg: SupervisorConfig,
    shutting_down: asyncio.Event,
) -> float | None:
    """React to a child process exiting; compute restart delay.

    Must be called with ``child.restart_lock`` held.  Does **not** sleep or
    spawn, callers must release the lock before sleeping.

    Returns:
        Backoff delay in seconds if a restart should be attempted after
        sleeping, or ``None`` if no restart is needed (burst limit
        exceeded, shutting down, or process already gone).
    """
    proc = child.process
    if proc is None or proc.returncode is None:
        return None

    rc = proc.returncode
    logger.info(
        "workgroup-child-exit",
        worker=child.spec.name,
        exit_code=rc,
        actors=actors,
        instance_id=str(wg_instance),
    )

    child.process = None

    if shutting_down.is_set():
        return None

    return _schedule_restart(
        child, scfg, actors=actors, wg_instance=wg_instance, reason="child_exit"
    )


async def _delay_then_respawn(
    child: _ChildState,
    delay: float,
    actors: str,
    wg_instance: UUID,
    shutting_down: asyncio.Event,
) -> None:
    """Sleep *delay*, racing shutdown, then spawn the replacement.

    Shared by the exit and spawn-failure restart paths: the backoff
    sleep always happens OUTSIDE ``child.restart_lock`` (health checks
    and shutdown must never queue behind a sleeping monitor), a
    shutdown signal interrupts the sleep immediately, the supervisor
    must not sit in backoff for ``backoff_max`` past SIGTERM before it
    even begins forwarding the signal to other children, and the
    spawn re-checks the process slot under the lock.
    """
    waiters = [
        asyncio.create_task(asyncio.sleep(delay)),
        asyncio.create_task(shutting_down.wait()),
    ]
    try:
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
    finally:
        # Cancellation of the respawn must also reap its two waiter tasks;
        # otherwise a delayed spawn leaves a sleeper behind on the loop. The
        # shared reaper preserves this task's own cancellation, sequenced
        # after both waiters are settled.
        await cancel_and_reap_tasks(waiters)
    if shutting_down.is_set():
        return
    async with child.restart_lock:
        if child.process is None:
            try:
                await _spawn_child(child, actors, wg_instance)
            except Exception:
                logger.exception(
                    "workgroup.spawn_failed",
                    worker=child.spec.name,
                )


def _start_respawn(
    child: _ChildState,
    delay: float,
    actors: str,
    wg_instance: UUID,
    shutting_down: asyncio.Event,
) -> None:
    """Run one child's backoff-then-respawn detached from the monitor's tick.

    Awaiting the respawn inline would serialize child-failure detection
    behind one child's backoff sleep: a crash-looping child pinning the
    monitor at ``backoff_max`` per cycle leaves every sibling undetected
    for minutes. Detached, the monitor keeps ticking at its own cadence;
    the respawn task is per-child (the spawn re-checks the process slot
    under the lock, so overlap is safe) and self-terminates on shutdown.
    """
    if child.respawn_task is not None and not child.respawn_task.done():
        return
    child.respawn_task = asyncio.create_task(
        _delay_then_respawn(child, delay, actors, wg_instance, shutting_down),
        name=f"workgroup.respawn.{child.spec.name}",
    )


async def _forward_sighup_to_children(children: Mapping[str, _ChildState]) -> None:
    """Forward SIGHUP to every living child so each child's own credential
    hot-reload runs (the single worker's SIGHUP handler sets its reload
    event; see ``taskq.worker.shutdown.install_signal_handlers``).

    Why the per-child ``restart_lock``: it serializes the send with the
    liveness monitor's exit/respawn path. A child mid-restart (process
    None, or exited and not yet replaced) is skipped rather than signalled:
    its replacement spawns with current credentials anyway, so a reload
    forwarded into the race window is wasted churn at best. A child that
    exits between the liveness check and ``send_signal`` raises
    ``ProcessLookupError``, suppressed for the same reason, the monitor's
    next tick owns that child now.

    Never raises: this runs as a fire-and-forget task off the signal
    handler, an exception here would only surface as a loop-level
    "exception was never retrieved" warning.
    """
    for child in children.values():
        async with child.restart_lock:
            proc = child.process
            if proc is None or proc.returncode is not None:
                continue
            with contextlib.suppress(ProcessLookupError):
                proc.send_signal(signal.SIGHUP)


async def _shutdown_children(
    children: Mapping[str, _ChildState],
    scfg: SupervisorConfig,
    shutting_down: asyncio.Event,
    sighup_tasks: set[asyncio.Task[None]],
) -> None:
    """Stop every child and reap every task the supervisor owns.

    Setting the shutdown event first stops new respawns; cancelling the
    detached respawn and SIGHUP tasks then closes the race where one could
    spawn or signal a child after the supervisor's own cleanup had finished.
    The caller holds this whole operation against cancellation.
    """
    shutting_down.set()

    pending_sighup = list(sighup_tasks)
    for task in pending_sighup:
        if not task.done():
            task.cancel()
    for task in pending_sighup:
        await reap_cancelled_child(task)
    sighup_tasks.clear()

    respawn_tasks = [
        child.respawn_task for child in children.values() if child.respawn_task is not None
    ]
    for task in respawn_tasks:
        if not task.done():
            task.cancel()
    for task in respawn_tasks:
        await reap_cancelled_child(task)
    for child in children.values():
        child.respawn_task = None

    logger.info("workgroup-shutdown-begin", grace_s=scfg.shutdown_grace)

    # Forward SIGTERM to all living children (under lock).
    for child in children.values():
        async with child.restart_lock:
            proc = child.process
            if proc is not None and proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.send_signal(signal.SIGTERM)

    # Wait concurrently for all children.
    wait_tasks: list[asyncio.Task[int]] = []
    for child in children.values():
        async with child.restart_lock:
            proc = child.process
            if proc is not None and proc.returncode is None:
                wait_tasks.append(asyncio.create_task(proc.wait()))
    if wait_tasks:
        _done, pending = await asyncio.wait(wait_tasks, timeout=scfg.shutdown_grace)
        for task in pending:
            task.cancel()
        for task in wait_tasks:
            if not task.done():
                await reap_cancelled_child(task)

    # Force-kill any survivors.
    for child in children.values():
        async with child.restart_lock:
            proc = child.process
            if proc is not None and proc.returncode is None:
                logger.warning(
                    "workgroup.child_shutdown_force_kill",
                    worker=child.spec.name,
                )
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()

    # Cancel stream tasks.
    for child in children.values():
        for task in (child.stdout_task, child.stderr_task):
            if task is not None and not task.done():
                task.cancel()
                await reap_cancelled_child(task)


_SUPERVISOR_HEALTH_SETTINGS_FIELDS: Final[tuple[str, ...]] = (
    "environment",
    "health_enabled",
    "health_host",
    "health_port",
    "health_token",
    "health_require_token",
    "health_request_timeout",
    "health_max_header_bytes",
    "health_pg_ping_timeout",
    "health_readiness_check_timeout",
    "metrics_port",
)
"""The ``WorkerSettings`` fields the supervisor resolves once at startup/validate.

Narrow by design (matching ``_supervisor_health_pool._HEALTH_POOL_FIELDS``):
loads the health, auth, and ambient-metrics knobs through the full dotenvmodel
cascade without coupling supervisor startup to unrelated worker-only fields or
the health pool's own DSN/TLS validation.
"""


@dataclass(frozen=True, slots=True)
class ResolvedWorkgroupRuntime:
    """Validated supervisor health configuration and startup runtime inputs."""

    health_config: ResolvedSupervisorHealthConfig
    ignored_ambient_metrics_port: int | None


def resolve_workgroup_runtime(config: WorkgroupConfig) -> ResolvedWorkgroupRuntime:
    """Resolve the supervisor settings snapshot and validate ports and token policy.

    Shared by ``taskq workgroup validate`` and ``run_forever`` so both enforce
    the exact same resolved-env port-collision matrix and fail-closed token
    policy without binding any listener during validation.
    """
    from taskq.settings import WorkerSettings

    settings = WorkerSettings.load_with_overrides(
        {},
        field_names=_SUPERVISOR_HEALTH_SETTINGS_FIELDS,
    )
    health_config = resolve_supervisor_health_config(
        supervisor_health_port=config.supervisor.health_port,
        supervisor_health_host=config.supervisor.health_host,
        worker_metrics_ports={w.name: w.metrics_port for w in config.workers},
        settings=settings,
    )
    return ResolvedWorkgroupRuntime(
        health_config=health_config,
        ignored_ambient_metrics_port=settings.metrics_port,
    )


async def run_forever(config_path: Path | WorkgroupConfig) -> None:
    """Load config, bind health listener, open health pool, and supervise until a signal arrives.

    Accepts either a TOML :class:`~pathlib.Path` or a pre-loaded
    :class:`WorkgroupConfig` (used by ``taskq workgroup start`` so the file is
    read and load-time warnings are emitted once).

    The lifecycle shell: it resolves the workgroup config and settings snapshot
    once, constructs the child registry and shutdown event before binding the
    optional supervisor TCP health listener, opens the optional DB health pool,
    and releases every acquired resource in deterministic LIFO order on every
    exit (normal shutdown, health-pool refusal, background failure, startup
    error, or cancellation). The supervision body itself lives in
    :func:`_supervise`.

    Blocks until SIGTERM or SIGINT, then shuts down all children gracefully.
    SIGHUP is not a shutdown signal: it rotates the health pool and is
    forwarded to every living child so each child's credential hot-reload runs
    (see :func:`_forward_sighup_to_children`); without a handler the default
    disposition would terminate the supervisor and orphan every child.
    Returns normally after shutdown, the CLI caller handles the exit code.
    """
    # Step 1: Resolve workgroup config and WorkerSettings snapshot once.
    if isinstance(config_path, WorkgroupConfig):
        config = config_path
        _validate_config(config)
    else:
        config = load_workgroup_config(config_path)
    runtime = resolve_workgroup_runtime(config)
    scfg = config.supervisor
    health_config = runtime.health_config
    wg_instance = new_uuid()

    workers_without_metrics_port = [w.name for w in config.workers if w.metrics_port is None]
    if runtime.ignored_ambient_metrics_port is not None and workers_without_metrics_port:
        logger.warning(
            "workgroup-metrics-port-ignored",
            port=runtime.ignored_ambient_metrics_port,
            workers_without_metrics_port=workers_without_metrics_port,
            note=(
                "TASKQ_METRICS_PORT from the supervisor environment is ignored and "
                "never forwarded to workgroup children because multiple workers "
                "cannot share one Prometheus scrape port. Configure an explicit "
                "per-worker [[workers]].metrics_port in the workgroup TOML or use "
                "OTLP push."
            ),
        )
    if workers_without_metrics_port:
        stripped_otel_vars = sorted(
            neutralize_prometheus_pull_env(dict(os.environ), strip_exporter=True)
        )
        if stripped_otel_vars:
            logger.warning(
                "workgroup-otel-prometheus-pull-ignored",
                stripped_env_vars=stripped_otel_vars,
                workers_without_metrics_port=workers_without_metrics_port,
                note=(
                    "Ambient OpenTelemetry Prometheus pull configuration is neutralized for "
                    "workgroup children without an explicit [[workers]].metrics_port because "
                    "multiple workers cannot share one scrape port (non-prometheus OTel "
                    "exporters such as otlp or console are preserved). Configure an explicit "
                    "per-worker [[workers]].metrics_port in the workgroup TOML or use OTLP push."
                ),
            )

    # Step 2: Construct complete child registry and shutdown event BEFORE
    # binding any TCP health listener so early /ready requests observe
    # starting workers (503) and /live answers 200 immediately.
    children: dict[str, _ChildState] = {}
    for spec in config.workers:
        state = _ChildState(spec=spec)
        state.backoff = scfg.backoff_initial
        children[spec.name] = state
    shutting_down = asyncio.Event()

    logger.info(
        "workgroup.start",
        actors=config.actors,
        instance_id=str(wg_instance),
        worker_count=len(config.workers),
    )

    # Steps 3-6: Outer AsyncExitStack guarantees LIFO cleanup across all exits:
    # children drain in _supervise, then health_pool.aclose(), then
    # health_server.stop() (even if open_supervisor_health_pool calls sys.exit(1)
    # or _supervise fails/cancels).
    health_workers = [w for w in config.workers if w.health.enabled]
    async with contextlib.AsyncExitStack() as stack:
        # Steps 3-5: Skip both auth enforcement and binding when health_enabled=False
        # (emitting a classified anomaly if a supervisor port was configured);
        # otherwise bind the TCP listener when resolved health_port is set.
        if not health_config.enabled and health_config.suppressed_port is not None:
            logger.warning(
                "workgroup-health-http-disabled-with-port",
                host=health_config.host,
                configured_port=health_config.suppressed_port,
                note=(
                    "workgroup TCP health listener is disabled because "
                    "TASKQ_HEALTH_ENABLED=false; configured supervisor health_port is ignored."
                ),
            )
        elif health_config.enabled and health_config.port is not None:
            if health_config.token is None:
                logger.warning(
                    "workgroup-health-no-token",
                    host=health_config.host,
                    port=health_config.port,
                    environment=health_config.environment,
                    health_require_token=health_config.require_token,
                    note=(
                        "workgroup TCP health listener is serving /live and /ready "
                        "without bearer-token authentication; set TASKQ_HEALTH_TOKEN "
                        "to require Authorization: Bearer <token>."
                    ),
                )
            health_server = WorkgroupHealthServer(
                health_config,
                children=children,
                shutting_down=shutting_down,
                socket_path_for=_health_socket_path,
            )
            await health_server.start()
            stack.push_async_callback(health_server.stop)

        # Step 6: Open the DB health-check pool (only when some child is checked).
        health_pool: SupervisorHealthPool | None = None
        if health_workers:
            try:
                health_pool = await open_supervisor_health_pool(
                    health_pg_dsn=scfg.health_pg_dsn,
                    health_pg_schema=scfg.health_pg_schema,
                    health_pg_direct_tls=scfg.health_pg_direct_tls,
                    health_pg_credential_provider=scfg.health_pg_credential_provider,
                    max_size=len(health_workers) + 1,
                )
            except Exception as exc:
                from taskq.obs._redact_exc import mask_credentials

                safe_err = re.sub(r"Value:\s*'[^']*'", "Value: '***'", mask_credentials(str(exc)))
                logger.critical("workgroup.health_pool_failed", error=safe_err)
                sys.exit(1)
            stack.push_async_callback(health_pool.aclose)

        if health_pool is not None:
            logger.info(
                "workgroup.health_pool_ready",
                schema=health_pool.schema,
                workers=[w.name for w in health_workers],
                provider_backed=health_pool.provider_backed,
            )
        await _supervise(
            config,
            wg_instance=wg_instance,
            health_pool=health_pool,
            children=children,
            shutting_down=shutting_down,
        )

    logger.info("workgroup-shutdown-complete")


async def _supervise(
    config: WorkgroupConfig,
    *,
    wg_instance: UUID,
    health_pool: SupervisorHealthPool | None,
    children: dict[str, _ChildState],
    shutting_down: asyncio.Event,
) -> None:
    """Run the children, then stop and reap them on every exit.

    Split from :func:`run_forever` so the supervisor's acquired resources (the
    TCP health listener, the health pool, and its provider) are released in
    LIFO order around the whole body, rather than by a tail that only the exits
    reaching the serving loop pass through. The caller logs completion once
    that release is done.
    """
    scfg = config.supervisor
    # Strong refs to the in-flight SIGHUP forward tasks (asyncio only holds
    # weak refs): a dropped task can be garbage-collected mid-flight.
    _sighup_tasks: set[asyncio.Task[None]] = set()

    # ── Emit warnings for risky config ────────────────────────────────
    for w in config.workers:
        if w.force_update_actor_config:
            logger.warning(
                "workgroup.force_update_actor_config_enabled",
                worker=w.name,
                note="Permanent force-update will silently overwrite actor_config on "
                "every restart. Set to false after the first deploy with config changes.",
            )

    # The children inherit this process's environment, so their timing
    # settings are loadable here: the shutdown-grace window warning needs
    # the graces the children will actually run with. Exclude worker-only
    # per-queue capacity maps so ambient worker env does not silence the
    # warning. Best-effort: a warning must never keep a workgroup from starting.
    with contextlib.suppress(Exception):
        from taskq.settings import SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS, WorkerSettings

        child_settings = WorkerSettings.load_with_overrides(
            {}, field_names=SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS
        )
        _warn_shutdown_grace_window(
            scfg,
            child_settings,
            has_isolated_actors=config.has_isolated_actors,
        )
        if config.has_isolated_actors:
            _log_workgroup_isolated_pool_sizing(config, child_settings)

    # ── Signal handler, just sets the event; real cleanup follows ────
    loop = asyncio.get_running_loop()

    def _on_signal() -> None:
        if not shutting_down.is_set():
            logger.info("workgroup-shutdown-signal")
            shutting_down.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _on_signal)

    # SIGHUP, credential rotation: rotate the supervisor's own health pool and
    # forward to the children, never shut down. Without a handler the default
    # disposition kills the supervisor and orphans every child. Each child
    # registers its own SIGHUP reload handler
    # (taskq.worker.shutdown.install_signal_handlers), so one signal rotates
    # the whole workgroup. Not available on Windows.
    if hasattr(signal, "SIGHUP"):

        def _on_sighup() -> None:
            # Deliberately await-free: signal handlers run between loop
            # callbacks, the forwarding takes each child's restart_lock
            # inside its own task and the pool rotation is scheduled by the
            # reload loop. Ignored mid-shutdown: reloading pools that are
            # about to be torn down churns resources for nothing.
            if shutting_down.is_set():
                return
            logger.info("workgroup-reload-signal", children=len(children))
            if health_pool is not None:
                health_pool.request_reload()
            # Referenced until done: a task dropped on the floor can be
            # garbage-collected mid-flight, losing the reload forward.
            task = asyncio.create_task(_forward_sighup_to_children(children))
            _sighup_tasks.add(task)
            task.add_done_callback(_sighup_tasks.discard)

        loop.add_signal_handler(signal.SIGHUP, _on_sighup)

    # Install handlers before any child exists: a platform or thread that
    # refuses registration must fail before it can orphan a spawned process.
    try:
        # ── Spawn all children initially ──────────────────────────────
        for child in children.values():
            try:
                await _spawn_child(child, config.actors, wg_instance)
            except Exception:
                logger.exception(
                    "workgroup.spawn_failed",
                    worker=child.spec.name,
                )
                # Continue, the liveness monitor retries never-spawned
                # children under the same burst/backoff budget as exited
                # ones.
    except BaseException:
        await shield_until_complete(
            _shutdown_children(children, scfg, shutting_down, _sighup_tasks)
        )
        raise

    # ── Liveness monitor, detects exited children and restarts them ──
    async def liveness_monitor() -> None:
        while not shutting_down.is_set():
            for child in list(children.values()):
                if child.gave_up:
                    # Burst budget exhausted: one critical, logged when
                    # the budget refused, then this child is never
                    # scheduled again, the monitor must not re-decide
                    # every tick (a 2 Hz critical flood would drown every
                    # other signal on the box).
                    continue
                proc = child.process
                if proc is None:
                    # A child whose spawn failed (initial or restart) has
                    # no process to observe, without this branch it
                    # would stay dead until the whole supervisor
                    # restarts. Retry it under the same burst/backoff
                    # budget as an exited child.
                    async with child.restart_lock:
                        if child.process is not None or shutting_down.is_set():
                            continue
                        delay = _schedule_restart(
                            child,
                            scfg,
                            actors=config.actors,
                            wg_instance=wg_instance,
                            reason="spawn_failed",
                        )
                    if delay is None:
                        continue
                    _start_respawn(child, delay, config.actors, wg_instance, shutting_down)
                    continue
                if proc.returncode is not None:
                    async with child.restart_lock:
                        # Cancel and reap stale stream tasks from the dead
                        # process; the await reaps the cancellation so no
                        # task is left un-awaited.
                        for t in (child.stdout_task, child.stderr_task):
                            if t is not None and not t.done():
                                t.cancel()
                                await reap_cancelled_child(t)
                        child.stdout_task = None
                        child.stderr_task = None
                        delay = await _handle_child_exit(
                            child, config.actors, wg_instance, scfg, shutting_down
                        )
                    # Lock released.  The respawn runs detached: the
                    # monitor keeps ticking while this child backs off.
                    if delay is not None:
                        _start_respawn(child, delay, config.actors, wg_instance, shutting_down)
            await asyncio.sleep(0.5)

    # ── Health-check loop, kills hung workers via DB ─────────────────
    async def health_loop() -> None:
        if health_pool is None:
            return
        while not shutting_down.is_set():
            for child in list(children.values()):
                if not child.spec.health.enabled:
                    continue
                if (
                    child.spawned_at > 0
                    and (time.monotonic() - child.spawned_at) < child.spec.health.startup_grace
                ):
                    continue
                async with child.restart_lock:
                    proc = child.process
                    if proc is None or proc.returncode is not None:
                        continue
                    # Resolved per check, never captured once: a credential
                    # rotation publishes its replacement here, so the next
                    # check uses the live generation.
                    pool = health_pool.pool
                    assert pool is not None, (
                        "the health pool is released only after both loops are joined"
                    )
                    healthy = await _child_health_check(
                        child, pool, health_pool.schema, child.spec.health, wg_instance
                    )
                    if not healthy:
                        logger.warning("workgroup-health-kill", worker=child.spec.name)
                        await _kill_child(child)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    shutting_down.wait(),
                    timeout=min(
                        (
                            w.spec.health.check_interval
                            for w in children.values()
                            if w.spec.health.enabled
                        ),
                        default=15.0,
                    ),
                )

    # ── Run foreground + background loops in a TaskGroup ──────────────
    fatal_error: ExceptionGroup[Exception] | None = None
    try:
        try:
            async with asyncio.TaskGroup() as tg:
                tg.create_task(liveness_monitor())
                tg.create_task(health_loop())
                await shutting_down.wait()
        except* Exception as eg:
            fatal_error = eg
            for exc in eg.exceptions:
                logger.error(
                    "workgroup-background-task-failed",
                    error=str(exc),
                    error_type=type(exc).__name__,
                    exc_info=exc,
                )
            # Reset child state to a safe baseline before shutdown.
            for child in children.values():
                async with child.restart_lock:
                    if child.process is not None and child.process.returncode is not None:
                        child.process = None
    finally:
        await shield_until_complete(
            _shutdown_children(children, scfg, shutting_down, _sighup_tasks)
        )
    if fatal_error is not None:
        raise fatal_error

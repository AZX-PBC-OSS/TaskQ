"""TaskQ configuration via :mod:`dotenvmodel`.

Environment variables are namespaced with the ``TASKQ_`` prefix and loaded
through dotenvmodel's cascading ``.env`` discovery (``.env`` →
``.env.local`` → ``.env.{env}`` → ``.env.{env}.local``).

The library exposes a single :class:`TaskQSettings` class. Workers and
the client both load it via :meth:`TaskQSettings.load` at startup. To
extend with vendor-specific fields (e.g., ``OTEL_EXPORTER_OTLP_ENDPOINT``
overrides), subclass :class:`TaskQSettings` in the consuming application
and pass that subclass instead.
"""

import math
import os
import re
from collections.abc import Iterable, Mapping, Sized
from datetime import timedelta
from pathlib import Path
from typing import ClassVar, Final, Literal, Self
from uuid import UUID

from dotenvmodel import (
    ConstraintViolationError,
    DotEnvConfig,
    Field,
    ValidationError,
    ValidatorContext,
    field_validator,
    get_env_var_name,
    read_env_files,
    resolve_env_value,
    resolve_load_params,
)
from dotenvmodel.types import PostgresDsn, RedisDsn, SecretStr

from taskq._close import (
    DEFAULT_ISOLATE_KILL_GRACE_SECS,
    RATE_LIMIT_CLEANUP_TIMEOUT_SECS,
    worst_case_teardown_tail,
)
from taskq._json import check_no_nul_str
from taskq._redis_client import RedisProtocol, validate_redis_protocol
from taskq._token_auth import validate_bearer_token_value
from taskq.backend._protocol import (
    # Cycle-safe by import direction: nothing in _protocol's own chain
    # imports taskq.settings, and taskq/__init__ always finishes loading
    # backend._protocol (via taskq.actor) before anything loads settings.
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name validator; the enqueue and actor chokepoints run the same one, so the charset cannot drift between them.
)
from taskq.connections import (
    DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_PG_CONNECT_TIMEOUT,
    DEFAULT_POOL_MAX_QUERIES,
    DEFAULT_STATEMENT_CACHE_SIZE,
    POOL_MIN_SIZE_AUTO,
    same_pg_endpoint,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining
    DEFAULT_ADMIN_ACQUIRE_TIMEOUT,
    DEFAULT_ARCHIVE_RETENTION,
    DEFAULT_CLAIM_LEASE,
    DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT,
    DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
    DEFAULT_EVENT_RETENTION_BATCH_SIZE,
    DEFAULT_EVENT_RETENTION_PERIOD,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
    DEFAULT_KEYED_ROW_RECLAIM_PERIOD,
    DEFAULT_MAX_KEYED_RESERVATIONS,
    DEFAULT_MAX_PARTITION_RESERVATIONS,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS,
    DEFAULT_PRUNE_BATCH_SIZE,
    DEFAULT_PRUNE_RETENTION,
    DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    IDEMPOTENCY_KEY_BYTES_CEILING,
    MAX_IDEMPOTENCY_KEY_BYTES,
    MAX_RESULT_BYTES,
    RECLAIM_EVENT_VISIBILITY_DELAY,
    RELEASE_EXIT_TAIL_SLACK_SECS,
    TERMINAL_WRITE_BUDGET_SECS,
    USE_STATIC_CREDENTIALS_REF,
    WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS,
    check_channels_fit,
)
from taskq.queue_capacity import (
    QueueCapacityPolicy,
    QueueCapacityValidationError,
    parse_queue_int_mapping,
)

type ActorDefaultsMode = Literal["literal", "stored"]
"""Whether producer enqueue paths read actor-declared defaults from code or storage.

``"literal"`` (the default) applies ``@actor(priority=..., tags=...)`` and
ignores stored ``actor_config.default_priority`` / ``actor_config.actor_tags``.
``"stored"`` prefers non-NULL stored values (including ``0`` and ``()``) and
falls back to the declaration when the column is NULL, the row is missing, or
the capacity cache is cold.

Server-side fires (cron, DST ``allof`` twins, and Admin run-now) do not consult
this mode: non-NULL stored values always win there, with NULL falling back to
the declaration the process projected.
"""

type WorkerBootPolicy = Literal["warn", "error"]
"""How an opt-in worker bootstrap guard reacts to the condition it checks.

``"warn"`` (the default, and the behaviour of every guard before this
surface existed) logs the condition and lets the worker boot. ``"error"``
refuses the boot with the guard's :class:`~taskq.exceptions.WorkerBootError`
subclass. When the refusal wraps an underlying failure, that exact failure rides
``__cause__``, so a process supervisor crash-loops a deployment whose rate
limits or routing it cannot trust instead of serving work that will never
dispatch.
"""

__all__ = [
    "SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS",
    "ActorDefaultsMode",
    "LibpqPostgresDsn",
    "OIDCSettings",
    "SAMLSettings",
    "TaskQSettings",
    "WorkerBootPolicy",
    "WorkerSettings",
    "validate_actor_defaults_mode",
]


class OIDCSettings(DotEnvConfig):
    """OIDC SSO configuration (loaded from ``TASKQ_OIDC_*`` env vars)."""

    env_prefix = "TASKQ_OIDC_"

    issuer: str = Field(
        default="",
        description="OIDC discovery issuer URL "
        "(e.g. https://login.microsoftonline.com/{tenant}/v2.0).",
    )
    client_id: str = Field(default="", description="OAuth2 client ID registered at the IdP.")
    # Why SecretStr (dotenvmodel's native mechanism): a settings
    # repr reaches logs, debuggers and crash tracebacks; SecretStr masks
    # itself there and in every error path, loads straight from the env var
    # (a raw str is coerced on load and on a str default), and unwraps only
    # at the explicit get_secret_value() boundary. client_id stays plain ,
    # a public OAuth2 identifier, not a credential.
    client_secret: SecretStr = Field(default="", description="OAuth2 client secret.")
    redirect_uri: str = Field(
        default="",
        description="Must match the app registration's configured redirect URI.",
    )
    session_secret: SecretStr = Field(
        default="",
        description="Signing key for session cookies; "
        "use >=32 bytes of random data. Rotate to invalidate all sessions.",
    )
    session_max_age_seconds: int = Field(
        default=28800,
        ge=60,
        description="Session lifetime (s). Default 8h.",
    )
    scope: str = Field(
        default="openid profile email",
        description="OIDC scopes. Add 'Group.Read.All' for the "
        "Entra overage group_resolver (Graph API /me/memberOf).",
    )
    group_claim: str | None = Field(
        default=None,
        description="ID token claim name for groups "
        "(e.g. 'groups', 'roles'). None = authentication-only authorization.",
    )
    allowed_groups: str = Field(
        default="",
        description="Comma-separated group allowlist.",
    )

    @property
    def allowed_groups_set(self) -> frozenset[str]:
        """The allowlisted group names parsed into a set."""
        return _parse_groups(self.allowed_groups)


class SAMLSettings(DotEnvConfig):
    """SAML SSO configuration (loaded from ``TASKQ_SAML_*`` env vars)."""

    env_prefix = "TASKQ_SAML_"

    entity_id: str = Field(default="", description="SP entity ID.")
    acs_url: str = Field(
        default="",
        description="Assertion Consumer Service URL.",
    )
    idp_entity_id: str = Field(default="", description="IdP entity ID.")
    idp_sso_url: str = Field(default="", description="IdP SSO endpoint.")
    idp_x509_cert: str = Field(
        default="",
        description="IdP signing certificate (PEM).",
    )
    sp_x509_cert: str | None = Field(
        default=None,
        description="SP cert (signed requests / encrypted assertions).",
    )
    # Why SecretStr: the sp's private key is the secret half of the keypair
    # (its public half sp_x509_cert and the IdP's idp_x509_cert stay plain ,
    # published certificates, not credentials); session_secret signs session
    # cookies. Same dotenvmodel-native masking rationale as OIDCSettings.
    sp_private_key: SecretStr | None = Field(
        default=None,
        description="SP private key (PEM).",
    )
    session_secret: SecretStr = Field(
        default="",
        description="Signing key for session cookies.",
    )
    session_max_age_seconds: int = Field(
        default=28800,
        ge=60,
        description="Session lifetime (s). Default 8h.",
    )
    group_attribute: str | None = Field(
        default=None,
        description="SAML attribute name for groups.",
    )
    allowed_groups: str = Field(
        default="",
        description="Comma-separated group allowlist.",
    )
    allow_cookieless_fallback: bool = Field(
        default=False,
        description="TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK. Opt in to the SAML "
        "cookie-less ACS fallback: accept a callback with no usable "
        "correlation cookie when its validated InResponseTo names a pending "
        "AuthnRequest this process issued. Serves browsers that block the "
        "cross-site cookie; nothing ties the response to the browser "
        "posting it, so a captured signed response can be planted on a "
        "cookie-less victim (login CSRF) -- opt in only if that tradeoff is "
        "acceptable. Default off; see docs/guides/sso.md.",
    )

    @property
    def allowed_groups_set(self) -> frozenset[str]:
        """The allowlisted group names parsed into a set."""
        return _parse_groups(self.allowed_groups)


_VALID_SSO_BACKENDS = frozenset({"none", "oidc", "saml"})


def _sso_backend_validator(value: str, ctx: ValidatorContext) -> str:
    normalized = value.lower()
    if normalized not in _VALID_SSO_BACKENDS:
        raise ValueError(
            f"{ctx.field_name} must be one of {sorted(_VALID_SSO_BACKENDS)}, got {value!r}"
        )
    return normalized


_VALID_ACTOR_DEFAULTS_MODES: Final = ("literal", "stored")


def validate_actor_defaults_mode(
    value: object, *, what: str = "actor_defaults"
) -> ActorDefaultsMode:
    """Validate an ``actor_defaults`` mode and narrow it to the Literal.

    Shared by settings loading and the client capacity cache constructor so
    both doors reject any value outside the closed ``literal``/``stored`` set.
    """
    if not isinstance(value, str) or value not in _VALID_ACTOR_DEFAULTS_MODES:
        raise ValueError(
            f"{what} must be one of {', '.join(_VALID_ACTOR_DEFAULTS_MODES)}, got {value!r}"
        )
    return "stored" if value == "stored" else "literal"


def _actor_defaults_validator(value: str, ctx: ValidatorContext) -> ActorDefaultsMode:
    """Refuse a ``TASKQ_ACTOR_DEFAULTS`` value outside ``literal``/``stored``.

    A validator hook rather than the built-in ``regex=`` constraint, matching
    the boot-policy pattern: hooks run on every load path including
    ``load_from_dict(..., validate=False)``, so a typo cannot silently load a
    permissive default.
    """
    return validate_actor_defaults_mode(value, what=ctx.field_name)


def _enqueue_token_validator(value: SecretStr | None, ctx: ValidatorContext) -> SecretStr | None:
    """Reject an enqueue bearer token that can never be presented over HTTP.

    Same startup validation as the health token and the bearer dependencies, so
    a trailing newline from a mounted secret file fails the settings load
    instead of booting the enqueue router into permanent 401 answers. The
    secret is never echoed in the error message.
    """
    if value is None:
        return None
    raw = value.get_secret_value()
    try:
        validate_bearer_token_value(raw, field_name=ctx.field_name)
    except ValueError as exc:
        # dotenvmodel masks sensitive-field validator failures by default; the
        # shared helper's message names the rule and never echoes the token,
        # so opt in to the curated diagnostic with the masked value.
        raise ConstraintViolationError(
            field_name=ctx.field_name,
            value=None,
            constraint="bearer_token",
            error_msg=str(exc),
            env_var_name=ctx.env_var_name,
            safe_message=True,
        ) from None
    return value


_VALID_WORKER_BOOT_POLICIES: Final = ("warn", "error")


def _worker_boot_policy_validator(value: str, ctx: ValidatorContext) -> WorkerBootPolicy:
    """Refuse a worker boot policy outside the closed ``warn``/``error`` set.

    A validator hook rather than the built-in ``regex=`` constraint, for the
    same reason as ``_schema_name_validator``: built-in constraints are
    skipped under ``load_from_dict(..., validate=False)`` while hooks always
    run, and a typo that silently loaded as ``warn`` would leave an operator
    believing the deployment refuses an untrustworthy boot when it does not.
    The Literal annotation already makes dotenvmodel's coercion reject an
    unknown environment value; the hook is the same closed set enforced for
    every other path that hands the field a value, and the sibling boot
    policies reuse it verbatim.
    """
    if value not in _VALID_WORKER_BOOT_POLICIES:
        raise ValueError(
            f"{ctx.field_name} must be one of {', '.join(_VALID_WORKER_BOOT_POLICIES)}, "
            f"got {value!r}"
        )
    # Narrowed by the membership check above; spelled out so the returned value
    # and the declared Literal cannot drift apart.
    return "error" if value == "error" else "warn"


_VALID_FRAME_ANCESTORS = frozenset({"none", "self"})


def _frame_ancestors_validator(value: str, ctx: ValidatorContext) -> str:
    """Reject anything that is not a closed framing policy.

    Why fail rather than fall back to the default: a typo that silently became
    'no header' would take the clickjacking defence off in exactly the
    deployment whose operator believed they had configured it.
    """
    normalized = value.strip().lower().strip("'")
    if normalized not in _VALID_FRAME_ANCESTORS:
        raise ValueError(
            f"{ctx.field_name} must be one of {sorted(_VALID_FRAME_ANCESTORS)}, got {value!r}"
        )
    return normalized


def _schema_name_validator(value: str, ctx: ValidatorContext) -> str:
    """Validate `schema_name` against the canonical identifier regex.

    A validator hook rather than `regex=` deliberately. `regex=` is a
    dotenvmodel BUILT-IN constraint, and built-in constraints are skipped under
    `load_from_dict(..., validate=False)`, while validator hooks always run.
    `schema_name` is the one setting that reaches raw SQL as an interpolated
    identifier, so it is the last field that should be skippable.

    Not currently reachable in production -- `validate=False` appears only in
    test fixtures, and every interpolation site independently re-checks
    `_IDENT_RE`, which is genuine defence in depth. This closes the landmine
    before some future config-reload path steps on it. The same class was
    already fixed for `log_format` for the same reason.
    """
    if not _IDENT_RE.match(value):
        raise ValueError(
            f"{ctx.field_name} must be a valid SQL identifier "
            f"([A-Za-z_][A-Za-z0-9_]*), got {value!r}"
        )
    if len(value) > 63:
        # namedatalen is 64 including the terminator, so Postgres silently
        # truncates longer identifiers, while Redis channel templates
        # interpolate the full string, quietly diverging between stores.
        # A length cap belongs in this hook, not `max_length=`, because
        # built-in constraints are skipped under validate=False (see above).
        # Chars == bytes here: _IDENT_RE already admitted only ASCII.
        raise ValueError(
            f"{ctx.field_name} must be at most 63 characters (Postgres "
            f"NAMEDATALEN truncates longer identifiers), got {len(value)} characters"
        )
    # Every NOTIFY channel is derived from the schema; one that overflows
    # the identifier limit is a listener that silently hears nothing, so
    # the derivation is exercised here, at load, where it can refuse.
    try:
        check_channels_fit(value)
    except ValueError as exc:
        raise ValueError(f"{ctx.field_name}: {exc}") from exc
    return value


def _finite_float_or_none(value: float | None, ctx: ValidatorContext) -> float | None:
    """``_finite_float`` for a field whose ``None`` means "unset".

    ``None`` is dotenvmodel's "no value" sentinel and is left alone; any
    supplied value must still be finite (:func:`_finite_float`), including
    under ``validate=False`` when the built-in finite check does not run.
    """
    if value is None:
        return None
    return _finite_float(value, ctx)


def _redis_protocol_validator(value: int | None, ctx: ValidatorContext) -> RedisProtocol | None:
    """Validate ``redis_protocol`` against the supported RESP versions (2 or 3).

    Runs on every load path, ``validate=False`` included. The field's
    ``Literal[2, 3]`` annotation states the closed set statically, and this
    hook preserves TaskQ's explicit runtime check for every input path.
    """
    if value is None:
        return None
    try:
        return validate_redis_protocol(value)
    except ValueError as exc:
        raise ValueError(f"{ctx.field_name}: {exc}") from exc


def _pool_min_size_validator(value: str, ctx: ValidatorContext) -> str:
    """Refuse a ``pool_min_size`` that is neither ``auto`` nor a count.

    The field is a choice token rather than a number because the public
    surface is a string: ``pool_min_size`` has been a ``str`` since before
    this hook existed, and :func:`taskq.connections.resolve_pool_min_size`
    parses it at the pool sites, so widening it to
    ``int | Literal["auto"]`` would change the type callers read. Validating
    in the hook (rather than with ``regex=``) keeps the check running under
    ``load_from_dict(..., validate=False)``, the same reason
    ``_schema_name_validator`` uses a hook, and rejecting ``-1`` here is what
    stops a negative floor reaching asyncpg, which refuses it with a bare
    ValueError naming no setting.
    """
    text = str(value).strip().lower()
    if text == POOL_MIN_SIZE_AUTO:
        return POOL_MIN_SIZE_AUTO
    if text.isdecimal():
        return text
    raise ValueError(
        f"{ctx.field_name} must be '{POOL_MIN_SIZE_AUTO}' or a non-negative "
        f"integer (the asyncpg connection floor), got {value!r}"
    )


def _finite_float(value: float, ctx: ValidatorContext) -> float:
    """Refuse a non-finite float (``nan``/``inf``) in any duration or budget field.

    Why a validator hook rather than relying on dotenvmodel's built-in
    finite check: a heartbeat interval of ``nan`` loads clean through
    every comparison-built bound (``nan < ge`` is ``False``) and then
    schedules every beat on ``nan``, and a ``result_max_bytes`` of
    ``nan`` defeats the size cap the same way (``len(data) > nan`` is
    always ``False``). dotenvmodel only applies its finite check to a
    field that declares a numeric bound, and skips built-in constraints
    entirely under ``load_from_dict(..., validate=False)``; the hook
    covers the unconstrained float fields and every unvalidated load,
    the same property ``_log_format_validator`` documents.

    Finiteness only: the sign and magnitude bounds stay where they are
    declared (``ge``/``gt``/``le``), so each field's own constraint keeps
    its precise message, and the documented zero/negative forms
    (``ge=0`` grace fields, the lock budgets' "0 (or less) waits
    indefinitely" GUC convention) stay legal.

    Defined before the settings classes: the float ``Field`` declarations
    in both ``TaskQSettings`` and ``WorkerSettings`` reference this hook
    at class-body time.
    """
    if not math.isfinite(value):
        raise ValueError(f"{ctx.field_name} must be a finite number, got {value}")
    return value


def _positive_finite_float(value: float, ctx: ValidatorContext) -> float:
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{ctx.field_name} must be > 0 and finite, got {value}")
    return value


class LibpqPostgresDsn(PostgresDsn):
    """PostgreSQL DSN restricted to the libpq schemes ``postgresql://`` and ``postgres://``.

    TaskQ dials raw ``asyncpg`` and never SQLAlchemy, so a URL scheme carrying
    a SQLAlchemy ``+driver`` suffix (``postgresql+asyncpg://``) names a driver
    TaskQ never loads. Refusing that scheme while settings load names the
    setting which carried it; left to the connection attempt, the same mistake
    surfaces only when the first pool dials, far from the configuration at
    fault.

    Declares the ``allow_driver`` knob and nothing else. dotenvmodel keeps its
    built-in credential-free scheme diagnostic only for a ``PostgresDsn``
    subclass which overrides no construction, parsing, or validation hook; a
    hook here would downgrade the refusal to a generic "invalid value".

    Defined before the settings classes: :class:`TaskQSettings` constructs the
    default DSN in its class body.
    """

    allow_driver: ClassVar[bool] = False


class TaskQSettings(DotEnvConfig):
    """Top-level TaskQ runtime configuration."""

    env_prefix = "TASKQ_"

    # Not Fields: split-DSN resolution state, written by post_load(), plus the
    # two provenance markers. A marker is set by the field's own after-hook when
    # a load supplies a non-blank value, and cleared by ``_resolve_pg_dsns()``
    # when the current load did not; ``fields_set`` alone cannot answer that
    # afterwards, because resolution writes the role fields it fills and a blank
    # optional DSN is supplied yet unset.
    _split_dsns: bool = False
    _dsn_resolved: bool = False
    _pg_dsn_direct_explicit: bool = False
    _pg_dsn_pooled_explicit: bool = False

    pg_dsn: LibpqPostgresDsn = Field(
        default=LibpqPostgresDsn("postgresql://taskq:taskq@localhost:5432/taskq"),
        description="TASKQ_PG_DSN. Base Postgres DSN used as the fallback for both "
        "pg_dsn_direct and pg_dsn_pooled when role-specific DSNs are not set.",
    )
    pg_dsn_direct: LibpqPostgresDsn | None = Field(
        default=None,
        description="TASKQ_PG_DSN_DIRECT. Direct (non-PgBouncer) Postgres DSN for "
        "session-scoped roles: worker dispatcher_pool, heartbeat_pool, slot pool, "
        "notify_conn, and leader_conn, plus migrations, admin UI, doctor, and "
        "session-scoped workflow flows commands. Falls back to pg_dsn when unset (unless only "
        "TASKQ_PG_DSN_POOLED was configured without a base TASKQ_PG_DSN).",
    )
    pg_dsn_pooled: LibpqPostgresDsn | None = Field(
        default=None,
        description="TASKQ_PG_DSN_POOLED. Pooled Postgres DSN (may route through "
        "transaction-mode PgBouncer) for short transactional roles: worker_pool "
        "and CLI client commands (`taskq dlq *`, `taskq job cancel/retry/cancel-where`). "
        "Falls back to pg_dsn when explicitly set, else pg_dsn_direct.",
    )

    @field_validator("pg_dsn_direct")
    def _mark_pg_dsn_direct_explicit(
        self, value: LibpqPostgresDsn | None, _ctx: ValidatorContext
    ) -> LibpqPostgresDsn | None:
        # Runs only for a value an external layer supplied (never on the field
        # default, which is ``None``, and never on ``None``), so this is the one
        # point that knows the operator configured this role.
        self._pg_dsn_direct_explicit = True
        return value

    @field_validator("pg_dsn_pooled")
    def _mark_pg_dsn_pooled_explicit(
        self, value: LibpqPostgresDsn | None, _ctx: ValidatorContext
    ) -> LibpqPostgresDsn | None:
        self._pg_dsn_pooled_explicit = True
        return value

    pg_is_pooled: bool = Field(
        default=False,
        description="TASKQ_PG_IS_POOLED. Declare that the DSN(s) TaskQ builds pools "
        "from route through a transaction-mode pooler (PgBouncer pool_mode=transaction, "
        "RDS Proxy, Supavisor). asyncpg cannot detect a pooler from the wire protocol - "
        "PgBouncer speaks plain Postgres - so the operator declares the topology. When "
        "True every pool that actually reaches the declared pooler disables the "
        "prepared-statement cache (statement_cache_size=0, "
        "max_cached_statement_lifetime=0, overriding "
        "TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME) so a prepared "
        "statement can never outlive the server connection a pooler remaps underneath it. "
        "Direct roles in a split-DSN topology keep their caches, and "
        "TASKQ_PG_POOLER_PREPARED_STATEMENTS can re-enable them on pooler-facing roles. "
        "The worker treats pooler-remap statement errors (SQLSTATE 26000 "
        "unnamed_prepared_statement, 42P05 duplicate_prepared_statement) as transient "
        "instead of loud surprises. Applies only to pools TaskQ builds: bring-your-own "
        "pools (WorkerConnections factories, a caller-supplied pool) must set the same "
        "create_pool kwargs themselves. Leave False when every DSN reaches Postgres "
        "directly.",
    )
    pg_pooler_prepared_statements: bool = Field(
        default=False,
        description="TASKQ_PG_POOLER_PREPARED_STATEMENTS. Opt into prepared "
        "statements across a transaction-mode pooler, for a PgBouncer >= 1.21 "
        "configured with max_prepared_statements (or a pooler that likewise "
        "tracks server-side prepared statements). Under TASKQ_PG_IS_POOLED the "
        "statement cache is otherwise forced to 0/0; setting this keeps the "
        "tuned TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME "
        "pair on the pooler-facing roles instead. Only correct when the pooler "
        "really does track prepared statements across server-connection remaps: "
        "on a plain transaction-mode pooler the first "
        "rebind fails with SQLSTATE 26000. Leave False unless the pooler is "
        "configured for it.",
    )
    pg_direct_tls: bool = Field(
        default=False,
        description="TASKQ_PG_DIRECT_TLS. Connect to Postgres with direct TLS "
        "(TLS from the first byte, negotiated by the postgresql ALPN protocol, "
        "PostgreSQL 17+) instead of STARTTLS. Applied to every pool TaskQ builds "
        "and every dedicated connection it opens. Requires an explicit "
        "sslmode=require, verify-ca or verify-full in the DSN: the setting is "
        "rejected with a dotenvmodel ValidationError at settings load when the DSN "
        "carries no sslmode or sslmode=disable/allow/prefer, which negotiate STARTTLS. Leave False "
        "(the default) for STARTTLS, for a PgBouncer in front of PostgreSQL, or "
        "for a server without TLS.",
    )
    schema_name: str = Field(
        default="taskq",
        validator=_schema_name_validator,
        description="Postgres schema for all TaskQ tables.",
    )
    queues_strict: bool = Field(
        default=False,
        description="TASKQ_QUEUES_STRICT. When True, the enqueue-time "
        "unserved-queue check becomes HARD: a submit whose queue no "
        "registered actor's assignment routes to raises UnknownQueueError "
        "before any backend write (covering direct enqueues, every batch "
        "arm, and sub-job fan-out), instead of storing an orphaned row on "
        "a queue no worker claims. The worker-side twin fails the boot "
        "when a configured queue (TASKQ_QUEUES) has no registered actor "
        "routing to it — worker-only, because actors register only there. "
        "Default False: the unserved-queue NOTE stays the only signal. "
        "Per-submit escape: allow_unregistered=True for genuinely dynamic "
        "queue names.",
    )
    actor_defaults: ActorDefaultsMode = Field(
        default="literal",
        validator=_actor_defaults_validator,
        description="TASKQ_ACTOR_DEFAULTS. Selects where producer enqueue paths "
        "read an actor's priority and tag defaults. 'literal' (the default) "
        "applies the @actor(priority=..., tags=...) declaration and ignores "
        "stored actor_config columns. 'stored' prefers non-NULL stored "
        "default_priority and actor_tags (including 0 and ()) and falls back "
        "to the declaration when the column is NULL, the row is missing, or "
        "the capacity cache has no snapshot. 'stored' requires a backend "
        "with get_actor_snapshots and fails fast with TypeError on a "
        "custom backend that does not implement get_actor_snapshots; "
        "transient or malformed snapshot "
        "reads keep the last good snapshot, or fall back to the declaration "
        "when no snapshot has loaded. Server-side fires (cron, DST "
        "allof twins, and Admin run-now) ignore this switch: non-NULL stored "
        "values always win there, with NULL falling back to the declaration.",
    )
    redis_url: RedisDsn | None = Field(
        default=None,
        description="Optional Redis URL. Required for real-time progress fanout.",
    )
    redis_protocol: RedisProtocol | None = Field(
        default=None,
        validator=_redis_protocol_validator,
        description="TASKQ_REDIS_PROTOCOL. Optional Redis wire protocol version "
        "(2 for RESP2, 3 for RESP3). Default None leaves any ?protocol= query "
        "parameter in TASKQ_REDIS_URL or redis-py's default (RESP3) intact. "
        "Set to 2 for brokers such as Dragonfly or deployments requiring RESP2. "
        "When the Redis URL carries a ?protocol= query parameter, the URL "
        "parameter takes precedence in redis-py's from_url.",
    )
    environment: str | None = Field(
        default=None,
        description="TASKQ_ENVIRONMENT. Deployment environment label. The "
        "unauthenticated-admin WARNING ('admin-ui-no-auth') fires in EVERY "
        "environment whenever the admin UI is served without auth_dependency. "
        "'dev' and 'development' additionally skip the fail-closed "
        "RuntimeError (the WARNING then notes the absence is the dev "
        "exemption); any other value (or None/empty) fails closed when "
        "admin_ui_require_auth is True.",
    )
    admin_max_sse_connections: int = Field(
        default=50,
        ge=1,
        description="TASKQ_ADMIN_MAX_SSE_CONNECTIONS. Maximum concurrent SSE "
        "connections the admin UI will serve. Used to size the connection-limit "
        "semaphore.",
    )
    progress_max_sse_connections: int = Field(
        default=DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS,
        ge=1,
        description="TASKQ_PROGRESS_MAX_SSE_CONNECTIONS. Maximum concurrent "
        "per-job progress SSE streams each standalone progress router or admin "
        "app will serve; each owns its own budget. Each stream holds a "
        "Redis pubsub subscription and an asyncio task for as long as the "
        "client stays connected, so an uncapped endpoint is a resource-"
        "exhaustion surface on the app hosting the pipeline. Changing the "
        "limit by replacing an app's admin bundle installs a fresh budget "
        "for new streams while in-flight streams finish and release on the "
        "old one, so old and new streams can briefly overlap during the "
        "change.",
    )
    progress_require_auth: bool = Field(
        default=True,
        description="TASKQ_PROGRESS_REQUIRE_AUTH. When True (the default), "
        "taskq.web.progress.create_router raises RuntimeError if "
        "auth_dependency is None in a non-dev environment, failing closed. "
        "Set to False to suppress the error and allow unauthenticated "
        "per-job progress/state endpoints in non-dev (not recommended - only "
        "for deployments that authenticate at the ingress).",
    )
    enqueue_require_auth: bool = Field(
        default=True,
        description="TASKQ_ENQUEUE_REQUIRE_AUTH. When True (the default), "
        "taskq.web.enqueue.create_router raises RuntimeError if neither "
        "auth_dependency nor TASKQ_ENQUEUE_TOKEN is configured in a non-dev "
        "environment, failing closed. Set to False to suppress the error and "
        "serve the enqueue router without authentication in non-dev (not "
        "recommended - only for deployments that authenticate at the ingress).",
    )
    enqueue_token: SecretStr | None = Field(
        default=None,
        validator=_enqueue_token_validator,
        description="TASKQ_ENQUEUE_TOKEN. Bearer token for machine-to-machine "
        "access to taskq.web.enqueue routes. Distinct from the admin UI and "
        "health/metrics credentials. Must be a non-empty printable ASCII token "
        "with no spaces, tabs, or ASCII control characters (0x00-0x1F, 0x7F), "
        "so secrets with trailing newlines fail fast at settings load instead "
        "of booting the router into permanent 401 responses. When "
        "auth_dependency is also passed to create_router, the explicit "
        "dependency wins and this token is ignored with a startup warning.",
    )
    enqueue_max_body_bytes: int = Field(
        default=1_048_576,
        ge=64,
        le=104_857_600,
        description="TASKQ_ENQUEUE_MAX_BODY_BYTES. Largest request body the "
        "HTTP enqueue router accepts, in bytes (default 1 MiB, bounds 64 to "
        "100 MiB). Declared Content-Length values above the bound are refused "
        "before the body is read, and chunked or understated bodies are cut "
        "off during the read.",
    )
    runs_require_auth: bool = Field(
        default=True,
        description="TASKQ_RUNS_REQUIRE_AUTH. When True (the default), "
        "taskq.web.runs.create_router raises RuntimeError if auth_dependency "
        "is None in a non-dev environment, failing closed. Set to False to "
        "suppress the error and allow unauthenticated run-review, step-I/O, "
        "decision, and job-lineage endpoints in non-dev (not recommended - "
        "only for deployments that authenticate at the ingress).",
    )
    admin_host: str = Field(
        default="0.0.0.0",  # noqa: S104  # Why: default bind address for the admin UI server; production deployments override via TASKQ_ADMIN_HOST env var.
        description="TASKQ_ADMIN_HOST. Bind address for ``taskq ui serve``.",
    )
    admin_port: int = Field(
        default=8080,
        ge=1,
        le=65535,
        description="TASKQ_ADMIN_PORT. Bind port for ``taskq ui serve``.",
    )
    admin_url: str = Field(
        default="http://localhost:8080",
        description="TASKQ_ADMIN_URL. Public base URL of the admin UI as seen "
        "from a browser. Used by the example trigger app to construct redirect "
        "URLs after enqueueing. In a shared-container deployment this is the "
        "external address of the admin process (e.g. http://localhost:8001). "
        "Override when admin and trigger app are on different hosts or ports.",
    )
    admin_ui_polling_interval_seconds: float = Field(
        default=2.0,
        ge=0.1,
        description="TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS. How often polling admin "
        "pages refresh PG in polling/degraded mode (the dead-letter pages do not poll). "
        "Injected as poll_interval_ms into every template.",
        validator=_finite_float,
    )
    admin_worker_liveness_seconds: int = Field(
        default=30,
        ge=1,
        description="TASKQ_ADMIN_WORKER_LIVENESS_SECONDS. How recently a worker "
        "must have written last_seen_at to count as alive: it drives the admin "
        "UI's 'queue has pending or scheduled jobs but no alive worker' banner and the "
        "leader's watchdog_healthy verdict, and on the worker side the leader's "
        "taskq.queue.live_workers gauge and the stranded-jobs detector's "
        "unserved-queue arm. Must comfortably exceed "
        "TASKQ_HEARTBEAT_INTERVAL (default 10 s), so the default 30 s is three "
        "beats; a deployment that lengthens the heartbeat, or whose PG is "
        "cross-region, has to raise this or every healthy worker reads as dead. "
        "Measured by the PostgreSQL server clock (statement_timestamp() for these "
        "admin reads), never by the admin process's own clock.",
    )
    admin_ui_allow_rate_limit_reset: bool = Field(
        default=False,
        description="TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET. When True, the admin UI "
        "shows a reset button on the rate-limits page and serves the "
        "POST /rate-limits/{bucket_name}/reset endpoint. Default False "
        "for safety - prevents accidental resets in production.",
    )
    admin_ui_allow_dlq_redrive: bool = Field(
        default=False,
        description="TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE. When True, the admin UI "
        "shows Redrive controls on the dead-letters pages and serves the "
        "POST /dead-letters/{id}/redrive and POST /dead-letters/redrive "
        "endpoints. Default False for safety - a redrive re-queues failed "
        "work, so it is a second opt-in on top of TASKQ_ADMIN_ACTIONS_ENABLED "
        "(both must be true). Discard stays available whenever admin actions "
        "are enabled: it only closes episodes and never re-runs work.",
    )
    admin_ui_allow_bulk_cancel: bool = Field(
        default=False,
        description="TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL. When True, the admin UI "
        "serves GET and POST /jobs/bulk-cancel: the review page that counts the "
        "jobs a filter would cancel, and the write that cancels them up to "
        "TASKQ_ADMIN_BULK_CANCEL_MAX at a time. Default False for safety - it "
        "is the widest admin mutation (one confirmed action can cancel "
        "thousands of rows), so it is a second opt-in on top of "
        "TASKQ_ADMIN_ACTIONS_ENABLED (both must be true).",
    )
    admin_bulk_cancel_max: int = Field(
        default=500,
        ge=1,
        le=10_000,
        description="TASKQ_ADMIN_BULK_CANCEL_MAX. The most jobs one "
        "POST /jobs/bulk-cancel may write. The review page probes for "
        "this many plus one matching jobs and refuses with 409 before "
        "writing anything when the target is larger, and the write itself "
        "carries the same bound (Backend.cancel_where max_affected), so the "
        "cap holds even when rows appear between the probe and the write. "
        "Bounded to 1-10000: one confirmed click must stay reviewable.",
    )
    admin_ui_require_auth: bool = Field(
        default=True,
        description="TASKQ_ADMIN_UI_REQUIRE_AUTH. When True (the default), "
        "create_router raises RuntimeError if auth_dependency is None in a "
        "non-dev environment, failing closed. Set to False to suppress the "
        "error and allow an unauthenticated admin UI in non-dev (not "
        "recommended - only for air-gapped or localhost-only deployments).",
    )
    admin_ui_workflows_enabled: bool = Field(
        default=True,
        description="TASKQ_ADMIN_UI_WORKFLOWS_ENABLED. When False, the admin "
        "UI serves no workflow surface: the Workflows tab, the /workflows "
        "pages, the /api/runs/* and flow-progress routes, and the /sse/holds "
        "feed all answer 404, and the pages that name a workflow run render "
        "its id without a link. Workflow-row safety guards are unaffected: a "
        "workflow-owned job still refuses the generic cancel/retry/redrive "
        "verbs. This switch governs create_router() and taskq ui serve; a "
        "router built with compile_admin_router fixes its workflow surface "
        "at compile time from the required enable_workflows parameter, and "
        "bound settings cannot add or remove routes there. Set it for "
        "deployments that use TaskQ as a job queue only.",
    )
    admin_ui_frame_ancestors: str = Field(
        default="none",
        validator=_frame_ancestors_validator,
        description="TASKQ_ADMIN_UI_FRAME_ANCESTORS. Who may frame admin pages: "
        "'none' (the default, nobody) or 'self' (the admin UI's own origin, for "
        "a host app that embeds the admin UI in its own dashboard). Emitted as "
        "both 'Content-Security-Policy: frame-ancestors ...' and the legacy "
        "'X-Frame-Options' (DENY / SAMEORIGIN). CSRF is no defence against UI "
        "redress: the framed page is the real, authenticated, same-origin page, "
        "so a tricked click carries a valid token.",
    )
    admin_ui_secure_cookies: bool = Field(
        default=True,
        description="TASKQ_ADMIN_UI_SECURE_COOKIES. Sets the 'Secure' flag on the "
        "admin UI's CSRF cookie. A configured value, not one inferred from "
        "request.url.scheme: behind a TLS-terminating edge (Azure Application "
        "Gateway, App Service) the app sees plain http, so an inferred flag is "
        "silently dropped on a connection the browser reached over HTTPS. Set "
        "False only for local http dev, where a Secure cookie is rejected by "
        "the browser and the admin UI stops working.",
    )
    admin_acquire_timeout: float = Field(
        default=DEFAULT_ADMIN_ACQUIRE_TIMEOUT,
        gt=0,
        description="TASKQ_ADMIN_ACQUIRE_TIMEOUT (seconds). Bounds every wait an "
        "admin UI, progress, HTTP enqueue, or SAML login callback request makes "
        "for a backend resource before its own query runs: Postgres pool "
        "checkouts (including shared SAML replay-store checkouts), HTTP enqueue "
        "strict queue resolution and enqueue checkouts, and Redis reads. Shared "
        "across these web routers in the same process, so tuning it affects all "
        "mounted surfaces together. A pool with every connection wedged, or a "
        "black-holed broker, answers the request with 503 (Retry-After: 2) - or "
        "fails closed on SAML callback - after this long instead of hanging it - "
        "and every other request behind it - until the client gives up. The "
        "`taskq flows cancel` and `taskq flows retry` commands bound their pool "
        "checkouts by the same value, so a saturated pool fails the command "
        "instead of hanging it. The query itself is bounded by the pool's "
        "command_timeout.",
        validator=_finite_float,
    )
    schedule_drain_statement_timeout_ms: float = Field(
        default=DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
        ge=50.0,
        le=86_400_000.0,
        description="TASKQ_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS (milliseconds). "
        "Server-side statement_timeout applied via SET LOCAL to each batch of "
        "foreground schedule bulk drains (disable_schedules_for_actors, "
        "recover_auto_disabled_schedules, and prune_orphan_schedules). Decoupled from "
        "event_writer_statement_timeout_ms because schedule drains never write "
        "job_events and are not bounded by reclaim_event_visibility_delay.",
        validator=_finite_float,
    )
    admin_actions_enabled: bool = Field(
        default=False,
        description="TASKQ_ADMIN_ACTIONS_ENABLED. When True, the admin UI permits "
        "state-changing actions: run schedule now, enable/disable/skip a "
        "schedule, retry job, cancel job, pause/resume a queue, and set or "
        "clear a queue's max_concurrent cap. "
        "Default False - prevents on-demand triggering of registered business "
        "logic, and silent suppression of scheduled work, via the admin UI "
        "without explicit opt-in. Separate from "
        "auth_dependency, which controls read access to all admin routes.",
    )

    # -- Managed identities -----------------------------------------------
    pg_credential_provider: str | None = Field(
        default=None,
        description="TASKQ_PG_CREDENTIAL_PROVIDER. Module:attr reference to a "
        "PgCredentialProvider (e.g. myapp.auth:make_provider) - an instance, a "
        "zero-arg factory returning one, or the provider class. Every Postgres "
        "pool and dedicated connection is then built through it, so SIGHUP / "
        "TASKQ_RELOAD_INTERVAL rotate real credentials. Name "
        "taskq.auth:USE_STATIC_CREDENTIALS to keep the static DSN deliberately; "
        "it is the only ref that may coexist with TASKQ_POOL_MIN_SIZE > 0, since "
        "nothing rotates on that path. The --pg-credential-provider option on "
        "Postgres-backed CLI commands overrides it. The ref is "
        "resolved, not validated, at load time: the import lives in taskq.auth so "
        "a bad ref exits 1 from the CLI with a pointed message instead of a "
        "settings traceback. See docs/guides/managed-identities.md.",
    )
    redis_credential_provider: str | None = Field(
        default=None,
        description="TASKQ_REDIS_CREDENTIAL_PROVIDER. Module:attr reference to a "
        "RedisCredentialProvider, in the same shapes as pg_credential_provider. "
        "Requires TASKQ_REDIS_URL unless the ref resolves to "
        "taskq.auth:USE_STATIC_CREDENTIALS, directly or from a factory. "
        "Overridden by --redis-credential-provider.",
    )
    reload_interval: float | None = Field(
        default=None,
        gt=0,
        validator=_finite_float_or_none,
        description="TASKQ_RELOAD_INTERVAL (seconds). Cadence of the credential "
        "hot-reload (the same path as SIGHUP) on the worker, the workgroup "
        "supervisor's provider-backed health pool, and `taskq ui serve`: every "
        "provider-backed pool and connection is rebuilt on a "
        "fresh credential with no external signal required - the rotation "
        "path for platforms without SIGHUP (e.g. Windows) and for hands-off "
        "scheduled rotation (e.g. ~720s for AWS IAM's 15-minute tokens). "
        "Unset, the cadence is derived from the lease the provider grants "
        "when it reports one (a Vault dynamic credential is rebuilt at half "
        "its lease TTL - see taskq.auth.ReloadSchedule); a username-bearing "
        "provider that reports no lease then warns at startup, and only "
        "SIGHUP / deps.request_reload() rotate it. Only factory-backed "
        "resources are rebuilt; DSN/static credentials are unaffected.",
    )

    # -- sso / saml -------------------------------------------------------
    sso_backend: str = Field(
        default="none",
        validator=_sso_backend_validator,
        description="TASKQ_SSO_BACKEND. Selects the SSO backend for the admin UI: "
        "'none' (default, unauthenticated/BYO-auth), 'oidc' (taskq[oidc]), "
        "or 'saml' (taskq[saml]). See docs/guides/sso.md.",
    )
    # Why SecretStr: the bearer credential for the health/metrics routes ,
    # same dotenvmodel-native masking rationale as the sso secrets. Two
    # properties the token guards rely on: a SecretStr is falsy exactly when
    # its secret is empty (dotenvmodel 1.10 added __bool__), and an unset env
    # var loads the field as None , hence the Optional annotation. Blankness
    # is deliberately NOT consulted: a whitespace-only token must stay truthy
    # so validate_bearer_token_value rejects it rather than treating it as no
    # token at all. DSN fields stay their BaseDsn types (their own repr
    # already masks passwords).
    health_token: SecretStr | None = Field(
        default="",
        description="TASKQ_HEALTH_TOKEN. Bearer token for machine-to-machine "
        "access to the health/metrics endpoints that `taskq ui serve` exposes "
        "and the workgroup supervisor's aggregate TCP health listener "
        "(`[supervisor].health_port` / `TASKQ_HEALTH_PORT`): when set, those "
        "surfaces require a matching 'Authorization: Bearer <token>' header. "
        "Must be a non-empty printable ASCII token with no spaces, tabs, or "
        "ASCII control characters (0x00-0x1F, 0x7F), so secrets with trailing "
        "newlines fail fast at startup/validation instead of booting into "
        "permanent 401 responses. Standalone and child worker health listeners "
        "never check it - the worker unix socket is guarded by filesystem "
        "permissions, and a standalone `taskq worker` TCP listener "
        "(`TASKQ_HEALTH_PORT`) and Prometheus scrape listener "
        "(`TASKQ_METRICS_PORT` / `[[workers]].metrics_port`) answer without a "
        "credential, so keep those ports pod-network-only. Leave empty for "
        "unauthenticated access - but see health_require_token, which fails "
        "closed on an empty token outside dev.",
    )
    health_require_token: bool = Field(
        default=True,
        description="TASKQ_HEALTH_REQUIRE_TOKEN. When True (the default), "
        "both `taskq ui serve` and the workgroup supervisor's aggregate TCP "
        "health listener raise RuntimeError if health_token is empty in a "
        "non-dev environment, failing closed. Set to False to suppress the "
        "error and allow unauthenticated health/metrics endpoints in non-dev "
        "(e.g. when relying on network policy / cluster-internal-only access "
        "instead of a bearer token. Many k8s liveness/readiness "
        "probes don't send auth headers by default, so enabling the token "
        "may require updating the probe config too).",
    )
    migrate_on_start: bool = Field(
        default=False,
        description="TASKQ_MIGRATE_ON_START. When True, apply pending migrations "
        "before the admin UI accepts its first request. Aborts startup "
        "if migrations fail. Consumed ONLY by `taskq ui serve` -- the worker "
        "ignores it (and warns when it is set), because N worker replicas "
        "racing to migrate is the concurrent-migration hazard migrations are "
        "supposed to avoid. Migrate from a pre-deploy job or init container.",
    )
    # -- Idempotency ------------------------------------------------------
    idempotency_key_max_bytes: int = Field(
        default=MAX_IDEMPOTENCY_KEY_BYTES,
        ge=1,
        le=IDEMPOTENCY_KEY_BYTES_CEILING,
        description="TASKQ_IDEMPOTENCY_KEY_MAX_BYTES. Maximum UTF-8 byte "
        "length of idempotency_key, and of idempotency_scope, each. Bytes "
        "rather than characters because the real bound is the composite "
        "unique index jobs_idempotency_scope_key_uniq: a btree v4 entry "
        "cannot exceed 2704 bytes, counted encoded. The ceiling keeps "
        "scope + key + index-tuple overhead under that, so no value here "
        "can turn a valid enqueue into a raw Postgres 'index row size ... "
        "exceeds btree version 4 maximum'. Raise it when keys are derived "
        "from URLs, composite business keys or opaque vendor cursors.",
    )

    # -- Postgres statement cache (asyncpg) -------------------------------
    # Defaults come from taskq.connections's module constants, the same
    # values every TaskQ-built pool passes explicitly at its construction
    # site (worker role pools, the per-slot transaction pool, the TaskQ
    # client pool, the admin UI pool). One source of truth: a tuning change
    # to a constant moves the settings default with it. taskq.connections
    # imports nothing from this module at runtime, so the dependency stays
    # one-directional.
    statement_cache_size: int = Field(
        default=DEFAULT_STATEMENT_CACHE_SIZE,
        ge=0,
        description="TASKQ_STATEMENT_CACHE_SIZE. Size of the per-connection "
        "prepared-statement LRU asyncpg keeps on TaskQ's role pools. "
        "The per-slot actor pool caps this at 32 entries because actor SQL "
        "is not a closed statement family. asyncpg's default of 100 thrashes on TaskQ's read paths, "
        "list_jobs alone renders 384+ filter-combination SQL variants (a "
        "measured 90-96% steady-state miss rate, each miss re-paying the "
        "Parse/Describe round trips; see docs/guides/ops.md). 512 covers the "
        "variant space with headroom. "
        "0 disables the statement cache. Applies only to pools TaskQ "
        "builds: bring-your-own pools (WorkerConnections factories, a "
        "caller-supplied pool) must pass the same create_pool kwargs "
        "themselves, TaskQ cannot resize a pool it did not build.",
    )
    max_cached_statement_lifetime: int = Field(
        default=DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        ge=0,
        description="TASKQ_MAX_CACHED_STATEMENT_LIFETIME (seconds). How long "
        "a prepared statement may stay in asyncpg's per-connection cache on "
        "every pool TaskQ builds. asyncpg's default of 300 s re-prepares "
        "statements on workers that outlive it; 3600 s (1 h) keeps the "
        "textually-stable write hot loop (dispatch, enqueue, terminal "
        "updates, sweeps) prepared across ticks without pinning prepared "
        "plans for the process lifetime. 0 caches statements indefinitely. "
        "Same TaskQ-built-pools-only scope as statement_cache_size.",
    )
    max_cacheable_statement_size: int = Field(
        default=DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        ge=1024,
        description="TASKQ_MAX_CACHEABLE_STATEMENT_SIZE (bytes). Longest "
        "statement text asyncpg will prepare and cache on every pool TaskQ "
        "builds. asyncpg's own default is 15 KiB, which is below TaskQ's "
        "largest rendered write statement (the comment-stripped dispatch "
        "claim is ~20 KB, the reclaim sweep ~5 KB - the sizes "
        "tests/test_sql_comment_strip.py pins), so with the shipped default "
        "the claim is re-parsed and re-planned on every round no matter what "
        "TASKQ_STATEMENT_CACHE_SIZE says. 128 KiB (the default here) covers "
        "it with headroom. The bound that matters with a raised cap is "
        "memory: the per-connection cost is at most this value times "
        "TASKQ_STATEMENT_CACHE_SIZE. Direct dispatcher connections pin "
        "plan_cache_mode=force_custom_plan at connect and in each release "
        "reset batch, so the cached claim is always planned against its "
        "bound values without an extra claim-round statement. Behind a "
        "prepared-statement-capable transaction pooler the dispatcher keeps "
        "asyncpg's 15 KiB cap for the claim instead, leaving it unnamed and "
        "custom-planned without relying on session state across a remap.",
    )

    # -- Pool lifecycle --------------------------------------------------
    pool_max_inactive_lifetime: float = Field(
        default=300.0,
        ge=0.0,
        description="TASKQ_POOL_MAX_INACTIVE_LIFETIME (seconds). asyncpg "
        "max_inactive_connection_lifetime - closes connections idle "
        "longer than this threshold. It applies to every idle connection "
        "above the pool's maintained floor: with TASKQ_POOL_MIN_SIZE=auto the "
        "floor is 0 on a credential-provider deployment, so every idle "
        "connection recycles and re-authenticates on each replacement, and 1 "
        "on a static-DSN pool, whose single floor connection is kept warm "
        "(set TASKQ_POOL_MIN_SIZE=0 for full recycling). Set to 3600.0 to "
        "match a typical SQLAlchemy "
        "pool_recycle=3600 setting when running alongside an "
        "SQLAlchemy-based service. Applied to every pool TaskQ builds: the "
        "worker's dispatcher/heartbeat/worker pools, the conditional "
        "per-slot transaction pool, the TaskQ client pool, and the CLI/UI "
        "pools. Each pool jitters the value by up to 25% in either "
        "direction, so a fleet booted together does not recycle every warmed "
        "connection on the same tick.",
        validator=_finite_float,
    )
    pool_max_queries: int = Field(
        default=DEFAULT_POOL_MAX_QUERIES,
        ge=1,
        description="TASKQ_POOL_MAX_QUERIES. asyncpg max_queries: how many "
        "queries a pooled connection serves before the pool closes it and "
        "opens a replacement, inline on the releasing checkout. asyncpg's "
        "default of 50 000 recycles a connection every few minutes on a busy "
        "worker, and each replacement pays a TCP connect, a TLS handshake and "
        "a credential fetch on the path of the job that happened to trigger "
        "it. 1 000 000 (the default) keeps recycling as a slow hygiene sweep "
        "instead. The bound interacts with TASKQ_POOL_MAX_INACTIVE_LIFETIME, "
        "which already recycles idle connections.",
    )
    pg_connect_timeout: float = Field(
        default=DEFAULT_PG_CONNECT_TIMEOUT,
        ge=1.0,
        description="TASKQ_PG_CONNECT_TIMEOUT (seconds). Per-host connect "
        "timeout for every pool TaskQ builds (asyncpg's `timeout`; its own "
        "default is 60 s). A black-holed host therefore costs this much per "
        "host before the next one is tried, instead of a minute per host. "
        "Raise it for a cross-region endpoint with a genuinely slow TCP/TLS "
        "handshake; it bounds connection establishment only, never a query "
        "(that is command_timeout).",
        validator=_finite_float,
    )
    pool_min_size: str = Field(
        default=POOL_MIN_SIZE_AUTO,
        validator=_pool_min_size_validator,
        description="TASKQ_POOL_MIN_SIZE. asyncpg min_size for every pool "
        "TaskQ builds: asyncpg 0.32 treats it as a floor it maintains in the "
        "background, exempt from TASKQ_POOL_MAX_INACTIVE_LIFETIME. 'auto' (the "
        "default) resolves to 0 when a credential provider is active, because "
        "a maintained floor pins a connection that then never rotates onto a "
        "fresh credential, and to 1 for pools built from a static DSN, so a "
        "quiet pool keeps one warm connection instead of draining to zero and "
        "making the next caller wait for a full connect. Set an integer to "
        "pin the floor yourself on a static-credential pool; a non-zero value "
        "disables idle recycling for that many connections. Credential-provider "
        "pools reject a non-zero floor because it would prevent credential "
        "rotation.",
    )
    pg_tcp_keepalive: bool = Field(
        default=True,
        description="TASKQ_PG_TCP_KEEPALIVE. Set SO_KEEPALIVE (and the "
        "platform's idle/interval/probe-count options) on every PostgreSQL "
        "socket TaskQ owns: the pooled connections, the dedicated LISTEN and "
        "leader connections, and the per-slot pool. A load balancer or NAT "
        "between a worker and its database drops an idle flow silently; "
        "without keepalive the next statement discovers it as a dead "
        "connection mid-dispatch. Set False only behind a proxy that strips "
        "the option.",
    )

    # -- Enqueue advisory-lock budgets ------------------------------------
    # Defaults are the values of taskq.backend._enqueue's
    # DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS / DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS
    # / DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS (5 s each), written as literals,
    # not imported, because that module binds the asyncpg driver at import
    # time and this module is imported by the driver-free testing boundary
    # (taskq.testing.settings). The PostgresBackend enqueue wrappers read
    # these fields at the lock use sites (the dispatch_oversample plumbing
    # pattern); a deployment that sets none of them keeps the exact
    # pre-knob ceilings the module constants supplied.
    #
    # Declared here rather than on WorkerSettings because enqueue is a
    # client path: a producer process builds TaskQSettings and never a
    # WorkerSettings, so budgets that lived on the subclass were
    # unreachable from the side that actually takes these locks. The
    # client's own per-query pool bound follows these knobs rather than
    # the reverse: TaskQ sizes the pools it builds from them
    # (client._taskq's _CLIENT_POOL_COMMAND_TIMEOUT_SECS floor, re-derived
    # upward by connections.lock_budget_command_timeout_secs when a budget
    # is widened past its default here) and then delivers each budget
    # clamped to 80% of that bound (connections.bounded_lock_budget_ms),
    # so the server-side lock_timeout always fires before the pool's
    # client-side timer and the refusal is the typed one.
    max_pending_lock_timeout_ms: float = Field(
        default=5000.0,
        description="TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS (milliseconds). Bounded "
        "wait for the max_pending advisory lock on the single-enqueue path "
        "(the count-then-insert serialization per capped actor). Exhaustion "
        "raises MaxPendingLockTimeoutError, the same typed backpressure "
        "treatment as a cap rejection, and denials consume retry budget, so "
        "widen this during an outage that slows lock holders rather than "
        "letting the fixed ceiling convert slow holders into refused "
        "enqueues. Widening past the default re-derives the per-query bound "
        "of every pool the TaskQ client builds itself, so the wider budget "
        "is delivered end to end; at or below the default the client path "
        "delivers the budget clamped to 80% of that pool bound, a share of "
        "the 10 s shipped bound exceeds the 5 s default budget, so the "
        "defaults are delivered in full, and the margin is what the "
        "server-side lock_timeout needs to fire "
        "before the pool's own timer. 0 or less waits indefinitely "
        "server-side (the lock_timeout GUC convention shared with the "
        "sibling budgets), a pool TaskQ builds still applies its per-query "
        "bound, so set a large finite value there instead.",
        validator=_finite_float,
    )
    unique_for_lock_timeout_ms: float = Field(
        default=5000.0,
        description="TASKQ_UNIQUE_FOR_LOCK_TIMEOUT_MS (milliseconds). Bounded "
        "wait for the unique_for single-flight advisory lock on the "
        "single-enqueue path (the identity preflight-then-insert "
        "serialization). Exhaustion raises UniqueForLockTimeoutError with "
        "retry-yields-dedup guidance; the correct contention outcome is "
        "usually the dedup return, so a unique_for caller may want a longer "
        "wait than the max_pending budget before giving up on the answer. "
        "Separate knob from max_pending_lock_timeout_ms because the two "
        "budgets bound different semantics (identity dedup vs capacity "
        "admission). Widening past the default re-derives the per-query "
        "bound of every pool the TaskQ client builds itself (see "
        "TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS for the delivery rule); at or "
        "below the default the client path delivers the budget clamped to "
        "80% of that pool bound. 0 or less waits indefinitely server-side "
        "(the lock_timeout GUC convention shared with the sibling budgets) "
        ", a pool TaskQ builds still applies its per-query bound, so set a "
        "large finite value there instead.",
        validator=_finite_float,
    )
    idempotency_lock_timeout_ms: float = Field(
        default=5000.0,
        description="TASKQ_IDEMPOTENCY_LOCK_TIMEOUT_MS (milliseconds). Bounded "
        "wait for the idempotency token INSERT's speculative-lock conflict "
        "on the single-enqueue path, another transaction's UNCOMMITTED row "
        "with the same (idempotency_scope, idempotency_key) pair. On a "
        "transactional consumer the holder is the actor's own open "
        "transaction (unbounded by default), so this budget bounds the "
        "VICTIM; exhaustion raises IdempotencyKeyLockTimeoutError, meaning "
        "the dedup answer could not be determined in time, retry the same "
        "enqueue, which typically dedupes against the now-visible winner. "
        "Widening past the default re-derives the per-query bound of every "
        "pool the TaskQ client builds itself (see "
        "TASKQ_MAX_PENDING_LOCK_TIMEOUT_MS for the delivery rule); at or "
        "below the default the client path delivers the budget clamped to "
        "80% of that pool bound. 0 or less waits indefinitely server-side "
        "(the lock_timeout GUC convention shared with the sibling budgets) "
        ", a pool TaskQ builds still applies its per-query bound, so set a "
        "large finite value there instead.",
        validator=_finite_float,
    )

    # -- Optional TimescaleDB hypertables ---------------------------------
    # On TaskQSettings (not WorkerSettings) because the conversion runs from
    # the `taskq migrate up` deploy step, which loads this model. The
    # retention intervals the conversion derives chunk sizes and policies
    # from stay worker-scoped (TASKQ_ARCHIVE_RETENTION_PERIOD,
    # TASKQ_EVENT_RETENTION_PERIOD); the deploy step loads WorkerSettings for
    # that step, see taskq.timescale.
    timescaledb_hypertables: bool = Field(
        default=False,
        description="TASKQ_TIMESCALEDB_HYPERTABLES. Opt in to TimescaleDB "
        "hypertables for the retention tables (jobs_archive, "
        "job_attempts_archive on their time columns, job_events on "
        "occurred_at) and Timescale-managed retention policies built from "
        "TASKQ_ARCHIVE_RETENTION_PERIOD and TASKQ_EVENT_RETENTION_PERIOD. "
        "Default false: "
        "with the flag off, setup issues ZERO new statements against the "
        "server and behavior is identical to plain Postgres, which remains "
        "fully supported. With the flag true, `taskq migrate up` requires the "
        "server to offer and load the timescaledb extension and fails loudly "
        "naming this setting when it does not (it never silently degrades); "
        "see docs/guides/timescaledb.md. The worker and client never touch "
        "this flag: the conversion is deploy-step DDL, and the sweeps keep "
        "running unchanged alongside the retention policies.",
    )

    # -- Cron payload-factory budget --------------------------------------
    # On TaskQSettings (inherited by WorkerSettings) because both the worker
    # cron tick and the admin UI run-now path enforce this single budget.
    cron_payload_factory_timeout: float = Field(
        default=DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT,
        validator=_positive_finite_float,
        description="TASKQ_CRON_PAYLOAD_FACTORY_TIMEOUT. Single budget "
        "for a cron schedule's payload factory, shared by module resolution, "
        "the off-loop call, and any coroutine it returns, on both scheduled "
        "ticks and admin run-now fires. Default 5.0s. The tick clamps it "
        "to stay strictly inside what is left of the leader's whole-tick "
        "deadline (dispatcher_command_timeout), so a factory that runs and "
        "outlives its granted deadline takes the named per-schedule failure "
        "this setting exists to record, never the whole-tick cancellation; "
        "a value at or above that deadline is therefore an upper bound, not "
        "the effective one. A factory is called only when the leftover can "
        "fund at least min(this value, a quarter of the tick's funded "
        "budget), a smaller leftover funds no call and the schedule is "
        "deferred (next_fire_at advances one tick cadence) rather than "
        "struck: the factory never ran, so there is no evidence against the "
        "schedule, only the schedule whose factory consumed the budget is "
        "failing. That also makes this setting the fairness lever when one "
        "slow-but-successful factory monopolizes the tick budget every tick "
        "(its peers defer indefinitely, watch taskq.cron.budget_deferrals "
        "and the cron-fire-budget-deferred log): set it BELOW the "
        "monopolizing factory's real duration and that factory takes the "
        "strike-and-auto-disable path instead, freeing its peers; raising "
        "dispatcher_command_timeout widens the funded budget the same "
        "resolution needs.",
    )

    @classmethod
    def load_with_overrides(
        cls,
        overrides: Mapping[str, str | None],
        *,
        field_names: Iterable[str] | None = None,
    ) -> Self:
        """Load settings with explicit field values applied before validation.

        *overrides* maps settings **field names** (``pg_dsn``) to raw string
        values, or ``None`` to remove that field's env key from the resolved
        overlay before loading (so a CLI flag such as ``--pg-dsn`` can unset
        ambient split-DSN env vars before validation runs). Each key is
        applied under the env-var spelling :meth:`load` itself derives for
        that field, so a renamed alias or env prefix cannot silently drop it -
        dotenvmodel's ``load_from_dict`` ignores unknown keys, which is
        exactly how a mis-derived override would vanish. Unknown field names,
        in *overrides* or *field_names*, raise :class:`ValueError` naming them
        for the same reason.

        *field_names* narrows the env/``.env`` cascade resolution to the
        listed fields (all of ``cls``'s fields when omitted). A caller that
        must not fail on settings it never reads (a supervisor that must
        not fail on a worker-only field) resolves only what it consumes; an
        *overrides* key may still name a field outside *field_names* when
        it is a valid field of ``cls``.

        With no overrides and no *field_names*, this is plain
        :meth:`load`: the ordinary cascade, validated in full.
        """
        if not overrides and field_names is None:
            return cls.load()

        fields = cls.get_fields()
        selected = list(fields) if field_names is None else list(field_names)
        unknown = sorted({name for name in (*selected, *overrides) if name not in fields})
        if unknown:
            raise ValueError(f"unknown settings field(s): {', '.join(unknown)}")
        env_names = [
            get_env_var_name(name, fields[name][1].alias, cls.env_prefix) for name in selected
        ]
        overlay = cls.resolve_cascade_values(env_names) if env_names else {}
        for field_name, value in overrides.items():
            env_name = get_env_var_name(field_name, fields[field_name][1].alias, cls.env_prefix)
            if value is None:
                overlay.pop(env_name, None)
            else:
                overlay[env_name] = value
        return cls.load_from_dict(overlay)

    @classmethod
    def resolve_cascade_values(cls, env_var_names: Iterable[str]) -> dict[str, str]:
        """Several variables' values through :meth:`load`'s own layer
        resolution, in ONE dotfile pass, without loading (or validating) the
        model. Only names that resolve to a value appear in the result.

        Resolution is EXACTLY ``load()``'s, per dotenvmodel's own tier and
        precedence rules: every behavior knob resolves through
        ``resolve_load_params`` (explicit ``DOTENV_*`` env var > default),
        the dotfile cascade is read with ``read_env_files`` (never written
        into ``os.environ``), ``read_dotfiles=False`` skips the file layer
        entirely, ``read_environ=False`` excludes the process environment
        as a value source, and each winner is process-env-vs-dotfile per
        the resolved ``override`` (default: the process environment wins).
        Each winner is chosen by :func:`dotenvmodel.resolve_env_value`, the
        same public rule ``load()`` applies per field.

        Why this exists: ``load()`` validates every field, so a caller that
        needs a handful of values (the client's lock-budget overlay, the
        supervisor's health-pool knobs, the UI's command-line DSN override)
        would fail on a malformed setting it never uses. These methods
        resolve the values; validation stays the caller's, scoped to the
        fields it actually consumes.

        Why the batch form: ``read_env_files`` walks and parses the whole
        ``.env*`` cascade from disk, so resolving a whole field list one name
        at a time re-reads the same files once per name (44 passes for the
        UI's overlay). The read is per CALL here, and
        :meth:`resolve_cascade_value` is the single-name wrapper over it.
        """
        params = resolve_load_params()
        layer = read_env_files(params=params)
        resolved: dict[str, str] = {}
        for env_var_name in env_var_names:
            value = resolve_env_value(env_var_name, dotenv_layer=layer, params=params)
            if value is not None:
                resolved[env_var_name] = value
        return resolved

    @classmethod
    def resolve_cascade_value(cls, env_var_name: str) -> str | None:
        """One variable's value - :meth:`resolve_cascade_values` for a single name."""
        return cls.resolve_cascade_values((env_var_name,)).get(env_var_name)

    @classmethod
    def cascade_env_var_names(cls) -> frozenset[str]:
        """Every variable name the ``.env`` cascade defines, without the
        process environment.

        The same layer :meth:`resolve_cascade_values` reads (so ``DOTENV_*``
        knobs, ``DOTENV_DIR`` and the local-file rule apply identically), asked
        for its key set instead of its values: the question is "which names did
        the operator configure?" - a name a ``.env`` file defines is invisible
        to ``os.environ`` alone. Empty when dotfiles are switched off.

        Interpolation is off: only the keys matter, and a file whose values
        reference other variables should not be expanded (nor fail) for a
        scan that never reads them.
        """
        return frozenset(read_env_files(params=resolve_load_params(), interpolate=False).values)

    @property
    def oidc(self) -> OIDCSettings:
        """Lazily loaded OIDC sub-config (``TASKQ_OIDC_*`` env vars).

        Backed by dotenvmodel's ``cached()`` singleton: the environment is
        read on first access and the same instance returned thereafter.

        Reload (e.g. on SIGHUP): call ``OIDCSettings.cached().reload()`` to
        re-read the environment and mutate the shared instance in place -
        every holder observes the new values - or
        ``OIDCSettings.reset_cached()`` to force the next access to
        re-load. Tests that change ``TASKQ_OIDC_*`` mid-process must do
        the same (or use ``cached_override()``).
        """
        return OIDCSettings.cached()

    @property
    def saml(self) -> SAMLSettings:
        """Lazily loaded SAML sub-config (``TASKQ_SAML_*`` env vars).

        See :attr:`oidc` for the singleton/caching semantics and the
        SIGHUP-style reload recipe (``SAMLSettings.cached().reload()`` /
        ``SAMLSettings.reset_cached()``).
        """
        return SAMLSettings.cached()

    @property
    def is_dev_environment(self) -> bool:
        """Whether this process is labeled a development environment.

        The dev label is the single carve-out from the fail-closed auth
        gates (admin UI, health/metrics token, progress router, enqueue
        router, runs router): ``TASKQ_ENVIRONMENT`` set to ``dev`` or
        ``development`` lets those surfaces start without auth so local
        development needs no token
        machinery. Any other value - including unset - is not dev, so the
        gates fail closed.
        """
        return self.environment in {"dev", "development"}

    def is_dsn_configured(self) -> bool:
        """Whether any Postgres DSN setting was explicitly configured.

        Returns ``True`` when at least one of ``pg_dsn``, ``pg_dsn_direct``,
        or ``pg_dsn_pooled`` was explicitly supplied via the environment,
        ``.env`` files, or dict/override loading (including an explicit
        localhost URL matching the default). Returns ``False`` when only the
        shipped default applies, before :meth:`load` has run, or when only
        ``pg_credential_provider`` is set without a DSN.

        ``pg_dsn`` is non-optional, so its presence in the load's own record
        (:attr:`fields_set`) is the whole answer for it; the role markers hold
        what each role's own hook recorded at load (see the class comment on
        them).
        """
        return (
            "pg_dsn" in self.fields_set
            or self._pg_dsn_direct_explicit
            or self._pg_dsn_pooled_explicit
        )

    @property
    def resolved_pg_dsn_direct(self) -> LibpqPostgresDsn:
        """Direct Postgres DSN resolved by :meth:`post_load`.

        Raises :class:`RuntimeError` if accessed before :meth:`post_load` ran
        (the instance was not constructed via :meth:`load` /
        :meth:`load_from_dict`). Raises :class:`ValueError` when only
        ``TASKQ_PG_DSN_POOLED`` was configured without ``TASKQ_PG_DSN_DIRECT``
        or ``TASKQ_PG_DSN``, so direct/session-scoped operations never silently
        dial the localhost default or a transaction-mode pooler.
        """
        if not self._dsn_resolved:
            raise RuntimeError(
                "pg_dsn_direct accessed before post_load(); "
                f"construct {type(self).__name__} via load()/load_from_dict()",
            )
        if self.pg_dsn_direct is None:
            direct_var = _env_var_name(self, "pg_dsn_direct")
            base_var = _env_var_name(self, "pg_dsn")
            pooled_var = _env_var_name(self, "pg_dsn_pooled")
            raise ValueError(
                f"This operation requires a direct Postgres DSN, but only {pooled_var} is "
                f"configured. Set {direct_var} (or {base_var}) to a direct, non-pooled "
                "Postgres endpoint."
            )
        return self.pg_dsn_direct

    @property
    def resolved_pg_dsn_pooled(self) -> LibpqPostgresDsn:
        """Pooled Postgres DSN guaranteed non-``None`` after :meth:`post_load`.

        Raises :class:`RuntimeError` if accessed before :meth:`post_load` ran.
        """
        if not self._dsn_resolved or self.pg_dsn_pooled is None:
            raise RuntimeError(
                "pg_dsn_pooled accessed before post_load(); "
                f"construct {type(self).__name__} via load()/load_from_dict()",
            )
        return self.pg_dsn_pooled

    @property
    def has_separate_direct_dsn(self) -> bool:
        """Whether the direct and pooled roles resolve to different endpoints.

        The split is an endpoint question, never a "was the field set"
        question: two role variables naming the same endpoint (or an
        unparseable DSN, which fails closed) are not a split, so every role
        still reaches the pooler ``TASKQ_PG_IS_POOLED`` declared. A
        pooled-only configuration (no direct DSN) likewise returns ``False``.
        """
        return self._split_dsns

    def _resolve_pg_dsns(self) -> None:
        """Resolve the direct and pooled role DSNs while keeping raw ``pg_dsn`` intact.

        Two-role resolution rules:
        - Explicit ``pg_dsn_direct`` / ``pg_dsn_pooled`` always win for their roles.
        - Missing ``pg_dsn_direct`` falls back to ``pg_dsn`` whenever ``pg_dsn`` was
          explicitly set or neither split role was set; when ONLY ``pg_dsn_pooled``
          was set, ``pg_dsn_direct`` remains ``None`` so direct operations fail
          closed instead of dialling localhost or a transaction pooler.
        - Missing ``pg_dsn_pooled`` falls back to explicit ``pg_dsn`` if set,
          otherwise to ``pg_dsn_direct``.

        Resolution writes the role fields, so a value this instance already holds
        is not evidence the operator configured that role: both ``reload()`` and
        ``with_overrides()`` re-run this hook over the pair a previous resolution
        filled in, and a stale fallback must not outlive a changed base or split
        DSN. Each marker is therefore cleared here whenever this load supplied no
        value for its role, and every role is re-derived from the base before the
        rules above apply. A marker is only ever cleared, never set, so a value
        that resolution filled in cannot be mistaken for an operator's choice
        when the next derivation runs.
        """
        base_explicit = "pg_dsn" in self.fields_set
        if "pg_dsn_direct" not in self.fields_set or self.pg_dsn_direct is None:
            self._pg_dsn_direct_explicit = False
        if "pg_dsn_pooled" not in self.fields_set or self.pg_dsn_pooled is None:
            self._pg_dsn_pooled_explicit = False
        if not self._pg_dsn_direct_explicit:
            self.pg_dsn_direct = None
        if not self._pg_dsn_pooled_explicit:
            self.pg_dsn_pooled = None

        if self.pg_dsn_direct is None and (base_explicit or not self._pg_dsn_pooled_explicit):
            self.pg_dsn_direct = self.pg_dsn
        if self.pg_dsn_pooled is None:
            if base_explicit:
                self.pg_dsn_pooled = self.pg_dsn
            elif self.pg_dsn_direct is not None:
                self.pg_dsn_pooled = self.pg_dsn_direct
            else:
                self.pg_dsn_pooled = self.pg_dsn

        # The split topology is an ENDPOINT question, not a "was the field
        # set" question: an operator who templates the same PgBouncer URL into
        # both role variables has declared a pooled deployment, and treating
        # the pair as a split would hand the direct roles a statement cache
        # and a session GUC across a pooler that remaps server connections.
        # `same_pg_endpoint` answers it canonically and fails closed toward
        # the pooler on an unparseable DSN.
        self._split_dsns = self.pg_dsn_direct is not None and not same_pg_endpoint(
            self.pg_dsn_direct, self.pg_dsn_pooled
        )
        self._dsn_resolved = True

    def post_load(self) -> list[ValidationError] | None:
        """Resolve role DSNs and validate cross-field invariants after loading.

        The invariant set every model shares runs first (:meth:`_validate_load_invariants`),
        then :meth:`_resolve_pg_dsns`, then the direct-TLS rule against the DSNs
        this model's builders actually dial (see :meth:`_dialled_dsns`).
        """
        errors = self._validate_load_invariants()
        if errors:
            return errors
        self._resolve_pg_dsns()
        errors.extend(_validate_direct_tls_dsns(self))
        return errors or None

    def _validate_load_invariants(self) -> list[ValidationError]:
        """The checks both settings models must pass: the pool-topology
        contradictions, in the order their remedies nest.

        ``WorkerSettings.post_load`` calls this too and adds its worker-only
        invariants on top, so a check that every load must satisfy has exactly
        one home - a new one cannot become reachable from ``TaskQSettings.load()``
        while the worker's own hook silently skips it.
        """
        return _validate_pg_topology(self)

    def _dialled_dsns(self) -> tuple[object, ...]:
        """The resolved role DSNs this model's TaskQ-built connections will dial.

        The direct-TLS rule is checked against exactly this set, so an
        endpoint the process never dials is never rejected for a mode it
        never negotiates: a complete explicit direct+pooled pair leaves the
        unused base ``pg_dsn`` out of the set, a direct-only config checks
        ``(D, D)``, and a pooled-only config checks ``(P,)``.
        """
        return tuple(dsn for dsn in (self.pg_dsn_direct, self.pg_dsn_pooled) if dsn is not None)


_PROC_SELF_CGROUP: Final[Path] = Path("/proc/self/cgroup")
_CGROUP_FS_ROOT: Final[Path] = Path("/sys/fs/cgroup")
_CGROUP_V2_CPU_MAX: Final[Path] = _CGROUP_FS_ROOT / "cpu.max"
_CGROUP_V1_QUOTA: Final[Path] = _CGROUP_FS_ROOT / "cpu" / "cpu.cfs_quota_us"
_CGROUP_V1_PERIOD: Final[Path] = _CGROUP_FS_ROOT / "cpu" / "cpu.cfs_period_us"


def _read_cgroup_v2_cpu_max(cpu_max_path: Path) -> int | None:
    """Parse a cgroup v2 ``cpu.max`` file into a floored CPU count (``>= 1``), or ``None``."""
    try:
        parts = cpu_max_path.read_text(encoding="ascii").strip().split()
    except OSError:
        return None
    if len(parts) < 2 or parts[0] == "max":
        return None
    try:
        quota = int(parts[0])
        period = int(parts[1])
    except ValueError:
        return None
    if quota > 0 and period > 0:
        return max(1, quota // period)
    return None


def _read_cgroup_v1_quota(quota_path: Path, period_path: Path) -> int | None:
    """Parse cgroup v1 ``cpu.cfs_quota_us`` / ``cpu.cfs_period_us`` into ``>= 1``, or ``None``."""
    try:
        quota = int(quota_path.read_text(encoding="ascii").strip())
        period = int(period_path.read_text(encoding="ascii").strip())
    except (OSError, ValueError):
        return None
    if quota > 0 and period > 0:
        return max(1, quota // period)
    return None


def _cgroup_ancestor_dirs(root: Path, relpath: str) -> list[Path]:
    """Return directories from ``root / relpath`` up to ``root`` (inclusive)."""
    parts = [part for part in relpath.strip().split("/") if part and part != "."]
    if any(part == ".." for part in parts):
        return [root]
    dirs: list[Path] = []
    cur = root.joinpath(*parts) if parts else root
    while True:
        dirs.append(cur)
        if cur == root:
            break
        cur = cur.parent
    return dirs


def _cgroup_cpu_quota_count() -> int | None:
    """Return the tightest floored Linux cgroup CPU quota (``>= 1``), or ``None`` if uncapped/absent.

    Resolves this process's actual cgroup hierarchy path from
    ``/proc/self/cgroup`` when readable:

    - cgroup v2 unified hierarchy (``0::<relpath>``): walks from
      ``/sys/fs/cgroup/<relpath>`` up to ``/sys/fs/cgroup`` and returns the
      minimum finite ``max(1, quota // period)`` across all ancestors.
    - cgroup v1 ``cpu`` controller (``<id>:<controllers>:<relpath>`` where
      ``cpu`` is in *controllers*): walks from ``<controller_root>/<relpath>``
      up to ``<controller_root>`` (``/sys/fs/cgroup/<controllers>``,
      ``/sys/fs/cgroup/cpu``, or ``/sys/fs/cgroup/cpu,cpuacct``) and returns
      the minimum finite ``max(1, quota // period)`` across all ancestors.

    Falls back to root cgroup v2 / v1 files when ``/proc/self/cgroup`` is
    absent or unreadable. Uses ``max(1, quota // period)`` so fractional-CPU
    containers (e.g. 0.5-1.5 vCPU) do not over-provision pre-warmed
    interpreter pools.
    """
    try:
        cgroup_text = _PROC_SELF_CGROUP.read_text(encoding="utf-8")
    except OSError:
        cgroup_text = None

    if cgroup_text is not None:
        v2_relpath: str | None = None
        v1_cpu_entries: list[tuple[str, str]] = []
        for raw_line in cgroup_text.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            fields = line.split(":", 2)
            if len(fields) != 3:
                continue
            hier_id, controllers, relpath = fields
            if hier_id == "0" and controllers == "":
                v2_relpath = relpath
            elif "cpu" in controllers.split(","):
                v1_cpu_entries.append((controllers, relpath))

        best: int | None = None
        if v2_relpath is not None:
            for directory in _cgroup_ancestor_dirs(_CGROUP_FS_ROOT, v2_relpath):
                quota_cpus = _read_cgroup_v2_cpu_max(directory / "cpu.max")
                if quota_cpus is not None:
                    best = quota_cpus if best is None else min(best, quota_cpus)
            if best is not None:
                return best

        for controllers, relpath in v1_cpu_entries:
            candidate_roots: list[Path] = []
            for mount_name in (controllers, "cpu", "cpu,cpuacct"):
                candidate = _CGROUP_FS_ROOT / mount_name
                if candidate not in candidate_roots and candidate.is_dir():
                    candidate_roots.append(candidate)
            for ctrl_root in candidate_roots:
                for directory in _cgroup_ancestor_dirs(ctrl_root, relpath):
                    quota_cpus = _read_cgroup_v1_quota(
                        directory / "cpu.cfs_quota_us",
                        directory / "cpu.cfs_period_us",
                    )
                    if quota_cpus is not None:
                        best = quota_cpus if best is None else min(best, quota_cpus)
                if best is not None:
                    return best
        return None

    v2_root = _read_cgroup_v2_cpu_max(_CGROUP_V2_CPU_MAX)
    if v2_root is not None:
        return v2_root
    return _read_cgroup_v1_quota(_CGROUP_V1_QUOTA, _CGROUP_V1_PERIOD)


def _available_cpu_count() -> int:
    """Return the number of CPUs available to this process.

    Determines the affinity/host CPU count via ``os.process_cpu_count()``
    (Python 3.13+, affinity-aware), then ``len(os.sched_getaffinity(0))``
    (Linux on Python 3.12), then ``os.cpu_count()``, falling back to ``1``.
    When a finite Linux cgroup v2 or v1 CPU quota is present, caps the result
    with ``min(affinity_cpus, max(1, quota // period))``.
    """
    affinity_cpus: int | None = None
    process_cpu_count = getattr(os, "process_cpu_count", None)
    if callable(process_cpu_count):
        count = process_cpu_count()
        if isinstance(count, int) and count >= 1:
            affinity_cpus = count
    if affinity_cpus is None:
        sched_getaffinity = getattr(os, "sched_getaffinity", None)
        if callable(sched_getaffinity):
            try:
                affinity = sched_getaffinity(0)
                if isinstance(affinity, Sized) and len(affinity) >= 1:
                    affinity_cpus = len(affinity)
            except OSError:
                pass
    if affinity_cpus is None:
        cpu_count = os.cpu_count()
        affinity_cpus = cpu_count if isinstance(cpu_count, int) and cpu_count >= 1 else 1

    cgroup_cpus = _cgroup_cpu_quota_count()
    if cgroup_cpus is not None:
        return min(affinity_cpus, cgroup_cpus)
    return affinity_cpus


def _parse_groups(raw: str) -> frozenset[str]:
    return frozenset(g.strip() for g in raw.split(",") if g.strip())


def _non_negative_timedelta(value: timedelta, ctx: ValidatorContext) -> timedelta:
    if value < timedelta(0):
        raise ValueError(f"{ctx.field_name} must not be negative, got {value}")
    return value


def _positive_timedelta(value: timedelta, ctx: ValidatorContext) -> timedelta:
    if value <= timedelta(0):
        raise ValueError(f"{ctx.field_name} must be > 0, got {value}")
    return value


_VALID_LOG_FORMATS = frozenset({"json", "console"})


def _log_format_validator(value: str, ctx: ValidatorContext) -> str:
    # A validator hook (not choices=) so the check also runs under
    # load_from_dict(..., validate=False) - choices= is a built-in constraint
    # that validate=False skips, which would let an invalid LOG_FORMAT load
    # silently. See dotenvmodel docs: validator hooks run regardless of validate.
    if value not in _VALID_LOG_FORMATS:
        raise ValueError(
            f"{ctx.field_name} must be one of {sorted(_VALID_LOG_FORMATS)}, got {value!r}"
        )
    return value


_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
_LOG_LEVEL_CHOICES = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


def _log_level_validator(value: str, ctx: ValidatorContext) -> str:
    normalized = value.upper()
    if normalized not in _VALID_LOG_LEVELS:
        raise ValueError(f"{ctx.field_name} must be one of {_LOG_LEVEL_CHOICES}, got {value!r}")
    return normalized


_VALID_LOG_EVENTS_LEVELS = frozenset({"info", "warning", "off", "debug"})


def _log_events_level_validator(value: str, ctx: ValidatorContext) -> str:
    # Case-insensitive like log_level, normalized lowercase: the events
    # level feeds the structlog filter's classification comparison
    # directly, and the classification table's names are lowercase.
    normalized = value.lower()
    if normalized not in _VALID_LOG_EVENTS_LEVELS:
        raise ValueError(
            f"{ctx.field_name} must be one of {sorted(_VALID_LOG_EVENTS_LEVELS)}, got {value!r}"
        )
    return normalized


_HH_MM_PATTERN = re.compile(r"^(\d{2}):(\d{2})$")


def _hh_mm_validator(value: str, ctx: ValidatorContext) -> str:
    m = _HH_MM_PATTERN.match(value)
    if m is None:
        raise ValueError(f'{ctx.field_name} must be HH:MM format (e.g. "03:00"), got {value!r}')
    hours = int(m.group(1))
    minutes = int(m.group(2))
    if not (0 <= hours <= 23 and 0 <= minutes <= 59):
        raise ValueError(f'{ctx.field_name} must be HH:MM format (e.g. "03:00"), got {value!r}')
    return value


def _cron_expr_validator(value: str | None, ctx: ValidatorContext) -> str | None:
    if value is None or value == "":
        return value
    # Lazy import: croniter (+ dateutil) costs ~16ms at import time and is
    # only needed when a cron expression is actually configured, not for
    # ``import taskq`` (taskq.cron defers it for the same reason).
    from croniter import croniter

    if not croniter.is_valid(value):
        raise ValueError(f"{ctx.field_name} must be a valid cron expression, got {value!r}")
    return value


def _workgroup_instance_validator(value: str, ctx: ValidatorContext) -> str:
    """UUID-validate ``workgroup_instance`` at load time.

    The worker calls ``UUID(workgroup_instance)`` at registration
    (worker/run.py); without this hook a malformed value surfaces as a raw
    ``ValueError`` mid-registration instead of a clean settings-load error.
    ``None`` (and the empty string, which dotenvmodel coerces to ``None``
    for ``str | None`` fields) never reaches the hook.
    """
    try:
        UUID(value)
    except ValueError as exc:
        raise ValueError(f"{ctx.field_name} must be a valid UUID, got {value!r}") from exc
    return value


def _env_var_name(model: TaskQSettings, field_name: str) -> str:
    """The env-var spelling of one settings field, exactly as ``load()`` spells it.

    ``FieldInfo.alias`` when the field declares one, else
    ``env_prefix + FIELD_NAME.upper()``, computed by dotenvmodel's own
    :func:`dotenvmodel.get_env_var_name`: the same mapping the load reads, so
    an error that names a variable names the one the operator can search for.
    """
    field_info = type(model).get_fields()[field_name][1]
    return get_env_var_name(field_name, field_info.alias, type(model).env_prefix)


def _validate_direct_tls_dsns(model: TaskQSettings) -> list[ValidationError]:
    """The ``pg_direct_tls`` verdict for every DSN *model* will dial.

    Direct TLS is a negotiation the DSN's ``sslmode`` has to agree with,
    and every TaskQ connection builder validates the *raw* DSN it was
    handed before rewriting it (:func:`taskq.connections.direct_tls_kwargs`,
    reached from :mod:`taskq.auth` before ``ensure_sslmode_require``).
    Doing the same check at settings load is what keeps the two from
    splitting: a settings-level pass means a bad combination fails when
    the process starts, not once per role as each pool is opened.

    The endpoints come from :meth:`TaskQSettings._dialled_dsns`, so an
    endpoint nothing dials is never rejected.

    Returns :class:`ValidationError` rather than raising, so the verdict
    reaches the caller through dotenvmodel's uniform error hierarchy: one
    offender is raised unchanged, several aggregate into
    ``MultipleValidationErrors``, and both are ``DotEnvModelError``. One
    endpoint yields at most one error - a split topology whose two roles
    resolve to the same DSN (the shared-``pg_dsn`` shape) must not report the
    same conflict twice.
    """
    if not model.pg_direct_tls:
        return []
    from taskq.connections import direct_tls_kwargs

    errors: list[ValidationError] = []
    seen: set[str] = set()
    for dsn in model._dialled_dsns():  # pyright: ignore[reportPrivateUsage]  # Why: the hook is the model's own seam for "which endpoints do I dial"; this module-level check is the one place it is consumed, and making it public would publish a knob no caller outside settings.py reads.
        if dsn is None:
            continue
        target = str(dsn)
        if target in seen:
            continue
        seen.add(target)
        try:
            direct_tls_kwargs(True, dsn=target)
        except ValueError as exc:
            errors.append(
                ValidationError(
                    field_name="pg_direct_tls",
                    value=True,
                    error_msg=str(exc),
                    env_var_name=_env_var_name(model, "pg_direct_tls"),
                )
            )
    return errors


def _pool_floor_of(pool_min_size: str) -> int | None:
    """The integer floor a ``pool_min_size`` asks for, or ``None`` for ``auto``.

    The field is a choice token (``auto`` or a count) already validated by
    :func:`_pool_min_size_validator`, so parsing it here cannot fail; the
    token itself carries no integer, which is what distinguishes "the
    operator pinned a floor" from "the shipped default decides".
    """
    text = pool_min_size.strip().lower()
    return None if text == POOL_MIN_SIZE_AUTO else int(text)


def _validate_pg_topology(model: TaskQSettings) -> list[ValidationError]:
    """Refuse two pool-topology declarations that cannot both be honoured.

    * ``pg_pooler_prepared_statements`` without ``pg_is_pooled``: the first
      setting exists only to re-enable the statement cache on pooler-facing
      roles, so on a deployment that declared no pooler it asks for something
      no role can act on. Left unchecked the contradiction is silent: the
      cache stays at the tuned size because nothing is pooled, and an operator
      who later turns ``pg_is_pooled`` on inherits prepared statements across
      a pooler nobody configured for them.
    * a pinned integer ``pool_min_size`` on a credential-provider deployment:
      asyncpg 0.32 maintains ``min_size`` in the background and exempts those
      connections from ``max_inactive_connection_lifetime``, so a pinned
      connection never re-authenticates with a freshly fetched credential
      (see :func:`taskq.connections.resolve_pool_min_size`). Every pool builder
      refuses the combination, but only once that pool is opened - a worker
      would boot, register, and then fail per role; naming it at load time is
      where the operator can still fix the file. The one exception is
      :data:`taskq.constants.USE_STATIC_CREDENTIALS_REF`: it selects the static
      Postgres DSN path, so no Postgres connection on that path rotates and a
      floor pins nothing that would need to.
    """
    errors: list[ValidationError] = []
    if model.pg_pooler_prepared_statements and not model.pg_is_pooled:
        errors.append(
            ValidationError(
                field_name="pg_pooler_prepared_statements",
                value=model.pg_pooler_prepared_statements,
                error_msg=(
                    "TASKQ_PG_POOLER_PREPARED_STATEMENTS=true requires a declared "
                    "pooler: it re-enables the prepared-statement cache on the "
                    "roles that reach one, and with TASKQ_PG_IS_POOLED unset no "
                    "role does. Set TASKQ_PG_IS_POOLED=true if this deployment "
                    "routes through a transaction-mode pooler, or unset "
                    "TASKQ_PG_POOLER_PREPARED_STATEMENTS."
                ),
            )
        )
    floor = _pool_floor_of(model.pool_min_size)
    if (
        floor is not None
        and floor > 0
        and model.pg_credential_provider
        and model.pg_credential_provider != USE_STATIC_CREDENTIALS_REF
    ):
        errors.append(
            ValidationError(
                field_name="pool_min_size",
                value=model.pool_min_size,
                error_msg=(
                    f"TASKQ_POOL_MIN_SIZE={model.pool_min_size} pins a maintained "
                    "connection floor, which cannot rotate onto a fresh "
                    "credential; a pool built through "
                    f"TASKQ_PG_CREDENTIAL_PROVIDER ({model.pg_credential_provider}) "
                    f"requires 0 or '{POOL_MIN_SIZE_AUTO}'"
                ),
            )
        )
    return errors


def _validate_pool_floor_ceilings(model: "WorkerSettings") -> list[ValidationError]:
    """Refuse a pinned pool floor above any pool ceiling it has to fit.

    One ``TASKQ_POOL_MIN_SIZE`` applies to every pool the worker builds, and
    each role pool's ceiling is its own setting (the dispatcher's and the
    heartbeat's own knobs, the worker pool's derived from
    ``TASKQ_MAX_CONCURRENCY``), so a floor is only loadable when it fits all
    three. Every builder refuses a larger floor with
    :func:`taskq.connections.pool_size_kwargs` - but at the point that role's
    pool is opened, which is after the worker has registered, so the operator
    sees a boot that half-succeeds and a per-role ValueError naming no setting
    they can act on together. Checking the three here names every ceiling that
    needs raising in one load.
    """
    floor = _pool_floor_of(model.pool_min_size)
    if floor is None or floor == 0:
        return []
    ceilings = (
        ("TASKQ_DISPATCHER_POOL_SIZE", model.dispatcher_pool_size),
        ("TASKQ_HEARTBEAT_POOL_SIZE", model.heartbeat_pool_size),
        ("the worker pool ceiling (int(TASKQ_MAX_CONCURRENCY * 1.5))", model.worker_pool_size),
    )
    errors: list[ValidationError] = []
    for knob, ceiling in ceilings:
        if floor <= ceiling:
            continue
        errors.append(
            ValidationError(
                field_name="pool_min_size",
                value=model.pool_min_size,
                error_msg=(
                    f"TASKQ_POOL_MIN_SIZE={model.pool_min_size} exceeds {knob} "
                    f"({ceiling}): the pool's ceiling must be at least the floor "
                    "it maintains. Raise the ceiling or lower the floor."
                ),
            )
        )
    return errors


def _worker_label_validator(value: str, ctx: ValidatorContext) -> str:
    """Reject a NUL in ``worker_label`` at load time.

    The label is bound directly as a text parameter in the worker
    registration INSERT; a NUL reaches Postgres as an opaque asyncpg 22021
    (``CharacterNotInRepertoireError``) at startup.
    """
    check_no_nul_str(value, what=ctx.field_name)
    return value


def _queue_names_validator(value: list[str], ctx: ValidatorContext) -> list[str]:
    """Validate each ``queues`` item against the canonical queue-name charset.

    Queue names flow into the registration INSERT's ``text[]`` parameter and
    must satisfy the same rule the backend enforces for enqueue-time queue
    names. Delegates to ``backend/_protocol.py``'s ``_validate_queue_name``
    rather than re-testing the regex, so this chokepoint cannot drift from
    the enqueue and actor ones. A NUL is outside that charset, so the rule
    covers it too.
    """
    for i, item in enumerate(value):
        try:
            _validate_queue_name(item)
        except ValueError as exc:
            raise ValueError(
                f"{ctx.field_name}[{i}] must be a valid queue name (letters, "
                f"digits, '_', '.', '-'; no ':'), got {item!r}"
            ) from exc
    return value


class CallerOwnedPoolSettings(TaskQSettings):
    """``TaskQSettings`` for a client that never dials a TaskQ-built connection.

    ``TaskQ(pool=...)`` and ``TaskQ(pool_factory=...)`` receive their
    connections from the caller, so the process never dials ``pg_dsn`` and a
    direct-TLS mode has no endpoint of its own to judge. Overriding the
    documented ``_dialled_dsns`` seam skips exactly that check while every
    other field is parsed and validated normally - stripping
    ``TASKQ_PG_DIRECT_TLS`` from the load instead would validate one model
    against different input than the environment describes.
    """

    def _dialled_dsns(self) -> tuple[object, ...]:
        return ()


#: Safety margin inside the sweep loop's staleness budget after the trailing
#: sleep is reserved, covering scheduling and logging overhead.
_LEADER_SWEEP_TICK_DEADLINE_MARGIN: Final[float] = 0.5


class WorkerSettings(TaskQSettings):
    """Worker-specific configuration with three-pool sizing and liveness invariants.

    Extends :class:`TaskQSettings` (inheriting its split-DSN fields and
    resolution) with pool-size knobs and the validated
    ``lock_lease >= max(heartbeat_interval, heartbeat_command_timeout) +
    (max_heartbeat_failures + 1) * (heartbeat_interval +
    heartbeat_command_timeout)`` invariant: the lease must outlive the worst
    coherent failed-beat cascade to the heartbeat's isolate decision - the
    last good beat's tail plus the failed cycles - with the per-tick command
    budget (shared by each failed beat's sequence and teardown) making the
    cycle bound true by enforcement.
    """

    # -- Pool sizes -----------------------------------------------------
    dispatcher_pool_size: int = Field(
        default=4,
        ge=1,
        description="TASKQ_DISPATCHER_POOL_SIZE. Max connections for the "
        "dispatcher pool. Bypasses PgBouncer.",
    )
    dispatcher_command_timeout: float = Field(
        default=DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
        ge=1.0,
        description="TASKQ_DISPATCHER_COMMAND_TIMEOUT (seconds). Per-query "
        "timeout for the dispatcher pool and the TaskQ-built leader "
        "connections (election, cron, monitor), and the single deadline "
        "wrapped around each period-1 leader-loop iteration (scheduled_wake, "
        "cron): a stalled PG errors the iteration instead of hanging the "
        "loop past its staleness budget. Each leader.stranded_jobs read "
        "(period stranded_jobs_interval) is wrapped in the same timeout. "
        "For leader.sweep (period "
        "sweep_interval) it is the floor of the whole-tick deadline, which "
        "is always derived from the configured sweep_interval, "
        "watchdog_tick_grace_factor, and watchdog_stale_floor (reserving "
        "the trailing sleep and the cancellation unwind inside that "
        "staleness budget), so a stalled dependency cannot hang the sweep "
        "past its liveness budget. "
        "It is also the workflow runner's "
        "settlement bound: a dispatched workflow attempt's own claim, ledger, "
        "step-cache, progress, wait, and step-context pool checkouts wait at "
        "most this long. Checked at load time when the "
        "watchdog is enabled: timeout + the loop period must be "
        "< max(period x watchdog_tick_grace_factor, watchdog_stale_floor) "
        "for the period-1 leader loops (scheduled_wake, cron), for "
        "leader.stranded_jobs (period stranded_jobs_interval), and for "
        "leader.sweep (period sweep_interval), so a timeout-capped iteration, "
        "sampler read, or sweep tick can never false-trip the stale-loop "
        "detector on a healthy worker. The producer loop is not checked "
        "(its multi-statement dispatch_batch is not wrapped in a single "
        "asyncio.timeout). For the dispatcher POOL this configured value is "
        "the FLOOR, not the applied bound: the admission-path rate-limit "
        "acquires run on that pool, so TaskQ re-derives the pool's "
        "command_timeout upward from a widened token_bucket_lock_timeout_ms "
        "or sliding_window_lock_timeout_ms (max(configured, widest budget / "
        "0.8), connections.lock_budget_command_timeout_secs) the same way "
        "the client pool follows the enqueue lock budgets, a widened "
        "admission budget is honored end to end instead of being silently "
        "truncated by the pool's own client-side timer. The leader/notify "
        "dedicated connections keep the configured value: no admission "
        "acquire runs on them.",
        validator=_finite_float,
    )
    slot_command_timeout: float | None = Field(
        default=None,
        ge=1.0,
        description="TASKQ_SLOT_COMMAND_TIMEOUT (seconds). Per-statement "
        "timeout for the per-slot transaction pool, the connections actors "
        "run on above max_concurrency=1. Unset (the default) means no "
        "per-statement bound: the pool inherited "
        "dispatcher_command_timeout, which silently cancelled any actor "
        "query slower than 5 s above max_concurrency=1 while the same actor "
        "ran unbounded at max_concurrency=1. Job execution is already "
        "bounded by start_to_close and the lease; set this only as an "
        "additional guard against a single runaway statement. The pool "
        "checkout stays bounded by dispatcher_command_timeout; the readiness "
        "probe keeps its dedicated health_pg_ping_timeout bound either way.",
        validator=_finite_float_or_none,
    )
    dispatch_oversample: int = Field(
        default=2,
        ge=1,
        le=1000,
        description="TASKQ_DISPATCH_OVERSAMPLE. Multiplier for per-actor candidate "
        "gathering in the dispatch SQL. Each LATERAL reads residual x oversample "
        "candidates. Higher values absorb more identity collisions and "
        "multi-producer contention. Default 2 (tolerates 50% dupe identities). "
        "Set 1 when no identity_key is used and single-producer. "
        "The window also bounds how far one dispatch round can slide past rows "
        "locked by concurrent dispatchers: oversample dispatchers polling the "
        "same (actor, queue) can hold the whole window at once, so size it at "
        "or above the number of dispatchers that routinely poll the same "
        "actor+queue. A round that finds its whole window locked expands it "
        "geometrically (up to 8x) while claimable rows remain, which covers "
        "transient oversubscription, the setting governs the steady state "
        "so the common case never pays the expansion round trip.",
    )
    claim_cursor_reset_seconds: float = Field(
        default=0.0,
        ge=0.0,
        le=86400.0,
        validator=_finite_float,
        description="TASKQ_CLAIM_CURSOR_RESET_SECONDS. OPT-IN (default 0 = disabled): the "
        "claim cursor's jitter reset interval, in seconds - the MVCC-horizon hygiene pair's "
        "worker-side half (backend/_claim_cursor.py). When enabled, each worker's dispatch "
        "keeps a per-queue high-water mark of successfully-claimed job ids (UUIDv7, "
        "time-ordered) and bounds the claim query's candidate predicate at it, so the B-tree "
        "seek can land on live tuples instead of degenerating through the dead tuples a "
        "pinned MVCC horizon leaves behind. The bound is a selection predicate: any pending "
        "row whose id falls below it (a skewed producer's clock, a row the round's window "
        "never reached) is invisible to the claim query until the reset forgets the cursor - "
        "the reset is this interval, jittered +/-50% per entry so a fleet's resets never "
        "synchronize, armed at the entry's creating claim and never extended by later "
        "claims. Round-robin queues are exempt (cohort fairness is id-order-blind by "
        "design). Disabled by default because the bound's full-path benefit is "
        "plan-dependent on this codebase's multi-surface claim CTE, so the bounded-stranding "
        "trade may not buy an end-to-end improvement; see the TaskQClaimLatencyDegraded "
        "runbook for the primary fix. Enable it only when the fleet's claim plans benefit "
        "from the candidate bound.",
    )
    dispatch_scope_by_home_queue: bool = Field(
        default=False,
        description="TASKQ_DISPATCH_SCOPE_BY_HOME_QUEUE. Deprecated no-op, "
        "accepted so configurations that set it keep loading: dispatch is "
        "assignment-routed now (the jobs row carries the routing decision "
        "the old per-actor-capacity scoping approximated), so the flag has "
        "nothing left to apply. The worker logs a deprecated-setting "
        "warning at startup when it is set; remove it from the "
        "environment.",
    )
    # -- Admission row-lock budgets ---------------------------------------
    # Defaults are the values of the rate-limit package's
    # DEFAULT_TOKEN_BUCKET_LOCK_TIMEOUT_MS /
    # DEFAULT_SLIDING_WINDOW_LOCK_TIMEOUT_MS (5 s each), written as
    # literals, not imported, because of dependency direction, not driver
    # binding (unlike the enqueue budgets above: both ratelimit modules
    # keep their asyncpg import under TYPE_CHECKING). Those modules
    # consume this settings object, their PG acquire and refund paths
    # read these fields off it, and importing anything under
    # taskq.ratelimit runs the package's di provider, which imports this
    # module at runtime, so a runtime import here would close a
    # settings → ratelimit → settings cycle. Drift between the literals
    # and the constants is pinned by
    # test_lock_budget_settings_default_to_the_shipped_constants
    # (tests/test_ratelimit_pg_row_lock_bounded.py). A deployment that
    # sets neither keeps the exact pre-knob ceilings.
    token_bucket_lock_timeout_ms: float = Field(
        default=5000.0,
        description="TASKQ_TOKEN_BUCKET_LOCK_TIMEOUT_MS (milliseconds). Bounded "
        "wait for the rate_limit_buckets row lock on the token-bucket "
        "Postgres acquire and refund. With the Postgres rate-limit fallback "
        "enabled a Redis outage funnels every admission through this lock, so "
        "the bound is what stops one black-holed holder stalling a bucket's "
        "admission. Exhaustion is an admission DENIAL, not a failure: the "
        "acquire fails closed and the denial's retry hint is one more budget, "
        "so shortening this tightens the re-check interval rather than "
        "refusing work. These acquires run on the dispatcher pool, whose "
        "client-side command_timeout would otherwise truncate a budget wider "
        "than its 5.0s floor before the server-side lock_timeout could fire: "
        "widening this past the default re-derives the TaskQ-built dispatcher "
        "pool's per-query bound upward (budget / 0.8), so the wider budget is "
        "delivered end to end, the same reconciliation the client pool "
        "applies to the enqueue lock budgets. A caller-supplied dispatcher "
        "pool keeps its own timeouts; size it above the budgets you set. 0 or "
        "less waits indefinitely server-side (the lock_timeout GUC convention "
        "shared with the sibling budgets), a TaskQ-built pool still applies "
        "its per-query bound, so set a large finite value there instead.",
        validator=_finite_float,
    )
    sliding_window_lock_timeout_ms: float = Field(
        default=5000.0,
        description="TASKQ_SLIDING_WINDOW_LOCK_TIMEOUT_MS (milliseconds). "
        "Bounded wait for the sliding window's admission lock on Postgres, "
        "the per-bucket advisory lock on the log style and the "
        "rate_limit_buckets row lock on the GCRA style. Separate knob from "
        "token_bucket_lock_timeout_ms because the two limiter shapes hold "
        "their locks across different critical sections and a deployment may "
        "run only one of them. Exhaustion fails closed as a denial whose "
        "retry hint is one more budget. These acquires run on the dispatcher "
        "pool, whose client-side command_timeout would otherwise truncate a "
        "budget wider than its 5.0s floor before the server-side lock_timeout "
        "could fire: widening this past the default re-derives the "
        "TaskQ-built dispatcher pool's per-query bound upward (budget / 0.8), "
        "so the wider budget is delivered end to end, the same "
        "reconciliation the client pool applies to the enqueue lock budgets. "
        "A caller-supplied dispatcher pool keeps its own timeouts; size it "
        "above the budgets you set. 0 or less waits indefinitely server-side "
        "(the lock_timeout GUC convention shared with the sibling budgets), "
        "a TaskQ-built pool still applies its per-query bound, so set a large "
        "finite value there instead.",
        validator=_finite_float,
    )
    heartbeat_pool_size: int = Field(
        default=4,
        ge=1,
        description="TASKQ_HEARTBEAT_POOL_SIZE. Max connections for the "
        "heartbeat pool. Bypasses PgBouncer.",
    )
    heartbeat_command_timeout: float = Field(
        default=2.0,
        gt=0.0,
        description="TASKQ_HEARTBEAT_COMMAND_TIMEOUT (seconds). Per-query "
        "timeout for the heartbeat pool, and the SINGLE command budget "
        "the heartbeat tick wraps around its "
        "whole command sequence (BEGIN, the liveness write, the lease "
        "renewals, the still-held probe, the cancel hook's statements, "
        "COMMIT, each statement's own per-query timeout stays as the "
        "inner backstop). A tick whose statements legitimately need more "
        "than one of these in total now fails fast instead of dragging "
        "the beat out past the lease model's gap bound: raise this for a "
        "loaded or cross-region Postgres, and the lease-renewal "
        "threshold's safety floor absorbs the raised value automatically "
        "(see taskq.worker.heartbeat._lease_renewal_threshold). "
        "max_heartbeat_failures consecutive timeouts self-terminate the "
        "worker. Must be > 0: asyncpg reads 0 as 'no timeout', which "
        "turns a stalled beat into a hang.",
        validator=_finite_float,
    )
    # worker_pool max_size is derived: int(max_concurrency * 1.5)

    # -- Timing ----------------------------------------------------------
    max_concurrency: int = Field(
        default=8,
        ge=1,
        description="TASKQ_MAX_CONCURRENCY. Upper bound on concurrent jobs. "
        "worker_pool max_size = int(max_concurrency * 1.5). When a "
        "LOOP-scope asyncpg.Connection is registered, this also sizes the "
        "worker's per-slot transaction pool (max_concurrency + 1 "
        "connections, fully warmed at boot), so a change requires a "
        "worker restart and moves the direct-connection budget, see "
        "docs/guides/deployment.md. Boot-only: no reload path re-reads "
        "settings.",
    )
    heartbeat_interval: float = Field(
        default=10.0,
        ge=0.5,
        description="TASKQ_HEARTBEAT_INTERVAL (seconds). Period between heartbeat ticks.",
        validator=_finite_float,
    )
    lock_lease: float = Field(
        default=DEFAULT_CLAIM_LEASE.total_seconds(),
        ge=1.0,
        description="TASKQ_LOCK_LEASE (seconds). Time before a held lock is "
        "reclaimed by the recovery sweep. "
        "Must be >= max(heartbeat_interval, heartbeat_command_timeout) + "
        "(max_heartbeat_failures + 1) * (heartbeat_interval + "
        "heartbeat_command_timeout): the lease must outlive the worst "
        "coherent failed-beat cascade to the heartbeat's isolate decision "
        "- the last good beat's tail plus the failed cycles "
        "(at the defaults, 10 + 4 * (10 + 2) = 58).",
        validator=_finite_float,
    )
    leader_lease: float = Field(
        default=40.0,
        ge=1.0,
        description="TASKQ_LEADER_LEASE (seconds). How long the maintenance "
        "leader's lease is trusted without a renewal; another pod takes "
        "leadership once it lapses. Renewed every heartbeat_interval, and "
        "never held to less than 4 of them.",
        validator=_finite_float,
    )
    leader_wake_jitter: float = Field(
        default=0.25,
        ge=0.0,
        description="TASKQ_LEADER_WAKE_JITTER (seconds). Upper bound of the "
        "random delay a follower waits between hearing a leader's resign "
        "broadcast on the leadership wake channel and re-running its fenced "
        "elect, so a fleet of followers wakes in a spread and not in one "
        "millisecond. A literal 0 disables the damping delay (the wake then "
        "lands everyone on the row at once); the wake itself remains a hint "
        "either way - a follower that never hears it elects on the next "
        "heartbeat tick.",
        validator=_finite_float,
    )
    leader_enabled: bool = Field(
        default=True,
        description="TASKQ_LEADER_ENABLED. Enable maintenance leader election "
        "and leader-gated maintenance loops on this worker. Set to False on "
        "dedicated job-processing replicas when another replica owns cluster "
        "maintenance, or when the database role has no grants on "
        "maintenance_leader: skips opening leader_conn and runs only the "
        "worker-local sweep (keyed eviction) and backlog-detection loops.",
    )
    workflows_enabled: bool = Field(
        default=True,
        description="TASKQ_WORKFLOWS_ENABLED. Enable workflow-specific "
        "maintenance sweeps, workflow progress/run-hold samplers, and the "
        "emit-capacity drain loop on this worker, and keep this worker "
        "eligible to execute workflow bodies (workers.metadata."
        "workflow_execution). Set to False for deployments that run plain "
        "actors only or use a least-privilege database role without grants "
        "on the wf_* tables: the worker then stamps "
        "workflow_execution=False at boot, skips every workflow sweep arm, "
        "and runs the core retention/expiry maintenance without the "
        "workflow-liveness holds (a once-per-process catalog warning fires "
        "when the schema still carries wf_* relations).",
    )
    max_heartbeat_failures: int = Field(
        default=3,
        ge=1,
        description="TASKQ_MAX_HEARTBEAT_FAILURES. Consecutive heartbeat "
        "failures before the worker self-terminates. Deliberate fail-fast: "
        "at the defaults (3 failures, 2 s command timeout) roughly six "
        "seconds of Postgres unavailability ends every worker at once, and "
        "the orchestrator restarts them into a recovered database while "
        "crash reclaim re-pends their leases, expect a restart herd on a "
        "Postgres failover, sized by your replica count.",
    )

    # ── Leader sweep intervals ─────────────────────────────────
    sweep_interval: float = Field(
        default=30.0,
        ge=1.0,
        description="TASKQ_SWEEP_INTERVAL (seconds). Period between leader "
        "sweep loop iterations, reclaim_expired_locks, "
        "sweep_expired_results, cleanup_stale_workers, and idle keyed-ref "
        "eviction. Lower values reduce recovery latency for crashed workers "
        "at the cost of more frequent PG queries.",
        validator=_finite_float,
    )
    event_writer_batch_size: int = Field(
        default=DEFAULT_EVENT_WRITER_BATCH_SIZE,
        ge=1,
        le=10_000,
        description="TASKQ_EVENT_WRITER_BATCH_SIZE. Rows per committed batch "
        "for every writer of job_events rows (the expired-lock, deadline and "
        "scheduled-to-pending sweeps, bulk cancel, actor deregistration). "
        "Keeps each batch transaction inside the "
        "reclaim_event_visibility_delay margin; the server-side "
        "statement_timeout remains the enforcement if a batch exceeds it. "
        "The loop drains the remainder across further batches/calls.",
    )
    event_writer_statement_timeout_ms: float = Field(
        default=DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
        ge=50.0,
        # An upper bound, not a preference: the batch's cumulative
        # transaction bound is derived from this value times its statement
        # count, and transaction_timeout is an int4 GUC. A day per statement
        # is already far past any batch this setting exists for; refusing more
        # here beats a 22023 InvalidParameterValueError on every sweep.
        le=86_400_000.0,
        description="TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS (milliseconds). "
        "Server-side statement_timeout applied to each event-writer batch "
        "transaction via SET LOCAL. Defaults to 7/8 of the 2 s "
        "reclaim_event_visibility_delay margin: a batch that cannot finish "
        "inside the watermark margin is aborted by the server rather than "
        "silently corrupting reclaim-event delivery.",
        validator=_finite_float,
    )
    event_writer_reduced_batch_divisor: int = Field(
        default=4,
        ge=2,
        le=1000,
        description="TASKQ_EVENT_WRITER_REDUCED_BATCH_DIVISOR. Divisor for "
        "the reduced event-writer batch tier: once a worker's sweeps trip "
        "the batch-size breaker, batches shrink to "
        "max(1, event_writer_batch_size / this). Only a degradation ceiling "
        ", raising it makes the degraded tier closer to the normal one.",
    )
    sweep_breaker_failure_threshold: int = Field(
        default=3,
        ge=1,
        description="TASKQ_SWEEP_BREAKER_FAILURE_THRESHOLD. Consecutive "
        "sweep-batch cancellations (within sweep_breaker_window_secs) before "
        "the batch-size breaker latches to the reduced tier for the rest of "
        "the process lifetime. Any success between failures resets the "
        "consecutive count; a latched breaker does not unlatch.",
    )
    sweep_breaker_window_secs: float = Field(
        default=600.0,
        ge=1.0,
        description="TASKQ_SWEEP_BREAKER_WINDOW_SECS (seconds). Rolling "
        "window the sweep breaker counts consecutive failures within.",
        validator=_finite_float,
    )
    sweep_drain_batches: int = Field(
        default=8,
        ge=1,
        le=1000,
        description="TASKQ_SWEEP_DRAIN_BATCHES. Maximum event-writer batches "
        "the leader's sweep loop executes per sweep per tick before leaving "
        "the remainder to the next tick. Bounded so one iteration cannot "
        "monopolise the loop; every batch commits, so a stopped drain keeps "
        "its progress.",
    )
    event_retention_period: timedelta = Field(
        default=DEFAULT_EVENT_RETENTION_PERIOD,
        validator=_non_negative_timedelta,
        description="TASKQ_EVENT_RETENTION_PERIOD. The age at which "
        "job_events rows are deleted regardless of parent-job status. "
        "timedelta(0) DISABLES the sweep, a deliberate inversion of the "
        "prune family's zero-means-archive-immediately: for a brand-new "
        "deletion loop the safe misconfiguration is off. The "
        "crash-reclaim outbox slice (kind='state_change' AND "
        "detail->>'reason'='lock_expired') is carved out of this window so "
        "an unread reclaim event survives it, but the carve-out is bounded: "
        "the same sweep deletes it at 100x this period "
        "(RECLAIM_OUTBOX_RETENTION_MULTIPLIER), so a short retention period "
        "bounds how far behind a lagging watch_reclaims consumer may run "
        "before the stream ends with EventRetentionGapError. Negative "
        "values raise at settings load.",
    )
    event_retention_batch_size: int = Field(
        default=DEFAULT_EVENT_RETENTION_BATCH_SIZE,
        ge=1,
        description="TASKQ_EVENT_RETENTION_BATCH_SIZE. job_events rows "
        "deleted per leader sweep tick, one committed batch.",
    )
    keyed_row_reclaim_period: timedelta = Field(
        default=DEFAULT_KEYED_ROW_RECLAIM_PERIOD,
        validator=_non_negative_timedelta,
        description="TASKQ_KEYED_ROW_RECLAIM_PERIOD. The idle age at which "
        "fleet-reclaimable keyed rows, keyed reservation_slots rows and "
        "PG-state-backed keyed rate_limit_buckets rows, marked by the "
        "keyed column, are deleted by the maintenance leader's "
        "sweep_idle_keyed_rows, one bounded committed batch per tick per "
        "table. Why a fleet sweep exists: keyed rows orphan when the "
        "worker that materialised them dies, because the in-process "
        "reclamation machinery (registry eviction + the pending-reclaim "
        "drain) dies with the process; the rows' own last_used_at stamp "
        "(refreshed by the acquire/release/upsert statements that already "
        "touch them) is the fleet-wide signal. Static buckets and "
        "redis-backend keyed rows are never deleted by this sweep at any "
        "setting. timedelta(0) DISABLES the sweep, the same "
        "zero-means-off sentinel event_retention_period uses, so a "
        "brand-new deletion loop's safe misconfiguration is off. "
        "Negative values raise at settings load.",
    )
    keyed_row_reclaim_batch_size: int = Field(
        default=DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
        ge=1,
        description="TASKQ_KEYED_ROW_RECLAIM_BATCH_SIZE. BUCKETS (rows, "
        "for rate_limit_buckets) the fleet reclaim sweep deletes per "
        "committed batch per tick, the constant-size bound that keeps "
        "one tick's DELETE independent of the dead-worker backlog it is "
        "recovering from, the same doctrine as "
        "event_retention_batch_size.",
    )
    queue_depth_interval: float = Field(
        default=15.0,
        ge=1.0,
        description="TASKQ_QUEUE_DEPTH_INTERVAL (seconds). Period between "
        "queue-depth metrics sampling iterations.",
        validator=_finite_float,
    )
    reservation_slots_interval: float = Field(
        default=15.0,
        ge=1.0,
        description="TASKQ_RESERVATION_SLOTS_INTERVAL (seconds). Period "
        "between reservation-slot and tenant-partition metrics sampling "
        "iterations.",
        validator=_finite_float,
    )
    queue_cap_refresh_interval: float = Field(
        default=30.0,
        ge=1.0,
        description="TASKQ_QUEUE_CAP_REFRESH_INTERVAL (seconds). Fallback "
        "poll cadence for a worker's live queue max_concurrent refresh "
        "(taskq.worker.queue_caps.queue_config_refresh_loop). The primary "
        "trigger is the queue_control_channel notification, which rides the "
        "worker's existing NOTIFY connection; this interval bounds how long "
        "a MISSED notification (a listener-less deployment, or window in "
        "which the connection was down) can keep a worker on a stale cap. "
        "For a cap the worker already holds, the slot rows remain the "
        "admission authority across a stale shrink; a newly created cap takes "
        "effect at that worker's next refresh.",
        validator=_positive_finite_float,
    )
    stranded_jobs_interval: float = Field(
        default=60.0,
        ge=1.0,
        description="TASKQ_STRANDED_JOBS_INTERVAL (seconds). Period between "
        "stranded-jobs detector sweeps — the leader's warning checks for "
        "pending/scheduled rows that cannot make progress. The closed "
        "reason set: no_actor_config, unserved_queue and stamp_unresolved "
        "(the three dispatch-invisible rows — no actor_config row, no live "
        "worker on the routing queue, or a dead metadata.hold stamp the "
        "dispatch fence refuses until the reconcile clears it), and "
        "workflow_root_missing (a workflow row whose run has lost its own "
        "__flow__ root row — control-plane corruption; see the runbook for "
        "the restore-or-quarantine remedy).",
        validator=_finite_float,
    )

    # ── Cancellation and cleanup grace periods ───────────
    termination_grace_period: float = Field(
        default=90.0,
        ge=5.0,
        description="TASKQ_TERMINATION_GRACE_PERIOD (seconds). Total wall-clock "
        "budget from SIGTERM to forced exit; the shutdown watchdog counts "
        "it down from the first shutdown signal. Must satisfy "
        "cancellation_grace + cleanup_grace < termination_grace - 5, and "
        "should cover the modelled worst case cancellation_grace + "
        "cleanup_grace + the ~42s bounded-close teardown tail + the 5s "
        "rate-limit cancellation-cleanup tail (see "
        "WorkerSettings.worst_case_shutdown_seconds), the default does with "
        "3s to spare: 30 + 10 + 42 + 5 = 87s. Workers hosting "
        "@actor(isolate=True) add the concurrent isolated-pool close envelope "
        "(isolate_kill_grace + 2s, i.e. +4s at the default 2s kill grace -> "
        "91s normal, ~96s sibling crash), so bootstrap warns at startup under "
        "the 90s default (recommended: 100s worker grace and >= 110s-120s "
        "platform grace). On non-isolated workers, the ~92s sibling-crash "
        "path (nine closes, including the conditional per-slot pool) exceeds "
        "the default by 2s on per-slot workers; raise this setting when "
        "per-slot workers need a tight crash budget. A value below the worst "
        "case still loads but logs shutdown-budget-exceeds-termination-grace "
        "at startup. Size the pod/container grace "
        "(terminationGracePeriodSeconds / stop_grace_period) from the "
        "same worst case, not from this setting alone.",
        validator=_finite_float,
    )
    cancellation_grace_period: float = Field(
        default=30.0,
        ge=0.0,
        description="TASKQ_CANCELLATION_GRACE_PERIOD (seconds). Cooperative cancel phase duration.",
        validator=_finite_float,
    )
    cleanup_grace_period: float = Field(
        default=10.0,
        ge=0.0,
        description="TASKQ_CLEANUP_GRACE_PERIOD (seconds). Force-cancel cleanup grace.",
        validator=_finite_float,
    )
    reclaim_event_visibility_delay: float = Field(
        default=RECLAIM_EVENT_VISIBILITY_DELAY.total_seconds(),
        ge=0.0,
        description="TASKQ_RECLAIM_EVENT_VISIBILITY_DELAY (seconds). Trailing-watermark "
        "margin poll_reclaim_events()/TaskQ.watch_reclaims() and "
        "poll_job_events()/TaskQ.watch_events() apply before returning a "
        "job_events row, so an out-of-commit-order sibling with a lower event_id has "
        "time to appear first (see docs/architecture.md's crash-reclaim section). "
        "Correctness assumes every job_events writer transaction commits within this "
        "margin of its INSERT; raise it if sweeps run under heavy lock contention or "
        "against very large batches, lower it if latency matters more and writes are "
        "known to be fast. A writer that exceeds the margin can cause a silently "
        "missed event - this is a real, not merely theoretical, risk under misconfiguration.",
        validator=_finite_float,
    )

    # -- Retry backoff ceiling -------------------------------------------
    max_retry_backoff: timedelta = Field(
        default=DEFAULT_MAX_RETRY_BACKOFF,
        validator=_positive_timedelta,
        description=(
            "TASKQ_MAX_RETRY_BACKOFF (interval). Global ceiling on retry backoff "
            "per attempt - caps the per-actor RetryPolicy.cap so a misconfigured "
            "actor (e.g. cap=timedelta(days=365)) cannot strand jobs for an "
            "unreasonably long time. Default 24 h: conservative, aligns with a "
            "standard on-call rotation period"
        ),
    )

    default_start_to_close: timedelta | None = Field(
        default=None,
        validator=_positive_timedelta,
        description=(
            "TASKQ_DEFAULT_START_TO_CLOSE (interval). Worker-side fallback "
            "per-attempt execution timeout, applied only when a job has no "
            "start_to_close of its own (neither passed at enqueue time nor "
            "declared as an @actor(start_to_close=...) default). None (the "
            "default) means unbounded - matches existing behaviour, opt-in "
            "only. Set this to give every actor on this worker a safety-net "
            "wall-clock budget per attempt, preventing a hung or "
            "infinite-looping actor from occupying a coroutine slot forever, "
            "without having to configure start_to_close on every individual "
            "actor. Precedence (highest wins): per-enqueue start_to_close > "
            "@actor(start_to_close=...) > this setting. This does not affect "
            "schedule_to_close, which is a separate, unrelated deadline for "
            "the job's *overall* retry budget across all attempts - "
            "start_to_close bounds a single attempt's wall-clock time."
        ),
    )

    # -- Rate limit ------------------------------------------------
    rate_limit_pg_fallback_enabled: bool = Field(
        default=True,
        description="TASKQ_RATE_LIMIT_PG_FALLBACK_ENABLED. When False, Redis "
        "errors propagate instead of triggering PG fallback.",
    )
    max_keyed_reservations: int = Field(
        default=DEFAULT_MAX_KEYED_RESERVATIONS,
        ge=1,
        description="TASKQ_MAX_KEYED_RESERVATIONS. Guardrail on the number of "
        "distinct keyed-reservation entries tracked in memory. When the limit "
        "is reached, new keyed reservations raise ReservationUnavailable. "
        "Tune to your workload's expected key cardinality: the guardrail is "
        "PER PROCESS, so adding replicas does not raise the effective "
        "tenant-key fleet capacity, a tenant fleet above the limit gets "
        "denials on every replica at once.",
    )
    max_keyed_rate_limits: int = Field(
        default=10000,
        ge=1,
        description="TASKQ_MAX_KEYED_RATE_LIMITS. Guardrail on the number of "
        "distinct keyed-rate-limit entries tracked in memory. When the limit "
        "is reached, new keyed rate limits raise ReservationUnavailable. "
        "Independent from max_keyed_reservations, which governs keyed "
        "reservations only. Tune to your workload's expected key cardinality; "
        "like max_keyed_reservations the guardrail is per process and does "
        "not scale with the replica count.",
    )
    max_partition_reservations: int = Field(
        default=DEFAULT_MAX_PARTITION_RESERVATIONS,
        ge=1,
        description="TASKQ_MAX_PARTITION_RESERVATIONS. Guardrail on the number "
        "of distinct queue-partition reservations tracked in memory, one per "
        "distinct (round-robin queue, fairness key) pair this worker has "
        "admitted. When the limit is reached, new partitions raise "
        "ReservationUnavailable. Independent from max_keyed_reservations and "
        "max_keyed_rate_limits: partition buckets are created by the "
        "admission path out of caller-controlled fairness key cardinality, so "
        "a shared budget would let a noisy tenant population evict or refuse "
        "a user's declared keyed reservations. Like the other keyed "
        "guardrails it is per process and does not scale with the replica "
        "count.",
    )

    # -- Prometheus standalone metrics server ------------------
    metrics_port: int | None = Field(
        default=None,
        ge=1,
        le=65535,
        description="TASKQ_METRICS_PORT. TCP port for the worker's standalone "
        "Prometheus scrape listener, bound on TASKQ_METRICS_HOST (falling back "
        "to TASKQ_HEALTH_HOST). Unset (the "
        "default) means no listener, so setting a port is the opt-in, the same "
        "shape as TASKQ_HEALTH_PORT. Needs the [prometheus] extra and "
        "TASKQ_OTEL_AUTOCONFIGURE=true: the `taskq worker` CLI then adds a "
        "PrometheusMetricReader to the SDK meter provider it installs, so "
        "every taskq_* / messaging_* series this worker records, the "
        "leader-sampled gauges and the dispatch/consume counters the admin "
        "process never sees, is served at http://<host>:<port>/metrics. "
        "See observability.md, Serving the metrics.",
    )

    # -- Health server ------------------------------------------
    health_enabled: bool = Field(
        default=True,
        description="TASKQ_HEALTH_ENABLED. Enable the health server: both the "
        "Unix socket and the optional TCP listener (health_port). False "
        "disables both, and a health_port set alongside it is not honoured, "
        "so probes against that port fail.",
    )
    health_socket_path: str = Field(
        default="/tmp/taskq_health.sock",  # noqa: S108  # Why: default. Production deployments override via env var (typically /run/taskq.sock under tmpfs).
        description="TASKQ_HEALTH_SOCKET_PATH. Unix socket path for the health "
        "server, serving /live, /ready, /metrics and the opt-in /tasks "
        "endpoint. Give each co-located process a unique path: a path whose "
        "live peer holds it fails to bind, and that collision is a WARNING "
        "with the boot continuing (a live peer owning the path is a rolling-"
        "restart shape, not a failure); see health_port for the TCP arm's "
        "different contract.",
    )
    health_pg_ping_timeout: float = Field(
        default=0.2,
        ge=0.0,
        description="TASKQ_HEALTH_PG_PING_TIMEOUT. Seconds to wait for "
        "dispatcher_pool.acquire() in the readiness PG ping. "
        "Default 200ms .",
        validator=_finite_float,
    )
    health_tasks_enabled: bool = Field(
        default=False,
        description="TASKQ_HEALTH_TASKS_ENABLED. Expose the privileged "
        "/tasks asyncio stack-dump endpoint on the Unix health socket. "
        "Off by default: the dump reveals code structure, file paths, and "
        "task names (never locals or payload values). Enabling it also "
        "tightens the socket to owner-only (no group/other access). Unix socket only, "
        "never mounted on the admin UI surface.",
    )
    health_host: str = Field(
        default="0.0.0.0",  # noqa: S104  # Why: a container probe reaches the replica over the pod network, so a loopback bind would be unprobeable. Only ever bound when health_port or metrics_port is explicitly set.
        description="TASKQ_HEALTH_HOST. Bind address for the optional TCP health "
        "listener and the optional Prometheus scrape listener. Only used when "
        "health_port or metrics_port is set. Defaults to all interfaces "
        "because Azure Container Apps and Kubernetes probe and scrape the replica "
        "over the pod network; narrow it to 127.0.0.1 when a local sidecar is the "
        "only prober.",
    )
    metrics_host: str | None = Field(
        default=None,
        description="TASKQ_METRICS_HOST. Bind address for the optional Prometheus "
        "scrape listener, overriding TASKQ_HEALTH_HOST for that listener alone, so "
        "the scrape and the probes can sit on different interfaces (a loopback "
        "sidecar scraper next to a pod-network probe is the shape that needs "
        "this). Unset falls back to TASKQ_HEALTH_HOST. Only used when "
        "metrics_port is set.",
    )
    health_port: int | None = Field(
        default=None,
        ge=0,
        le=65535,
        description="TASKQ_HEALTH_PORT. TCP port for the HTTP health listener serving "
        "/live and /ready. Unset (the default) means no TCP listener at all, so setting a "
        "port is the opt-in. Required on Azure Container Apps, whose probes support only "
        "httpGet/tcpSocket and cannot reach a Unix socket (there is no exec probe type). "
        "The Unix socket keeps working either way. If the port cannot be bound the worker "
        "fails to start with HealthTcpBindError rather than run with probes silently dead: "
        "the orchestrator routes this replica's probes here, and a tcpSocket probe against "
        "a port some other process holds would pass while "
        "probing the wrong process). The unix socket's collision is "
        "deliberately softer: a live peer owns the path, so the boot warns "
        "and continues. 0 binds an ephemeral "
        "port (tests only).",
    )
    health_request_timeout: float = Field(
        default=2.0,
        gt=0.0,
        description="TASKQ_HEALTH_REQUEST_TIMEOUT. Seconds allowed for a probe to send its "
        "whole request line and headers before the connection is dropped unanswered. "
        "Bounds a drip-feed client that would otherwise hold a connection open forever by "
        "staying just inside a per-line timeout. Keep it at or below the shortest probe "
        "timeoutSeconds you configure.",
        validator=_finite_float,
    )
    health_max_header_bytes: int = Field(
        default=16 * 1024,
        gt=0,
        description="TASKQ_HEALTH_MAX_HEADER_BYTES. Cap on a probe request's accumulated "
        "request line plus headers. Pairs with health_request_timeout to bound a peer that "
        "sends many small lines fast enough to stay inside the deadline. 16 KiB is far "
        "above any real probe request, which carries a path and a handful of headers.",
    )
    health_readiness_check_timeout: float = Field(
        default=5.0,
        gt=0.0,
        description="TASKQ_HEALTH_READINESS_CHECK_TIMEOUT. Seconds each check registered "
        "via taskq.worker.health.register_readiness_check may take before it counts as a "
        "readiness failure. Defaults to 5s, matching the Azure Container Apps default "
        "readiness probe timeoutSeconds, so a wedged check fails the probe rather than "
        "outliving it.",
        validator=_finite_float,
    )

    # ── In-worker watchdog (hang/deadlock detection) ────────────
    watchdog_enabled: bool = Field(
        default=True,
        description="TASKQ_WATCHDOG_ENABLED. Master switch for the in-worker "
        "watchdog detectors (shutdown deadline, stale loop ticks, sibling "
        "contract, event-loop lag). A detector trip dumps the asyncio task "
        "stacks and force-exits non-zero so the supervisor restarts the "
        "worker instead of leaving it wedged.",
    )
    watchdog_loop_lag_budget: float = Field(
        default=30.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_LOOP_LAG_BUDGET (seconds). How long the "
        "event loop may go without scheduling before the lag watchdog trips. "
        "Deliberately far beyond any legitimate pause (GC, a slow tick) "
        "because the trip is terminal. Tier 2 of the lag detector; see "
        "watchdog_loop_lag_warn_budget for the non-terminal tier 1.",
        validator=_finite_float,
    )
    watchdog_loop_lag_warn_budget: float = Field(
        default=5.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET (seconds). Non-terminal "
        "tier-1 event-loop lag threshold: faulthandler thread dump + metric "
        "+ deferred asyncio task-stack dump. Never exits; the terminal tier "
        "is watchdog_loop_lag_budget.",
        validator=_finite_float,
    )
    watchdog_loop_lag_startup_grace: float = Field(
        default=30.0,
        ge=0.0,
        description="TASKQ_WATCHDOG_LOOP_LAG_STARTUP_GRACE (seconds). Grace "
        "before the lag watchdog arms, covering import-heavy startup, DI "
        "bootstrap, and first dispatch. Anchored to thread start; the lag "
        "detector also arms early once the first loop liveness tick lands.",
        validator=_finite_float,
    )
    watchdog_tick_grace_factor: float = Field(
        default=5.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_TICK_GRACE_FACTOR. Multiplier on a "
        "loop's iteration period before its liveness tick is declared "
        "stale (floor 10s). Generous on purpose: a terminal detector must "
        "never fire on a merely loaded host.",
        validator=_finite_float,
    )
    watchdog_dump_interval: float = Field(
        default=5.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_DUMP_INTERVAL (seconds). Interval "
        "between straggler logs (names + await sites of still-alive "
        "siblings) while a shutdown is in progress.",
        validator=_finite_float,
    )
    watchdog_dump_after_fraction: float = Field(
        default=0.5,
        gt=0.0,
        lt=1.0,
        description="TASKQ_WATCHDOG_DUMP_AFTER_FRACTION. Fraction of the "
        "shutdown deadline that must be consumed before straggler dumps "
        "begin (0.5 = only in the back half of the budget). A drain inside "
        "its front half is within expectations and stays quiet; one "
        "countdown-start record is always logged so the window is never "
        "blind. Must be < 1: at 1.0 the deadline trip would always fire "
        "first, silently disabling the dumps.",
        validator=_finite_float,
    )
    watchdog_stale_floor: float = Field(
        default=10.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_STALE_FLOOR (seconds). Minimum "
        "staleness budget for any loop (period x grace_factor, floored at "
        "this value). Guards tiny intervals against false trips under "
        "host starvation, a terminal detector must never fire on load.",
        validator=_finite_float,
    )
    watchdog_check_interval: float = Field(
        default=1.0,
        gt=0.0,
        description="TASKQ_WATCHDOG_CHECK_INTERVAL (seconds). Poll cadence "
        "for the stale-tick sweep and the loop-lag watchdog thread.",
        validator=_finite_float,
    )

    # -- Polling and NOTIFY listener ------------------------
    poll_interval: float = Field(
        default=1.0,
        gt=0,
        description="TASKQ_POLL_INTERVAL (seconds). Producer loop fallback "
        "polling cadence when the NOTIFY listener is unavailable.",
        validator=_finite_float,
    )
    notify_health_check_interval: float = Field(
        default=5.0,
        gt=0,
        description="TASKQ_NOTIFY_HEALTH_CHECK_INTERVAL (seconds). How often "
        "_health_check_loop issues SELECT 1 on notify_conn. "
        "Detection latency before reconnect is at most this interval.",
        validator=_finite_float,
    )
    notify_reconnect_backoff_initial: float = Field(
        default=1.0,
        gt=0,
        description="TASKQ_NOTIFY_RECONNECT_BACKOFF_INITIAL (seconds). "
        "Initial exponential backoff delay before the first reconnect "
        "retry. Cap is 30 s (factor 2 per attempt). "
        "Backoff sequence: 1, 2, 4, 8, 16, 30.",
        validator=_finite_float,
    )
    notify_listener_setup_timeout: float = Field(
        default=10.0,
        validator=_positive_finite_float,
        description="TASKQ_NOTIFY_LISTENER_SETUP_TIMEOUT (seconds). Bounds "
        "each ``LISTEN`` execute and ``add_listener`` call during NOTIFY "
        "listener setup and reconnect - a half-open PG connection that "
        "accepts TCP (or completes the reconnect factory handshake) but "
        "stalls on the LISTEN execute or registration would otherwise "
        "wedge the notify loop forever. On timeout the connection is "
        "closed (bounded) and the reconnect retry loop is entered (or "
        "the initial setup raises).",
    )
    notify_enabled: bool = Field(
        default=True,
        description="TASKQ_NOTIFY_ENABLED. When True, the worker uses "
        "LISTEN/NOTIFY for near-zero-latency dispatch wakeups with poll "
        "interval as fallback. When False, the worker uses poll-only dispatch.",
    )
    notify_poll_interval: float = Field(
        default=5.0,
        ge=0.5,
        description="TASKQ_NOTIFY_POLL_INTERVAL (seconds). Fallback poll "
        "cadence when NOTIFY is enabled (rarely reached - NOTIFY handles "
        "the common case). Use poll_interval when NOTIFY is disabled.",
        validator=_finite_float,
    )

    # -- Credential hot-reload --------------------------------------------
    # reload_interval lives on TaskQSettings: the worker and `taskq ui serve`
    # both rebuild provider-backed pools on it.
    reload_factory_timeout: float = Field(
        default=30.0,
        gt=0,
        description="TASKQ_RELOAD_FACTORY_TIMEOUT (seconds). Bounds each "
        "individual factory call - during a credential hot-reload "
        "(reload_credentials), at bootstrap when the worker opens its "
        "per-slot transaction pool (a fully-warmed open means one "
        "connection - and on a managed-identity deployment one "
        "credential fetch - per consumer slot), on the notify "
        "listener's health-check reconnect (reconnect_notify_conn), and "
        "at the DI scope bootstraps' first use of user-registered "
        "factories (the 'database pools, HTTP clients' provider class, "
        "resolved through ScopeContainer.get_or_create before any "
        "watchdog is armed). A hung token endpoint - or a black-holed "
        "DI factory - is marked failed for that resource - or "
        "logged as a reconnect attempt and retried - instead of wedging "
        "the reload coordinator, worker boot, or the reconnect loop.",
        validator=_finite_float,
    )

    # -- Dependency injection ---------------------------------------------
    di_registry: str | None = Field(
        default=None,
        description="TASKQ_DI_REGISTRY. Module:attr reference to this worker's "
        "ProviderRegistry (e.g. myapp.di:build_registry) - a "
        "taskq.di.ProviderRegistry instance, or a synchronous zero-arg factory "
        "returning one that the application has not validated yet. The worker "
        "registers its own providers (WorkerSettings, Clock) and validates the "
        "result, so providers the application supplies take precedence over the "
        "built-in defaults (asyncpg.Pool, redis.asyncio.Redis, "
        "RateLimitRegistry). Name taskq.di:NO_DI_REGISTRY to declare that no "
        "application providers exist. An empty value is unset; the "
        "--di-registry option overrides it. Loading the settings does not "
        "resolve the ref - worker startup does, so a bad ref exits 1 from the "
        "CLI with a pointed message before any credential provider or OTel "
        "exporter is touched. See docs/guides/dependency-injection.md.",
    )

    allow_autonomous_sub_enqueues: bool = Field(
        default=False,
        description="TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES. When True, a worker "
        "without a LOOP-scope asyncpg.Connection provider treats autonomous "
        "sub-enqueue commits through worker_pool as intentional: the startup "
        "sub_enqueue_autonomous_fallback warning is replaced by one "
        "sub_enqueue_autonomous_enabled INFO event and the recurring per-100 "
        "warning is suppressed. Changes warnings only: sub-job commit atomicity "
        "is unchanged, transactional consume is not enabled, and a worker with "
        "a registered LOOP-scope connection (including per-slot transactional "
        "consume and loop_scope_conn_dsn_mismatch) is unaffected.",
    )

    # -- Queue selection --------------------------------------------------
    queues: list[str] = Field(
        default_factory=lambda: ["default"],
        validator=_queue_names_validator,
        description="TASKQ_QUEUES. Comma-separated list of queue names "
        "this worker will consume from.",
    )
    queue_concurrency_reserved: dict[str, int] = Field(
        default_factory=dict,
        description="TASKQ_QUEUE_CONCURRENCY_RESERVED. Optional JSON object "
        "mapping subscribed queue names to non-borrowable reserved slot "
        "counts (>= 1) on this worker. Sum must be <= max_concurrency; when "
        "equal to max_concurrency, every subscribed queue must have a "
        "reservation and queue_concurrency_weights must be empty. Empty "
        "leaves budgeted dispatch disabled.",
    )
    queue_concurrency_weights: dict[str, int] = Field(
        default_factory=dict,
        description="TASKQ_QUEUE_CONCURRENCY_WEIGHTS. Optional JSON object "
        "mapping subscribed queue names to integer elastic-pool weights "
        "(>= 1) for weighted DRR sharing of max_concurrency - sum(reserved). "
        "Subscribed queues omitted from a sparse map default to weight 1. "
        "Rejected when elastic slots == 0.",
    )

    @field_validator("queue_concurrency_reserved", mode="before")
    @field_validator("queue_concurrency_weights", mode="before")
    @classmethod
    def _parse_queue_capacity_mapping(
        cls,
        value: object,
        ctx: ValidatorContext,
    ) -> dict[str, int]:
        return parse_queue_int_mapping(value, field_name=ctx.field_name)

    worker_label: str | None = Field(
        default=None,
        validator=_worker_label_validator,
        description="TASKQ_WORKER_LABEL. Human-readable label stored in the "
        "workers table for correlation with workgroup supervisors and external "
        "monitoring. When omitted the column is NULL; hostname and pid columns "
        "provide identification.",
    )
    workgroup_instance: str | None = Field(
        default=None,
        validator=_workgroup_instance_validator,
        description="TASKQ_WORKGROUP_INSTANCE. UUIDv7 identifying the workgroup "
        "orchestrator that launched this worker. Used for cross-process correlation.",
    )

    # -- Observability --------------------------------------------
    otel_enabled: bool = Field(
        default=True,
        description="TASKQ_OTEL_ENABLED. When False, the library suppresses all span "
        "and metric creation but operations still succeed .",
    )
    otel_autoconfigure: bool = Field(
        default=True,
        description="TASKQ_OTEL_AUTOCONFIGURE. When True (the default), the `taskq "
        "worker` CLI installs SDK tracer and meter providers from the standard "
        "OTel environment variables (OTEL_EXPORTER_OTLP_ENDPOINT, "
        "OTEL_TRACES_EXPORTER, OTEL_METRICS_EXPORTER, OTEL_LOGS_EXPORTER) and "
        "from TASKQ_METRICS_PORT, through the same configurator "
        "opentelemetry-instrument uses, whenever the [otel] extra is installed "
        "and no provider is set yet. Set False when the embedding application "
        "or a vendor distro configures the SDK itself and the worker must not "
        "touch the global providers. Honours OTEL_SDK_DISABLED either way.",
    )
    exception_message_max_chars: int = Field(
        default=2000,
        ge=100,
        description="TASKQ_EXCEPTION_MESSAGE_MAX_CHARS. Bound on exception "
        "message text on spans, logs, durable worker error_message rows, and "
        "readiness /ready bodies, after scrubbing. Matches the admin "
        "UI's traceback bound so there is one number for how much error text "
        "is kept, not two. Truncation appends the dropped character count, so "
        "an operator can see text was cut and raise this. Raise it when an "
        "actor formats large context into its messages; the stack trace is a "
        "separate field and is not bounded by this.",
    )
    exception_redaction_enabled: bool = Field(
        default=True,
        description="TASKQ_EXCEPTION_REDACTION_ENABLED. When True (the default), "
        "Postgres 'DETAIL:' lines are dropped from exception text before it "
        "reaches spans, logs, durable worker error_message rows, and "
        "readiness /ready bodies, because they quote caller-supplied row values "
        "(idempotency_key, identity_key, fairness_key routinely hold tenant or "
        "subject identifiers). Set to False for advanced debugging to ship the "
        "raw text, including those row values, to every configured telemetry "
        "backend, durable error row, and readiness body; the worker logs a "
        "startup WARNING while it is off. "
        "Credential and secret masking (scheme://user:***@host, bearer and "
        "Basic/Token header values, Cookie:/Set-Cookie: header values, OAuth "
        "token fields, JWTs, presigned-URL signatures, libpq connection "
        "parameters, and the vendor secret families) is NOT affected by this "
        "setting and is always applied - no "
        "debugging case justifies sending a password or token to a telemetry "
        "vendor.",
    )
    worker_group: str = Field(
        default="default",
        description="TASKQ_WORKER_GROUP. Consumer group name emitted as "
        "messaging.consumer.group.name on CONSUMER spans .",
    )
    log_format: str = Field(
        default="json",
        validator=_log_format_validator,
        description="TASKQ_LOG_FORMAT. json|console. Selects JSONRenderer or ConsoleRenderer "
        "in setup_logging.",
    )
    log_level: str = Field(
        default="INFO",
        validator=_log_level_validator,
        description="TASKQ_LOG_LEVEL. Root logger level when configure_logging=True; "
        "the taskq logger's level when configure_logging=False.",
    )
    log_events_level: str = Field(
        default="info",
        validator=_log_events_level_validator,
        description="TASKQ_LOG_EVENTS_LEVEL. The operational-event-stream "
        "verbosity knob: info|warning|off|debug, case-insensitive. The "
        "job_events ledger is the audit trail - every state change is "
        "committed there in the same transaction as the state itself - so "
        "this knob suppresses the STREAMING DUPLICATE (the per-job JSON log "
        "lines) only, applied by a structlog processor before the "
        "serialization cost, never at the call sites. info (the default) is "
        "today's stream byte-identical. warning emits only the "
        "failure/anomaly stream: the failed ticks, the isolates, the "
        "watchdog trips, the backpressure refusals (anomaly "
        "events survive even when logged at INFO - the classification is by "
        "event name, not stdlib level), the happy path's per-job lines gone. "
        "off is for deployments consuming OTel spans or tailing job_events: "
        "the state-change lines gone entirely, the INFO-method lines of "
        "classified anomalies gone too, the WARNING-and-above "
        "anomalies STILL emitted - off never blinds the operator to "
        "failures, and unclassified events pass at every level there as "
        "well (fail open at every level, not just at warning). debug ADDS "
        "the per-tick internals (the loop-lag traces, "
        "the poll-cadence details). Unclassified events fail open: an event "
        "not in the classification table passes at every level, so a future "
        "event can never be silently suppressed. The full semantics table "
        "is obs/_structlog.py's docstring and configuration.md.",
    )

    # -- Pruning schedule --------------------------------------------
    prune_schedule_utc: str = Field(
        default="03:00",
        validator=_hh_mm_validator,
        description="TASKQ_PRUNE_SCHEDULE_UTC. HH:MM (UTC) for the daily prune "
        "run. Ignored when prune_cron_expr is set.",
    )
    prune_cron_expr: str | None = Field(
        default=None,
        validator=_cron_expr_validator,
        description="TASKQ_PRUNE_CRON_EXPR. Full 5-field cron expression. When "
        "set, takes precedence over prune_schedule_utc.",
    )
    prune_batch_size: int = Field(
        default=DEFAULT_PRUNE_BATCH_SIZE,
        ge=1,
        description="TASKQ_PRUNE_BATCH_SIZE. Rows to delete per batch.",
    )

    # -- Dead-letter closed-episode retention ----------------------
    dlq_closed_retention_period: timedelta = Field(
        default=timedelta(days=90),
        validator=_non_negative_timedelta,
        description="TASKQ_DLQ_CLOSED_RETENTION_PERIOD. The age at "
        "which a CLOSED dead-letter episode (redriven, discarded, or "
        "reopened by a source retry) is deleted by the maintenance "
        "leader's dlq_prune sweep. A closed episode is a reference to "
        "its source job, not a copy, and it is dead weight once "
        "resolved: without this TTL the closed population grows "
        "monotonically forever while the open queue stays empty. OPEN "
        "episodes are NEVER age-deleted — an episode nobody has worked "
        "must stay visible however old it is (that is what "
        "taskq.jobs.dead_letter_oldest_age_seconds measures) — and a "
        "REDRIVEN episode is retained while its source job is still in "
        "the jobs table, because it is the record that keeps retry_job "
        "from re-running the already-redriven source. The sweep "
        "deletes bounded committed batches, oldest-closed first, "
        "through the closed-episode prune indexes. timedelta(0) "
        "DISABLES the sweep, the deletion-sweep family's zero-means-off "
        "sentinel (a brand-new deletion loop's safe misconfiguration is "
        "off), opposite to the prune family's zero-means-now. Negative "
        "values raise at settings load.",
    )

    # -- Workflow outbox retention ----------------------------------
    workflow_outbox_retention_period: timedelta = Field(
        default=timedelta(hours=24),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_OUTBOX_RETENTION_PERIOD. The age at "
        "which a DELIVERED wf_outbox row is deleted. A delivered outbox "
        "row is narration — the drain's arbiter already inserted the "
        "consumer rows and wf_join_fire is the exactly-once ledger — and "
        "without this TTL the delivered population grows monotonically "
        "forever (measured in the soak: 5.9k at close, monotone, no "
        "pruner). One bounded committed batch per leader tick; "
        "UNDELIVERED rows are never touched (the drain owns them — a "
        "deleted undelivered row is a lost delivery). timedelta(0) "
        "DISABLES the sweep, the deletion-sweep family's zero-means-off "
        "sentinel (a brand-new deletion loop's safe misconfiguration is "
        "off), opposite to the prune family's "
        "zero-means-now. Negative values raise at settings load.",
    )

    # -- Workflow step-cache retention --------------------------
    workflow_step_cache_sweep_period: timedelta = Field(
        default=timedelta(hours=1),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_STEP_CACHE_SWEEP_PERIOD. How often "
        "the leader's retention arm prunes the cross-run step cache's "
        "EXPIRED rows (the in-DB TTL's corpses — the lookup's "
        "freshness leg already refuses them; this arm deletes the dead "
        "weight so the expired population never grows monotone-forever). "
        "One bounded committed batch per pass; FRESH rows are never "
        "touched (a deleted fresh row is a re-execution the next run "
        "would have skipped). timedelta(0) DISABLES the sweep, the "
        "deletion-sweep family's zero-means-off sentinel (a brand-new "
        "deletion loop's safe misconfiguration is off). Negative values "
        "raise at settings load.",
    )

    # -- Workflow flow-history retention -------------------------------
    # five arms for the six tables that grow monotone-forever with no
    # retention arm and no FK for the job prune to cascade: wf_edge,
    # wf_step_ledger, wf_join_fire, wf_signals, wf_node_progress — and
    # wf_node_stream, which rides the node_progress arm's statement (the
    # stream fold: one pass, two batch-bounded deletes — the
    # doomed flows' progress rows and their stream rings; a dead node's
    # ring, nodes x 64 rows, never had a pruner of its own). Each arm is
    # two-pass (the two-pass law): the flows-side pass selects the
    # terminal-aged roots first (a tiny jobs-side set via
    # jobs_finished_at_idx — step_key '__flow__', a terminal status, the
    # root's finished_at past the period) and deletes each selected
    # flow's rows via the table's flow_id index; the rootless pass (the
    # orphan class — the row's pointee absent or not a flow root) rides
    # a separate batch-bounded walk on a coarser cadence, seeking
    # strictly past its arm's persisted cursor (wf_rootless_sweep_state,
    # 01.00.36_01 — the persisted-cursor fix: a live pk front's rows are
    # visited once and the walk moves past them, never re-reading the
    # same first batch forever). The batch is the prune family's own
    # knob (prune_batch_size: the arms never borrowed
    # event_writer_batch_size). The defaults are timedelta(0) — zero =
    # off — deliberately opposite to the outbox/step-cache precedents
    # (which default on): those prune derived data (a delivered outbox
    # row's narration, an expired cache corpse — deleting them loses
    # nothing re-derivable); these prune the flow history itself (the
    # attempt ledger, the fire ledger, the signals). Default-off keeps
    # the upgrade safe — no surprise deletes on an existing estate — the
    # operator opts in.
    workflow_edge_retention_period: timedelta = Field(
        default=timedelta(0),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_EDGE_RETENTION_PERIOD. The age past "
        "which a TERMINAL flow's wf_edge rows delete. wf_edge has no "
        "timestamp column of its own, so the age clock is the flow root's "
        "finished_at (the prune family's terminal-age column). A "
        "NULL-stamped terminal root (the stamp never landed) is SKIPPED — "
        "never doomed: no history is removed that has no honest age — "
        "and the arm's rate-limited warning "
        "(wf-retention-null-finished-at) fires when a pass OBSERVES one: "
        "fix the stamp or backfill it, the rows stay until they carry an "
        "honest age (the conservative shape). The edges are "
        "pure flow-structure narration on a terminal flow (the join "
        "counter's truth dies with the flow). timedelta(0) DISABLES the "
        "arm — zero-means-off, the deletion-sweep family's sentinel; "
        "default OFF because this prunes FLOW HISTORY (not derived "
        "data): the upgrade is safe by default, the operator opts in. "
        "Negative values raise at settings load.",
    )
    workflow_step_ledger_retention_period: timedelta = Field(
        default=timedelta(0),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_STEP_LEDGER_RETENTION_PERIOD. The age "
        "past which a TERMINAL flow's wf_step_ledger rows delete (one row "
        "per attempt — the hot table's fastest grower; a terminal flow's "
        "running row is the phantom class the reap arm fences first, and "
        "outright deletion reconstructs the same). The flows-side pass "
        "ages by the flow root's finished_at; the rootless orphan class "
        "(the pointee not a flow root) ages by the row's own created_at "
        "on its coarser-cadence pass. timedelta(0) DISABLES "
        "the arm — zero-means-off, the deletion-sweep family's sentinel; "
        "default OFF because this prunes FLOW HISTORY (not derived data): "
        "the upgrade is safe by default, the operator opts in. Negative "
        "values raise at settings load.",
    )
    workflow_join_fire_retention_period: timedelta = Field(
        default=timedelta(0),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_JOIN_FIRE_RETENTION_PERIOD. The age "
        "past which a TERMINAL flow's wf_join_fire rows delete (the "
        "exactly-once ledger is dead weight on a terminal flow — a "
        "terminal flow never re-fires). The flows-side pass ages by the "
        "flow root's finished_at; the rootless orphan class (the pointee "
        "not a flow root) ages by the row's own fired_at on its "
        "coarser-cadence pass. timedelta(0) DISABLES the arm — "
        "zero-means-off, the deletion-sweep family's sentinel; default "
        "OFF because this prunes FLOW HISTORY (not derived data): the "
        "upgrade is safe by default, the operator opts in. Negative "
        "values raise at settings load.",
    )
    workflow_signals_retention_period: timedelta = Field(
        default=timedelta(0),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_SIGNALS_RETENTION_PERIOD. The age "
        "past which a TERMINAL flow's wf_signals rows delete — INCLUDING "
        "a terminal flow's HELD signals, which are exactly the "
        "abandoned-hold class (nothing will ever deliver them: the wait "
        "site is terminal). A LIVE flow's holds are never touched. The "
        "flows-side pass ages by the flow root's finished_at; the "
        "rootless orphan class (the pointee not a flow root) ages by the "
        "row's own created_at on its coarser-cadence pass. timedelta(0) "
        "DISABLES the arm — zero-means-off, the deletion-sweep family's "
        "sentinel; default OFF because this prunes FLOW HISTORY (not "
        "derived data): the upgrade is safe by default, the operator "
        "opts in. Negative values raise at settings load.",
    )
    workflow_node_progress_retention_period: timedelta = Field(
        default=timedelta(0),
        validator=_non_negative_timedelta,
        description="TASKQ_WORKFLOW_NODE_PROGRESS_RETENTION_PERIOD. The "
        "age past which a TERMINAL flow's wf_node_progress rows delete "
        "(the state channel outlives its flows forever; the flow is "
        "reached through the node's jobs row — wf_node_progress has no "
        "flow column). The flows-side pass joins the terminal-aged "
        "flows' node rows (the flow-nodes expression index) and deletes "
        "their progress rows by the PK probe; the rootless orphan "
        "classes (the node gone, the node without the flow_id stamp, "
        "the pointee not a flow root) age by the row's own updated_at on "
        "the coarser-cadence pass. THE SAME ARM CARRIES THE SIXTH TABLE "
        "(the stream fold): the terminal-aged flows' "
        "wf_node_stream rows (the STREAM channel — a dead node's ring, "
        "nodes x 64 rows, had no pruner) delete in the same pass, and "
        "the rootless pass runs the stream's own orphan walk (the node "
        "gone, or the carried flow link not a root, aged by emitted_at). "
        "timedelta(0) DISABLES the arm — zero-means-off, the "
        "deletion-sweep family's sentinel; default OFF because this "
        "prunes FLOW HISTORY (not derived data): the upgrade is safe by "
        "default, the operator opts in. Negative values raise at "
        "settings load.",
    )

    # -- Per-status prune retention --------------------------------
    prune_retention_period: timedelta = Field(
        default=DEFAULT_PRUNE_RETENTION,
        validator=_non_negative_timedelta,
        description="TASKQ_PRUNE_RETENTION_PERIOD. Reserved as the global "
        "fallback retention for terminal statuses without a per-status "
        "knob. Currently INERT: the prune sweep reads the four per-status "
        "fields below, and together they cover every terminal status "
        "(succeeded, failed, cancelled, crashed, abandoned), so no status "
        "ever falls back here, setting this value changes nothing today. "
        "Size the per-status fields instead; see "
        "TASKQ_PRUNE_RETENTION_SUCCEEDED. Negative values raise "
        "ConstraintViolationError at settings load.",
    )
    prune_retention_succeeded: timedelta = Field(
        default=timedelta(days=30),
        validator=_non_negative_timedelta,
        description="TASKQ_PRUNE_RETENTION_SUCCEEDED. How long a succeeded "
        "job stays in the hot jobs table before the daily prune sweep "
        "moves it to jobs_archive (where archive_retention_period then "
        "governs hard-deletion, 365 d by default, so history is not lost "
        "at prune time). Sizing is a hot-table trade: succeeded rows are "
        "usually the bulk of terminal volume, and every day of retention "
        "keeps roughly a day's terminal throughput in the hot table the "
        "admin /jobs list reads (at 100k jobs/day the default 30 d holds "
        "~3M rows, see the storage-planning note in configuration.md). "
        "Lower it for high-volume actors whose "
        "successes nobody audits (the per-actor metadata retention_days "
        "override shortens it further for one actor); raise it when "
        "operators routinely inspect successful runs older than a month "
        "without querying the archive. timedelta(0) archives succeeded "
        "jobs at the next sweep, the prune family's zero-means-now "
        "polarity, deliberately opposite to the sweep family's "
        "zero-means-off (see the 0 convention in configuration.md). "
        "Negative values raise ConstraintViolationError at settings load.",
    )
    prune_retention_failed: timedelta = Field(
        default=timedelta(days=90),
        validator=_non_negative_timedelta,
        description="TASKQ_PRUNE_RETENTION_FAILED. How long a failed job "
        "stays in the hot jobs table before the daily prune sweep moves it "
        "to jobs_archive. Failed rows are the first incident-audit trail, "
        "they carry error_class, error_message and the attempt history, "
        "so the default keeps them hot three times longer than succeeded "
        "rows (90 d vs 30 d). Size to how far back your on-call reads "
        "failures in the fast surfaces (admin /jobs) before the archive is "
        "acceptable; lower it only if failure volume makes the hot table's "
        "size the bigger incident risk. timedelta(0) archives failed jobs "
        "at the next sweep (zero-means-now, see the 0 convention in "
        "configuration.md). Negative values raise ConstraintViolationError "
        "at settings load.",
    )
    prune_retention_cancelled: timedelta = Field(
        default=timedelta(days=30),
        validator=_non_negative_timedelta,
        description="TASKQ_PRUNE_RETENTION_CANCELLED. How long a cancelled "
        "job stays in the hot jobs table before the daily prune sweep "
        "moves it to jobs_archive. Cancelled rows are operator- or "
        "deadline-initiated and rarely revisited after the fact, so the "
        "default follows succeeded (30 d); raise it if cancellations are "
        "part of your audit story, lower it toward 0 for bulk-cancel "
        "workloads whose rows are pure churn. timedelta(0) archives "
        "cancelled jobs at the next sweep (zero-means-now, see the 0 "
        "convention in configuration.md). Negative values raise "
        "ConstraintViolationError at settings load.",
    )
    prune_retention_abandoned: timedelta = Field(
        default=timedelta(days=90),
        validator=_non_negative_timedelta,
        description="TASKQ_PRUNE_RETENTION_ABANDONED. How long an abandoned "
        "job stays in the hot jobs table before the daily prune sweep "
        "moves it to jobs_archive. Also used for crashed jobs (no separate "
        "prune_retention_crashed field): both statuses mean the job "
        "outlived its execution budget or its worker, and both are the "
        "rows you reach for when reconstructing a fleet-level incident, so "
        "they share the longer 90 d default with failed. Same sizing trade "
        "and zero-means-now polarity as the sibling fields, see "
        "TASKQ_PRUNE_RETENTION_SUCCEEDED. Negative values raise "
        "ConstraintViolationError at settings load.",
    )

    # -- Archive retention & expiry schedule ----------------------
    archive_retention_period: timedelta = Field(
        default=DEFAULT_ARCHIVE_RETENTION,
        validator=_non_negative_timedelta,
        description="TASKQ_ARCHIVE_RETENTION_PERIOD. How long archived jobs are "
        "retained in jobs_archive before hard-deletion. Default 1 year. "
        "timedelta(0) hard-deletes an archived row at the next "
        "archive-expiry sweep, the row's expire_at is stamped "
        "archive-time plus this period, so a zero period expires it on "
        "arrival; the prune family's zero-means-now polarity, not the "
        "deletion-sweep family's zero-means-off (see the 0 convention in "
        "configuration.md). Negative values raise ConstraintViolationError.",
    )
    archive_expiry_schedule_utc: str = Field(
        default="04:00",
        validator=_hh_mm_validator,
        description="TASKQ_ARCHIVE_EXPIRY_SCHEDULE_UTC. HH:MM (UTC) for the "
        "daily archive expiry sweep. Default 04:00, 1 hour after the "
        "prune sweep.",
    )
    archive_expiry_cron_expr: str | None = Field(
        default=None,
        validator=_cron_expr_validator,
        description="TASKQ_ARCHIVE_EXPIRY_CRON_EXPR. Full 5-field cron "
        "expression. When set, takes precedence over "
        "archive_expiry_schedule_utc.",
    )

    # -- Worker boot policies -------------------------------------------
    rate_limit_sync_failure_policy: WorkerBootPolicy = Field(
        default="warn",
        validator=_worker_boot_policy_validator,
        description="TASKQ_RATE_LIMIT_SYNC_FAILURE_POLICY. What worker boot "
        "does when publishing the registered rate-limit buckets, reconciling "
        "or materialising this worker's reservation slot rows, or verifying their shape fails "
        "or exceeds dispatcher_command_timeout. 'warn' (the default) logs the "
        "failure and boots, the historical behaviour: a worker whose slots "
        "never materialised serves green health probes while every reservation "
        "acquire denies and snoozes its jobs. 'error' refuses boot with "
        "RateLimitSynchronizationError (a WorkerBootError) chaining the "
        "underlying failure and deregistering any worker row it already "
        "registered, so a process supervisor retries instead of running a "
        "replica that can never dispatch reserved work. Independent of "
        "TASKQ_QUEUES_STRICT.",
    )
    actor_queue_coverage_policy: WorkerBootPolicy = Field(
        default="warn",
        validator=_worker_boot_policy_validator,
        description="TASKQ_ACTOR_QUEUE_COVERAGE_POLICY. What worker boot "
        "does when this worker consumes no queues, when a registered actor "
        "(vanilla or projected workflow cohort) routes to a queue outside "
        "TASKQ_QUEUES, or when the stored actor_config queue assignments "
        "cannot be read. 'warn' (the default) logs the aggregated coverage "
        "warning and boots, the historical behaviour: heterogeneous fleets "
        "legitimately split queues across workers, so one process cannot "
        "know whether a sibling consumes the queue. 'error' refuses boot with "
        "ActorQueueCoverageError (a WorkerBootError) naming every offending "
        "actor -> queue route before any sync_actor_config write, because a "
        "workflow cohort's queue is an inherited default and its stranding is "
        "silent by construction. Orthogonal to TASKQ_QUEUES_STRICT: both may "
        "be enabled together.",
    )
    actor_queue_drift_policy: WorkerBootPolicy = Field(
        default="warn",
        validator=_worker_boot_policy_validator,
        description="TASKQ_ACTOR_QUEUE_DRIFT_POLICY. What worker boot "
        "does when a registered actor's declared queue (the "
        "@actor(queue=...) literal or a projected workflow cohort's queue) "
        "disagrees with its stored actor_config assignment, or when the "
        "stored assignments cannot be read. 'warn' (the default) leaves "
        "sync_actor_config's historical actor-config-queue-override warning "
        "and preserves the stored queue, the blessed rolling-deploy window "
        "of `taskq actor-config move-queue`. 'error' refuses boot with "
        "ActorQueueAssignmentDriftError (a WorkerBootError) before any "
        "sync_actor_config write, naming every drifted actor and the "
        "remediation; a missing stored row is allowed (the first boot seeds "
        "it). TASKQ_FORCE_UPDATE_ACTOR_CONFIG does not bypass it, and the "
        "stored queue is never overwritten.",
    )

    # -- Actor config drift handling ---------------------------------------
    force_update_actor_config: bool = Field(
        default=False,
        description=(
            "When True, sync_actor_config silently overwrites a stored "
            "actor_config row whose metadata differs from the registered "
            "value. When False (the default), metadata drift raises "
            "ActorConfigDriftList and the worker refuses to start. The "
            "queue assignment is unaffected by this flag and is never "
            "overwritten by a boot. Capacity fields (max_concurrent, "
            "max_pending, result_ttl) are also independent of this flag: "
            "operator-owned stored values win, while code-owned declared "
            "fields converge from the registered @actor(...) literal on "
            "boot. Move an actor between queues with "
            "`taskq actor-config move-queue`; tune a stored capacity value "
            "with `taskq actor-config set`. Env var: "
            "TASKQ_FORCE_UPDATE_ACTOR_CONFIG."
        ),
    )

    # -- Progress fanout --------------------------------------------
    progress_coalesce_interval: float = Field(
        default=0.5,
        ge=0.1,
        description="TASKQ_PROGRESS_COALESCE_INTERVAL (seconds). The coalesce "
        "window before a wake-triggered flush and between ticks while dirty "
        "progress remains; the loop parks while no buffer is dirty. Redis "
        "publishes are not throttled by this setting - "
        "each ctx.progress() call publishes immediately (fire-and-forget). "
        "Lower values increase PG write frequency; minimum 0.1 s.",
        validator=_finite_float,
    )
    progress_data_max_bytes: int = Field(
        default=16384,
        ge=1024,
        le=1048576,
        description="TASKQ_PROGRESS_DATA_MAX_BYTES. Maximum serialised byte "
        "length of the ``data`` dict in a single progress call. Payloads "
        "exceeding this limit raise ProgressTooLarge. Snapshot-style "
        "publishers (full-document snapshots as ``data``) must size the "
        "cap at or above their payload bound: once one snapshot exceeds "
        "it, every later snapshot raises too. "
        "Range: 1 KiB - 1 MiB; default 16 KiB.",
    )
    progress_publish_global: bool = Field(
        default=True,
        description="TASKQ_PROGRESS_PUBLISH_GLOBAL. When True (the default), "
        "progress events are additionally published to a schema-wide global "
        "fanout channel (in addition to the per-job channel). When False, "
        "events are only published to the per-job Redis channel. "
        "Does not affect Postgres flushing.",
    )

    # -- Job results ------------------------------------------------
    result_max_bytes: int = Field(
        default=MAX_RESULT_BYTES,
        ge=1024,
        le=1048576,
        description="TASKQ_RESULT_MAX_BYTES. Maximum serialised byte length of "
        "a job's terminal result dict. A larger result raises ResultTooLarge, "
        "which is non-retryable, the actor already ran, so a re-run returns "
        "the same oversized value. Range: 1 KiB - 1 MiB (the same ceiling as "
        "progress_data_max_bytes, so the durable payload can be configured as "
        "large as the transient one); default 64 KiB. Raise it only with the "
        "row size in mind: unlike progress data, the result is stored for the "
        "job's result_ttl.",
    )

    # -- Cron scheduler --------------------------------------------
    cron_catch_up_window: timedelta = Field(
        default=timedelta(hours=1),
        validator=_non_negative_timedelta,
        description="TASKQ_CRON_CATCH_UP_WINDOW. Missed firings within this "
        "window are caught up sequentially; older misses are skipped.",
    )
    cron_auto_disable_threshold: int = Field(
        default=3,
        ge=1,
        description="TASKQ_CRON_AUTO_DISABLE_THRESHOLD. Consecutive failures "
        "before a schedule is auto-disabled.",
    )
    cron_tick_limit: int = Field(
        default=DEFAULT_EVENT_WRITER_BATCH_SIZE,
        ge=1,
        le=10_000,
        description="TASKQ_CRON_TICK_LIMIT. Maximum schedules one cron tick "
        "selects, plans and fires. A catch-up burst larger than this drains "
        "across successive one-second ticks instead of one oversized "
        "transaction; the remainder stays due and untouched until its tick. "
        "Only the leader plans ticks, so this guardrail does not scale with "
        "the replica count: raise it when one tick's share of schedules "
        "genuinely exceeds it, or spread schedules off the second boundary.",
    )

    # ── Process-isolated sync actors (@actor(isolate=True)) ──────────────
    isolate_pool_size: int | None = Field(
        default=None,
        ge=1,
        description=(
            "TASKQ_ISOLATE_POOL_SIZE. Number of pre-warmed child worker processes "
            "for @actor(isolate=True) sync actors. When None (default), resolves "
            "to min(max_concurrency, max(1, available_cpu_count)). Must be <= "
            "max_concurrency. Zero child processes are spawned when no isolate=True "
            "actors are registered."
        ),
    )
    isolate_max_tasks_per_child: int | None = Field(
        default=1000,
        ge=1,
        description=(
            "TASKQ_ISOLATE_MAX_TASKS_PER_CHILD. Recycle an isolated worker child "
            "process after this many completed tasks. Leaving it unset keeps the "
            "default (1000); set it to an explicit empty string "
            '(TASKQ_ISOLATE_MAX_TASKS_PER_CHILD="") or None in code to disable '
            "task-count recycling."
        ),
    )
    isolate_max_memory_mb: int | None = Field(
        default=None,
        ge=1,
        description=(
            "TASKQ_ISOLATE_MAX_MEMORY_MB. Post-task RSS memory ceiling in MiB for "
            "recycling an isolated worker child process (checked after each task "
            "returns; never sets RLIMIT_AS). None disables memory-based recycling."
        ),
    )
    isolate_startup_timeout: float = Field(
        default=30.0,
        gt=0.0,
        validator=_finite_float,
        description=(
            "TASKQ_ISOLATE_STARTUP_TIMEOUT (seconds). Deadline for an isolated "
            "worker child process to spawn, preload actor modules, verify "
            "declarations, and complete its init/ready handshake, and for "
            "pre-execution slot acquisition when waiting for a busy warm-pool "
            "slot (running outside start_to_close so saturation releases "
            "unstarted jobs and refunds attempts instead of timing out)."
        ),
    )
    isolate_kill_grace: float = Field(
        default=DEFAULT_ISOLATE_KILL_GRACE_SECS,
        ge=0.0,
        validator=_finite_float,
        description=(
            "TASKQ_ISOLATE_KILL_GRACE (seconds). Grace period between SIGTERM and "
            "SIGKILL when terminating an isolated worker child process group on "
            "start_to_close expiry, forced cancellation, recycling, or shutdown."
        ),
    )

    # ── Until-idle drain mode ────────────────────────────────────────────
    idle_settle_window: float = Field(
        default=2.0,
        ge=0.0,
        description=(
            "TASKQ_IDLE_SETTLE_WINDOW (seconds). Time the drain monitor "
            "waits after queues appear empty before declaring drained. "
            "Only used when --until-idle is active."
        ),
        validator=_finite_float,
    )
    idle_poll_interval: float = Field(
        default=1.0,
        ge=0.1,
        description=(
            "TASKQ_IDLE_POLL_INTERVAL (seconds). How often the drain "
            "monitor checks queue depth. Only used when --until-idle is active."
        ),
        validator=_finite_float,
    )
    idle_max_runtime: float | None = Field(
        default=None,
        gt=0,
        validator=_finite_float_or_none,
        description=(
            "TASKQ_IDLE_MAX_RUNTIME (seconds). Maximum wall-clock time "
            "for until-idle mode. When exceeded, exit code 4. None = no limit. "
            "Only used when --until-idle is active."
        ),
    )

    @property
    def resolved_leader_lease(self) -> float:
        """The maintenance lease actually honoured, in seconds.

        The lease is renewed once per heartbeat interval, so one shorter
        than four of them would demote a leader whose renewal is merely a
        tick behind, leadership would churn on every slow tick. Raising
        ``heartbeat_interval`` alone must not produce that, and must not
        refuse to boot either: a fleet that can no longer be told what to
        do is worse than one running a longer lease than it asked for. The
        configured value is therefore a floor that the same four-beat slack
        the jobs' lock leases carry can raise, never a ceiling.
        """
        return max(self.leader_lease, 4 * self.heartbeat_interval)

    def leader_sweep_tick_timeout(self) -> float:
        """Whole-tick deadline for the leader sweep loop, in seconds.

        The sweep tick runs many leader-only specs in sequence, so a single
        slow dependency or the sum of many mildly slow ones can outrun the
        loop's detector-2 staleness budget and force-exit a healthy worker.
        The deadline never drops below ``dispatcher_command_timeout`` (the
        per-query bound the rest of the worker lives under). It is always
        derived from the configured ``sweep_interval``,
        ``watchdog_tick_grace_factor``, and ``watchdog_stale_floor``; when
        the watchdog is enabled it also sits inside the staleness budget
        with the trailing sleep AND the cancellation unwind reserved (the
        awaited pool-release cleanup ``asyncio.timeout`` performs after the
        deadline expires, whose allowance
        :meth:`cancellation_unwind_bound` derives). The load-time invariant
        guarantees timeout + sweep_interval < budget, so this deadline +
        unwind + sweep_interval also stays strictly inside the budget.
        """
        staleness_budget = max(
            self.sweep_interval * self.watchdog_tick_grace_factor,
            self.watchdog_stale_floor,
        )
        return max(
            self.dispatcher_command_timeout,
            staleness_budget
            - self.sweep_interval
            - self.dispatcher_command_timeout
            - _LEADER_SWEEP_TICK_DEADLINE_MARGIN,
        )

    def cancellation_unwind_bound(self, *, deadline: float, period: float) -> float:
        """Maximum cancellation-unwind allowance for a bounded-loop iteration.

        ``asyncio.timeout`` awaits the body's cleanup after the deadline
        expires (asyncpg's awaited pool release: the sweep family's bounded
        checkouts release via ``_bounded_release`` under the
        ``_POOL_RELEASE_RESET_TIMEOUT_SECS`` reset bound, while direct
        ``worker_pool.acquire`` readers such as the stranded-jobs read pass
        ``dispatcher_command_timeout`` as their acquire bound), so an
        iteration's worst-case stamp-to-stamp liveness gap is
        ``deadline + unwind + period`` (the trailing sleep). This returns
        the unwind slice that keeps that sum strictly inside the loop's
        detector-2 staleness budget
        ``max(period x watchdog_tick_grace_factor, watchdog_stale_floor)``
        whenever the watchdog is enabled and the configured budget leaves
        room beyond the deadline and period; the margin reserves scheduling
        and logging overhead. With the watchdog disabled, no detector
        consumes the budget, so the full ``dispatcher_command_timeout`` is
        returned. An already-exhausted budget also returns that full bound
        rather than cutting the unwind to zero; watchdog-enabled loads reject
        such a configuration through the bounded-loop invariant below.
        """
        # Structural deps stand-ins predating this helper may declare only
        # dispatcher_command_timeout; the field defaults keep those callers on
        # the same arithmetic as a default WorkerSettings load.
        grace_factor = getattr(self, "watchdog_tick_grace_factor", 5.0)
        stale_floor = getattr(self, "watchdog_stale_floor", 10.0)
        staleness_budget = max(period * grace_factor, stale_floor)
        headroom = staleness_budget - (deadline + period)
        if not getattr(self, "watchdog_enabled", True) or headroom <= 0:
            return self.dispatcher_command_timeout
        margin = min(_LEADER_SWEEP_TICK_DEADLINE_MARGIN, headroom / 2.0)
        return min(self.dispatcher_command_timeout, headroom - margin)

    def post_load(self) -> list[ValidationError] | None:
        """Apply DSN resolution and validate cross-field invariants after loading.

        Runs automatically on every load path (``load()``,
        ``load_from_dict()``, ``reload()``, and nested config loading),
        including under ``validate=False`` - consistent with the per-field
        ``validator`` hooks (transformation is part of loading, not
        validation). No ``WorkerSettings.load`` / ``load_from_dict``
        override is needed; the base ``DotEnvConfig._load_fields`` invokes
        this hook itself.

        Returns ``list[ValidationError]`` so failures integrate with
        dotenvmodel's uniform error hierarchy: a single returned error is
        raised unchanged (its exact type preserved), several aggregate
        into ``MultipleValidationErrors``. Catch ``DotEnvModelError`` (the
        common base) to cover both single and aggregate cases -
        ``MultipleValidationErrors`` is a ``DotEnvModelError`` but not a
        ``ValidationError``, so ``except ValidationError`` alone misses the
        multi-invariant case. ``ValidationError`` suffices only when at
        most one invariant can fire (e.g. a single field constraint).
        """
        errors: list[ValidationError] = []

        # The invariant set every model shares (the pool-topology
        # contradictions), then DSN resolution and worker-only checks.
        errors.extend(self._validate_load_invariants())
        if errors:
            return errors
        self._resolve_pg_dsns()
        if self.pg_dsn_direct is None:
            direct_var = _env_var_name(self, "pg_dsn_direct")
            base_var = _env_var_name(self, "pg_dsn")
            pooled_var = _env_var_name(self, "pg_dsn_pooled")
            errors.append(
                ValidationError(
                    field_name="pg_dsn_direct",
                    value=None,
                    error_msg=(
                        f"WorkerSettings requires a direct Postgres DSN for session-scoped "
                        f"roles, but only {pooled_var} is configured. Set {direct_var} "
                        f"(or {base_var}) to a direct, non-pooled Postgres endpoint."
                    ),
                    env_var_name=direct_var,
                )
            )
        errors.extend(_validate_pool_floor_ceilings(self))

        # The role DSNs may be distinct from pg_dsn, so the pair the pools will
        # actually dial is what the direct-TLS rule is checked against (see
        # _dialled_dsns): a complete explicit pair leaves the unused base DSN
        # unchecked, and a role that fell back to it is checked here.
        errors.extend(_validate_direct_tls_dsns(self))

        # lock_lease invariant: the lease must outlive the worst coherent
        # failed-beat cascade. A heartbeat tick's failed cycle is
        # bounded, with the per-tick command budget enforced and the
        # teardown (rollback + bounded close) sharing that one budget's
        # remainder, by max(heartbeat_interval, tick cost) where the
        # tick cost is heartbeat_interval (the pool acquire's own
        # timeout) + one heartbeat_command_timeout (the tick's whole
        # command sequence plus its teardown): a failed cycle is at most
        # heartbeat_interval + heartbeat_command_timeout. The cascade
        # from the last renewal (mid-tick, where the gate re-stamps the
        # lease) adds the last good beat's tail - from that renewal
        # point to the next tick's start, at most
        # max(heartbeat_interval, heartbeat_command_timeout) - and the
        # isolate decision lands on the (max_heartbeat_failures + 1)-th
        # consecutive failed beat, so the lease must cover the tail plus
        # (max_heartbeat_failures + 1) of those cycles. This is exactly
        # the safety floor taskq.worker.heartbeat._lease_renewal_threshold
        # sizes its renewal gate against, so keeping lock_lease above it
        # guarantees that gate's floor can never exceed the lease it
        # guards. A bare (F+1) * (interval + 2 * command_timeout) rule
        # both ignores the command-timeout term's
        # sharing (a teardown close that burns a second
        # full budget after the rollback consumed the remainder runs the
        # observed cascade past the floor) and
        # drops the last good beat's tail. Tightening note: this
        # refuses configs that loaded before, a lease between an old
        # edge and the cascade floor must come up (or the command
        # timeouts come down); see docs/guides/upgrading.md.
        isolate_beats = self.max_heartbeat_failures + 1
        worst_beat_cycle = self.heartbeat_interval + self.heartbeat_command_timeout
        last_beat_tail = max(self.heartbeat_interval, self.heartbeat_command_timeout)
        cascade_floor = last_beat_tail + isolate_beats * worst_beat_cycle
        if self.lock_lease < cascade_floor:
            errors.append(
                ValidationError(
                    field_name="lock_lease",
                    value=self.lock_lease,
                    error_msg=(
                        f"lock_lease ({self.lock_lease}) must cover the worst coherent "
                        f"failed-beat cascade: max(heartbeat_interval, "
                        f"heartbeat_command_timeout) + (max_heartbeat_failures + 1) * "
                        f"(heartbeat_interval + heartbeat_command_timeout) = "
                        f"{last_beat_tail} + {isolate_beats} * "
                        f"{worst_beat_cycle} = {cascade_floor}"
                    ),
                )
            )

        # Park-tail vs heartbeat-exit: no hard error here, deliberately:
        # see WorkerSettings.release_park_lease_cap. The release park is
        # capped by the lease in the consumer itself, which makes the
        # single-releasing-write-failure exposure structurally impossible
        # for every config that loads; a cross-field rejection here would
        # refuse configs that are safe under the cap (and would break
        # every fast test fixture that zeroes the graces against the
        # default budget: post_load runs even with validate=False). The
        # operator-facing surface is the warning tier in
        # _emit_startup_warnings, and the residual double-write-failure
        # bound is release_disown_lease_floor.

        # Cancellation + cleanup grace must fit within termination_grace_period.
        # termination_grace_period may be added by a subclass; the getattr guard
        # tolerates its absence when this base validation runs first.
        termination_grace = getattr(self, "termination_grace_period", None)
        if (
            termination_grace is not None
            and self.cancellation_grace_period + self.cleanup_grace_period
            >= termination_grace - 5.0
        ):
            errors.append(
                ValidationError(
                    field_name="cancellation_grace_period",
                    value=self.cancellation_grace_period,
                    error_msg=(
                        f"cancellation_grace_period ({self.cancellation_grace_period}) + "
                        f"cleanup_grace_period ({self.cleanup_grace_period}) must be < "
                        f"termination_grace_period - 5.0 ({termination_grace - 5.0})"
                    ),
                )
            )

        # Cancellation grace + cleanup grace must be less than lock_lease.
        if self.cancellation_grace_period + self.cleanup_grace_period >= self.lock_lease:
            errors.append(
                ValidationError(
                    field_name="cancellation_grace_period",
                    value=self.cancellation_grace_period,
                    error_msg=(
                        f"cancellation_grace_period ({self.cancellation_grace_period}) + "
                        f"cleanup_grace_period ({self.cleanup_grace_period}) must be < "
                        f"lock_lease ({self.lock_lease})"
                    ),
                )
            )

        # Bounded-loop staleness invariant: the period-1 leader loops
        # (scheduled_wake, cron) and the leader.stranded_jobs read are
        # wrapped in asyncio.timeout, and the leader sweep tick is bounded
        # inside its own budget by
        # WorkerSettings.leader_sweep_tick_timeout(). Either way a loop's
        # worst-case tick gap is timeout + period. That gap must fit the
        # loop's own budget max(period * watchdog_tick_grace_factor,
        # watchdog_stale_floor) or detector 2 force-exits a healthy worker
        # mid-degradation (measured: timeout 10.0 against budget 10.0
        # produced an 11s tick gap and a trip at age 10.008s). Only checked
        # when the watchdog is armed: with watchdog_enabled=False detector 2
        # is never spawned, and a stale tick only costs a transient NotReady,
        # which is not worth blocking boot over.
        #
        # The producer loop is deliberately not checked here: it is not
        # wrapped in asyncio.timeout (dispatch_batch is a multi-statement
        # transaction, begin + dispatch CTE + INSERTs + COMMIT, plus a
        # queue-mode resolve on cache miss (the worker-side TTL cache in
        # taskq.backend._dispatch.QueueStateCache), each bounded
        # separately by the pool's command_timeout), so the timeout +
        # period model does not hold. The actual worst-case
        # gap is k * timeout + period for k statements, which the invariant
        # cannot express without knowing k at settings-load time.
        if self.watchdog_enabled:
            bounded_loops: tuple[tuple[str, float], ...] = (
                ("period-1 leader loops (scheduled_wake, cron)", 1.0),
                ("leader.sweep", self.sweep_interval),
                ("leader.stranded_jobs", self.stranded_jobs_interval),
            )
            for loop_label, period in bounded_loops:
                budget = max(period * self.watchdog_tick_grace_factor, self.watchdog_stale_floor)
                if budget <= period + 1.0:
                    # 1.0 = dispatcher_command_timeout's own ge= minimum: no
                    # legal timeout can satisfy the gap, so the budget side
                    # is what the operator must change.
                    errors.append(
                        ValidationError(
                            field_name="watchdog_stale_floor",
                            value=self.watchdog_stale_floor,
                            error_msg=(
                                f"the {loop_label} staleness budget max({period} x "
                                f"watchdog_tick_grace_factor, watchdog_stale_floor) "
                                f"({budget}) must exceed dispatcher_command_timeout's "
                                f"1.0s minimum + the {period}s loop period"
                            ),
                        )
                    )
                elif self.dispatcher_command_timeout + period >= budget:
                    errors.append(
                        ValidationError(
                            field_name="dispatcher_command_timeout",
                            value=self.dispatcher_command_timeout,
                            error_msg=(
                                f"dispatcher_command_timeout ({self.dispatcher_command_timeout}) "
                                f"+ {period}s {loop_label} period must be < the loop's "
                                f"staleness budget max(period x watchdog_tick_grace_factor, "
                                f"watchdog_stale_floor) ({budget})"
                            ),
                        )
                    )

        # Lag-watchdog lease invariant: a stalled event loop must die (the
        # terminal lag watchdog trips at watchdog_loop_lag_budget) before
        # its leases can expire (lock_lease), otherwise the leader sweep
        # reclaims live jobs' locks mid-stall and the worker wakes from the
        # stall to find its work reassigned. The heartbeat_interval term is
        # the worst-case age the last beat can carry when the stall starts,
        # so the trip is guaranteed to land inside the lease. Only checked
        # when the watchdog is armed: with watchdog_enabled=False no
        # terminal lag detector exists, and stall-vs-lease ordering is a
        # deployment concern, not a load-time guarantee (same gating as the
        # bounded-loop invariant above).
        if self.watchdog_enabled and (
            self.watchdog_loop_lag_budget + self.heartbeat_interval >= self.lock_lease
        ):
            errors.append(
                ValidationError(
                    field_name="watchdog_loop_lag_budget",
                    value=self.watchdog_loop_lag_budget,
                    error_msg=(
                        f"watchdog_loop_lag_budget ({self.watchdog_loop_lag_budget}) + "
                        f"heartbeat_interval ({self.heartbeat_interval}) must be < "
                        f"lock_lease ({self.lock_lease}): a stalled event loop must die "
                        f"(the terminal lag watchdog) before its leases expire, or the "
                        f"leader sweep reclaims LIVE jobs' locks mid-stall. Keep the lag "
                        f"budget comfortably inside lock_lease, both knobs must move "
                        f"together."
                    ),
                )
            )

        # Lag budget vs check interval coherence: the lag detector samples
        # the loop once per watchdog_check_interval and schedules the beat
        # it measures from the same poll, so a healthy loop's observed lag
        # is ~check_interval by construction. A budget at or below the
        # sampling period therefore trips on health, not stalls (measured:
        # budget 1.0 against the 1.0s default check interval force-exits an
        # idle worker on its first armed poll). Same watchdog gating as the
        # lease invariant above.
        if self.watchdog_enabled and (
            self.watchdog_loop_lag_budget <= self.watchdog_check_interval
        ):
            errors.append(
                ValidationError(
                    field_name="watchdog_loop_lag_budget",
                    value=self.watchdog_loop_lag_budget,
                    error_msg=(
                        f"watchdog_loop_lag_budget ({self.watchdog_loop_lag_budget}) "
                        f"must be > watchdog_check_interval "
                        f"({self.watchdog_check_interval}): the detector samples the "
                        f"loop once per check interval, so a budget at or below its "
                        f"own sampling period trips on a healthy loop's beat cadence. "
                        f"Raise the budget (keeping it inside lock_lease) or lower "
                        f"watchdog_check_interval."
                    ),
                )
            )

        # Tier-1 vs tier-2 ordering: the warn budget must be able to fire
        # before the terminal budget. A warn budget at or above the
        # terminal budget silently disables tier 1, the worker is
        # force-exited with no prior lag warning, exactly the
        # silent-disable failure the (0, 1) bound on
        # watchdog_dump_after_fraction exists to prevent ("at 1.0 the
        # deadline trip always fires first"). A budget pair the validator
        # cannot distinguish from a healthy one is a misconfiguration the
        # operator only meets at the os._exit. Same watchdog gating as
        # the lease invariant above.
        #
        # the tier-1 warn's healthy baseline is the sampling period — the
        # detector polls once per watchdog_check_interval and schedules the
        # beat it measures from the same poll, so a healthy loop's observed lag
        # is ~check_interval by construction. A warn budget at or below the
        # check interval therefore warns on every healthy poll — and each warn
        # dumps every live asyncio task, the dump blocks the loop, the block
        # triggers the next warn: a self-sustaining storm (the measured shape:
        # warn 0.4 / check 0.5 passes this lattice's unguarded legs, then 295
        # warn+dump pairs starved the worker's heartbeat past the fleet's
        # readiness timeout). Same watchdog gating as the lease invariant
        # above; the remedy is taught (raise the warn budget — comfortably
        # above the check interval, below the terminal budget).
        if self.watchdog_enabled and (
            self.watchdog_loop_lag_warn_budget <= self.watchdog_check_interval
        ):
            errors.append(
                ValidationError(
                    field_name="watchdog_loop_lag_warn_budget",
                    value=self.watchdog_loop_lag_warn_budget,
                    error_msg=(
                        f"watchdog_loop_lag_warn_budget "
                        f"({self.watchdog_loop_lag_warn_budget}) must be > "
                        f"watchdog_check_interval ({self.watchdog_check_interval}): "
                        "the lag detector samples the loop once per check interval, "
                        "so a healthy loop's observed lag is ~the full check "
                        "interval — a warn budget at or below it warns and dumps "
                        "every live task on EVERY healthy poll, the dump blocks "
                        "the loop, and the block fires the next warn (a "
                        "self-sustaining warning storm that starves the "
                        "heartbeat). Raise the warn budget comfortably above the "
                        "check interval (it must stay below "
                        "watchdog_loop_lag_budget)."
                    ),
                )
            )
        if self.watchdog_enabled and (
            self.watchdog_loop_lag_warn_budget >= self.watchdog_loop_lag_budget
        ):
            errors.append(
                ValidationError(
                    field_name="watchdog_loop_lag_warn_budget",
                    value=self.watchdog_loop_lag_warn_budget,
                    error_msg=(
                        f"watchdog_loop_lag_warn_budget "
                        f"({self.watchdog_loop_lag_warn_budget}) must be < "
                        f"watchdog_loop_lag_budget ({self.watchdog_loop_lag_budget}): "
                        f"a warn budget at or above the terminal budget can never "
                        f"fire first, so the terminal lag trip force-exits with zero "
                        f"prior warning. Raise watchdog_loop_lag_budget (keeping it "
                        f"inside lock_lease) or lower the warn budget."
                    ),
                )
            )

        if self.isolate_pool_size is not None and self.isolate_pool_size > self.max_concurrency:
            errors.append(
                ValidationError(
                    field_name="isolate_pool_size",
                    value=self.isolate_pool_size,
                    error_msg=(
                        f"isolate_pool_size ({self.isolate_pool_size}) must be <= "
                        f"max_concurrency ({self.max_concurrency}): the worker cannot "
                        "dispatch more concurrent isolated actors than its consumer "
                        "concurrency allows."
                    ),
                    env_var_name=_env_var_name(self, "isolate_pool_size"),
                )
            )

        try:
            QueueCapacityPolicy.from_settings(self)
        except QueueCapacityValidationError as exc:
            errors.append(
                ValidationError(
                    field_name=exc.field_name,
                    value=getattr(self, exc.field_name, None),
                    error_msg=str(exc),
                    env_var_name=_env_var_name(self, exc.field_name)
                    if exc.field_name in type(self).get_fields()
                    else None,
                )
            )

        return errors or None

    @property
    def worker_pool_size(self) -> int:
        """Derived pool size for worker_pool: int(max_concurrency * 1.5)."""
        return int(self.max_concurrency * 1.5)

    def resolved_isolate_pool_size_for(self, *, max_concurrency: int | None = None) -> int:
        """Effective isolated pool slot count for *max_concurrency* (defaults to ``self.max_concurrency``)."""
        if self.isolate_pool_size is not None:
            return self.isolate_pool_size
        cap = self.max_concurrency if max_concurrency is None else max_concurrency
        return min(cap, max(1, _available_cpu_count()))

    @property
    def resolved_isolate_pool_size(self) -> int:
        """Effective number of slots in the isolated sync-actor process pool."""
        return self.resolved_isolate_pool_size_for()

    def worst_case_shutdown_seconds_for(
        self,
        *,
        has_isolated_actors: bool = False,
    ) -> float:
        """Modelled worst-case wall clock from SIGTERM to process exit.

        Combines the shutdown phase graces, the bounded-close tail
        (:func:`taskq._close.worst_case_teardown_tail`), and the rate-limit
        cancellation-cleanup budget (:data:`taskq._close.RATE_LIMIT_CLEANUP_TIMEOUT_SECS`).
        When *has_isolated_actors* is ``True``, includes the concurrent
        isolated-pool teardown envelope (``isolate_kill_grace + 2.0s``).
        """
        return (
            self.cancellation_grace_period
            + self.cleanup_grace_period
            + worst_case_teardown_tail(
                has_isolated_actors=has_isolated_actors,
                isolate_kill_grace=self.isolate_kill_grace,
            )
            + RATE_LIMIT_CLEANUP_TIMEOUT_SECS
        )

    @property
    def worst_case_shutdown_seconds(self) -> float:
        """Base modelled worst-case wall clock from SIGTERM to process exit (87 s at defaults).

        The shutdown phase graces, the bounded-close tail that unwinds after
        them (see :func:`taskq._close.worst_case_teardown_tail`), and the
        rate-limit cancellation-cleanup budget
        (:data:`taskq._close.RATE_LIMIT_CLEANUP_TIMEOUT_SECS`): a consumer
        cancelled mid-admission during the exit-stack unwind — after the
        TaskGroup tears down the unregistered admission task, before the
        stack's own closes — pays that bounded cleanup sequentially, so it
        is additive exactly like the close tail. Declaration-dependent terms
        — workflow deps releases and the isolated sync-actor pool close
        envelope — are added by the worker bootstrap's budget warnings via
        :meth:`worst_case_shutdown_seconds_for`, which sees the live
        registrations.

        This is deliberately not enforced by ``post_load``. The cross-field
        validator there rejects a config outright, and a budget below this
        dead-backend worst case is a legitimate operator choice (a tight
        dev deployment that would rather be SIGKILLed mid-unwind than wait
        out a hung close). The shipped default covers the base model, raising
        the validator to reject sub-worst-case budgets would take that
        choice away. The number is surfaced as a startup warning instead,
        and ``docs/guides/deployment.md`` documents the pod-grace formula.
        """
        return self.worst_case_shutdown_seconds_for(has_isolated_actors=False)

    @property
    def release_exit_tail_seconds(self) -> float:
        """Seconds past the termination deadline the process can still be
        alive: the tail every release hold pads its remaining share with.

        The deadline trip is not instantaneous: the watchdog checks the
        deadline once per ``watchdog_dump_interval`` (the check is clipped
        to the deadline, so real lag is loop jitter and this term is
        margin), and ``trip()`` then renders task stacks and joins the
        bounded metrics flush before ``os._exit``. The stack render and
        critical log write have no bound of their own: the
        ``RELEASE_EXIT_TAIL_SLACK_SECS`` heuristic covers them, and the
        residual (a full stderr pipe under a slow docker logging driver)
        is documented in docs/guides/workers.md. Kept as a settings
        property because the lease arithmetic that guards the disown path
        (see ``release_disown_lease_floor``) needs the same number the
        worker-layer hold pads with: one source, no drift.
        """
        return (
            self.watchdog_dump_interval
            + WATCHDOG_METRICS_FLUSH_TIMEOUT_SECS
            + RELEASE_EXIT_TAIL_SLACK_SECS
        )

    @property
    def release_park_lease_cap(self) -> float:
        """The lease-derived ceiling on the release-until-exited park.

        The consumer's shutdown arm parks a still-running sync actor (or
        transactional unwind) so a provable exit can earn the immediate
        ``pending`` release, but the heartbeat, the row's only lease
        renewer, stops when the orchestrator sets ``shutdown_event``
        (roughly ``cancellation_grace + cleanup_grace`` in). A park that
        ran to the termination budget on a lease shorter than that budget
        would let the row's lease expire mid-park, and the leader's
        reclaim sweep (no carve-out for SHUTDOWN-origin rows:
        ``cancel_phase`` stays 0) would re-pend a row whose actor thread
        is still executing: the double-run, reachable from a single
        infra-failed RELEASING write. The consumer therefore caps the
        park at::

            lock_lease - heartbeat_interval - TERMINAL_WRITE_BUDGET_SECS

        which is exactly the bound that makes the parked consumer's
        release write land before the earliest reclaim (last heartbeat,
        up to one interval stale, plus the lease) for any config: the
        write starts by ``cancel + cap`` and spends at most the terminal
        write's budget, and ``cancel + (lock_lease - heartbeat -
        write_budget) + write_budget <= (cancel + cleanup_grace -
        heartbeat) + lock_lease`` holds identically. Safety by
        construction, not by configuration, which is why there is no
        cross-field rejection in ``post_load`` for this shape: the cap
        makes every loadable config safe, and refusing e.g.
        ``120/30/10/60`` outright would reject a config the cap already
        protects. The cost of a binding cap is latency, not safety: a
        capped park releases the row earlier with a longer hold, and the
        ``release-park-lease-capped`` startup warning names the configs
        where that trade is being made.
        """
        return self.lock_lease - self.heartbeat_interval - TERMINAL_WRITE_BUDGET_SECS

    @property
    def release_park_budget_bound(self) -> float:
        """The budget-derived park bound at the graces: ``termination -
        cancellation - cleanup - TERMINAL_WRITE_BUDGET_SECS``.

        The park's other ceiling (the remaining termination budget minus
        the release write's own budget, evaluated at the cancel). The
        lease cap binds first whenever
        ``release_park_lease_cap < release_park_budget_bound``: i.e.
        whenever ``lock_lease < termination - cancellation - cleanup +
        heartbeat``, and that is the inequality the
        ``release-park-lease-capped`` startup warning surfaces with its
        arithmetic. At the shipped defaults (45 vs 45) the two bounds meet
        and the park runs its full remaining budget.
        """
        return (
            self.termination_grace_period
            - self.cancellation_grace_period
            - self.cleanup_grace_period
            - TERMINAL_WRITE_BUDGET_SECS
        )

    @property
    def release_disown_lease_floor(self) -> float:
        """The ``lock_lease`` the disown path needs (warning floor; the
        shipped default is 68 vs lock_lease 60 and marginally fails).

        When both release writers fail their writes (the RELEASING phase's
        and the consumer's: the consumer's exhaustion disowns the row),
        the row stays ``running`` behind a lease the heartbeat has already
        stopped renewing, and the leader's reclaim sweep becomes the only
        exit: at the earliest ``last heartbeat + lock_lease``. For the
        reclaim to stay behind the process's true exit (the deadline trip
        plus the exit tail, which is where an outlived actor thread dies),
        the lease must cover:

        ``lock_lease >= termination - cancellation - cleanup + heartbeat
        + release_exit_tail_seconds``

        At the shipped defaults that is 68 against ``lock_lease`` 60: a
        residue of ~8s that requires the double write failure and a sweep
        tick landing inside it. Surfaced as a startup warning, not a hard
        fail: the shipped default would not load otherwise, and whether to
        spend 8 more seconds of lease on a double-failure residue is a
        maintainer/operator call (see
        ``_emit_startup_warnings`` in taskq.worker._bootstrap).
        """
        return (
            self.termination_grace_period
            - self.cancellation_grace_period
            - self.cleanup_grace_period
            + self.heartbeat_interval
            + self.release_exit_tail_seconds
        )

    def shutdown_budget_is_sufficient_for(self, *, has_isolated_actors: bool) -> bool:
        """Whether ``termination_grace_period`` covers the modelled worst case.

        Accepts *has_isolated_actors* explicitly so callers evaluate the
        declaration-aware shutdown budget rather than silently checking an
        isolated-actor worker against the base (non-isolated) model.
        """
        return (
            self.worst_case_shutdown_seconds_for(has_isolated_actors=has_isolated_actors)
            <= self.termination_grace_period
        )

    @property
    def shutdown_budget_is_sufficient(self) -> bool:
        """Whether ``termination_grace_period`` covers the base (non-isolated) worst case.

        Delegates to :meth:`shutdown_budget_is_sufficient_for` with
        ``has_isolated_actors=False`` for backward compatibility. Callers whose
        worker registry includes ``@actor(isolate=True)`` actors should call
        ``shutdown_budget_is_sufficient_for(has_isolated_actors=True)`` so the
        isolated process-pool teardown envelope is included.
        """
        return self.shutdown_budget_is_sufficient_for(has_isolated_actors=False)


#: ``WorkerSettings`` field names excluding the worker-dispatch-only per-queue
#: capacity maps (``queue_concurrency_reserved`` and
#: ``queue_concurrency_weights``). Non-worker callers (``taskq doctor``,
#: ``taskq migrate up``/``disable-hypertables``, ``taskq health``, and the
#: workgroup supervisor's health-pool/grace-window loads) pass this tuple to
#: ``WorkerSettings.load_with_overrides(..., field_names=...)`` so shared
#: deployment environments carrying worker-only capacity maps for queues passed
#: via ``taskq worker --queues`` never block commands that do not run a worker.
SETTINGS_FIELDS_WITHOUT_QUEUE_CAPACITY_MAPS: Final[tuple[str, ...]] = tuple(
    name
    for name in WorkerSettings.get_fields()
    if name not in {"queue_concurrency_reserved", "queue_concurrency_weights"}
)

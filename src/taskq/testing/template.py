"""Fingerprinted PostgreSQL template databases for real-PostgreSQL test suites.

A template database is built once, migrated with the bundled TaskQ
migrations, optionally seeded and extended by the caller, and then *sealed*
(``IS_TEMPLATE = true``, ``ALLOW_CONNECTIONS = false``). Sealing is the
commit point: a template with that state is complete, and every clone made
from it is complete with it. Per-test scratch databases are cloned with
``CREATE DATABASE ... TEMPLATE``, which on PostgreSQL 15+ uses ``STRATEGY =
WAL_LOG`` and therefore avoids the ``FILE_COPY`` double checkpoint.

A template is built from the pristine ``template0`` unless the caller names
an existing sealed template as its ``base_template``. Chaining layers
contents - a ``phase="pre"`` base has the rolling-deploy pre migrations, and
a ``phase="post"`` template built on it carries the rest - and the child
never depends on the base after its own seal, so dropping the base leaves
the sealed child intact. ``phase`` restricts which migrations a build
applies; ``phase="post"`` needs a base that already carries the pre
migrations, because a post migration can run only once its same-version pre
counterpart has.

The administrative lifecycle (``CREATE DATABASE``, the seal, the drop) always
uses ``admin_dsn``. A suite that runs migrations as a least-privilege role
passes ``migrate_dsn`` - with ``migrate_role`` or a username in its URI - so
``apply_pending``, actor seeding and ``extra_setup`` execute as that role,
which owns the objects they create in the template's schema instead of the
administrator.
``owner`` sets the database's owner. ``pre_migrate_setup`` establishes the
database grants and default privileges PostgreSQL does not inherit into a
fresh database: with ``migrate_dsn`` it runs on a temporary admin connection
before the migration connection opens; without one it shares the single admin
template connection. The effective role (``current_user``) used by
``migrate_dsn`` is asserted against ``migrate_role`` (or its URI username)
before any migration runs.

The template's name is derived from a SHA-256 fingerprint of the inputs that
determine its contents (migration set and rendered checksums, schema name,
seeded actor set, caller-supplied ``extra_fingerprint``, and any non-default
``phase`` / ``base_template`` / ``owner`` / ``migrate_role``). A changed input
produces a different name, so an existing template can never serve stale
contents. The seeded actor set is either the default names
(``seed_default_actors``) or the caller's exact ``actors`` collection, whose
order and duplicates do not matter while any change to a persisted row does:
a bare name seeds the minimal legacy row, an ``ActorRef`` seeds every column
it declares. Across runs and processes the same inputs derive the same name,
which is what makes the template reusable by every consumer of one cluster.

Concurrency is coordinated by a two-key PostgreSQL *session* advisory lock
held for the whole build, so any number of processes and tasks can call
:func:`ensure_migrated_template_db` and exactly one builds while the rest
wait and then observe the sealed template. A build that crashes leaves an
unsealed database; the next caller replaces it under the same lock.

Requirements and contracts:

* ``admin_dsn`` must be a PostgreSQL URI (``postgresql://...``) pointing at a
  *direct* connection. A transaction-mode pooler may move consecutive
  statements onto different sessions, which breaks session advisory locks,
  ``CREATE DATABASE`` and the template seal; use the database's own address.
  ``migrate_dsn`` takes the same URI form and is held to the same rule.
* PostgreSQL's session advisory locks are scoped to one database, so every
  process that shares templates must pass an ``admin_dsn`` for the *same*
  database on the cluster (a cluster's default ``postgres`` database is the
  natural choice). Callers pointed at different databases of one cluster are
  not serialised against each other; the sealed template remains reusable,
  but two first builds could race.
* ``extra_setup`` runs on the template connection after migrations and before
  sealing. Its effect is part of the template, so it must be deterministic
  and its inputs must be folded into ``extra_fingerprint``: a wall-clock
  stamp or random identifier minted there would make clone contents differ
  from the name that advertises them.
* PostgreSQL does not copy database-level ``ALTER DATABASE ... SET``
  settings or database-level ``GRANT``s from a template. Cluster-level
  state (roles, tablespaces) is shared, so a per-database setting has to be
  re-applied to each clone: :func:`clone_scratch_db` and
  :func:`create_migrated_scratch_db` take ``post_clone_setup``, which runs
  on the administrative connection once the clone exists.
* Suites that build their templates once per session clone from a sealed
  name with :func:`clone_scratch_db` instead of re-passing every
  template-build input; its ``owner`` sets the scratch database's owner.

A drop that is blocked - PostgreSQL's object-in-use error, or a statement
that runs out of time - would otherwise reach the operator as a bare
exception. Both drop functions then take one bounded snapshot of
``pg_catalog.pg_stat_activity`` over a fresh connection and emit a single
``database-drop-blocked`` warning naming the sessions that hold the database:
pid, role, application, state, wait event, timings and blocking pids, never
SQL text, query ids or client addresses. The snapshot is best effort; when it
fails or runs out of time, ``database-drop-diagnostics-failed`` reports that
by exception type alone and the drop error still propagates, while external
cancellation or a process-control signal during the snapshot propagates
instead of being logged and swallowed.

This module is importable without the ``asyncpg`` driver: the driver and the
migration runner are imported lazily inside the functions that need them, so
``import taskq.testing.template`` stays lightweight.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import math
import numbers
import random
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import SplitResult, parse_qs, unquote, urlsplit, urlunsplit

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._dsn import dsn_host
from taskq._json import canonical_jsonb_numbers, dumps
from taskq.constants import (
    _IDENT_RE,
    PG_MAX_IDENTIFIER_BYTES,
    require_schema,
)
from taskq.obs import get_logger
from taskq.testing import pg as testing_pg

if TYPE_CHECKING:
    import asyncpg

    from taskq.actor import ActorRef
    from taskq.migrate import Phase

__all__ = [
    "DEFAULT_TEMPLATE_PREFIX",
    "clone_scratch_db",
    "create_migrated_scratch_db",
    "drop_scratch_db",
    "drop_template_db",
    "ensure_migrated_template_db",
    "migration_fingerprint",
    "template_db_name",
]

DEFAULT_TEMPLATE_PREFIX: Final[str] = "tq_tpl_"
"""Default prefix for persistent template database names."""

logger = get_logger(__name__)

_FINGERPRINT_FORMAT_VERSION: Final[int] = 1
"""Bump when the fingerprint payload's meaning changes, invalidating every
template built by an older version."""

_CHAINED_ACTOR_SEED_GUARD_FINGERPRINT: Final[str] = "all-persisted-columns-v1"
"""Invalidate chained seeds built before every persisted column was guarded."""

_BASE_TEMPLATE: Final[str] = "template0"
"""Templates are built from the pristine base by default, never from
site-mutable ``template1``."""

_PHASES: Final[frozenset[str]] = frozenset({"pre", "post"})
"""Migration phases ``taskq.migrate`` bundles; ``None`` means all of them."""

_DEFAULT_CLONE_ATTEMPTS: Final[int] = 8
"""Clone attempts when a caller does not choose: enough to ride out normally
contended templates, bounded so a wedged cluster fails the caller."""

_TEMPLATE_NAME_DIGEST_CHARS: Final[int] = 32
"""128 bits of the SHA-256 digest: collision-resistant for any realistic
number of templates, and leaves room for a 31-byte prefix."""

_TEMPLATE_LOCK_NAMESPACE: Final[str] = "taskq:testing:template"
"""Fixed lock namespace; with the template name it derives the advisory lock
key pair."""

_UNLOCK_TIMEOUT_SECS: Final[float] = 5.0
"""Bound on the advisory unlock. A session-level lock is also released by
closing the connection, so this wait is only a courtesy."""

_SETUP_CLEANUP_TIMEOUT_SECS: Final[float] = 30.0
"""Bound on dropping a clone whose post-clone setup failed. Never longer
than the operation bound, so a stuck cleanup cannot outlive the caller's own
timeout by much."""

_DROP_DIAGNOSTIC_TIMEOUT_SECS: Final[float] = 2.0
"""Bound on the whole blocked-drop diagnostic. A diagnostic must never keep
the caller waiting on a cluster that is already misbehaving.
"""

_DROP_DIAGNOSTIC_SESSION_LIMIT: Final[int] = 20
"""Sessions one snapshot reports: enough to name the holders of a database,
few enough that one warning stays readable."""

_DROP_DIAGNOSTIC_LINE_LIMIT: Final[int] = 120
"""Characters allowed per database-sourced string in the snapshot."""

_DROP_DIAGNOSTIC_QUERY: Final[str] = """
SELECT
    pid,
    usename,
    application_name,
    state,
    wait_event_type,
    wait_event,
    backend_type,
    xact_start,
    state_change,
    pg_catalog.pg_blocking_pids(pid) AS blocking_pids
FROM pg_catalog.pg_stat_activity
WHERE datname = $1
ORDER BY xact_start NULLS LAST, pid
LIMIT $2
"""
"""The sessions holding one database, oldest transaction first.

Never selects ``query``, ``query_id``, ``client_addr``, ``client_hostname``
or ``client_port``: the snapshot is written to a log record, and query text
and client addresses are neither needed to find the holder nor safe to keep.
"""

_CLONE_RETRY_BASE_DELAY_SECS: Final[float] = 0.1
_CLONE_RETRY_MAX_DELAY_SECS: Final[float] = 2.0

_BUILTIN_DATABASES: Final[frozenset[str]] = frozenset({"postgres", "template0", "template1"})

_FORBIDDEN_BASE_TEMPLATES: Final[frozenset[str]] = _BUILTIN_DATABASES - {_BASE_TEMPLATE}
"""Every built-in database but the pristine base: ``template1`` carries
site-mutable contents and ``postgres`` carries the cluster's own state, so a
clone of either is not a reproducible base."""

_ALLOWED_DSN_SCHEMES: Final[frozenset[str]] = frozenset({"postgres", "postgresql"})


type DropOperation = Literal["scratch", "template"]
"""Which entry point dropped the database; carried on the diagnostic event."""

type DropBlockReason = Literal["timeout", "in_use"]
"""Why the drop was blocked: it timed out, or sessions hold the database."""

type _ActorSeeds = tuple[testing_pg._ActorSeedRow, ...]
"""A caller's actor seeding rows, resolved once into persisted shape."""


@dataclass(frozen=True, slots=True)
class _MigrateIdentity:
    """A separate migration connection paired with its required effective role."""

    dsn: str
    role: str


@dataclass(frozen=True, slots=True)
class _TemplateInputs:
    """Validated non-actor inputs that determine a template's fingerprint."""

    schema: str
    phase: Phase | None
    base_template: str
    owner: str | None
    migrate_role: str | None


def _validate_template_inputs(
    *,
    schema: str,
    phase: Phase | None,
    base_template: str,
    owner: str | None,
    migrate_role: str | None,
) -> _TemplateInputs:
    """Validate every non-actor fingerprint input before consuming ``actors``."""
    require_schema(schema)
    resolved_phase = _require_phase(phase)
    resolved_base = _require_base_template(base_template, phase=resolved_phase)
    resolved_owner = _require_owner(owner, what="owner")
    resolved_migrate_role = (
        _require_migrate_role_value(migrate_role) if migrate_role is not None else None
    )
    return _TemplateInputs(
        schema=schema,
        phase=resolved_phase,
        base_template=resolved_base,
        owner=resolved_owner,
        migrate_role=resolved_migrate_role,
    )


def _require_template_prefix(prefix: str, *, what: str = "prefix") -> str:
    """Validate a template prefix and verify it leaves room for the digest."""
    _require_pg_identifier(prefix, what=what)
    total_bytes = len(prefix.encode("utf-8")) + _TEMPLATE_NAME_DIGEST_CHARS
    if total_bytes > PG_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"template database name must be at most {PG_MAX_IDENTIFIER_BYTES} bytes, "
            f"got {total_bytes} for {what} {prefix!r}"
        )
    return prefix


# ── Fingerprint and name derivation ──────────────────────────────────────


def migration_fingerprint(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = _BASE_TEMPLATE,
    owner: str | None = None,
    migrate_role: str | None = None,
) -> str:
    """Return the hex SHA-256 fingerprint of a template's contents.

    The fingerprint covers the migration set (each migration's ledger key,
    filename and rendered checksum), the schema name, the seeded actor set,
    the caller's ``extra_fingerprint``, and the non-default ``phase`` /
    ``base_template`` / ``owner`` / ``migrate_role``. It never contains a DSN,
    a credential, or invocation-specific randomness. ``owner``, like
    ``base_template``, must be a plain unquoted PostgreSQL identifier
    (``[A-Za-z_][A-Za-z0-9_]*``, at most 63 bytes).

    ``actors`` seeds that exact set instead of the default actor names, with
    each plain name seeding the minimal legacy row on ``"default"`` and each
    :class:`~taskq.actor.ActorRef` seeding every persisted column it declares
    (queue, capacity, ``result_ttl``, metadata, retry policy, and the declared
    priority/tag defaults). Order and
    duplicates do not matter, an empty collection seeds nothing (and derives
    the unseeded fingerprint), and ``actors`` cannot be combined with
    ``seed_default_actors=True``: pass ``actors=[*DEFAULT_ACTORS, ...]`` to seed
    the defaults alongside extras.
    """
    inputs = _validate_template_inputs(
        schema=schema,
        phase=phase,
        base_template=base_template,
        owner=owner,
        migrate_role=migrate_role,
    )
    return _migration_fingerprint_resolved(
        inputs,
        seed_default_actors=seed_default_actors,
        actor_seeds=_resolve_custom_actor_seeds(actors, seed_default_actors=seed_default_actors),
        extra_fingerprint=extra_fingerprint,
    )


def _migration_fingerprint_payload(
    inputs: _TemplateInputs,
    *,
    seed_default_actors: bool,
    actor_seeds: _ActorSeeds | None,
    extra_fingerprint: str,
) -> dict[str, object]:
    """Build the canonical fingerprint payload for validated template inputs."""
    # Why: imported here rather than at module level so importing this module
    # does not pull in the migration runner (and its driver) until needed.
    from taskq.migrate import discover

    migrations = discover()
    if inputs.phase is not None:
        migrations = [m for m in migrations if m.phase == inputs.phase]
    payload: dict[str, object] = {
        "format_version": _FINGERPRINT_FORMAT_VERSION,
        "base_template": inputs.base_template,
        "schema": inputs.schema,
        "migrations": [[m.key, m.filename, m.checksum(inputs.schema)] for m in migrations],
        # Read through the module so a changed DEFAULT_ACTORS invalidates the
        # fingerprint on the next call (and a test can pin that contract).
        "default_actors": list(testing_pg.DEFAULT_ACTORS) if seed_default_actors else None,
        "extra_fingerprint": extra_fingerprint,
    }
    if actor_seeds:
        # Why sorted by actor: the actor set is unordered by contract, so the
        # derived name must not change with the order the caller passed.
        payload["actors"] = [
            _actor_seed_fingerprint_entry(row)
            for row in sorted(actor_seeds, key=lambda seed: seed.actor)
        ]
    if inputs.base_template != _BASE_TEMPLATE and (seed_default_actors or actor_seeds):
        # Older builds could seal a base row that conflicted with the requested
        # seed. Only chained seeded names need invalidating; legacy unchained
        # rows and their published fingerprints remain byte-identical.
        payload["chained_actor_seed_guard"] = _CHAINED_ACTOR_SEED_GUARD_FINGERPRINT
    if inputs.phase is not None:
        # Why: the migration list alone cannot tell a phase whose migrations
        # are all filtered out from the other phase's empty list.
        payload["phase"] = inputs.phase
    if inputs.owner is not None:
        # Why: database ownership is an observable property of the built template.
        payload["owner"] = inputs.owner
    if inputs.migrate_role is not None:
        payload["migrate_role"] = inputs.migrate_role
    return payload


def _fingerprint_digest(payload: dict[str, object]) -> str:
    """Hash a canonical fingerprint payload into its hex SHA-256 digest."""
    return hashlib.sha256(dumps(payload, sort_keys=True)).hexdigest()


def _migration_fingerprint_resolved(
    inputs: _TemplateInputs,
    *,
    seed_default_actors: bool,
    actor_seeds: _ActorSeeds | None,
    extra_fingerprint: str,
) -> str:
    """Fingerprint a template whose non-actor inputs and actors are validated.

    Every public entry point validates non-actor parameters first, then resolves
    the caller's actor collection once and passes the immutable rows here so
    the name is derived from the exact set the build will seed.
    """
    return _fingerprint_digest(
        _migration_fingerprint_payload(
            inputs,
            seed_default_actors=seed_default_actors,
            actor_seeds=actor_seeds,
            extra_fingerprint=extra_fingerprint,
        )
    )


def _timedelta_microseconds(value: timedelta | None) -> int | None:
    """Exact integer microseconds, never ``total_seconds()``'s float rounding."""
    if value is None:
        return None
    return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds


def _actor_tags_list(tags: tuple[str, ...] | None) -> list[str] | None:
    """The tag column as the JSON array it persists, order included."""
    return None if tags is None else list(tags)


_FINGERPRINT_FIELD_ENCODERS: Final[dict[str, tuple[str, Callable[[Any], object]]]] = {
    "metadata": ("metadata", canonical_jsonb_numbers),
    "retry_base": ("retry_base_us", _timedelta_microseconds),
    "retry_cap": ("retry_cap_us", _timedelta_microseconds),
    "actor_tags": ("actor_tags", _actor_tags_list),
}


def _actor_seed_fingerprint_entry(row: testing_pg._ActorSeedRow) -> list[object]:
    """The fingerprint's encoding of one seeded row.

    A legacy row (exactly what a bare actor name persists) keeps the
    two-element ``[actor, queue]`` shape existing template names were derived
    from. Any richer row appends its persisted payload, derived from
    ``_SEEDED_COLUMNS`` so a newly added persisted column cannot be silently
    omitted from the template name. Code-only policy (``capacity_owner`` and
    the retry time budget) is not part of the row and so cannot fork a
    template.
    """
    if row == testing_pg._legacy_actor_seed_row(row.actor):
        return [row.actor, row.queue]
    payload: dict[str, object] = {}
    for column in testing_pg._SEEDED_COLUMNS:
        if column == "queue":
            continue
        value: object = getattr(row, column)
        encoder = _FINGERPRINT_FIELD_ENCODERS.get(column)
        if encoder is not None:
            key, encode = encoder
            payload[key] = encode(value)
        else:
            payload[column] = value
    return [row.actor, row.queue, payload]


def _resolve_custom_actor_seeds(
    actors: object,
    *,
    seed_default_actors: bool,
) -> _ActorSeeds | None:
    """Resolve a custom actor collection into immutable persisted seed rows.

    ``None`` leaves the legacy default-actor path untouched. The collection is
    resolved once here, then the immutable rows travel through derivation and
    the build, so a caller-mutated sequence or runtime iterable cannot make a
    template's name disagree with its rows. Normalization, duplicate collapsing
    and conflict refusal are the seeding helpers' own contract, reused
    unchanged.
    """
    if actors is None:
        return None
    if seed_default_actors:
        raise ValueError(
            "pass seed_default_actors=True or actors=..., not both; to seed the default "
            "actors alongside custom ones, pass actors=[*DEFAULT_ACTORS, ...]"
        )
    return testing_pg._resolve_actor_seed_rows(actors)


def template_db_name(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
    prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = _BASE_TEMPLATE,
    owner: str | None = None,
    migrate_role: str | None = None,
) -> str:
    """Return the database name for the template of these inputs.

    Raises :class:`ValueError` when the prefix or ``owner`` is not a plain
    unquoted PostgreSQL identifier (``[A-Za-z_][A-Za-z0-9_]*``, at most 63
    bytes) or the resulting name exceeds PostgreSQL's 63-byte identifier
    limit. An over-long name is rejected loudly rather than truncated:
    truncation would let two inputs silently share one template. ``actors``
    follows :func:`migration_fingerprint`.
    """
    _require_template_prefix(prefix, what="prefix")
    inputs = _validate_template_inputs(
        schema=schema,
        phase=phase,
        base_template=base_template,
        owner=owner,
        migrate_role=migrate_role,
    )
    return _template_db_name_resolved(
        inputs,
        seed_default_actors=seed_default_actors,
        actor_seeds=_resolve_custom_actor_seeds(actors, seed_default_actors=seed_default_actors),
        prefix=prefix,
        extra_fingerprint=extra_fingerprint,
    )


def _template_db_name_resolved(
    inputs: _TemplateInputs,
    *,
    seed_default_actors: bool,
    actor_seeds: _ActorSeeds | None,
    prefix: str,
    extra_fingerprint: str,
) -> str:
    """Name a template whose prefix, non-actor inputs, and actors are validated."""
    digest = _migration_fingerprint_resolved(
        inputs,
        seed_default_actors=seed_default_actors,
        actor_seeds=actor_seeds,
        extra_fingerprint=extra_fingerprint,
    )
    name = f"{prefix}{digest[:_TEMPLATE_NAME_DIGEST_CHARS]}"
    return _require_pg_identifier(name, what="template database name")


# ── Template lifecycle ───────────────────────────────────────────────────


async def ensure_migrated_template_db(
    admin_dsn: str,
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
    prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = _BASE_TEMPLATE,
    owner: str | None = None,
    migrate_dsn: str | None = None,
    migrate_role: str | None = None,
    pre_migrate_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    lock_timeout_secs: float = 120.0,
    operation_timeout_secs: float = 120.0,
) -> str:
    """Return the name of the sealed, migrated template for these inputs.

    Builds the template when it is absent or was left incomplete by a crashed
    build, then seals it. The build is serialised by a two-key session
    advisory lock, so concurrent callers converge on one template.
    ``extra_setup`` may extend the template (an extension, an extra table);
    because its effect is fingerprinted by name, it requires an explicit
    ``extra_fingerprint``, and so does ``pre_migrate_setup``.

    ``phase`` restricts the build to one migration phase, and ``base_template``
    layers it on an existing sealed template instead of ``template0``. A
    sealed template of these inputs is returned as-is even if its
    ``base_template`` has since been dropped: the child holds its own files,
    so the base only matters while the child is being built. A build layered
    on a custom base retries the base's clone contention with the module's
    fixed default attempt bound. The lock wait is bounded by
    ``lock_timeout_secs`` and every connection and statement by
    ``operation_timeout_secs``.

    ``owner`` becomes the template database's owner; it must be a plain
    unquoted PostgreSQL identifier (``[A-Za-z_][A-Za-z0-9_]*``, at most 63
    bytes), because the build interpolates it into ``OWNER`` DDL. With
    ``migrate_dsn``, the database lifecycle stays on ``admin_dsn`` while
    ``apply_pending``, actor seeding and ``extra_setup`` run with the
    session's effective role - ``migrate_role`` when given, otherwise the
    DSN's URI username - so the migrated objects are owned by that role rather than
    the administrator. With a separate migration connection,
    ``pre_migrate_setup`` runs on a temporary admin connection first; a
    single-DSN build runs it on the same admin connection as the migrations.
    It establishes the database grants and default privileges a fresh database
    does not inherit.

    A ``migrate_dsn`` session whose ``current_user`` differs from
    ``migrate_role`` (or its own URI username when ``migrate_role`` is omitted)
    fails the build rather than leaving objects owned by a role the template's
    name does not claim.

    ``actors`` seeds that exact set into the sealed template instead of the
    default actor names: each plain name on ``"default"`` with the minimal
    legacy row, each :class:`~taskq.actor.ActorRef` with every persisted column
    it declares; clones carry those rows without repeating the input. The set
    is resolved once, before any connection opens, and it cannot be combined
    with ``seed_default_actors=True`` (see :func:`migration_fingerprint`). If a
    chained ``base_template`` already contains a row for a requested actor that
    differs in any persisted column, the build fails closed with
    :class:`ValueError`; that guard covers ``seed_default_actors=True`` as
    well.
    """
    _require_fingerprinted_hooks(extra_setup, pre_migrate_setup, extra_fingerprint)
    inputs = _validate_template_inputs(
        schema=schema,
        phase=phase,
        base_template=base_template,
        owner=owner,
        migrate_role=migrate_role,
    )
    migrate = _resolve_migrate_identity(migrate_dsn, migrate_role)
    if migrate is not None and inputs.migrate_role is None:
        # The URI username is the configured identity when migrate_role is omitted.
        inputs = _TemplateInputs(
            schema=inputs.schema,
            phase=inputs.phase,
            base_template=inputs.base_template,
            owner=inputs.owner,
            migrate_role=migrate.role,
        )
    lock_timeout = _require_positive_seconds(lock_timeout_secs, what="lock_timeout_secs")
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    _split_uri_dsn(admin_dsn)
    _require_template_prefix(prefix, what="prefix")
    actor_seeds = _resolve_custom_actor_seeds(actors, seed_default_actors=seed_default_actors)
    tpl_db = _template_db_name_resolved(
        inputs,
        seed_default_actors=seed_default_actors,
        actor_seeds=actor_seeds,
        prefix=prefix,
        extra_fingerprint=extra_fingerprint,
    )
    host = dsn_host(admin_dsn)
    admin_conn = await _connect(admin_dsn, database=None, bound_secs=operation_timeout)
    primary_error: BaseException | None = None
    lock_acquired = False
    try:
        await _acquire_template_lock(
            admin_conn,
            tpl_db,
            lock_timeout_secs=lock_timeout,
            operation_timeout_secs=operation_timeout,
            host=host,
        )
        lock_acquired = True
        state = await admin_conn.fetchrow(
            "SELECT datistemplate, datallowconn FROM pg_database WHERE datname = $1", tpl_db
        )
        if state is not None and bool(state["datistemplate"]) and not bool(state["datallowconn"]):
            return tpl_db
        # Why before the discard: a base that has gone missing or was never
        # sealed fails the build, so discarding the target first would throw
        # away state that nothing could have been built to replace.
        if inputs.base_template != _BASE_TEMPLATE:
            await _require_sealed_template(admin_conn, inputs.base_template, what="base_template")
        if state is not None:
            await _discard_template(admin_conn, tpl_db)
        try:
            await _build_template(
                admin_conn,
                tpl_db,
                admin_dsn=admin_dsn,
                schema=inputs.schema,
                seed_default_actors=seed_default_actors,
                actor_seeds=actor_seeds,
                extra_setup=extra_setup,
                phase=inputs.phase,
                base_template=inputs.base_template,
                owner=inputs.owner,
                migrate=migrate,
                pre_migrate_setup=pre_migrate_setup,
                operation_timeout_secs=operation_timeout,
                host=host,
            )
        except BaseException:
            # Best-effort cleanup: the build failure is what the caller must
            # see, and the next call replaces a partial database anyway.
            with contextlib.suppress(BaseException):
                await _discard_template(admin_conn, tpl_db)
            raise
        if state is not None:
            logger.warning("template-db-incomplete-replaced", template=tpl_db, host=host)
        logger.info(
            "template-db-created",
            template=tpl_db,
            schema=inputs.schema,
            phase=inputs.phase,
            base_template=inputs.base_template,
            host=host,
        )
        return tpl_db
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            if lock_acquired:
                await _release_template_lock(
                    admin_conn, tpl_db, host=host, primary_error=primary_error
                )
        finally:
            await _close_connection(admin_conn, label=tpl_db, primary_error=primary_error)


async def clone_scratch_db(
    admin_dsn: str,
    db_name: str,
    *,
    template_db: str,
    template_prefix: str = DEFAULT_TEMPLATE_PREFIX,
    owner: str | None = None,
    post_clone_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    clone_attempts: int = _DEFAULT_CLONE_ATTEMPTS,
    operation_timeout_secs: float = 120.0,
) -> str:
    """Clone an existing sealed template into ``db_name`` and return its DSN.

    The narrow entry point for a suite that built its templates once: pass
    the sealed name from :func:`ensure_migrated_template_db` and nothing else
    template-related. ``template_db`` must exist sealed
    (``IS_TEMPLATE = true``, ``ALLOW_CONNECTIONS = false``), which is what
    guarantees the clone is never a partial build. Fails closed: an existing
    ``db_name`` is never dropped or reused, so a stale target surfaces as
    PostgreSQL's duplicate-database error. ``template_prefix`` plays the role
    ``drop_scratch_db`` gives ``protected_prefixes``: a ``db_name`` starting
    with it or the persistent default prefix is refused, so a scratch
    database can never occupy the caller's template namespace.

    ``owner`` becomes the scratch database's owner; it must be a plain
    unquoted PostgreSQL identifier (``[A-Za-z_][A-Za-z0-9_]*``, at most 63
    bytes), because the clone interpolates it into ``OWNER`` DDL.
    ``post_clone_setup`` runs on the administrative connection once the clone
    exists, so the database-level state PostgreSQL does not copy from a
    template - a ``GRANT ... ON DATABASE``, an ``ALTER DATABASE ... SET`` - is
    re-applied to each clone. If the hook fails or is cancelled, the new
    scratch database is dropped through a fresh bounded connection and the
    original error propagates. That cleanup is best effort: an ordinary
    cleanup failure or its own timeout is logged by type rather than raised in
    place of the cause, while external cancellation or a process-control
    signal during cleanup propagates and replaces the earlier error.

    Every connection and statement is bounded by ``operation_timeout_secs``.
    Concurrent clones are retried only on SQLSTATE 55006 (``object_in_use``,
    the template has an open session), with bounded jittered exponential
    backoff. Foreign sessions are never terminated.
    """
    _require_pg_identifier(template_prefix, what="template_prefix")
    _require_scratch_db_name(db_name, template_prefix=template_prefix)
    resolved_template_db = _require_clone_template_db(template_db, db_name=db_name)
    resolved_owner = _require_owner(owner, what="owner")
    attempts = _require_clone_attempts(clone_attempts)
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    scratch_dsn = _replace_database_in_dsn(admin_dsn, db_name)
    host = dsn_host(admin_dsn)
    admin_conn = await _connect(admin_dsn, database=None, bound_secs=operation_timeout)
    primary_error: BaseException | None = None
    clone_created = False
    try:
        await _require_sealed_template(admin_conn, resolved_template_db, what="template_db")
        await _create_clone(
            admin_conn,
            db_name=db_name,
            tpl_db=resolved_template_db,
            clone_attempts=attempts,
            host=host,
            owner=resolved_owner,
        )
        clone_created = True
        if post_clone_setup is not None:
            await post_clone_setup(admin_conn, db_name)
    except BaseException as exc:
        primary_error = exc
        if clone_created:
            await _drop_setup_failed_clone(
                admin_dsn,
                db_name,
                template_prefix=template_prefix,
                operation_timeout_secs=operation_timeout,
                host=host,
            )
        raise
    finally:
        await _close_connection(admin_conn, label=db_name, primary_error=primary_error)
    return scratch_dsn


async def create_migrated_scratch_db(
    admin_dsn: str,
    db_name: str,
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
    template_prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    extra_fingerprint: str = "",
    phase: Phase | None = None,
    base_template: str = _BASE_TEMPLATE,
    template_owner: str | None = None,
    migrate_dsn: str | None = None,
    migrate_role: str | None = None,
    pre_migrate_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    scratch_owner: str | None = None,
    post_clone_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    clone_attempts: int = _DEFAULT_CLONE_ATTEMPTS,
    lock_timeout_secs: float = 120.0,
    operation_timeout_secs: float = 120.0,
) -> str:
    """Ensure the migrated template, clone it into ``db_name``, return its DSN.

    ``phase`` and ``base_template`` select the template to build (see
    :func:`ensure_migrated_template_db`); they describe the template's
    contents, never the scratch database, which is always a plain clone.
    ``template_owner``, ``migrate_dsn``, ``migrate_role`` and
    ``pre_migrate_setup`` are likewise template-build inputs and are passed
    through unchanged. ``scratch_owner`` and ``post_clone_setup`` describe
    the clone: the resulting database's owner, and a hook that runs on the
    administrative connection after the clone exists for the database-level
    state PostgreSQL does not copy from a template. ``template_owner`` and
    ``scratch_owner`` must be plain unquoted PostgreSQL identifiers
    (``[A-Za-z_][A-Za-z0-9_]*``, at most 63 bytes), because the build and the
    clone interpolate them into ``OWNER`` DDL.

    Fails closed like :func:`clone_scratch_db`: an existing ``db_name`` is
    never dropped or reused, and concurrent clones retry only transient
    SQLSTATE 55006 without terminating foreign sessions.

    Every scratch argument is validated before the template is built or any
    connection is opened; cloning, ``post_clone_setup`` and its failure
    cleanup then delegate to :func:`clone_scratch_db`, so both entry points
    share one clone contract. ``clone_attempts`` bounds only the final
    scratch clone; a chained base-template build retries contention with the
    module's fixed default bound. The template build's lock wait is bounded
    by ``lock_timeout_secs`` and every connection and statement by
    ``operation_timeout_secs``. ``actors`` selects the template's exact seeded
    set and is forwarded unchanged to :func:`ensure_migrated_template_db`;
    the clone carries those rows, so nothing actor-related is passed to
    :func:`clone_scratch_db`.
    """
    _require_template_prefix(template_prefix, what="template_prefix")
    _require_scratch_db_name(db_name, template_prefix=template_prefix)
    resolved_template_owner = _require_owner(template_owner, what="template_owner")
    resolved_scratch_owner = _require_owner(scratch_owner, what="scratch_owner")
    attempts = _require_clone_attempts(clone_attempts)
    lock_timeout = _require_positive_seconds(lock_timeout_secs, what="lock_timeout_secs")
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    _split_uri_dsn(admin_dsn)
    tpl_db = await ensure_migrated_template_db(
        admin_dsn,
        schema=schema,
        seed_default_actors=seed_default_actors,
        actors=actors,
        prefix=template_prefix,
        extra_setup=extra_setup,
        extra_fingerprint=extra_fingerprint,
        phase=phase,
        base_template=base_template,
        owner=resolved_template_owner,
        migrate_dsn=migrate_dsn,
        migrate_role=migrate_role,
        pre_migrate_setup=pre_migrate_setup,
        lock_timeout_secs=lock_timeout,
        operation_timeout_secs=operation_timeout,
    )
    return await clone_scratch_db(
        admin_dsn,
        db_name,
        template_db=tpl_db,
        template_prefix=template_prefix,
        owner=resolved_scratch_owner,
        post_clone_setup=post_clone_setup,
        clone_attempts=attempts,
        operation_timeout_secs=operation_timeout,
    )


async def drop_scratch_db(
    admin_dsn: str,
    db_name: str,
    *,
    protected_prefixes: Sequence[str] = (DEFAULT_TEMPLATE_PREFIX,),
    operation_timeout_secs: float = 30.0,
) -> None:
    """Drop a scratch database, refusing every protected target.

    Refuses built-in databases, the connection's own database, names matching
    a protected prefix, and any database currently marked as a template.
    ``DEFAULT_TEMPLATE_PREFIX`` (the persistent ``tq_tpl_`` namespace) is
    always protected alongside any caller-supplied ``protected_prefixes``,
    which therefore extend rather than replace persistent-template
    protection; repeated prefixes are deduplicated in the refusal message,
    and a bare string passed as ``protected_prefixes`` is rejected with
    ``TypeError``. A missing database is a no-op, so teardown is safe to
    repeat.

    A drop that PostgreSQL refuses because sessions still hold the database,
    or that exhausts its statement timeout, is reported with one bounded
    ``database-drop-blocked`` snapshot of those sessions. An ordinary
    diagnostic failure preserves the original drop error; external
    cancellation or a process-control signal during diagnostics propagates.
    """
    if isinstance(protected_prefixes, (str, bytes)):
        raise TypeError(
            f"protected_prefixes must be a sequence of prefixes, not a single "
            f"string or bytes value: {protected_prefixes!r}"
        )
    _require_scratch_db_name(db_name)
    prefixes = _protected_template_prefixes(*protected_prefixes)
    if db_name.startswith(prefixes):
        raise ValueError(
            f"refusing to drop protected database {db_name!r}: it starts with one of {prefixes!r}"
        )
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    _split_uri_dsn(admin_dsn)
    host = dsn_host(admin_dsn)
    admin_conn = await _connect(admin_dsn, database=None, bound_secs=operation_timeout)
    primary_error: BaseException | None = None
    try:
        if await admin_conn.fetchval("SELECT current_database()") == db_name:
            raise ValueError(f"refusing to drop {db_name!r}: it is the connection's own database")
        state = await admin_conn.fetchrow(
            "SELECT datistemplate FROM pg_database WHERE datname = $1", db_name
        )
        if state is not None and bool(state["datistemplate"]):
            raise ValueError(
                f"refusing to drop {db_name!r}: it is marked as a template "
                "database; use drop_template_db"
            )
        async with _blocked_drop_diagnostics(
            admin_dsn,
            db_name,
            operation="scratch",
            operation_timeout_secs=operation_timeout,
            host=host,
        ):
            await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        await _close_connection(admin_conn, label=db_name, primary_error=primary_error)


async def drop_template_db(
    admin_dsn: str,
    tpl_db: str,
    *,
    expected_prefix: str = DEFAULT_TEMPLATE_PREFIX,
    lock_timeout_secs: float = 60.0,
    operation_timeout_secs: float = 30.0,
) -> None:
    """Drop a template database under the same lock the build uses.

    Refuses built-in databases, the connection's own database, and names that
    do not start with ``expected_prefix``. Clears ``IS_TEMPLATE`` first
    (PostgreSQL refuses to drop a database that is still marked as a
    template) and then drops with ``FORCE`` so a leaked clone connection
    cannot strand teardown. A missing template is a no-op. If the drop
    statement fails, a database that was sealed is re-sealed best effort (a
    restore failure is logged, never raised), so the original drop error
    propagates unchanged and an intact template is not left looking like a
    crashed partial build. A drop blocked by sessions holding the database -
    or one that exhausts its statement timeout - is reported with one bounded
    ``database-drop-blocked`` snapshot of those sessions. An ordinary
    diagnostic failure preserves the original drop error; external
    cancellation or a process-control signal during diagnostics propagates.
    """
    _require_pg_identifier(tpl_db, what="tpl_db")
    _require_pg_identifier(expected_prefix, what="expected_prefix")
    if tpl_db in _BUILTIN_DATABASES:
        raise ValueError(f"refusing to drop built-in database {tpl_db!r}")
    if not tpl_db.startswith(expected_prefix):
        raise ValueError(
            f"refusing to drop {tpl_db!r}: it does not start with the expected "
            f"template prefix {expected_prefix!r}"
        )
    lock_timeout = _require_positive_seconds(lock_timeout_secs, what="lock_timeout_secs")
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    _split_uri_dsn(admin_dsn)
    host = dsn_host(admin_dsn)
    admin_conn = await _connect(admin_dsn, database=None, bound_secs=operation_timeout)
    primary_error: BaseException | None = None
    lock_acquired = False
    try:
        if await admin_conn.fetchval("SELECT current_database()") == tpl_db:
            raise ValueError(f"refusing to drop {tpl_db!r}: it is the connection's own database")
        await _acquire_template_lock(
            admin_conn,
            tpl_db,
            lock_timeout_secs=lock_timeout,
            operation_timeout_secs=operation_timeout,
            host=host,
        )
        lock_acquired = True
        dropped = await _discard_template(
            admin_conn,
            tpl_db,
            restore_seal=True,
            host=host,
            drop_diagnostics=_blocked_drop_diagnostics(
                admin_dsn,
                tpl_db,
                operation="template",
                operation_timeout_secs=operation_timeout,
                host=host,
            ),
        )
        if dropped:
            logger.info("template-db-dropped", template=tpl_db, host=host)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            if lock_acquired:
                await _release_template_lock(
                    admin_conn, tpl_db, host=host, primary_error=primary_error
                )
        finally:
            await _close_connection(admin_conn, label=tpl_db, primary_error=primary_error)


# ── Blocked-drop diagnostics ─────────────────────────────────────────────


@contextlib.asynccontextmanager
async def _blocked_drop_diagnostics(
    admin_dsn: str,
    db_name: str,
    *,
    operation: DropOperation,
    operation_timeout_secs: float,
    host: str,
) -> AsyncGenerator[None, None]:
    """Report the sessions holding *db_name* when the enclosed drop is blocked.

    Wraps exactly the drop step, so only the failures a blocked ``DROP
    DATABASE`` produces open a diagnostic connection. A diagnostic that fails
    or runs out of time is reported rather than replacing the drop error,
    while external cancellation or a process-control signal during the
    diagnostic propagates instead.
    """
    try:
        yield
    except BaseException as exc:
        reason = _drop_blocked_reason(exc)
        if reason is not None:
            await _report_blocked_drop(
                admin_dsn,
                db_name,
                operation=operation,
                reason=reason,
                operation_timeout_secs=operation_timeout_secs,
                host=host,
            )
        raise


def _drop_blocked_reason(exc: BaseException) -> DropBlockReason | None:
    """Classify a drop failure as blocked, or ``None`` for any other error.

    Only the failures a held-open database produces are candidates. A missing
    database, a permission error or a validation failure must not open a
    second connection, because no session is holding the database open.
    """
    # Why a function-level import: this module must import without the driver.
    from asyncpg.exceptions import ObjectInUseError, QueryCanceledError

    if isinstance(exc, ObjectInUseError):
        return "in_use"
    if isinstance(exc, (TimeoutError, QueryCanceledError)):
        return "timeout"
    return None


async def _report_blocked_drop(
    admin_dsn: str,
    db_name: str,
    *,
    operation: DropOperation,
    reason: DropBlockReason,
    operation_timeout_secs: float,
    host: str,
) -> None:
    """Emit one bounded, sanitized snapshot of the sessions holding *db_name*.

    A fresh connection is used on purpose: the connection whose drop failed
    may be aborted or out of time. The snapshot is bounded as a whole, never
    selects query text or client addresses, and reduces every database-sourced
    string to one bounded line - ``application_name`` and ``usename`` are
    chosen by whoever opened the session, and a log line is read by a
    terminal.
    """
    bound = min(_DROP_DIAGNOSTIC_TIMEOUT_SECS, operation_timeout_secs)
    deadline = asyncio.get_running_loop().time() + bound
    try:
        async with asyncio.timeout_at(deadline):
            conn = await _connect(admin_dsn, database=None, bound_secs=bound)
            try:
                rows = await conn.fetch(
                    _DROP_DIAGNOSTIC_QUERY, db_name, _DROP_DIAGNOSTIC_SESSION_LIMIT
                )
            finally:
                try:
                    # Why the same deadline: a timeout cancels only once, so a
                    # close hung after that cancellation still needs this scope.
                    async with asyncio.timeout_at(deadline):
                        await conn.close()
                except BaseException:
                    # Why not the shared close helper: it logs raw close errors.
                    # This side channel emits types only and must always terminate.
                    conn.terminate()
                    raise
        sessions = [_diagnostic_session(row) for row in rows]
        logger.warning(
            "database-drop-blocked",
            operation=operation,
            reason=reason,
            database=db_name,
            host=host,
            sessions=sessions,
            session_count=len(sessions),
            session_limit=_DROP_DIAGNOSTIC_SESSION_LIMIT,
        )
    except Exception as exc:
        # Why swallowed and reported by type only: diagnostics are a bounded
        # side channel, so a failed or timed-out snapshot is reported with its
        # exception type and never with its message, which can carry a DSN.
        # External cancellation and process-control signals are control flow,
        # not diagnostic faults, so they propagate to the caller.
        logger.warning(
            "database-drop-diagnostics-failed",
            operation=operation,
            reason=reason,
            database=db_name,
            host=host,
            error_type=type(exc).__name__,
        )


def _diagnostic_session(row: asyncpg.Record) -> dict[str, object]:
    """One logged session record from a ``pg_stat_activity`` row."""
    return {
        "pid": int(row["pid"]),
        "usename": _bounded_diagnostic_field(row["usename"]),
        "application_name": _bounded_diagnostic_field(row["application_name"]),
        "state": _bounded_diagnostic_field(row["state"]),
        "wait_event_type": _bounded_diagnostic_field(row["wait_event_type"]),
        "wait_event": _bounded_diagnostic_field(row["wait_event"]),
        "backend_type": _bounded_diagnostic_field(row["backend_type"]),
        "xact_start": _iso_timestamp(row["xact_start"]),
        "state_change": _iso_timestamp(row["state_change"]),
        "blocking_pids": [int(pid) for pid in row["blocking_pids"]],
    }


def _bounded_diagnostic_field(value: object) -> str | None:
    """Reduce a database-sourced string to one bounded line, preserving null."""
    if value is None:
        return None
    # Why: imported here rather than at module level, like the driver, so
    # importing this module does not pull in the text toolkit.
    from taskq._text import bounded_line

    return bounded_line(value, _DROP_DIAGNOSTIC_LINE_LIMIT)


def _iso_timestamp(value: object) -> str | None:
    """ISO-8601 text for a ``timestamptz`` column, ``None`` when it is null."""
    if value is None:
        return None
    # Why the guard instead of a cast: the only caller reads one fixed query,
    # so a column whose type changed is a defect that must be named rather
    # than silently formatted as a default.
    if not isinstance(value, datetime):
        raise TypeError(f"pg_stat_activity timestamp column returned {type(value).__name__}")
    return value.isoformat()


# ── Build and clone internals ────────────────────────────────────────────


async def _build_template(
    admin_conn: asyncpg.Connection,
    tpl_db: str,
    *,
    admin_dsn: str,
    schema: str,
    seed_default_actors: bool,
    actor_seeds: _ActorSeeds | None,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None,
    phase: Phase | None,
    base_template: str,
    owner: str | None,
    migrate: _MigrateIdentity | None,
    pre_migrate_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None,
    operation_timeout_secs: float,
    host: str,
) -> None:
    owner_clause = f' OWNER "{owner}"' if owner is not None else ""
    if base_template == _BASE_TEMPLATE:
        await admin_conn.execute(
            f'CREATE DATABASE "{tpl_db}" WITH TEMPLATE template0{owner_clause}'
        )
    else:
        # Why the shared clone path: building on a custom base has the same
        # contention shape as a per-test clone, so it inherits the bounded
        # 55006 retry instead of failing on the first busy template.
        await _create_clone(
            admin_conn,
            db_name=tpl_db,
            tpl_db=base_template,
            clone_attempts=_DEFAULT_CLONE_ATTEMPTS,
            host=host,
            owner=owner,
        )
    await _apply_template_migrations(
        tpl_db,
        admin_dsn=admin_dsn,
        schema=schema,
        seed_default_actors=seed_default_actors,
        actor_seeds=actor_seeds,
        extra_setup=extra_setup,
        phase=phase,
        base_template=base_template,
        migrate=migrate,
        pre_migrate_setup=pre_migrate_setup,
        operation_timeout_secs=operation_timeout_secs,
    )
    await admin_conn.execute(
        f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false'
    )


async def _apply_template_migrations(
    tpl_db: str,
    *,
    admin_dsn: str,
    schema: str,
    seed_default_actors: bool,
    actor_seeds: _ActorSeeds | None,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None,
    phase: Phase | None,
    base_template: str,
    migrate: _MigrateIdentity | None,
    pre_migrate_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None,
    operation_timeout_secs: float,
) -> None:
    """Run the template's hooks and migrations under the configured identities.

    A single-DSN build keeps ``pre_migrate_setup``, migrations and
    ``extra_setup`` on one admin connection, so the default caller pays no
    extra connection. A multi-role build runs ``pre_migrate_setup`` on a
    temporary admin connection, closes it, then opens the migration DSN and
    asserts its identity before touching the template.
    """

    async def _populate(conn: asyncpg.Connection) -> None:
        if phase == "pre" and base_template != _BASE_TEMPLATE:
            await _require_no_post_migrations_in_base(
                conn, schema=schema, base_template=base_template
            )
        # Why: imported here rather than at module level so importing this
        # module does not pull in the migration runner (and its driver).
        from taskq.migrate import apply_pending

        await apply_pending(
            conn,
            schema=schema,
            phase=phase,
            _plain_concurrent_indexes=True,
        )
        if seed_default_actors:
            resolved_seeds = testing_pg._resolve_actor_seed_rows(None)
        else:
            resolved_seeds = actor_seeds or ()
        if resolved_seeds:
            # schema was validated by require_schema(schema) at the public boundary.
            await _require_no_actor_seed_conflicts(
                conn,
                schema=schema,
                actor_seeds=resolved_seeds,
            )
            await testing_pg._insert_actor_config(
                conn,
                schema,
                resolved_seeds,
            )
        if extra_setup is not None:
            await extra_setup(conn, schema)

    if migrate is None:
        async with _template_session(
            admin_dsn, tpl_db=tpl_db, bound_secs=operation_timeout_secs
        ) as admin_tpl_conn:
            if pre_migrate_setup is not None:
                await pre_migrate_setup(admin_tpl_conn, schema)
            await _populate(admin_tpl_conn)
        return
    if pre_migrate_setup is not None:
        # Why a separate, short-lived admin session: the migration role must
        # not inherit the administrator's rights, and the admin session must be
        # gone before the migration connection opens.
        async with _template_session(
            admin_dsn, tpl_db=tpl_db, bound_secs=operation_timeout_secs
        ) as admin_tpl_conn:
            await pre_migrate_setup(admin_tpl_conn, schema)
    async with _template_session(
        migrate.dsn, tpl_db=tpl_db, bound_secs=operation_timeout_secs
    ) as migrate_conn:
        await _require_migrate_identity(migrate_conn, migrate.role)
        await _populate(migrate_conn)


async def _require_migrate_identity(conn: asyncpg.Connection, migrate_role: str) -> None:
    """Fail the build when the migration session uses another effective role.

    The role name is compared against the server's ``current_user``, never
    interpolated into SQL, so any PostgreSQL role name is valid - and neither
    the expected nor the observed role is echoed, because the expected value
    may have been decoded from the DSN's userinfo.
    """
    current_user = await conn.fetchval("SELECT current_user")
    if current_user != migrate_role:
        raise ValueError(
            "migrate_dsn is running as a different effective role than the template's migrations "
            "are configured to run as: the template's objects would be owned by a role "
            "its name does not claim"
        )


async def _require_sealed_template(
    admin_conn: asyncpg.Connection, template_db: str, *, what: str
) -> None:
    """Refuse a build or clone whose source database is not a sealed template."""
    state = await admin_conn.fetchrow(
        "SELECT datistemplate, datallowconn FROM pg_database WHERE datname = $1", template_db
    )
    if state is None:
        raise ValueError(
            f"{what} {template_db!r} does not exist on this cluster: only an existing "
            "sealed template can be used as a source"
        )
    if not bool(state["datistemplate"]) or bool(state["datallowconn"]):
        raise ValueError(
            f"{what} {template_db!r} is not a sealed template "
            "(IS_TEMPLATE = true, ALLOW_CONNECTIONS = false): an unsealed or ordinary "
            "database may be a crashed partial build and cannot be a reproducible source"
        )


async def _require_no_actor_seed_conflicts(
    tpl_conn: asyncpg.Connection,
    *,
    schema: str,
    actor_seeds: _ActorSeeds,
) -> None:
    """Refuse seeding an actor whose existing row differs in any persisted column.

    Chaining onto a base template can leave pre-existing ``actor_config`` rows
    whose actor name matches a requested seed. ``_insert_actor_config`` uses
    ``ON CONFLICT (actor) DO NOTHING``, so a base row that disagrees with the
    seed would silently win over the row this template's fingerprint claims.

    Every persisted column is compared: metadata as parsed JSON (key order is
    not a difference, and a JSON boolean stays distinct from a number),
    intervals as exact ``timedelta`` values, and floats exactly (both sides
    are the same ``float8`` value, so an epsilon would only hide a real
    difference). A key-reordered or ``UNSET``-equivalent declaration passes
    while a real difference fails closed naming the actor and the columns.
    """
    requested = {row.actor: row for row in actor_seeds}
    existing = await tpl_conn.fetch(
        # Why the interpolation: schema cannot be a bound parameter and was
        # validated by require_schema(schema) at the public boundary.
        f'SELECT {testing_pg._ACTOR_SEED_COLUMN_LIST} FROM "{schema}".actor_config '  # noqa: S608
        "WHERE actor = ANY($1::text[])",
        list(requested),
    )
    conflicts: list[str] = []
    for record in existing:
        stored = testing_pg._ActorSeedRow.from_record(record)
        conflict = testing_pg._describe_actor_seed_conflict(stored, requested[stored.actor])
        if conflict:
            conflicts.append(f"{stored.actor!r} ({conflict})")
    if conflicts:
        raise ValueError(
            f"cannot seed actor_config in schema {schema!r}: existing row(s) differ from "
            f"the requested seed: {'; '.join(sorted(conflicts))}"
        )


async def _require_no_post_migrations_in_base(
    tpl_conn: asyncpg.Connection, *, schema: str, base_template: str
) -> None:
    """Refuse a ``pre`` build whose custom base already carries post migrations.

    A ``pre`` template advertises the rolling-deploy state: pre migrations
    applied, post migrations not yet. Cloning a base that already recorded
    post migrations would ship a ``pre`` template whose contents contradict
    its name, so refuse before anything is applied to it.
    """
    ledger_exists = await tpl_conn.fetchval(
        """
        SELECT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = 'schema_migrations'
        )
        """,
        schema,
    )
    if not ledger_exists:
        return
    post_applied = await tpl_conn.fetchval(
        # Why the interpolation: the schema identifier cannot be a bound
        # parameter, and require_schema has already narrowed it.
        f'SELECT EXISTS (SELECT 1 FROM "{schema}".schema_migrations WHERE version LIKE $1)',  # noqa: S608
        "%:post",
    )
    if post_applied:
        raise ValueError(
            f"phase='pre' cannot be built on base_template {base_template!r}: its "
            f"{schema!r}.schema_migrations ledger already records post-phase migrations, "
            "so the resulting template would contain migrations a pre-phase template "
            "must not have. Build the pre template from template0, or chain a "
            "phase='post' template onto that base instead."
        )


async def _create_clone(
    admin_conn: asyncpg.Connection,
    *,
    db_name: str,
    tpl_db: str,
    clone_attempts: int,
    host: str,
    owner: str | None = None,
) -> None:
    # Why a function-level import: this module must import without the driver.
    from asyncpg.exceptions import ObjectInUseError

    owner_clause = f' OWNER "{owner}"' if owner is not None else ""
    for attempt in range(1, clone_attempts + 1):
        try:
            await admin_conn.execute(
                f'CREATE DATABASE "{db_name}" WITH TEMPLATE "{tpl_db}"{owner_clause}'
            )
            return
        except ObjectInUseError as exc:
            if attempt >= clone_attempts:
                raise
            delay = _clone_retry_delay(attempt)
            logger.warning(
                "template-clone-retry",
                database=db_name,
                template=tpl_db,
                attempt=attempt,
                attempts=clone_attempts,
                delay_secs=round(delay, 3),
                host=host,
                error=str(exc),
            )
            await asyncio.sleep(delay)


def _clone_retry_delay(attempt: int) -> float:
    """Jittered exponential backoff for one clone retry attempt."""
    # Cap the exponent before multiplying: clone_attempts has no upper bound,
    # and an enormous shift overflows before the delay cap can apply.
    max_exponent = math.ceil(math.log2(_CLONE_RETRY_MAX_DELAY_SECS / _CLONE_RETRY_BASE_DELAY_SECS))
    exponential = min(
        _CLONE_RETRY_MAX_DELAY_SECS,
        _CLONE_RETRY_BASE_DELAY_SECS * 2 ** min(attempt - 1, max_exponent),
    )
    return exponential * random.uniform(0.5, 1.0)  # noqa: S311  # Why: retry jitter, not a security-sensitive random value.


async def _drop_setup_failed_clone(
    admin_dsn: str,
    db_name: str,
    *,
    template_prefix: str,
    operation_timeout_secs: float,
    host: str,
) -> None:
    """Drop a clone whose post-clone setup failed, without masking that failure.

    A fresh bounded connection is used on purpose: the caller's ``admin_conn``
    may be aborted or broken by the very failure being handled, and teardown
    must not depend on it. An ordinary cleanup failure or the helper's own
    timeout is reported by type only and swallowed - the caller's primary
    exception is what it must see - and the fields name only non-sensitive
    values. External cancellation and process-control signals during cleanup
    are control flow rather than cleanup faults, so they propagate and
    replace that earlier exception.
    """
    cleanup_timeout = min(_SETUP_CLEANUP_TIMEOUT_SECS, operation_timeout_secs)
    try:
        async with asyncio.timeout(cleanup_timeout):
            await drop_scratch_db(
                admin_dsn,
                db_name,
                protected_prefixes=(template_prefix,),
                operation_timeout_secs=cleanup_timeout,
            )
    except Exception as exc:
        logger.warning(
            "scratch-db-setup-cleanup-failed",
            database=db_name,
            host=host,
            error_type=type(exc).__name__,
        )


async def _discard_template(
    admin_conn: asyncpg.Connection,
    tpl_db: str,
    *,
    restore_seal: bool = False,
    host: str = "",
    drop_diagnostics: contextlib.AbstractAsyncContextManager[None] | None = None,
) -> bool:
    """Remove a template or an incomplete build; report whether it existed.

    With ``restore_seal``, a *sealed* database (``IS_TEMPLATE`` with
    connections disallowed) whose drop statement fails is re-sealed best
    effort: the unseal and the drop cannot run in one transaction (PostgreSQL
    forbids ``DROP DATABASE`` inside a transaction block), so without the
    restore a failed explicit drop would leave an intact template looking
    like a crashed partial build to the next :func:`ensure_migrated_template_db`.
    A database that was never sealed stays disposable: it is a partial build,
    and re-marking it as a template would lie about its completeness.
    """
    state = await admin_conn.fetchrow(
        "SELECT datistemplate, datallowconn FROM pg_database WHERE datname = $1", tpl_db
    )
    if state is None:
        return False
    was_sealed = bool(state["datistemplate"]) and not bool(state["datallowconn"])
    if bool(state["datistemplate"]):
        await admin_conn.execute(f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = false')
    # Why inside the discard: state inspection and unsealing can time out too,
    # but only a DROP failure is evidence that sessions hold the database.
    async with drop_diagnostics or contextlib.nullcontext():
        try:
            await admin_conn.execute(f'DROP DATABASE IF EXISTS "{tpl_db}" WITH (FORCE)')
        except BaseException:
            if restore_seal and was_sealed:
                # Why the suppress: a cancellation raised during the restore must
                # not replace the drop failure the caller needs to see.
                with contextlib.suppress(BaseException):
                    await _restore_seal(admin_conn, tpl_db, host=host)
            raise
    return True


async def _restore_seal(admin_conn: asyncpg.Connection, tpl_db: str, *, host: str) -> None:
    """Re-mark a sealed template whose drop failed; log, never raise."""
    try:
        await admin_conn.execute(f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true')
    except Exception as exc:
        # The drop failure is what the caller must see, so a restore failure
        # is reported rather than raised - and ties this drop to the
        # template-db-incomplete-replaced rebuild it can cause later.
        logger.warning(
            "template-seal-restore-failed",
            template=tpl_db,
            host=host,
            error=repr(exc),
        )


# ── Advisory lock, connections, and cleanup ──────────────────────────────


def _template_lock_keys(tpl_db: str) -> tuple[int, int]:
    """Derive the signed 32-bit two-key advisory lock pair for a template."""
    digest = hashlib.sha256(f"{_TEMPLATE_LOCK_NAMESPACE}:{tpl_db}".encode()).digest()
    return (
        int.from_bytes(digest[:4], "big", signed=True),
        int.from_bytes(digest[4:8], "big", signed=True),
    )


async def _acquire_template_lock(
    conn: asyncpg.Connection,
    tpl_db: str,
    *,
    lock_timeout_secs: float,
    operation_timeout_secs: float,
    host: str,
) -> None:
    namespace_key, name_key = _template_lock_keys(tpl_db)
    # Why: the admin connection's command timeout is the operation bound, which
    # may be no larger than the lock bound; a server-side statement timeout
    # while queued for the lock means the same thing to the caller.
    from asyncpg.exceptions import QueryCanceledError

    try:
        await asyncio.wait_for(
            conn.execute("SELECT pg_advisory_lock($1, $2)", namespace_key, name_key),
            timeout=lock_timeout_secs,
        )
    except (TimeoutError, QueryCanceledError):
        effective_timeout = min(lock_timeout_secs, operation_timeout_secs)
        logger.warning(
            "template-lock-timeout",
            template=tpl_db,
            host=host,
            lock_timeout_secs=lock_timeout_secs,
            operation_timeout_secs=operation_timeout_secs,
        )
        raise TimeoutError(
            f"timed out after {effective_timeout:g}s waiting for the template "
            f"build lock on {tpl_db!r}"
        ) from None


async def _release_template_lock(
    conn: asyncpg.Connection,
    tpl_db: str,
    *,
    host: str,
    primary_error: BaseException | None,
) -> None:
    namespace_key, name_key = _template_lock_keys(tpl_db)

    async def _unlock() -> None:
        try:
            await asyncio.wait_for(
                conn.execute("SELECT pg_advisory_unlock($1, $2)", namespace_key, name_key),
                timeout=_UNLOCK_TIMEOUT_SECS,
            )
        except Exception as exc:
            # The session close below releases the lock regardless; report
            # rather than mask whatever brought us here.
            logger.warning(
                "template-lock-release-failed",
                template=tpl_db,
                host=host,
                error=repr(exc),
            )

    if primary_error is None:
        await _unlock()
        return
    # Why: when a build already failed, a cancellation raised by cleanup must
    # not replace the failure the caller needs to see.
    with contextlib.suppress(BaseException):
        await _unlock()


async def _close_connection(
    conn: asyncpg.Connection,
    *,
    label: str,
    primary_error: BaseException | None,
) -> None:
    try:
        await close_conn_bounded(conn, label, CLOSE_TIMEOUT_SECS)
    except BaseException:
        # Why: cancellation can interrupt the close itself. Synchronous
        # termination still releases the session and its advisory locks.
        conn.terminate()
        if primary_error is None:
            raise


async def _connect(dsn: str, *, database: str | None, bound_secs: float) -> asyncpg.Connection:
    # Why: a function-level import keeps the driver out of this module's
    # import until a database is actually touched.
    import asyncpg

    return await asyncpg.connect(
        dsn, database=database, timeout=bound_secs, command_timeout=bound_secs
    )


@contextlib.asynccontextmanager
async def _template_session(
    dsn: str, *, tpl_db: str, bound_secs: float
) -> AsyncGenerator[asyncpg.Connection, None]:
    """Open one bounded session to ``tpl_db`` and close it on every exit.

    A build opens up to two of these (the admin pre-migrate session and the
    migration session), so the close-with-primary-error rule lives here once
    rather than at every site.
    """
    conn = await _connect(dsn, database=tpl_db, bound_secs=bound_secs)
    exit_error: BaseException | None = None
    try:
        yield conn
    except BaseException as exc:
        exit_error = exc
        raise
    finally:
        await _close_connection(conn, label=tpl_db, primary_error=exit_error)


# ── Validation helpers ───────────────────────────────────────────────────


def _require_fingerprinted_hooks(
    extra_setup: object,
    pre_migrate_setup: object,
    extra_fingerprint: str,
) -> None:
    """Refuse a template-changing hook that has no fingerprint input."""
    if (extra_setup is not None or pre_migrate_setup is not None) and not (
        extra_fingerprint.strip()
    ):
        raise ValueError(
            "extra_setup and pre_migrate_setup change the template's contents, so "
            "each requires a non-empty extra_fingerprint describing those changes; "
            "otherwise two different setups share one template name"
        )


def _require_owner(owner: object, *, what: str) -> str | None:
    """Validate an optional database owner, which is interpolated into ``OWNER`` DDL."""
    if owner is None:
        return None
    if not isinstance(owner, str):
        raise TypeError(f"{what} must be a PostgreSQL role name, got {type(owner).__name__}")
    return _require_pg_identifier(owner, what=what)


def _require_migrate_role_value(migrate_role: object) -> str:
    """Narrow an explicitly configured migration role name.

    ``migrate_role`` is hashed into the fingerprint and compared against
    ``SELECT current_user``, never interpolated into SQL, so it is only
    rejected when it cannot name a PostgreSQL role at all rather than held to
    the unquoted-identifier rule.
    """
    if not isinstance(migrate_role, str):
        raise TypeError(
            f"migrate_role must be a PostgreSQL role name, got {type(migrate_role).__name__}"
        )
    if not migrate_role.strip():
        raise ValueError("migrate_role must be a non-empty PostgreSQL role name")
    return migrate_role


def _resolve_migrate_identity(
    migrate_dsn: str | None, migrate_role: str | None
) -> _MigrateIdentity | None:
    """Resolve the migration connection and its required effective role.

    Explicit ``migrate_role`` wins; otherwise the role is the DSN's decoded
    URI username. Both the DSN and the role are validated before any
    connection, and no DSN, password, or decoded userinfo is ever echoed.
    """
    if migrate_dsn is None:
        if migrate_role is not None:
            _require_migrate_role_value(migrate_role)
            raise ValueError(
                "migrate_role requires migrate_dsn: the role a template's migrations run "
                "as is only asserted when a separate migration connection is configured"
            )
        return None
    parts = _split_uri_dsn(migrate_dsn, what="migrate_dsn")
    if migrate_role is not None:
        return _MigrateIdentity(dsn=migrate_dsn, role=_require_migrate_role_value(migrate_role))
    if parts.username is None:
        raise ValueError(
            "migrate_dsn requires migrate_role or a username in its URI: without one "
            "the role the template's migrations run as is unknown"
        )
    try:
        role = unquote(parts.username, errors="strict")
    except UnicodeDecodeError:
        raise ValueError(
            "migrate_dsn's URI username is not valid percent-encoded UTF-8, so it cannot "
            "name the role the template's migrations run as"
        ) from None
    if not role.strip():
        raise ValueError(
            "migrate_dsn's URI username is empty: migrate_role must name the role the "
            "template's migrations run as"
        )
    return _MigrateIdentity(dsn=migrate_dsn, role=role)


def _require_pg_identifier(value: str, *, what: str) -> str:
    """Validate a PostgreSQL identifier's syntax and identifier byte limit."""
    if not _IDENT_RE.match(value):
        raise ValueError(
            f"{what} must be a PostgreSQL identifier ([A-Za-z_][A-Za-z0-9_]*), got {value!r}"
        )
    byte_length = len(value.encode("utf-8"))
    if byte_length > PG_MAX_IDENTIFIER_BYTES:
        raise ValueError(
            f"{what} must be at most {PG_MAX_IDENTIFIER_BYTES} bytes, got {byte_length}: {value!r}"
        )
    return value


def _protected_template_prefixes(*caller_prefixes: str) -> tuple[str, ...]:
    """The always-protected template prefixes plus the caller's, deduplicated.

    ``DEFAULT_TEMPLATE_PREFIX`` (the persistent ``tq_tpl_`` namespace) is
    always first and never removable: a database there must be protected
    regardless of the caller's own prefixes, so custom prefixes extend the
    set rather than replace it.
    """
    return tuple(dict.fromkeys((DEFAULT_TEMPLATE_PREFIX, *caller_prefixes)))


def _require_clone_template_db(template_db: object, *, db_name: str) -> str:
    """Narrow the sealed template :func:`clone_scratch_db` may clone from."""
    if not isinstance(template_db, str):
        raise TypeError(
            f"template_db must be a PostgreSQL database name, got {type(template_db).__name__}"
        )
    name = _require_pg_identifier(template_db, what="template_db")
    if name in _BUILTIN_DATABASES:
        raise ValueError(
            f"template_db must be an existing sealed template, not the built-in database {name!r}"
        )
    if name == db_name:
        raise ValueError(f"template_db must not be the scratch database itself: both are {name!r}")
    return name


def _require_scratch_db_name(
    db_name: str,
    *,
    template_prefix: str | None = None,
) -> str:
    _require_pg_identifier(db_name, what="db_name")
    if db_name in _BUILTIN_DATABASES:
        raise ValueError(f"db_name must not be a built-in PostgreSQL database: {db_name!r}")
    if template_prefix is not None:
        # Why DEFAULT_TEMPLATE_PREFIX too: a scratch database minted in the
        # persistent tq_tpl_ namespace could never be dropped by
        # drop_scratch_db, which always protects that prefix.
        protected = _protected_template_prefixes(template_prefix)
        if db_name.startswith(protected):
            raise ValueError(
                f"db_name must not start with a protected template prefix "
                f"(one of {protected!r}): {db_name!r}"
            )
    return db_name


def _require_phase(phase: object) -> Phase | None:
    """Narrow a caller-supplied migration phase, or refuse it before connecting."""
    if phase is None:
        return None
    if not isinstance(phase, str):
        raise TypeError(f"phase must be None, 'pre', or 'post', got {type(phase).__name__}")
    if phase not in _PHASES:
        raise ValueError(f"phase must be None, 'pre', or 'post', got {phase!r}")
    # Why cast: the membership check above is the runtime proof that ``str``
    # cannot express, so this is a validated boundary, not a silenced checker.
    return cast("Phase", phase)


def _require_base_template(base_template: object, *, phase: Phase | None) -> str:
    """Narrow a caller-supplied base database name, or refuse it before connecting."""
    if not isinstance(base_template, str):
        raise TypeError(
            f"base_template must be a PostgreSQL database name, got {type(base_template).__name__}"
        )
    name = _require_pg_identifier(base_template, what="base_template")
    if name in _FORBIDDEN_BASE_TEMPLATES:
        raise ValueError(
            f"base_template must be 'template0' or an existing sealed template, not the "
            f"built-in {name!r}"
        )
    if phase == "post" and name == _BASE_TEMPLATE:
        raise ValueError(
            "phase='post' requires a base_template that already carries the pre-phase "
            "migrations: a post migration may only run once its same-version pre "
            "counterpart has, so building a post-only template from template0 would "
            "apply migrations the base never prepared for"
        )
    return name


def _require_positive_seconds(value: float, *, what: str) -> float:
    # Why numbers.Real: callers reach this boundary dynamically, and bool is
    # an int subclass whose True == 1 would otherwise become a one-second bound.
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        raise ValueError(f"{what} must be a positive number of seconds, got {value!r}")
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"{what} must be a finite positive number of seconds, got {value!r}")
    return seconds


def _require_clone_attempts(value: int) -> int:
    # Why numbers.Integral: same dynamic-boundary reasoning as the timeout check;
    # bool is an int subclass and must not be read as one attempt.
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(f"clone_attempts must be an integer >= 1, got {value!r}")
    attempts = int(value)
    if attempts < 1:
        raise ValueError(f"clone_attempts must be an integer >= 1, got {value!r}")
    return attempts


def _hostspec_address(entry: str) -> str:
    """The percent-decoded host of one entry in a URI authority host list."""
    if entry.startswith("["):
        # Bracketed IPv6 keeps its colons; ']' ends the address.
        return unquote(entry[1:].partition("]")[0])
    return unquote(entry.partition(":")[0])


def _hostspec_addresses(netloc: str) -> list[str]:
    """Return the address asyncpg would dial for every host in *netloc*.

    Mirrors asyncpg's parsing of a URI authority: the userinfo is split off at
    the first ``@``, the remainder is a comma-separated host list, and each
    entry is either a bracketed IPv6 address or ``host[:port]``.  Addresses are
    percent-decoded, as asyncpg decodes them before dialling.  This is a
    separate parser from :func:`taskq.aws._parse_hostspec` by design: the AWS
    signer reads the first host exactly as written, and defaults rather than
    rejects, while this one must classify what the driver will actually dial.
    """
    _, separator, hostspec = netloc.partition("@")
    if not separator:
        hostspec = netloc
    return [_hostspec_address(entry) for entry in hostspec.split(",")]


def _dsn_requirement(what: str) -> str:
    return (
        f"{what} must be a PostgreSQL URI "
        "(postgresql://[user[:password]@]host[:port]/database) pointing at a "
        "direct connection rather than a transaction-mode pooler"
    )


def _split_uri_dsn(dsn: str, *, what: str = "admin_dsn") -> SplitResult:
    """Parse a PostgreSQL URI DSN, rejecting anything else without echoing it."""
    requirement = _dsn_requirement(what)
    try:
        parts = urlsplit(dsn)
        parse_qs(parts.query, strict_parsing=True)
        # Classify every host in the authority, not just the first: asyncpg
        # dials each fallback, and any of them may be a Unix-socket path that
        # reached us percent-encoded.
        addresses = _hostspec_addresses(parts.netloc)
        # Why: urlsplit validates a port only when the property is read. Check
        # every fallback host so a malformed port fails before any connection.
        for entry in parts.netloc.rpartition("@")[2].split(","):
            _ = urlsplit(f"//{entry}").port
    except ValueError:
        # Why from None: URI and strict query parse errors can quote the input,
        # and either may carry a password.
        raise ValueError(requirement) from None
    if (
        parts.scheme not in _ALLOWED_DSN_SCHEMES
        or not parts.netloc
        or any(not address or address.startswith("/") for address in addresses)
    ):
        raise ValueError(requirement)
    return parts


def _replace_database_in_dsn(dsn: str, db_name: str) -> str:
    """Return *dsn* with its database replaced, preserving every other part.

    Host (including multi-host lists), port, credentials, query parameters,
    and fragment are carried through unchanged.
    """
    parts = _split_uri_dsn(dsn)
    return urlunsplit(parts._replace(path=f"/{db_name}"))

"""Fingerprinted PostgreSQL template databases for real-PostgreSQL test suites.

A template database is built once from the pristine ``template0``, migrated
with the bundled TaskQ migrations, optionally seeded and extended by the
caller, and then *sealed* (``IS_TEMPLATE = true``, ``ALLOW_CONNECTIONS =
false``). Sealing is the commit point: a template with that state is
complete, and every clone made from it is complete with it. Per-test scratch
databases are cloned with ``CREATE DATABASE ... TEMPLATE``, which on
PostgreSQL 15+ uses ``STRATEGY = WAL_LOG`` and therefore avoids the
``FILE_COPY`` double checkpoint.

The template's name is derived from a SHA-256 fingerprint of the inputs that
determine its contents (migration set and rendered checksums, schema name,
seeded actor set, caller-supplied ``extra_fingerprint``). A changed input
produces a different name, so an existing template can never serve stale
contents. Across runs and processes the same inputs derive the same name,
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
  state (roles, tablespaces) is shared; per-database settings must be
  re-applied by the clone's consumer.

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
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Final
from urllib.parse import SplitResult, parse_qs, unquote, urlsplit, urlunsplit

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._dsn import dsn_host
from taskq._json import dumps
from taskq.constants import (
    _IDENT_RE,
    PG_MAX_IDENTIFIER_BYTES,
    require_schema,
)
from taskq.obs import get_logger
from taskq.testing import pg as testing_pg

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "DEFAULT_TEMPLATE_PREFIX",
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

_BASE_TEMPLATE: Final[str] = "template0"
"""Templates are built from the pristine base, never from site-mutable
``template1``."""

_TEMPLATE_NAME_DIGEST_CHARS: Final[int] = 32
"""128 bits of the SHA-256 digest: collision-resistant for any realistic
number of templates, and leaves room for a 31-byte prefix."""

_TEMPLATE_LOCK_NAMESPACE: Final[str] = "taskq:testing:template"
"""Fixed lock namespace; with the template name it derives the advisory lock
key pair."""

_UNLOCK_TIMEOUT_SECS: Final[float] = 5.0
"""Bound on the advisory unlock. A session-level lock is also released by
closing the connection, so this wait is only a courtesy."""

_CLONE_RETRY_BASE_DELAY_SECS: Final[float] = 0.1
_CLONE_RETRY_MAX_DELAY_SECS: Final[float] = 2.0

_BUILTIN_DATABASES: Final[frozenset[str]] = frozenset({"postgres", "template0", "template1"})

_DSN_REQUIREMENT: Final[str] = (
    "admin_dsn must be a PostgreSQL URI "
    "(postgresql://[user[:password]@]host[:port]/database) pointing at a "
    "direct connection rather than a transaction-mode pooler"
)

_ALLOWED_DSN_SCHEMES: Final[frozenset[str]] = frozenset({"postgres", "postgresql"})


# ── Fingerprint and name derivation ──────────────────────────────────────


def migration_fingerprint(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    extra_fingerprint: str = "",
) -> str:
    """Return the hex SHA-256 fingerprint of a template's contents.

    The fingerprint covers the migration set (each migration's ledger key,
    filename and rendered checksum), the schema name, the seeded default
    actors when requested, and the caller's ``extra_fingerprint``. It never
    contains a DSN, a credential, or invocation-specific randomness.
    """
    require_schema(schema)
    # Why: imported here rather than at module level so importing this module
    # does not pull in the migration runner (and its driver) until needed.
    from taskq.migrate import discover

    payload = {
        "format_version": _FINGERPRINT_FORMAT_VERSION,
        "base_template": _BASE_TEMPLATE,
        "schema": schema,
        "migrations": [[m.key, m.filename, m.checksum(schema)] for m in discover()],
        # Read through the module so a changed DEFAULT_ACTORS invalidates the
        # fingerprint on the next call (and a test can pin that contract).
        "default_actors": list(testing_pg.DEFAULT_ACTORS) if seed_default_actors else None,
        "extra_fingerprint": extra_fingerprint,
    }
    return hashlib.sha256(dumps(payload, sort_keys=True)).hexdigest()


def template_db_name(
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_fingerprint: str = "",
) -> str:
    """Return the database name for the template of these inputs.

    Raises :class:`ValueError` when the prefix is not a PostgreSQL identifier
    or the resulting name exceeds PostgreSQL's 63-byte identifier limit. An
    over-long name is rejected loudly rather than truncated: truncation would
    let two inputs silently share one template.
    """
    _require_pg_identifier(prefix, what="prefix")
    digest = migration_fingerprint(
        schema=schema,
        seed_default_actors=seed_default_actors,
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
    prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    extra_fingerprint: str = "",
    lock_timeout_secs: float = 120.0,
    operation_timeout_secs: float = 120.0,
) -> str:
    """Return the name of the sealed, migrated template for these inputs.

    Builds the template from ``template0`` when it is absent or was left
    incomplete by a crashed build, then seals it. The build is serialised by
    a two-key session advisory lock, so concurrent callers converge on one
    template. ``extra_setup`` may extend the template (an extension, an extra
    table); because its effect is fingerprinted by name, it requires an
    explicit ``extra_fingerprint``. The lock wait is bounded by
    ``lock_timeout_secs`` and every connection and statement by
    ``operation_timeout_secs``.
    """
    if extra_setup is not None and not extra_fingerprint.strip():
        raise ValueError(
            "extra_setup changes the template's contents, so it requires a "
            "non-empty extra_fingerprint describing those changes; otherwise two "
            "different setups share one template name"
        )
    lock_timeout = _require_positive_seconds(lock_timeout_secs, what="lock_timeout_secs")
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    _split_uri_dsn(admin_dsn)
    tpl_db = template_db_name(
        schema=schema,
        seed_default_actors=seed_default_actors,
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
        if state is not None:
            await _discard_template(admin_conn, tpl_db)
        try:
            await _build_template(
                admin_conn,
                tpl_db,
                admin_dsn=admin_dsn,
                schema=schema,
                seed_default_actors=seed_default_actors,
                extra_setup=extra_setup,
                operation_timeout_secs=operation_timeout,
            )
        except BaseException:
            # Best-effort cleanup: the build failure is what the caller must
            # see, and the next call replaces a partial database anyway.
            with contextlib.suppress(BaseException):
                await _discard_template(admin_conn, tpl_db)
            raise
        if state is not None:
            logger.warning("template-db-incomplete-replaced", template=tpl_db, host=host)
        logger.info("template-db-created", template=tpl_db, schema=schema, host=host)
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


async def create_migrated_scratch_db(
    admin_dsn: str,
    db_name: str,
    *,
    schema: str = "taskq",
    seed_default_actors: bool = False,
    template_prefix: str = DEFAULT_TEMPLATE_PREFIX,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None = None,
    extra_fingerprint: str = "",
    clone_attempts: int = 8,
    lock_timeout_secs: float = 120.0,
    operation_timeout_secs: float = 120.0,
) -> str:
    """Clone the migrated template into ``db_name`` and return its DSN.

    Fails closed: an existing ``db_name`` is never dropped or reused, so a
    stale target surfaces as PostgreSQL's duplicate-database error. The
    template must be sealed before the clone is attempted (this function
    ensures it), which is what guarantees a clone is never partial. The lock
    wait for the template build is bounded by ``lock_timeout_secs`` and every
    connection and statement by ``operation_timeout_secs``.

    Concurrent clones are retried only on SQLSTATE 55006
    (``object_in_use``, the template has an open session), with bounded
    jittered exponential backoff. Foreign sessions are never terminated.
    """
    _require_pg_identifier(template_prefix, what="template_prefix")
    _require_scratch_db_name(db_name, template_prefix=template_prefix)
    attempts = _require_clone_attempts(clone_attempts)
    lock_timeout = _require_positive_seconds(lock_timeout_secs, what="lock_timeout_secs")
    operation_timeout = _require_positive_seconds(
        operation_timeout_secs, what="operation_timeout_secs"
    )
    scratch_dsn = _replace_database_in_dsn(admin_dsn, db_name)
    tpl_db = await ensure_migrated_template_db(
        admin_dsn,
        schema=schema,
        seed_default_actors=seed_default_actors,
        prefix=template_prefix,
        extra_setup=extra_setup,
        extra_fingerprint=extra_fingerprint,
        lock_timeout_secs=lock_timeout,
        operation_timeout_secs=operation_timeout,
    )
    host = dsn_host(admin_dsn)
    admin_conn = await _connect(admin_dsn, database=None, bound_secs=operation_timeout)
    primary_error: BaseException | None = None
    try:
        await _create_clone(
            admin_conn,
            db_name=db_name,
            tpl_db=tpl_db,
            clone_attempts=attempts,
            host=host,
        )
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        await _close_connection(admin_conn, label=db_name, primary_error=primary_error)
    return scratch_dsn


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
    crashed partial build.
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
        if await _discard_template(admin_conn, tpl_db, restore_seal=True, host=host):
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


# ── Build and clone internals ────────────────────────────────────────────


async def _build_template(
    admin_conn: asyncpg.Connection,
    tpl_db: str,
    *,
    admin_dsn: str,
    schema: str,
    seed_default_actors: bool,
    extra_setup: Callable[[asyncpg.Connection, str], Awaitable[None]] | None,
    operation_timeout_secs: float,
) -> None:
    await admin_conn.execute(f'CREATE DATABASE "{tpl_db}" WITH TEMPLATE template0')
    tpl_conn = await _connect(admin_dsn, database=tpl_db, bound_secs=operation_timeout_secs)
    conn_error: BaseException | None = None
    try:
        from taskq.migrate import apply_pending

        await apply_pending(tpl_conn, schema=schema)
        if seed_default_actors:
            await testing_pg.seed_actors(tpl_conn, schema=schema)
        if extra_setup is not None:
            await extra_setup(tpl_conn, schema)
    except BaseException as exc:
        conn_error = exc
        raise
    finally:
        await _close_connection(tpl_conn, label=tpl_db, primary_error=conn_error)
    await admin_conn.execute(
        f'ALTER DATABASE "{tpl_db}" WITH IS_TEMPLATE = true ALLOW_CONNECTIONS = false'
    )


async def _create_clone(
    admin_conn: asyncpg.Connection,
    *,
    db_name: str,
    tpl_db: str,
    clone_attempts: int,
    host: str,
) -> None:
    # Why a function-level import: this module must import without the driver.
    from asyncpg.exceptions import ObjectInUseError

    for attempt in range(1, clone_attempts + 1):
        try:
            await admin_conn.execute(f'CREATE DATABASE "{db_name}" WITH TEMPLATE "{tpl_db}"')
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


async def _discard_template(
    admin_conn: asyncpg.Connection,
    tpl_db: str,
    *,
    restore_seal: bool = False,
    host: str = "",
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


# ── Validation helpers ───────────────────────────────────────────────────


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


def _split_uri_dsn(dsn: str) -> SplitResult:
    """Parse a PostgreSQL URI DSN, rejecting anything else without echoing it."""
    try:
        parts = urlsplit(dsn)
        parse_qs(parts.query, strict_parsing=True)
        # Classify every host in the authority, not just the first: asyncpg
        # dials each fallback, and any of them may be a Unix-socket path that
        # reached us percent-encoded.
        addresses = _hostspec_addresses(parts.netloc)
    except ValueError:
        # Why from None: URI and strict query parse errors can quote the input,
        # and either may carry a password.
        raise ValueError(_DSN_REQUIREMENT) from None
    if (
        parts.scheme not in _ALLOWED_DSN_SCHEMES
        or not parts.netloc
        or any(not address or address.startswith("/") for address in addresses)
    ):
        raise ValueError(_DSN_REQUIREMENT)
    return parts


def _replace_database_in_dsn(dsn: str, db_name: str) -> str:
    """Return *dsn* with its database replaced, preserving every other part.

    Host (including multi-host lists), port, credentials, query parameters,
    and fragment are carried through unchanged.
    """
    parts = _split_uri_dsn(dsn)
    return urlunsplit(parts._replace(path=f"/{db_name}"))

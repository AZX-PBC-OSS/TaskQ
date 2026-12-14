"""Migration runner.

Forward-only by design. The runner:

1. Discovers ``*.sql`` files under :mod:`taskq.migrations` ordered by version
   with ``pre`` before ``post``; the naming convention is
   ``{ver}_{nn}_{pre|post}_{description}.sql``.
2. Substitutes the ``{schema}`` placeholder with the configured schema name.
3. Applies migrations not already recorded in ``{schema}.schema_migrations``,
   recording a SHA-256 checksum of the rendered SQL after each successful apply.

There is no ``down`` operation. To revert, restore from a database backup.

Published variants
------------------

An applied migration's ledger checksum must match the bundled file or the
runner refuses (checksum drift, fail-closed). The one exception: a file
whose bytes were amended after first shipping may exist in more than one
*published* version, and databases that applied the earlier bytes keep
that checksum forever. The ``_variants/`` directory inside
:mod:`taskq.migrations` carries the published history (one file per
vintage, named for the commit that published it); the drift check accepts
a ledger checksum matching the current file or any bundled variant, each
rendered with the checking database's own schema. A checksum nothing
bundled produced is still drift. Variants are code: reviewed, bundled,
versioned — adding one is a PR, never a runtime knob.

Non-transactional migrations
----------------------------

By default each migration file runs inside its own transaction, so a failure
rolls the whole file back. Postgres forbids some statements inside a
transaction block, ``CREATE INDEX CONCURRENTLY``, ``DROP INDEX
CONCURRENTLY``, several ``ALTER TYPE``/``VACUUM`` forms, which makes them
inexpressible under the default wrapper. A migration can opt out by placing
the header directive ``-- taskq:no-transaction`` in its leading comment
block (``--`` line comments only, before the first SQL token); the runner
then executes the file statement by statement with no wrapping transaction
(Alembic's autocommit-block semantics). Two rules keep that safe:

* The migration **must be idempotent and re-runnable**, nothing rolls back,
  so a mid-file failure leaves earlier statements in place and the migration
  is re-executed on the next run. The ledger records completion only after
  every statement succeeds.
* An interrupted ``CREATE INDEX CONCURRENTLY`` leaves an ``INVALID`` index
  behind; preflight recovery is name-keyed on ``"{schema}".<index_name>``:
  the runner inspects ``pg_class`` / ``pg_index`` before running a concurrent
  index build, refuses name collisions with non-index relations or indexes on
  a different table, preserves any already-valid index with that name on the
  target table untouched for single-statement ``CREATE INDEX CONCURRENTLY IF
  NOT EXISTS`` migrations (changing an existing index definition requires a
  new index name or separate migrations), drops any ``INVALID`` debris with
  that name on the target table first, and verifies
  ``indisvalid AND indisready AND indislive`` atomically before recording
  completion in ``schema_migrations``. New migrations should therefore be a
  single statement::

      -- taskq:no-transaction
      CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_foo_idx
          ON "{schema}".jobs (foo);

  If the target table may be a TimescaleDB hypertable or native partitioned
  table (which reject ``CONCURRENTLY``), opt into the blocking fallback
  explicitly with ``-- taskq:hypertable-fallback=blocking`` in the leading
  comment block.

Transaction-control statements (``BEGIN``/``COMMIT``/``ROLLBACK``/...) and
malformed concurrent index definitions (unnamed, missing ``IF NOT EXISTS``,
``ONLY``, wrong schema, or multiple concurrent creates in one file) are
rejected before any statement executes. Statement splitting assumes
``standard_conforming_strings=on`` (the Postgres default since 9.1).

The ledger column ``schema_migrations.use_transaction`` records each
migration file's declared mode (``false`` = declared ``-- taskq:no-transaction``)
so operators can see which migrations were authored for online execution; a
downgraded hypertable or partitioned-table blocking fallback still records
``false`` here (inspect ``migration-concurrently-downgraded`` logs or the
branch-aware failure state to see whether a fallback ran transactionally). The
runner adds the column on first use, so pre-upgrade ledgers need no dedicated
migration.
"""

import asyncio
import contextlib
import hashlib
import math
import random
import re
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Final, Literal, TypeAlias, assert_never

import asyncpg
import structlog

from taskq._advisory import release_session_advisory_lock_bounded
from taskq._bounded_open import open_within_connect_budget
from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded, close_provider_bounded
from taskq._migrate_concurrent import (
    INDEX_BUILD_IN_PROGRESS_SQL,
    ConcurrentBlockReason,
    ConcurrentIndexCreate,
    HypertableConcurrentIndexError,
    InvalidIndexAfterMigrationError,
    MigrationLockTimeoutError,
    NoTransactionIndexPlan,
    attach_failure_context,
    conn_backend_pid,
    detect_index_parent_concurrent_block_reason,
    detect_table_concurrent_block_reason,
    execute_concurrent_statement,
    get_failure_context,
    lock_bounded_transaction,
    preflight_concurrent_index_create,
    reject_transaction_control,
    split_statements,
    strip_concurrently,
    validate_no_transaction_index_statements,
    verify_index_valid_in_transaction,
)
from taskq._shield import shield_until_complete
from taskq.auth import PgCredentialProvider, make_dedicated_conn_factory
from taskq.backend._pg_capabilities import (
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.connections import (
    DEFAULT_PG_CONNECT_TIMEOUT,
    ConnFactory,
    DirectTlsKwargs,
    direct_tls_kwargs,
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
    require_schema,
    schema_lock_name,
)
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.obs._redact_exc import safe_exception_message

__all__ = [
    "ApplyFailureDiagnosis",
    "ChecksumDrift",
    "ChecksumDriftError",
    "HypertableConcurrentIndexError",
    "InvalidIndexAfterMigrationError",
    "Migration",
    "MigrationConnectionError",
    "MigrationLockTimeoutError",
    "MigrationStartCallbackError",
    "Phase",
    "SchemaStatus",
    "apply_pending",
    "apply_pending_locked",
    "checksum_drifts",
    "diagnose_apply_failure",
    "discover",
    "evaluate_schema_status",
    "list_applied",
    "list_invalid_indexes",
    "migration_advisory_lock",
    "migration_lock_name",
    "render",
    "render_apply_failure_lines",
    "schema_status",
    "split_statements",
]

logger = structlog.get_logger("taskq.migrate")

#: ``importlib.resources.files`` captured at module import time. Test suites
#: monkeypatch ``resources.files`` to serve synthetic packages; comparing
#: against this original by identity routes patched calls to the uncached
#: traversal so the bundled caches only ever hold the real, immutable bundle.
_DEFAULT_RESOURCES_FILES: Final = resources.files


class _CapabilityProbeTimeoutError(TimeoutError):
    """The bounded pre-lock PostgreSQL capability probe expired."""


Phase: TypeAlias = Literal["pre", "post"]  # noqa: UP040  # Why: typer's CliRunner does not support PEP 695 type aliases; traditional TypeAlias form is required for CLI testability.

_NAME_RE = re.compile(
    r"^(?P<ver>\d{2}\.\d{2}\.\d{2})_(?P<seq>\d{2})_(?P<phase>pre|post)_(?P<desc>[a-z0-9_]+)\.sql$"
)

# Prefix match (not fullmatch): a trailing note after the token is the common
# real-world form ("-- taskq:no-transaction, cic cannot run inside a
# transaction"). Case-insensitive like SQL itself. \b stops prefix drift, so
# "-- taskq:no-transactional" does not match, while the near-miss warning in
# _parse_header_directives keeps typos from failing silently.
_NO_TRANSACTION_DIRECTIVE_RE = re.compile(r"--\s*taskq:no-transaction\b", re.IGNORECASE)
_HYPERTABLE_FALLBACK_BLOCKING_RE = re.compile(
    r"--\s*taskq:hypertable-fallback=blocking\b", re.IGNORECASE
)


def _parse_header_directives(sql_template: str, filename: str) -> tuple[bool, bool]:
    """Parse leading ``-- taskq:...`` header directives.

    Directives are honored only in the file's *leading comment block* (blank
    lines and ``--`` comments before the first SQL token) so a stray mention
    later in the file cannot silently flip a migration's semantics.

    Returns ``(use_transaction, hypertable_fallback_blocking)``. Any ``--``
    line mentioning ``taskq:`` that does not match a recognized directive logs
    a warning naming the file so typos do not fail silently.
    """
    use_transaction = True
    hypertable_fallback_blocking = False
    for line in sql_template.splitlines():
        stripped = line.strip()
        if stripped == "" or stripped.startswith("--"):
            if _NO_TRANSACTION_DIRECTIVE_RE.match(stripped):
                use_transaction = False
            elif _HYPERTABLE_FALLBACK_BLOCKING_RE.match(stripped):
                hypertable_fallback_blocking = True
            elif "taskq:" in stripped.lower():
                logger.warning(
                    "migration-directive-unrecognized",
                    filename=filename,
                    line=stripped,
                )
            continue
        break
    return use_transaction, hypertable_fallback_blocking


@dataclass(frozen=True, slots=True)
class Migration:
    """A single SQL migration file."""

    version: str
    """``{ver}_{nn}``, e.g. ``01.00.00_01``."""

    phase: Phase
    description: str
    filename: str
    sql_template: str

    use_transaction: bool = True
    """The migration file's declared transaction mode, stored in
    ``schema_migrations.use_transaction``.

    When ``False`` (``-- taskq:no-transaction`` header directive), the runner
    normally executes the file statement by statement outside a wrapping
    transaction (required by PostgreSQL for ``CREATE INDEX CONCURRENTLY`` and
    friends, with no rollback on failure, so such files must be idempotent).
    When ``hypertable_fallback_blocking`` downgrades a hypertable or
    partitioned-table concurrent index statement to a lock-bounded transaction,
    execution runs transactionally while the ledger still records this declared
    ``False`` value."""

    hypertable_fallback_blocking: bool = False
    """When True (``-- taskq:hypertable-fallback=blocking`` header directive),
    allow concurrent index DDL targeting a TimescaleDB hypertable or native
    partitioned table to downgrade to a lock-bounded transactional plain
    ``CREATE/DROP INDEX`` while keeping true ``CONCURRENTLY`` on vanilla
    regular tables. For a multi-statement ``DROP INDEX CONCURRENTLY`` file
    that mixes hypertable or partitioned-table indexes with regular-table
    drops, opting in downgrades the whole file to one lock-bounded
    transactional plain ``DROP INDEX`` block so all drops succeed or roll
    back atomically."""

    @property
    def key(self) -> str:
        """Identity stored in ``schema_migrations.version``: ``{version}:{phase}``."""
        return f"{self.version}:{self.phase}"

    def render(self, schema: str) -> str:
        return render(self.sql_template, schema)

    def checksum(self, schema: str) -> str:
        return hashlib.sha256(self.render(schema).encode("utf-8")).hexdigest()


#: Seconds a migration's DDL may wait for a table lock before the migration
#: fails (``SET LOCAL lock_timeout`` inside transactional migrations, and
#: session ``SET lock_timeout`` around regular-table ``CONCURRENTLY`` index
#: statements).
#: ``ALTER TABLE`` takes ACCESS EXCLUSIVE, which queues behind any session
#: holding even access share on the table, an actor's open transaction
#: connection mid-job, an admin snapshot, ``pg_dump``, and Postgres' lock
#: queue is FIFO, so once the DDL is queued every later statement on that
#: table (dispatch, enqueue, heartbeat) queues behind it. Unbounded, that
#: wait outlives the workers' heartbeat budget: the fleet self-terminates
#: while the migration is still waiting. Thirty seconds exceeds any healthy
#: lock hold by orders of magnitude and is short enough that a fleet parked
#: behind it survives.
#: Bounds lock waits only: plain table-scan work is not interrupted by
#: ``lock_timeout``, whereas ``CREATE INDEX CONCURRENTLY`` still honours
#: ``lock_timeout`` during its internal lock acquisitions and older-writer
#: snapshot waits (``WaitForOlderSnapshots``). Override per call with
#: ``apply_pending(..., ddl_lock_timeout=...)``; pass ``ddl_lock_timeout=0``
#: for the explicit unlimited-wait opt-out.
DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT: float = 30.0


class MigrationConnectionError(RuntimeError):
    """A migration apply was handed a POOL where one ``asyncpg.Connection``
    belongs.

    :func:`apply_pending` runs every migration on the CALLER'S connection
    — the caller owns the transaction scope (the CLI wraps its own
    ledger upgrade around it; a programmatic caller composes the apply
    into a larger run). A ``Pool`` cannot serve that contract (it has no
    ``transaction()`` — the apply would die the untyped
    ``AttributeError`` at the first statement). The refusal NAMES the
    Connection: acquire one from the pool and pass that.

    Raised in place of the driver traceback so the setup defect reads
    actionable, the same doctrine the client arm's
    ``SchemaNotMigratedError`` translation keeps."""

    def __init__(self, received: type[object]) -> None:
        self.received = received
        super().__init__(
            f"apply_pending takes ONE asyncpg.Connection — the caller's "
            f"transaction scope — and was handed a {received.__name__!r} "
            "(a Pool has no transaction() and cannot serve the apply's "
            "own transaction management): acquire a connection from the "
            "pool and pass THAT — `async with pool.acquire() as conn: "
            "await apply_pending(conn, schema=…)`"
        )


class MigrationStartCallbackError(RuntimeError):
    """An ``on_migration_start`` callback raised for a pending migration.

    The callback runs after the ``migration-starting`` log line and before the
    migration's own execution, so this failure means no SQL for ``migration``
    was executed: migrations applied earlier in the same run stay applied, and
    this one and every later one did not run. It is its own type rather than a
    migration failure so that callers and the startup diagnosis never describe
    it as one; the exception that made the callback raise is on
    ``__cause__``.

    ``on_migration_start`` is a synchronous, fast, nonblocking hook (record
    progress, emit a metric): no awaiting, no thread offloading.
    """

    def __init__(self, migration: Migration) -> None:
        self.migration = migration
        super().__init__(
            f"on_migration_start callback raised for migration "
            f"{migration.filename!r} ({migration.key}): no SQL for that migration "
            f"was executed. Migrations applied earlier in this run remain applied; "
            f"this migration and every later one did not run."
        )


@dataclass(frozen=True, slots=True)
class ChecksumDrift:
    """One applied migration whose ledger checksum differs from the file.

    ``key`` is the ledger identity (``{version}:{phase}``), ``stored`` is
    the checksum recorded when the migration ran, ``current`` is the
    checksum the bundled file renders to now.
    """

    key: str
    stored: str
    current: str


class ChecksumDriftError(RuntimeError):
    """An APPLIED migration's ledger checksum differs from the bundled file.

    The ledger checksum is the SHA-256 of the SQL as it ran; a mismatch
    means the file no longer matches the schema the database actually
    has. Applying further migrations on top would build on an unverified
    premise (the recorded schema may not be what the current files
    produce, so the next file's assumptions can be silently wrong), which
    is why the runner refuses by default instead of warning and
    continuing. not-YET-APPLIED files cannot drift: nothing is recorded
    for them yet.

    Remedies: restore the migration file to the version that actually ran
    (editing an already-applied migration is never picked up, forward-only
    by design), or, after verifying the edited file is exactly what the
    database already has (or that the edit is safe to build on), pass
    ``allow_checksum_drift=True`` (the CLI's ``--allow-checksum-drift``)
    to proceed past the refusal. The drift is still logged as a warning
    either way, the ledger keeps the stored checksum.
    """

    def __init__(self, drifts: list[ChecksumDrift]) -> None:
        self.drifts = drifts
        detail = "; ".join(
            f"{d.key} stored {d.stored[:12]} vs file {d.current[:12]}" for d in drifts
        )
        super().__init__(
            f"{len(drifts)} applied migration(s) no longer match the bundled "
            f"files (checksum drift): {detail}. The database schema was built "
            "from different SQL than the files now contain, so refusing to "
            "apply anything on top of it. Restore the migration file(s) to "
            "what actually ran, or verify the edit is safe and re-run with "
            "--allow-checksum-drift (apply_pending / apply_pending_locked's "
            "allow_checksum_drift) to proceed past the refusal."
        )


def _validate_timeout_bound(value: float, name: str) -> None:
    """Validate a public migration timeout bound in seconds.

    Shared by ``ddl_lock_timeout`` (rendered to PostgreSQL's integer-millisecond
    ``lock_timeout`` GUC) and ``lock_timeout`` (the advisory-lock poll loop and
    capability-probe client-side monotonic deadline).

    Three refusals, each preventing silent inversion or mid-run failure:

    * Non-finite values (``nan``, ``inf``): ``nan`` fails every ``> 0`` gate
      downstream and would silently disable the bound (an unbounded wait),
      while ``inf`` would fail later when converting to integer milliseconds or
      computing a finite deadline.
    * Negatives: meaningless as a wait bound.
    * Sub-millisecond positives: PostgreSQL's ``lock_timeout`` GUC has
      millisecond granularity so values below ``0.001`` would truncate to ``0``
      (wait indefinitely), and enforcing the same minimum on the client-side
      advisory deadline keeps both timeout contracts consistent.
    """
    if not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number of seconds, got {value}")
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value}")
    if 0 < value < 0.001:
        raise ValueError(
            f"{name} must be 0 (wait indefinitely) or at least one millisecond, got {value}s"
        )


def _refuse_duplicate_ledger_keys(migrations: list[Migration]) -> None:
    """Refuse a bundled set in which two files map to one ledger identity.

    A migration's ledger identity is :attr:`Migration.key` (``{version}:{phase}``),
    ``schema_migrations``' primary key, so two files sharing a version-sequence
    pair and a phase are one row as far as the ledger is concerned. The apply
    loop reads the ledger once up front, so both files count as pending, the
    first records the key, and the second's INSERT dies on
    ``schema_migrations_pkey`` mid-run. On a fresh schema that failure is
    deterministic, every CI leg that applies migrations to a throwaway schema
    goes red at once, and the report blames whichever file sorted second
    while the real defect is the bundle itself. Raised at discovery, before
    any consumer (apply, status, the worker's boot currency check) touches
    the database, naming both files. A version may carry one pre and one
    post file (one identity each); it may not carry two of either.
    """
    seen: dict[str, str] = {}
    for migration in migrations:
        first = seen.get(migration.key)
        if first is not None:
            raise ValueError(
                f"bundled migrations collide on the ledger identity "
                f"{migration.key!r}: {first!r} and {migration.filename!r} both "
                f"parse to version {migration.version!r}, phase "
                f"{migration.phase!r}. schema_migrations' primary key is that "
                "identity, so the second file's apply violates it (duplicate "
                'key value violates unique constraint "schema_migrations_pkey") '
                "on every fresh-schema run. Renumber one file's "
                "version-sequence pair: a version may carry one pre and one "
                "post file, never two of either."
            )
        seen[migration.key] = migration.filename


def _discover_migrations_from_resources() -> tuple[Migration, ...]:
    """Walk the ``taskq.migrations`` package and parse every bundled ``*.sql`` file.

    The uncached traversal both discovery paths share: :func:`discover`
    runs it directly when ``resources.files`` has been monkeypatched, and
    through :func:`_bundled_migrations` (the process-lifetime cache)
    otherwise.
    """
    found: list[Migration] = []
    package = resources.files("taskq.migrations")
    for entry in package.iterdir():
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        match = _NAME_RE.match(entry.name)
        if match is None:
            raise ValueError(f"migration filename does not match convention: {entry.name!r}")
        version = f"{match.group('ver')}_{match.group('seq')}"
        phase: Phase = match.group("phase")  # type: ignore[assignment]  # Why: regex group "phase" is constrained to "pre|post" by _NAME_RE; re.match guarantees the value matches the Literal["pre", "post"] alias but str cannot be narrowed to it statically.
        sql_template = entry.read_text(
            encoding="utf-8-sig"
        )  # utf-8-sig: a bom (Windows editors) must not silently disable the header directive
        use_transaction, hypertable_fallback_blocking = _parse_header_directives(
            sql_template, entry.name
        )
        found.append(
            Migration(
                version=version,
                phase=phase,
                description=match.group("desc"),
                filename=entry.name,
                sql_template=sql_template,
                use_transaction=use_transaction,
                hypertable_fallback_blocking=hypertable_fallback_blocking,
            )
        )
    found.sort(key=lambda m: (m.version, 0 if m.phase == "pre" else 1))
    _refuse_duplicate_ledger_keys(found)
    return tuple(found)


@lru_cache(maxsize=1)
def _bundled_migrations() -> tuple[Migration, ...]:
    """The bundled migrations, cached for the process lifetime.

    The bundle is immutable for a running process (adding a migration is a
    new package version), so one bounded entry serves every warm call with
    zero filesystem I/O. :class:`Migration` is frozen, so sharing the cached
    instances is safe; the cache holds a tuple and callers receive fresh
    list copies.
    """
    return _discover_migrations_from_resources()


def discover() -> list[Migration]:
    """Return all bundled migrations sorted by version, then ``pre`` before ``post``.

    Warm calls against the real bundled package are served from a
    process-lifetime cache (zero filesystem I/O) and return a fresh list
    each time, so caller mutations cannot corrupt cached state. Tests that
    monkeypatch ``resources.files`` to a synthetic package are served
    uncached on every call and never pollute the bundled cache.

    Raises :class:`ValueError` when two bundled files map to one ledger
    identity (see :func:`_refuse_duplicate_ledger_keys`).
    """
    if resources.files is _DEFAULT_RESOURCES_FILES:
        return list(_bundled_migrations())
    return list(_discover_migrations_from_resources())


def render(template: str, schema: str) -> str:
    """Substitute ``{schema}`` in a SQL template.

    SQL files escape literal curly braces by doubling them (``{{`` → ``{``)
    because :func:`str.format` is the substitution engine.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    return template.format(schema=schema)


@dataclass(frozen=True, slots=True)
class SchemaStatus:
    """Phase-aware migration status snapshot for one PostgreSQL schema.

    Returned by :func:`schema_status` and :func:`evaluate_schema_status`.
    Captures the discovered bundled migrations, the supplied ledger keys, and
    any applied checksum drifts.
    """

    schema: str
    discovered: tuple[str, ...]
    applied: frozenset[str]
    drifts: tuple[ChecksumDrift, ...]

    @property
    def pending(self) -> tuple[str, ...]:
        """Discovered migration keys absent from ``applied``, in ``discover()`` order."""
        return tuple(key for key in self.discovered if key not in self.applied)

    @property
    def pending_pre(self) -> tuple[str, ...]:
        """Pending migration keys belonging to the ``pre`` phase."""
        return tuple(key for key in self.pending if key.endswith(":pre"))

    @property
    def pending_post(self) -> tuple[str, ...]:
        """Pending migration keys belonging to the ``post`` phase."""
        return tuple(key for key in self.pending if key.endswith(":post"))

    @property
    def unknown(self) -> frozenset[str]:
        """Ledger keys present in ``applied`` that are unknown to this package version."""
        return self.applied - frozenset(self.discovered)

    @property
    def is_current(self) -> bool:
        """True when discovered migrations exist and the ledger has no pending, unknown, or drifted keys."""
        return bool(self.discovered) and not self.pending and not self.unknown and not self.drifts

    @property
    def is_ready(self) -> bool:
        """True when discovered migrations exist with no pending ``pre`` migrations and no checksum drifts.

        Pending ``post`` migrations and forward ``unknown`` ledger keys do not
        block readiness, matching TaskQ's phased rolling-deploy contract.
        Callers that want a strict no-downgrade policy can check
        ``status.is_ready and not status.unknown``.
        """
        return bool(self.discovered) and not self.pending_pre and not self.drifts


async def _read_ledger_checksums(
    conn: asyncpg.Connection, schema: str
) -> tuple[bool, dict[str, str]]:
    """Read ``version -> checksum`` rows from ``{schema}.schema_migrations``.

    Returns ``(False, {})`` when the schema or ledger table does not yet exist,
    or ``(True, {version: checksum, ...})`` when the ledger table is present.
    Read-only: runs at most two lightweight ``SELECT`` queries with no writes,
    transactions, or advisory locks.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    exists = bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = $1 AND table_name = 'schema_migrations'
            )
            """,
            schema,
        )
    )
    if not exists:
        return False, {}
    rows = await conn.fetch(f'SELECT version, checksum FROM "{schema}".schema_migrations')
    return True, {r["version"]: r["checksum"] for r in rows}


async def list_applied(conn: asyncpg.Connection, schema: str) -> set[str]:
    """Return ``{version}:{phase}`` keys recorded in ``schema_migrations``.

    Returns an empty set if the schema or table does not yet exist, a
    fresh database is the common case on first ``migrate up``.
    """
    _, applied_checksums = await _read_ledger_checksums(conn, schema)
    return set(applied_checksums)


def _variant_templates_from_resources(filename: str) -> list[str]:
    """Read the published historical versions of a migration file, bundled.

    The uncached traversal both variant paths share:
    :func:`_variant_templates` runs it directly when ``resources.files``
    has been monkeypatched, and through :func:`_bundled_variant_templates`
    (the bounded cache) otherwise.
    """
    package = resources.files("taskq.migrations")
    variants: list[str] = []
    variant_dir = package.joinpath("_variants").joinpath(Path(filename).stem)
    if not variant_dir.is_dir():
        return variants
    entries = [e for e in variant_dir.iterdir() if e.is_file() and e.name.endswith(".sql")]
    for entry in sorted(entries, key=lambda e: e.name):
        variants.append(entry.read_text(encoding="utf-8-sig"))
    return variants


@lru_cache(maxsize=256)
def _bundled_variant_templates(filename: str) -> tuple[str, ...]:
    """The bundled variant templates for *filename*, cached.

    Bounded by the number of distinct migration filenames a process can
    ask about (one per bundled file), so the cache cannot grow with call
    volume. Strings are immutable; the public helper hands out fresh list
    copies.
    """
    return tuple(_variant_templates_from_resources(filename))


def _variant_templates(filename: str) -> list[str]:
    """The published historical versions of a migration file, bundled.

    Some migrations exist in more than one published version: the bytes
    were amended after first shipping, and databases that applied the
    earlier bytes carry its checksum in their ledger forever. One file
    cannot match two ledgers; the variants directory carries the published
    history instead, and the drift check renders each variant with the
    checking database's own schema, so an accepted checksum is schema-
    agnostic by construction. Variants are code: reviewed, bundled, and
    versioned — adding one is a PR, never a runtime knob.

    Warm calls against the real bundled package are served from a bounded
    cache and return a fresh list each time; a monkeypatched
    ``resources.files`` is served uncached and never pollutes the cache.
    """
    if resources.files is _DEFAULT_RESOURCES_FILES:
        return list(_bundled_variant_templates(filename))
    return _variant_templates_from_resources(filename)


def _accepted_checksums(m: Migration, schema: str) -> set[str]:
    """Every ledger checksum this migration's history legitimately
    produced: the current file's, plus each published variant's."""
    accepted = {m.checksum(schema)}
    for template in _variant_templates(m.filename):
        accepted.add(hashlib.sha256(render(template, schema).encode("utf-8")).hexdigest())
    return accepted


def _detect_checksum_drifts(
    all_migrations: Sequence[Migration],
    applied_checksums: Mapping[str, str],
    schema: str,
) -> list[ChecksumDrift]:
    """Compare every APPLIED migration's ledger checksum against the file.

    Checksums are computed over the schema-rendered SQL, the same input
    the apply path hashes. A stored checksum also matches when it is what
    any bundled published variant of the file renders to (see
    :func:`_variant_templates`): some files exist in more than one
    published version, and a database's ledger keeps the checksum of the
    version IT applied. A checksum no bundled version produces is drift —
    the schema was built from SQL this package cannot account for.
    not-YET-APPLIED files are not in ``applied_checksums`` and cannot
    drift, nothing is recorded for them yet.
    """
    drifts: list[ChecksumDrift] = []
    for m in all_migrations:
        stored = applied_checksums.get(m.key)
        if stored is not None and stored not in _accepted_checksums(m, schema):
            drifts.append(ChecksumDrift(key=m.key, stored=stored, current=m.checksum(schema)))
    return drifts


async def checksum_drifts(conn: asyncpg.Connection, *, schema: str) -> dict[str, ChecksumDrift]:
    """Compare the ledger's recorded checksums against the bundled files.

    Returns one :class:`ChecksumDrift` per APPLIED migration whose stored
    checksum differs from what its file renders to now, keyed by the
    migration key, empty when the ledger and the files agree (or when no
    ledger exists yet). Shared by ``migrate up``'s fail-closed refusal
    (:func:`apply_pending`) and ``migrate status``'s drift report, so both
    surfaces answer with the same comparison.

    A drifted checksum means the file no longer matches the SQL that
    built the schema: the file was edited after it ran, or the ledger was
    tampered with. Neither is recoverable by applying more migrations,
    which is why callers should surface the result prominently rather
    than bury it among pending entries.
    """
    _, applied_checksums = await _read_ledger_checksums(conn, schema)
    if not applied_checksums:
        return {}
    drift_list = _detect_checksum_drifts(discover(), applied_checksums, schema)
    return {d.key: d for d in drift_list}


def evaluate_schema_status(
    applied: Mapping[str, str],
    *,
    schema: str = "taskq",
) -> SchemaStatus:
    """Evaluate migration readiness against the bundled migrations, with no database.

    ``applied`` maps ledger keys (``{version}:{phase}``, the ``version`` column
    of ``{schema}.schema_migrations``) to the checksums recorded when they ran.
    Hosts that already hold those rows on a connection the runner cannot use —
    a SQLAlchemy ``AsyncConnection`` readiness probe, for example — evaluate
    phase-aware readiness and historical checksum drift in memory instead of
    opening a second ``asyncpg`` connection or reimplementing the comparison.

    ``schema`` must be the schema the checksums came from: the ledger records
    SHA-256 over the *schema-rendered* SQL, so a mismatched schema reports
    applied schema-qualified migrations (those whose rendered SQL depends on
    the schema) as drifted. It is validated before discovery, so a bad
    identifier fails closed without filesystem work.

    :func:`schema_status` reads the same rows over ``asyncpg`` and delegates
    here, so both surfaces answer identically; prefer it when you hold a raw
    ``asyncpg.Connection``. Drift and readiness rules are documented on
    :class:`SchemaStatus` and :class:`ChecksumDrift`.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    all_migrations = discover()
    drifts = tuple(_detect_checksum_drifts(all_migrations, applied, schema))
    return SchemaStatus(
        schema=schema,
        discovered=tuple(m.key for m in all_migrations),
        applied=frozenset(applied),
        drifts=drifts,
    )


async def schema_status(
    conn: asyncpg.Connection,
    *,
    schema: str = "taskq",
) -> SchemaStatus:
    """Inspect migration readiness and currency for *schema*.

    Read-only: performs at most two lightweight ``SELECT`` queries against
    ``information_schema.tables`` and ``{schema}.schema_migrations`` with zero
    writes, zero transactions, and zero advisory locks, then delegates to
    :func:`evaluate_schema_status` (one cached :func:`discover` pass). Hosts
    that already hold the ledger rows on another driver's connection should
    call :func:`evaluate_schema_status` directly instead.

    An uninitialized schema (or missing ``schema_migrations`` table) returns an
    empty ``applied`` set with all discovered migrations in ``pending``,
    ``is_ready=False``, and ``is_current=False``. Database and discovery errors
    propagate directly so an unreadable ledger never reports as healthy.
    """
    _, applied_checksums = await _read_ledger_checksums(conn, schema)
    return evaluate_schema_status(applied_checksums, schema=schema)


_LIST_INVALID_INDEXES_SQL: Final[str] = (
    "SELECT c.relname\n"
    "FROM pg_catalog.pg_class c\n"
    "JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE n.nspname = $1\n"
    "  AND c.relkind <> 'I'\n"
    "  AND NOT i.indisvalid\n"
    "  AND NOT " + INDEX_BUILD_IN_PROGRESS_SQL + "\n"
    "ORDER BY c.relname"
)


async def list_invalid_indexes(conn: asyncpg.Connection, schema: str) -> list[str]:
    """Return the names of orphaned INVALID indexes in ``schema``, sorted by name.

    An interrupted ``CREATE INDEX CONCURRENTLY`` leaves an INVALID index
    behind: the query planner ignores it, but writers still maintain it, so
    it is pure overhead (and blocks the re-run's ``IF NOT EXISTS``). Indexes
    currently being built (present in ``pg_stat_progress_create_index``) and
    partitioned parent indexes (``relkind = 'I'``, which are intentionally
    ``indisvalid = false`` when staged via ``CREATE INDEX ... ON ONLY`` before
    child partitions attach, and cannot be dropped with
    ``DROP INDEX CONCURRENTLY``) are excluded so neither is misreported as
    orphaned debris. The CLI surfaces orphaned INVALID indexes in
    ``migrate status`` and failure reports so operators never have to query
    the catalogs by hand.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    rows = await conn.fetch(_LIST_INVALID_INDEXES_SQL, schema)
    return [r["relname"] for r in rows]


async def _run_in_bounded_transaction_and_record(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    ddl_lock_timeout: float,
    ledger_ready: bool,
    body: Callable[[], Awaitable[None]],
    rolled_back: bool = True,
    prior_preflight_drop_committed: bool = False,
) -> bool:
    """Execute *body*, ensure the ledger column if needed, and record
    *migration* atomically inside one ``lock_bounded_transaction``.

    Translates ``LockNotAvailableError`` into :class:`MigrationLockTimeoutError`
    with accurate rollback state and tags failures escaping a transactional
    execution so diagnosis reflects the branch that actually ran rather than
    inferring from :attr:`Migration.use_transaction`. Returns ``True`` (the
    updated ``ledger_ready`` state) on commit.
    """
    try:
        async with lock_bounded_transaction(conn, ddl_lock_timeout):
            await body()
            if not ledger_ready:
                await _ensure_ledger_use_transaction_column(conn, schema)
            await _record_applied(conn, schema, migration)
    except asyncpg.LockNotAvailableError as exc:
        raise MigrationLockTimeoutError(
            migration,
            ddl_lock_timeout,
            rolled_back=rolled_back,
            prior_preflight_drop_committed=prior_preflight_drop_committed,
        ) from exc
    except Exception as exc:
        attach_failure_context(
            exc,
            ran_in_transaction=True if rolled_back else None,
            preflight_drop_committed=True if prior_preflight_drop_committed else None,
        )
        raise
    return True


async def _execute_stripped_statements_transactional(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    statements: Sequence[str],
    ddl_lock_timeout: float,
    ledger_ready: bool,
    verify_create: ConcurrentIndexCreate | None = None,
    prior_preflight_drop_committed: bool = False,
) -> bool:
    """Run ``statements`` with leading ``CONCURRENTLY`` stripped inside one
    lock-bounded transaction, optionally verifying a created index before
    recording the migration in ``schema_migrations``."""

    async def _body() -> None:
        for statement in statements:
            await conn.execute(strip_concurrently(statement))
        if verify_create is not None:
            await verify_index_valid_in_transaction(
                conn,
                migration=migration,
                schema=schema,
                create=verify_create,
            )

    return await _run_in_bounded_transaction_and_record(
        conn,
        schema=schema,
        migration=migration,
        ddl_lock_timeout=ddl_lock_timeout,
        ledger_ready=ledger_ready,
        body=_body,
        rolled_back=True,
        prior_preflight_drop_committed=prior_preflight_drop_committed,
    )


async def _record_non_transactional_applied(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    ddl_lock_timeout: float,
    ledger_ready: bool,
) -> bool:
    """Ensure the ledger column exists and record a completed non-transactional migration."""
    if not ledger_ready:
        await _upgrade_ledger_bounded(conn, schema, ddl_lock_timeout)
    await _record_applied(conn, schema, migration)
    return True


ConcurrentIndexTelemetryMode: TypeAlias = Literal[  # noqa: UP040  # Why: consistent with TypeAlias style in this module.
    "concurrent",
    "blocking_fallback",
]


async def _execute_transactional_migration(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    rendered_sql: str,
    ddl_lock_timeout: float,
    ledger_ready: bool,
) -> bool:
    """Execute one standard transactional migration inside a lock-bounded
    transaction and record it in ``schema_migrations``."""

    async def _body() -> None:
        await conn.execute(rendered_sql)

    return await _run_in_bounded_transaction_and_record(
        conn,
        schema=schema,
        migration=migration,
        ddl_lock_timeout=ddl_lock_timeout,
        ledger_ready=ledger_ready,
        body=_body,
        rolled_back=True,
    )


async def _execute_concurrent_index_create_migration(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    statements: Sequence[str],
    index_plan: NoTransactionIndexPlan,
    create: ConcurrentIndexCreate,
    ddl_lock_timeout: float,
    ledger_ready: bool,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> bool:
    """Execute one concurrent index-create migration (or its opted-in blocking
    fallback), emitting lifecycle telemetry, running post-flight catalog
    verification, and recording completion in ``schema_migrations``."""
    downgrade_reason = await detect_table_concurrent_block_reason(
        conn, schema, create.table_name, is_timescaledb_installed
    )
    if downgrade_reason is not None and not migration.hypertable_fallback_blocking:
        raise HypertableConcurrentIndexError(
            migration,
            schema=schema,
            table_name=create.table_name,
            index_name=create.index_name,
            reason=downgrade_reason,
        )
    preflight = await preflight_concurrent_index_create(
        conn,
        migration=migration,
        schema=schema,
        create=create,
        downgrade_reason=downgrade_reason,
        ddl_lock_timeout=ddl_lock_timeout,
        has_preceding_drop=bool(index_plan.drops),
    )
    telemetry_mode: ConcurrentIndexTelemetryMode = (
        "blocking_fallback" if downgrade_reason is not None else "concurrent"
    )
    if downgrade_reason is not None:
        logger.warning(
            "migration-concurrently-downgraded",
            migration=migration.key,
            schema=schema,
            table=create.table_name,
            index=create.index_name,
            reason=downgrade_reason,
        )
    logger.info(
        "migration-concurrent-index-started",
        migration=migration.key,
        schema=schema,
        table=create.table_name,
        index=create.index_name,
        mode=telemetry_mode,
    )
    started = asyncio.get_running_loop().time()
    outcome: Literal["ok", "failed"] = "failed"
    failed_exc: BaseException | None = None
    try:
        if downgrade_reason is not None:
            ledger_ready = await _execute_stripped_statements_transactional(
                conn,
                schema=schema,
                migration=migration,
                statements=statements,
                ddl_lock_timeout=ddl_lock_timeout,
                ledger_ready=ledger_ready,
                verify_create=create,
                prior_preflight_drop_committed=preflight.dropped_invalid,
            )
        else:
            try:
                for statement in statements:
                    await execute_concurrent_statement(
                        conn,
                        statement,
                        migration=migration,
                        ddl_lock_timeout=ddl_lock_timeout,
                        prior_preflight_drop_committed=preflight.dropped_invalid,
                    )
            except Exception as exc:
                if preflight.dropped_invalid:
                    attach_failure_context(exc, preflight_drop_committed=True)
                raise

            async def _verify_concurrent_create() -> None:
                await verify_index_valid_in_transaction(
                    conn,
                    migration=migration,
                    schema=schema,
                    create=create,
                )

            ledger_ready = await _run_in_bounded_transaction_and_record(
                conn,
                schema=schema,
                migration=migration,
                ddl_lock_timeout=ddl_lock_timeout,
                ledger_ready=ledger_ready,
                body=_verify_concurrent_create,
                rolled_back=False,
                prior_preflight_drop_committed=preflight.dropped_invalid,
            )
        outcome = "ok"
    except BaseException as exc:
        failed_exc = exc
        raise
    finally:
        duration_ms = round((asyncio.get_running_loop().time() - started) * 1000, 2)
        if outcome == "ok":
            logger.info(
                "migration-concurrent-index-completed",
                migration=migration.key,
                schema=schema,
                table=create.table_name,
                index=create.index_name,
                mode=telemetry_mode,
                duration_ms=duration_ms,
                outcome=outcome,
            )
        else:
            logger.warning(
                "migration-concurrent-index-failed",
                migration=migration.key,
                schema=schema,
                table=create.table_name,
                index=create.index_name,
                mode=telemetry_mode,
                duration_ms=duration_ms,
                outcome=outcome,
                error_type=(
                    type(failed_exc).__name__ if failed_exc is not None else "UnknownError"
                ),
                error=(
                    safe_exception_message(failed_exc) or type(failed_exc).__name__
                    if failed_exc is not None
                    else ""
                ),
            )
    return ledger_ready


async def _execute_concurrent_index_drop_migration(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    statements: Sequence[str],
    index_plan: NoTransactionIndexPlan,
    ddl_lock_timeout: float,
    ledger_ready: bool,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> bool:
    """Execute one drops-only concurrent index migration (or its opted-in
    whole-file blocking fallback when any target index belongs to a hypertable
    or partitioned table), consuming the already-validated statement plan."""
    blocked_drops: list[tuple[str, str, ConcurrentBlockReason]] = []
    for drop in index_plan.drops:
        for target_schema, target_index in drop.targets:
            blocked = await detect_index_parent_concurrent_block_reason(
                conn,
                target_schema,
                target_index,
                is_timescaledb_installed,
            )
            if blocked is not None:
                tbl_name, reason = blocked
                blocked_drops.append((target_index, tbl_name, reason))
    if blocked_drops and not migration.hypertable_fallback_blocking:
        idx_name, tbl_name, reason = blocked_drops[0]
        raise HypertableConcurrentIndexError(
            migration,
            schema=schema,
            table_name=tbl_name,
            index_name=idx_name,
            reason=reason,
        )
    if blocked_drops:
        for idx_name, tbl_name, reason in blocked_drops:
            logger.warning(
                "migration-concurrently-downgraded",
                migration=migration.key,
                schema=schema,
                table=tbl_name,
                index=idx_name,
                reason=reason,
            )
        return await _execute_stripped_statements_transactional(
            conn,
            schema=schema,
            migration=migration,
            statements=statements,
            ddl_lock_timeout=ddl_lock_timeout,
            ledger_ready=ledger_ready,
        )

    for planned in index_plan.planned_statements:
        if planned.parsed is not None:
            await execute_concurrent_statement(
                conn,
                planned.sql,
                migration=migration,
                ddl_lock_timeout=ddl_lock_timeout,
            )
        else:
            await conn.execute(planned.sql)
    return await _record_non_transactional_applied(
        conn,
        schema=schema,
        migration=migration,
        ddl_lock_timeout=ddl_lock_timeout,
        ledger_ready=ledger_ready,
    )


_MigrationExecutionMode: TypeAlias = Literal[  # noqa: UP040  # Why: consistent with TypeAlias style in this module.
    "transactional",
    "transactional_stripped",
    "non_transactional",
    "guard_error",
]


@dataclass(frozen=True, slots=True)
class _MigrationExecutionPlan:
    """Resolved execution plan for one pending migration under the active flags.

    Single source of truth shared by :func:`apply_pending`'s caller-transaction
    preflight check and its per-migration execution loop so the two can never
    diverge and SQL is rendered, split, and validated at most once per file.
    """

    migration: Migration
    mode: _MigrationExecutionMode
    rendered_sql: str
    statements: tuple[str, ...] = ()
    index_plan: NoTransactionIndexPlan | None = None
    guard_error: ValueError | None = None


def _plan_migration_execution(
    migration: Migration,
    *,
    schema: str,
    transactional_scratch: bool,
    plain_concurrent_indexes: bool,
) -> _MigrationExecutionPlan:
    """Resolve the execution mode and validated statements for *migration*."""
    try:
        rendered_sql = migration.render(schema)
    except Exception as exc:
        attach_failure_context(
            exc,
            failed_migration=migration,
            is_guard_error=True,
            pre_execution_refusal=True,
            guard_action=(
                "Action: fix the template placeholder or escape literal braces "
                "({{ / }}) in the migration file and re-run `taskq migrate up`."
            ),
        )
        raise
    if migration.use_transaction:
        return _MigrationExecutionPlan(
            migration=migration,
            mode="transactional",
            rendered_sql=rendered_sql,
        )

    statements: tuple[str, ...] = ()
    try:
        statements = tuple(split_statements(rendered_sql))
        reject_transaction_control(migration, statements)
        index_plan = validate_no_transaction_index_statements(migration, statements, schema=schema)
    except ValueError as exc:
        # Defer malformed-file guard rejections to the per-migration loop so
        # tagged failure context attributes the exact offending migration.
        return _MigrationExecutionPlan(
            migration=migration,
            mode="guard_error",
            rendered_sql=rendered_sql,
            statements=statements,
            guard_error=exc,
        )

    if transactional_scratch or (plain_concurrent_indexes and index_plan.has_concurrently):
        return _MigrationExecutionPlan(
            migration=migration,
            mode="transactional_stripped",
            rendered_sql=rendered_sql,
            statements=statements,
            index_plan=index_plan,
        )

    return _MigrationExecutionPlan(
        migration=migration,
        mode="non_transactional",
        rendered_sql=rendered_sql,
        statements=statements,
        index_plan=index_plan,
    )


async def apply_pending(
    conn: asyncpg.Connection | asyncpg.Pool,
    *,
    schema: str,
    phase: Phase | None = None,
    target: str | None = None,
    max_steps: int | None = None,
    ddl_lock_timeout: float = DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT,
    allow_checksum_drift: bool = False,
    _pg_capabilities: PgCapabilities | None = None,
    prefer_sql: bool = False,
    _transactional_scratch: bool = False,
    _plain_concurrent_indexes: bool = False,
    on_migration_start: Callable[[Migration], None] | None = None,
) -> list[Migration]:
    """Apply pending migrations.

    Takes one :class:`asyncpg.Connection` — the caller's transaction
    scope. A :class:`asyncpg.Pool` is the typed
    :class:`MigrationConnectionError` refusal (the Pool cannot serve the
    apply's own transaction management — acquire a connection and pass
    that).

    Each migration runs in its own transaction so a failure in one file does
    not leave a half-applied schema, unless the file carries the
    ``-- taskq:no-transaction`` header directive (:attr:`Migration.use_transaction`),
    in which case it is executed statement by statement with no wrapping
    transaction. That unlocks ``CREATE INDEX CONCURRENTLY`` and friends, but
    nothing rolls back on failure: prior statements stay applied, the
    migration is not recorded in the ledger, and it will be re-executed on
    the next run, so non-transactional migrations must be idempotent.

    :param phase: restrict to ``pre`` or ``post`` migrations only.
    :param target: stop after applying this version (inclusive). A version
        may carry both a ``pre`` and a ``post`` file: with ``phase=None`` the
        bound includes both (the complete version), while a ``phase`` filter
        stops at that phase's file. Re-running with an already-applied target
        applies nothing beyond it but still backfills any earlier pending
        migration. Must name a version in the discovered set: an unknown
        target (a deleted or renumbered migration), or one that exists only
        in another phase, raises ``ValueError`` rather than silently applying
        every pending migration.
    :param max_steps: stop after this many applies.
    :param ddl_lock_timeout: seconds a migration's DDL may wait for a table
        lock (:data:`DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT`); applied as
        ``SET LOCAL lock_timeout`` inside transactional migrations and as a
        scoped session ``SET lock_timeout`` around regular-table
        ``CONCURRENTLY`` index statements (restoring the connection's prior
        ``lock_timeout`` in ``finally``).
        A wait that outlives it raises :class:`MigrationLockTimeoutError`;
        ``0`` waits indefinitely; negative, non-finite, and sub-millisecond
        values are refused with ``ValueError``.
    :param _transactional_scratch: internal seam for
        :func:`taskq.timescale.disable_hypertables`. When true, a
        ``-- taskq:no-transaction`` file's statements run inside one
        caller-transaction savepoint instead of autocommit, with
        ``CONCURRENTLY`` dropped from index DDL (the private scratch schema the
        caller rebuilds is empty, so the plain form is equivalent). PostgreSQL
        still refuses any other non-transactional statement, loudly.
    :param _plain_concurrent_indexes: internal seam for
        :mod:`taskq.testing.template`. When true, concurrent index DDL on a
        private empty template database runs as plain transactional
        ``CREATE/DROP INDEX`` while preserving ``use_transaction=False`` and
        the exact ``migration.checksum(schema)`` in ``schema_migrations``.
    :param allow_checksum_drift: proceed past :class:`ChecksumDriftError`
        when an APPLIED migration's ledger checksum differs from the
        bundled file. The drift is still logged as a warning. not-YET-
        APPLIED files cannot drift (nothing is recorded for them yet), so
        this flag never changes which migrations run, only whether a
        drifted ledger refuses the run.
    :param prefer_sql: ask the server for its version instead of trusting the
        connection's startup metadata (see ``probe_pg_capabilities``). Set it
        when this connection's DSN may sit behind a transaction-mode pooler,
        whose startup answer is not evidence about the server behind it.
    :param on_migration_start: called with each migration about to execute,
        right after its ``migration-starting`` log line and before its first
        statement. Synchronous, fast, and nonblocking: it must not await,
        block on I/O, or offload work. Only migrations that actually enter
        execution are reported (already-applied ones and ones excluded by
        ``phase``/``target``/``max_steps`` are not), so it can drive a progress
        gauge. If the callback raises, the run stops with
        :class:`MigrationStartCallbackError` and no SQL for that migration or
        any later one.
    :returns: migrations that were applied (in order).
    :raises ChecksumDriftError: when an applied migration's stored checksum
        differs from the file and ``allow_checksum_drift`` is False.
        Raised before anything is applied: a ledger that no longer matches
        the files means the schema's provenance is unverified, and further
        migrations must not build on it.
    :raises UnsupportedPostgresVersionError: when the server is older than
        TaskQ's PostgreSQL floor. Raised before anything is applied, so an
        unsupported major fails here, naming the detected version and the
        upgrade remedy, instead of on the first PG 18-only statement.
    :raises HypertableConcurrentIndexError: when a non-transactional
        ``CONCURRENTLY`` index migration targets a TimescaleDB hypertable or
        native PostgreSQL partitioned table without opting into
        ``-- taskq:hypertable-fallback=blocking``.
    :raises InvalidIndexAfterMigrationError: when post-flight catalog
        verification finds a concurrent index build missing or not
        ``indisvalid AND indisready AND indislive`` (the ledger transaction
        rolls back so the migration is not recorded).
    :raises MigrationStartCallbackError: when ``on_migration_start`` raises for
        a pending migration. No SQL for that migration or any later one ran;
        earlier migrations in the same run stay applied.
    :raises ValueError: when inputs are invalid (schema, timeout bounds,
        unknown or phase-mismatched target), when a ``post`` migration precedes
        its ``pre`` counterpart, when a non-transactional migration fails
        pre-execution validation (transaction-control statements, malformed
        concurrent index DDL, or unterminated block comments), or when ``conn``
        already has a caller-owned transaction open and a pending migration
        requires non-transactional execution.
    """
    _validate_timeout_bound(ddl_lock_timeout, "ddl_lock_timeout")
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    if isinstance(conn, asyncpg.Pool):
        # A Pool dies the untyped AttributeError at the first transaction
        # (the Pool has no transaction()) — refuse it by name instead, the
        # remedy in the message.
        raise MigrationConnectionError(type(conn))

    # The floor check runs before the ledger is read: the migrations about
    # to run are written for PG 18+, and an older server must be refused as
    # a version problem rather than as whatever the first statement's
    # syntax error happens to say. Locked callers supply the answer their
    # advisory-lock boundary probed before waiting; direct callers probe here.
    capabilities = _pg_capabilities
    if capabilities is None:
        capabilities = await probe_pg_capabilities(conn, prefer_sql=prefer_sql)
    require_supported_pg(capabilities)

    exists, applied_checksums = await _read_ledger_checksums(conn, schema)
    applied_keys = set(applied_checksums)

    all_migrations = discover()

    # Bound the run to the requested phase and target BEFORE comparing against
    # the ledger: an already-applied target is not pending, and a target naming
    # only the other phase is filtered out, so matching the target over pending
    # migrations silently applied everything. An invocation error also outranks
    # a ledger-state error, so refuse before checksum-drift refusal.
    scoped = [m for m in all_migrations if phase is None or m.phase == phase]
    if target is not None:
        target_indices = [i for i, m in enumerate(scoped) if m.version == target]
        if not target_indices:
            # The same version under another phase means the caller asked for a
            # phase that cannot reach this target; a version bundled in no phase
            # at all is a deleted or renumbered migration.
            other_phase_matches = [m for m in all_migrations if m.version == target]
            if not other_phase_matches:
                range_hint = (
                    f"discovered versions run {all_migrations[0].version} through "
                    f"{all_migrations[-1].version}"
                    if all_migrations
                    else "no migrations are bundled"
                )
                exc = ValueError(
                    f"unknown migration target {target!r}: not in the bundled migration "
                    f"set ({range_hint}). A target the runner no longer bundles is a "
                    "deleted or renumbered migration; refusing instead of silently "
                    "applying every pending migration. List the discovered versions "
                    "with `taskq migrate status`."
                )
                attach_failure_context(
                    exc,
                    is_guard_error=True,
                    pre_execution_refusal=True,
                    guard_action=(
                        "Action: run `taskq migrate status` to list the bundled "
                        "versions and pass one of them as `--target`."
                    ),
                )
                raise exc

            other_phase = other_phase_matches[0].phase
            exc = ValueError(
                f"migration target {target!r} has no {phase}-phase migration: the "
                f"version exists only in the {other_phase} phase. Refusing instead "
                f"of silently applying every pending {phase}-phase migration. Run "
                "`taskq migrate status` to see each version's phases."
            )
            attach_failure_context(
                exc,
                failed_migration=other_phase_matches[0],
                is_guard_error=True,
                pre_execution_refusal=True,
                guard_action=(
                    f"Action: re-run with `--phase {other_phase}`, or drop "
                    f"`--phase` to apply every phase through {target}."
                ),
            )
            raise exc

        # Inclusive bound. A paired version's post file sorts after its pre, so
        # with no phase filter both stay inside the bound; a phase filter leaves
        # only that phase's file.
        scoped = scoped[: target_indices[-1] + 1]

    drifts = _detect_checksum_drifts(all_migrations, applied_checksums, schema)
    for d in drifts:
        logger.warning(
            "migration-checksum-drift",
            key=d.key,
            stored_checksum=d.stored,
            current_checksum=d.current,
        )
    # Fail-closed: a drifted ledger means the database was built from SQL
    # the files no longer contain, so this run's premise (the files
    # describe the schema) is unverified. The refusal happens before the
    # apply loop, so a refused run applies nothing. Allowed through, the
    # warnings above still land: the drift stays visible in the logs.
    if drifts and not allow_checksum_drift:
        exc = ChecksumDriftError(drifts)
        attach_failure_context(
            exc,
            is_guard_error=True,
            pre_execution_refusal=True,
            guard_action=(
                "Action: restore the drifted migration file(s) to what actually ran, "
                "or verify the database schema matches and re-run with "
                "`--allow-checksum-drift`."
            ),
        )
        raise exc

    pending = [m for m in scoped if m.key not in applied_keys]

    # Cap the count over the already-bounded sequence before validating phase
    # ordering, so the guard below reasons about exactly this run's apply list
    # and cannot refuse over a migration the truncation would have skipped. The
    # break runs after the append, so max_steps=0 still applies exactly one.
    effective: list[Migration] = []
    for migration in pending:
        effective.append(migration)
        if max_steps is not None and len(effective) >= max_steps:
            break

    # A post-phase migration is only eligible once its same-version pre-phase
    # counterpart is applied (or will be applied earlier in this same run).
    # Post-phase migrations remove the structures pre-phase migrations add ,
    # e.g. 01.00.03_01:post drops the old idempotency index the rolling-deploy
    # overlap window depends on. Applying one first (e.g. `migrate up --phase
    # post` against a schema whose pre phase hasn't run) both strands the pre
    # phase's protections permanently (the post is already recorded) and can
    # break not-yet-upgraded workers immediately. Refuse loudly instead.
    pre_versions: set[str] = {m.version for m in all_migrations if m.phase == "pre"}
    eligible_keys = set(applied_keys)
    for m in effective:
        if m.phase == "post" and m.version in pre_versions:
            pre_key = f"{m.version}:pre"
            if pre_key not in eligible_keys:
                exc = ValueError(
                    f"migration {m.key} cannot be applied before its pre-phase "
                    f"counterpart {pre_key}. Run `taskq migrate up --phase pre` "
                    f"(or a plain `taskq migrate up`) first."
                )
                # Attach typed pre-execution refusal context before raising so
                # diagnosis attributes this pre-loop refusal to the offending
                # migration and reports zero execution instead of rollback.
                attach_failure_context(
                    exc,
                    failed_migration=m,
                    is_guard_error=True,
                    pre_execution_refusal=True,
                    guard_action=(
                        "Action: run `taskq migrate up --phase pre` (or a plain "
                        "`taskq migrate up`) first, then apply the post-phase migration."
                    ),
                )
                raise exc
        eligible_keys.add(m.key)

    plans = [
        _plan_migration_execution(
            m,
            schema=schema,
            transactional_scratch=_transactional_scratch,
            plain_concurrent_indexes=_plain_concurrent_indexes,
        )
        for m in effective
    ]

    # Fail fast before any ledger write or earlier migration runs when the
    # caller holds an open transaction and this run includes migrations whose
    # resolved execution mode is non-transactional.
    if conn.is_in_transaction():
        first_nt = next((p.migration for p in plans if p.mode == "non_transactional"), None)
        if first_nt is not None:
            exc = ValueError(
                f"cannot apply non-transactional migration {first_nt.filename!r} "
                f"({first_nt.key}) while the connection is already inside a transaction: "
                "commit or roll back the caller-owned transaction before calling "
                "apply_pending()"
            )
            attach_failure_context(
                exc,
                failed_migration=first_nt,
                is_guard_error=True,
                pre_execution_refusal=True,
                guard_action=(
                    "Action: commit or roll back the caller-owned transaction before "
                    "calling apply_pending() for non-transactional migrations."
                ),
            )
            raise exc

    # The ledger must be able to record each migration file's declared mode. An
    # existing ledger is upgraded once, up front, outside any migration
    # transaction (pre-upgrade ledgers lack the column); a fresh install has no
    # ledger until the initial migration creates one mid-loop, so the ensure
    # runs lazily on the first record instead.
    ledger_ready = False
    if exists and effective:
        await _upgrade_ledger_bounded(conn, schema, ddl_lock_timeout)
        ledger_ready = True

    timescaledb_installed: bool | None = None

    async def _is_timescaledb_installed() -> bool:
        nonlocal timescaledb_installed
        if timescaledb_installed is None:
            timescaledb_installed = bool(
                await conn.fetchval(
                    "SELECT EXISTS ("
                    "SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'timescaledb'"
                    ")"
                )
            )
        return timescaledb_installed

    applied_now: list[Migration] = []
    current_migration_key: list[str] = [""]

    def _on_server_log(_conn: object, message: object) -> None:
        severity = str(
            getattr(message, "severity_en", None) or getattr(message, "severity", "NOTICE")
        )
        text = str(getattr(message, "message", message))
        logger.info(
            "migration-server-notice",
            migration=current_migration_key[0],
            severity=severity,
            message=text,
        )

    add_log_listener = getattr(conn, "add_log_listener", None)
    remove_log_listener = getattr(conn, "remove_log_listener", None)
    listener_registered = False
    if callable(add_log_listener) and callable(remove_log_listener):
        add_log_listener(_on_server_log)
        listener_registered = True

    try:
        for plan in plans:
            migration = plan.migration
            current_migration_key[0] = migration.key
            if plan.mode == "guard_error":
                # Refused before execution: no start signal, no SQL, and the
                # guard's own attribution so diagnosis names the offending file.
                logger.warning(
                    "migration-no-transaction",
                    key=migration.key,
                    filename=migration.filename,
                )
                assert plan.guard_error is not None
                attach_failure_context(plan.guard_error, failed_migration=migration)
                raise plan.guard_error
            logger.info(
                "migration-starting",
                key=migration.key,
                filename=migration.filename,
                schema=schema,
                phase=migration.phase,
                transactional=migration.use_transaction,
            )
            if on_migration_start is not None:
                # Outside the execution try: a callback failure is not a
                # migration failure, so it must not pick up failed_migration
                # context that diagnosis would report as failed SQL.
                try:
                    on_migration_start(migration)
                except Exception as exc:
                    raise MigrationStartCallbackError(migration) from exc
            try:
                match plan.mode:
                    case "transactional":
                        ledger_ready = await _execute_transactional_migration(
                            conn,
                            schema=schema,
                            migration=migration,
                            rendered_sql=plan.rendered_sql,
                            ddl_lock_timeout=ddl_lock_timeout,
                            ledger_ready=ledger_ready,
                        )
                    case "transactional_stripped":
                        logger.warning(
                            "migration-no-transaction",
                            key=migration.key,
                            filename=migration.filename,
                        )
                        # Private empty schema (disable_hypertables scratch rebuild or
                        # testing template DB): plain index DDL is equivalent and
                        # records the identical checksum + use_transaction=False.
                        ledger_ready = await _execute_stripped_statements_transactional(
                            conn,
                            schema=schema,
                            migration=migration,
                            statements=plan.statements,
                            ddl_lock_timeout=ddl_lock_timeout,
                            ledger_ready=ledger_ready,
                        )
                    case "non_transactional":
                        # No wrapping transaction: each statement commits on its own, so
                        # the ledger is written only after every statement succeeds. A
                        # failure leaves earlier statements in place and nothing recorded;
                        # idempotency makes the re-run safe (see module docstring).
                        logger.warning(
                            "migration-no-transaction",
                            key=migration.key,
                            filename=migration.filename,
                        )
                        assert plan.index_plan is not None
                        if plan.index_plan.create is not None:
                            ledger_ready = await _execute_concurrent_index_create_migration(
                                conn,
                                schema=schema,
                                migration=migration,
                                statements=plan.statements,
                                index_plan=plan.index_plan,
                                create=plan.index_plan.create,
                                ddl_lock_timeout=ddl_lock_timeout,
                                ledger_ready=ledger_ready,
                                is_timescaledb_installed=_is_timescaledb_installed,
                            )
                        elif plan.index_plan.drops:
                            ledger_ready = await _execute_concurrent_index_drop_migration(
                                conn,
                                schema=schema,
                                migration=migration,
                                statements=plan.statements,
                                index_plan=plan.index_plan,
                                ddl_lock_timeout=ddl_lock_timeout,
                                ledger_ready=ledger_ready,
                                is_timescaledb_installed=_is_timescaledb_installed,
                            )
                        else:
                            for statement in plan.statements:
                                await conn.execute(statement)
                            ledger_ready = await _record_non_transactional_applied(
                                conn,
                                schema=schema,
                                migration=migration,
                                ddl_lock_timeout=ddl_lock_timeout,
                                ledger_ready=ledger_ready,
                            )
                    case _:
                        assert_never(plan.mode)
            except Exception as exc:
                # Attach the failing migration to typed failure metadata before
                # re-raising (merging with any branch metadata already attached)
                # so diagnose_apply_failure stays accurate under --phase without
                # changing the caller-visible exception type.
                attach_failure_context(exc, failed_migration=migration)
                raise
            applied_now.append(migration)
    finally:
        if listener_registered and callable(remove_log_listener):
            remove_log_listener(_on_server_log)
    return applied_now


async def _ensure_ledger_use_transaction_column(conn: asyncpg.Connection, schema: str) -> None:
    """Add the ledger's ``use_transaction`` column if it is missing.

    The ledger is runner bookkeeping (like Rails' ``schema_migrations`` or
    Alembic's ``alembic_version``), so the runner owns its shape and upgrades
    it in place, no dedicated migration file is needed for ledgers created
    by older TaskQ versions. Pre-existing rows backfill to ``true``: every
    migration applied before this column existed ran inside a transaction.
    """
    await conn.execute(
        f'ALTER TABLE "{schema}".schema_migrations '
        "ADD COLUMN IF NOT EXISTS use_transaction boolean NOT NULL DEFAULT true"
    )


async def _upgrade_ledger_bounded(
    conn: asyncpg.Connection, schema: str, ddl_lock_timeout: float
) -> None:
    """:func:`_ensure_ledger_use_transaction_column` outside any migration
    transaction, in a transaction of its own so its lock wait is bounded.

    The ``ALTER TABLE`` takes ACCESS EXCLUSIVE on the ledger even when the
    column already exists, so it queues behind any reader of the table ,
    a worker's boot-time currency check, ``pg_dump``, an admin query, and
    every later ledger statement queues behind it. The same bound a
    migration's DDL gets applies here, for the same reason.
    """
    try:
        async with lock_bounded_transaction(conn, ddl_lock_timeout):
            await _ensure_ledger_use_transaction_column(conn, schema)
    except asyncpg.LockNotAvailableError as exc:
        raise MigrationLockTimeoutError(None, ddl_lock_timeout) from exc


async def _record_applied(conn: asyncpg.Connection, schema: str, migration: Migration) -> None:
    """Record a successfully applied migration in ``schema_migrations``."""
    await conn.execute(
        f'INSERT INTO "{schema}".schema_migrations (version, checksum, use_transaction) '
        "VALUES ($1, $2, $3)",
        migration.key,
        migration.checksum(schema),
        migration.use_transaction,
    )


def migration_lock_name(schema: str) -> str:
    """Schema-qualified migration advisory-lock name: ``taskq:migrate:{schema}``.

    Advisory locks live in a per-database namespace, so the pre-qualification
    fixed bigint key was shared by every schema in the database: two
    deployments sharing one database serialized their migrations on one
    lock, and the loser of a *cross-deployment* race, a schema with
    nothing to migrate, burned its bounded startup wait and SystemExited
    while an unrelated schema's long DDL ran. Qualifying with the schema
    gives each schema its own lock; same-schema replicas still serialize
    (the reason the lock exists, a virgin schema's bare ``CREATE TABLE``
    races two concurrent appliers).

    Deliberately the same ``taskq:{purpose}:{schema}`` shape as
    :func:`taskq.constants.schema_lock_name` (built from it). That helper
    is how every *purpose* lock in the system derives its key, one lock
    per schema and purpose (maintenance_leader, prune, archive_expiry,
    cron, migrate). *Keyed* locks, which must distinguish a resource
    within a schema, embed the schema before their key instead: the
    sliding-window bucket lock ``taskq:{schema}:sw:{name}`` (mirroring
    the bucket's Redis key) and the enqueue unique-for lock
    ``taskq:unique_for:{schema}:{actor}:{identity_key}``. Both
    conventions qualify with the schema; they differ only in where the
    distinguishing key segments sit.

    Upgrade discipline: the qualified key replaces the unqualified bigint
    outright, a mixed old/new fleet holds different keys, so an old and a
    new replica can apply migrations to the same schema concurrently
    during the deploy window. Adopt by restarting the fleet onto the new
    release rather than rolling it; the window is the deploy, not the
    steady state. (Same caveat as the schema-qualified leader locks.)
    """
    require_schema(schema)
    return schema_lock_name("migrate", schema)


_MIGRATION_TRY_LOCK_SQL: Final[str] = "SELECT pg_try_advisory_lock(hashtextextended($1, 0))"
_ADVISORY_PROBE_SAVEPOINT: Final[str] = "_taskq_migrate_lock_probe"
_ADVISORY_POLL_INITIAL_DELAY_SECS: Final[float] = 0.05
_ADVISORY_POLL_BACKOFF_FACTOR: Final[float] = 1.5
_ADVISORY_POLL_MAX_DELAY_SECS: Final[float] = 0.5
_ADVISORY_POLL_JITTER_FRACTION: Final[float] = 0.25
_ADVISORY_WAITING_LOG_INTERVAL_SECS: Final[float] = 10.0

#: Bound on how long to wait for another process's migration lock.
#:
#: Waiting migrators poll ``pg_try_advisory_lock`` with jittered exponential
#: backoff so waiting sessions stay idle with no open transaction or active
#: snapshot (avoiding ``WaitForOlderSnapshots`` deadlocks against
#: ``CREATE INDEX CONCURRENTLY``). This bounds the wait for the advisory lock
#: only; the table-lock waits of the migrations are bounded separately by
#: :data:`DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT`.
DEFAULT_MIGRATION_LOCK_TIMEOUT: float = 120.0


# ── apply-failure self-diagnosis ──────────────────────────────────────────────

# Why this lives here and not in the CLI: both failure surfaces (``migrate
# up`` and worker/UI startup via ``apply_pending_locked``) need the same
# report, and the gathering logic reads ``discover``/``list_applied``/
# ``list_invalid_indexes`` from this module, a helper module would
# circular-import them.

# Why a separate action line for startup: a worker/startup apply failure is
# retried by restarting the process (migrations are idempotent and the
# runner self-heals on retry), not by re-running the CLI, the CLI guidance
# would send operators down the wrong path. Escalate to the CLI only when
# the restart loop does not heal.
_STARTUP_ACTION_LINE = (
    "Action: restart is safe, migrations are idempotent and self-heal on retry; "
    "if the failure repeats, run `taskq migrate up` and report the output."
)


@dataclass(frozen=True, slots=True)
class ApplyFailureDiagnosis:
    """Self-diagnosis of a failed migration apply, gathered on the still-open
    connection by :func:`diagnose_apply_failure` and rendered by
    :func:`render_apply_failure_lines`."""

    headline: str
    """First line of the original error (asyncpg messages can be multiline)."""

    failed_filename: str | None
    """Filename of the migration that failed, taken from the exception's
    attached typed failure context when :func:`apply_pending` recorded one,
    else the first unrecorded migration in ``discover()`` order (a heuristic
    that misattributes under ``--phase``); ``None`` when it could not be
    determined, and always ``None`` for a file-less pre-execution refusal.
    """

    use_transaction: bool | None
    """``Migration.use_transaction`` of the failed migration; ``None`` when
    the failed migration could not be determined."""

    invalid_indexes: tuple[str, ...]
    """INVALID indexes in the schema, debris of an interrupted ``CREATE
    INDEX CONCURRENTLY``; only gathered for no-transaction failures."""

    # Why carried here: the invalid-index line names the schema and the
    # renderer must stay pure (no re-querying), so the diagnosis owns every
    # value the report needs.
    schema: str
    """Schema the report names in the INVALID-index line."""

    guard_rejected: bool = False
    """True when a pre-execution migration guard refused the file
    (``reject_transaction_control``, ``validate_no_transaction_index_statements``,
    :class:`HypertableConcurrentIndexError`, or preflight relation/table
    conflict detection in ``preflight_concurrent_index_create``) rather
    than a statement failing mid-file. The report then says nothing was
    executed and names the required correction instead of the generic
    no-transaction wording ("statements before the failure remain applied",
    "re-run, the migration is idempotent"), both false for a pre-execution
    refusal."""

    guard_action: str | None = None
    """Optional guard-specific action line (e.g. adding the hypertable
    fallback directive or resolving a conflicting schema object). When
    ``None``, guard rejections render the default fix-file action."""

    pre_execution_refusal: bool = False
    """True when the migration run itself was refused before executing any
    statements (e.g. caller-owned open transaction, missing pre-phase
    counterpart, checksum drift, or an unknown or phase-mismatched target),
    distinct from a malformed migration file rejection."""

    ran_in_transaction: bool | None = None
    """Whether the failing execution branch actually ran inside a transaction
    (so its DDL rolled back). ``None`` defaults to :attr:`use_transaction`,
    preserving backward compatibility; downgraded blocking fallbacks on
    ``-- taskq:no-transaction`` files set this to ``True``."""

    preflight_drop_committed: bool = False
    """True when a downgraded transactional fallback rolled back after an
    earlier preflight transaction had already committed dropping pre-existing
    ``INVALID`` index debris."""

    def __post_init__(self) -> None:
        # Why: the renderer branches on use_transaction whenever
        # failed_filename is set, so the pair must stay consistent, a
        # filename with use_transaction=None would silently render the
        # no-transaction wording for a failure whose nature is unknown.
        if self.failed_filename is not None and self.use_transaction is None:
            raise ValueError(
                "ApplyFailureDiagnosis: use_transaction is required when failed_filename is set"
            )


def _exception_headline(exc: Exception) -> str:
    """First line of ``str(exc)``, or the type name when that line is empty
    or whitespace, so a report never opens with ``migration failed: `` and a
    blank headline. asyncpg messages can be multiline (DETAIL/HINT lines);
    the report keeps the first line only."""
    message = str(exc)
    first_line = message.splitlines()[0] if message else ""
    return first_line if first_line.strip() else type(exc).__name__


async def diagnose_apply_failure(
    conn: asyncpg.Connection, schema: str, exc: Exception
) -> ApplyFailureDiagnosis:
    """Gather a self-diagnosis of a failed apply on the still-open conn.

    Both apply paths leave the connection reusable (a transactional failure
    rolls back; the no-transaction path never opened one), so the same conn
    can report what failed and what state the schema is in. Diagnosis must
    never mask the original error: every read is individually suppressed,
    and whatever could not be gathered degrades to the generic report
    (``failed_filename=None``).
    """
    headline = _exception_headline(exc)
    ctx = get_failure_context(exc)
    pre_execution_refusal = ctx is not None and ctx.pre_execution_refusal

    failed: Migration | None = (
        ctx.failed_migration
        if ctx is not None and isinstance(ctx.failed_migration, Migration)
        else None
    )
    if failed is None and not pre_execution_refusal:
        applied: set[str] | None = None
        with contextlib.suppress(Exception):
            applied = await list_applied(conn, schema)
        if applied is not None:
            # Fallback for exceptions from non-loop paths (e.g. the ledger
            # ensure): apply_pending applies in discover() order and stops
            # at the first failure, so the first unrecorded migration is the
            # one that failed. Best-effort only, this misattributes under
            # --phase, which is exactly why the loop attaches failure context.
            with contextlib.suppress(Exception):
                failed = next((m for m in discover() if m.key not in applied), None)

    guard_rejected = (
        isinstance(exc, HypertableConcurrentIndexError)
        or pre_execution_refusal
        or (ctx is not None and ctx.is_guard_error)
    )
    guard_action = ctx.guard_action if ctx is not None else None

    if ctx is not None and ctx.ran_in_transaction is not None:
        ran_in_transaction: bool | None = ctx.ran_in_transaction
    else:
        ran_in_transaction = failed.use_transaction if failed is not None else None

    preflight_drop_committed = ctx is not None and ctx.preflight_drop_committed

    invalid: list[str] = []
    if failed is not None and not guard_rejected and ran_in_transaction is False:
        with contextlib.suppress(Exception):
            invalid = await list_invalid_indexes(conn, schema)

    return ApplyFailureDiagnosis(
        headline=headline,
        failed_filename=failed.filename if failed is not None else None,
        use_transaction=failed.use_transaction if failed is not None else None,
        invalid_indexes=tuple(invalid),
        schema=schema,
        guard_rejected=guard_rejected,
        guard_action=guard_action,
        pre_execution_refusal=pre_execution_refusal,
        ran_in_transaction=ran_in_transaction,
        preflight_drop_committed=preflight_drop_committed,
    )


def render_apply_failure_lines(d: ApplyFailureDiagnosis, *, startup: bool = False) -> list[str]:
    """Render a diagnosis as report lines (CLI stderr / startup SystemExit).

    ``startup=False`` reproduces the ``migrate up`` CLI report verbatim;
    ``startup=True`` swaps only the action line for the restart-safe
    variant (:data:`_STARTUP_ACTION_LINE`), except for guard rejections and
    pre-execution run refusals, where neither action line is truthful (nothing
    executed, and re-run or restart fails identically until the file, caller
    transaction, phase ordering, target, checksum drift, or schema conflict is
    fixed), so those render the same corrective guidance either way.
    """
    if d.failed_filename is None and d.pre_execution_refusal:
        # A refusal that names no migration (such as an unknown target or
        # checksum drift): there is no rollback and no pending file to blame,
        # so stay on corrective guidance instead of the generic/restart line.
        return [
            f"migration run refused: {d.headline}",
            "Nothing was executed: the migration run was refused before any statement ran.",
            d.guard_action or "Action: fix the invocation and re-run `taskq migrate up`.",
        ]

    if d.failed_filename is not None and (d.guard_rejected or d.pre_execution_refusal):
        guard_action = (
            d.guard_action
            or "Action: fix the rejected migration file and re-run `taskq migrate up`."
        )
        summary = (
            "Nothing was executed: the migration run was refused before any statement ran."
            if d.pre_execution_refusal
            else "Nothing was executed: the file was rejected by the pre-execution "
            "migration guard before any statement ran."
        )
        return [
            f"migration {d.failed_filename} failed: {d.headline}",
            summary,
            guard_action,
        ]

    effective_tx = d.use_transaction if d.ran_in_transaction is None else d.ran_in_transaction

    if startup:
        action = _STARTUP_ACTION_LINE
    elif d.failed_filename is None:
        action = (
            "Action: fix the error and re-run `taskq migrate up`, already-applied "
            "migrations are skipped."
        )
    elif effective_tx:
        action = "Action: fix the error and re-run `taskq migrate up`."
    else:
        action = (
            "Action: re-run `taskq migrate up`, the migration is idempotent and "
            "drops/rebuilds the debris itself."
        )

    if d.failed_filename is None:
        return [f"migration failed: {d.headline}", action]
    if effective_tx:
        if d.preflight_drop_committed:
            return [
                f"migration {d.failed_filename} failed: {d.headline}",
                "Its downgraded transactional build rolled back and the migration was "
                "NOT recorded in the ledger, though an earlier preflight transaction "
                "already dropped the pre-existing INVALID index debris.",
                action,
            ]
        return [
            f"migration {d.failed_filename} failed: {d.headline}",
            "It ran in a transaction and rolled back: nothing from the migration was applied.",
            action,
        ]
    lines = [
        f"migration {d.failed_filename} failed: {d.headline}",
        "It ran WITHOUT a transaction (-- taskq:no-transaction): statements "
        "before the failure remain applied, and the migration was NOT recorded "
        "in the ledger.",
    ]
    if d.invalid_indexes:
        names = ", ".join(d.invalid_indexes)
        lines.append(
            f'INVALID index(es) in schema "{d.schema}": {names}, an interrupted '
            "CREATE INDEX CONCURRENTLY left them behind."
        )
    lines.append(action)
    return lines


@contextlib.asynccontextmanager
async def migration_advisory_lock(
    conn: asyncpg.Connection,
    lock_timeout: float = DEFAULT_MIGRATION_LOCK_TIMEOUT,
    *,
    schema: str,
    prefer_sql: bool = False,
) -> AsyncGenerator[None]:
    """Hold *schema*'s migration advisory lock and yield ``None``.

    The PostgreSQL floor is checked before session state changes or the lock
    wait. The lock/reset/release protocol is shared with the internal migration
    runners, which additionally reuse the probe's capability answer. Once
    acquired, the widened unlimited (``0``) session timeout GUCs persist on the
    winning connection after exit (callers supplying a reusable connection must
    close it or restore those GUCs themselves), whereas a losing contender is
    returned untouched. *prefer_sql* asks the server for its version when the
    connection reaches it through a pooler whose startup metadata cannot be
    trusted.
    """
    async with _migration_advisory_lock_with_capabilities(
        conn, lock_timeout, schema=schema, prefer_sql=prefer_sql
    ):
        yield


_AdvisoryUnlockReason: TypeAlias = Literal[  # noqa: UP040  # Why: consistent with TypeAlias style in this module.
    "normal_release",
    "abandoned_probe_timeout",
    "abandoned_probe_cancelled",
]


async def _release_advisory_lock_bounded(
    conn: asyncpg.Connection,
    lock_name: str,
    *,
    reason: _AdvisoryUnlockReason = "normal_release",
) -> None:
    """Release *lock_name* on *conn* to zero within :data:`CLOSE_TIMEOUT_SECS`.

    Delegates verdict-reading and bounded reentrant draining to
    :func:`taskq._advisory.release_session_advisory_lock_bounded`. Never
    re-raises so teardown cannot wedge on a dead server or mask the caller's
    original exception.
    """
    result = await release_session_advisory_lock_bounded(
        conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike structurally at runtime.
        lock_name,
        timeout_s=CLOSE_TIMEOUT_SECS,
    )
    if result.outcome == "released":
        return
    if result.outcome == "session_closed":
        # A closed PostgreSQL session cannot hold a session-level advisory lock
        # regardless of whether it closed before or mid-unlock; never emit the
        # stranding warning event for it.
        if result.error is not None:
            logger.debug(
                "migration-advisory-unlock-session-closed",
                lock_name=lock_name,
                reason=reason,
                outcome="session_closed",
                backend_pid=conn_backend_pid(conn),
                error_type=type(result.error).__name__,
                error=safe_exception_message(result.error) or type(result.error).__name__,
            )
        return
    if result.outcome == "not_held" and reason != "normal_release":
        # Abandoned in-flight probe may not have acquired the lock server-side.
        return

    backend_pid = conn_backend_pid(conn)
    if result.outcome == "timeout":
        err = result.error
        logger.warning(
            "migration-advisory-unlock-failed",
            lock_name=lock_name,
            reason=reason,
            outcome="timeout",
            timeout_s=CLOSE_TIMEOUT_SECS,
            backend_pid=backend_pid,
            error_type=type(err).__name__ if err is not None else "TimeoutError",
            error=safe_exception_message(err) or "TimeoutError"
            if err is not None
            else "TimeoutError",
        )
        return
    if result.outcome == "not_held":
        logger.warning(
            "migration-advisory-unlock-failed",
            lock_name=lock_name,
            reason=reason,
            outcome="not_held",
            backend_pid=backend_pid,
            error_type="AdvisoryLockNotHeld",
            error="pg_advisory_unlock returned False; lock was not held by this session",
        )
        return
    if result.outcome == "unconfirmed":
        detail = (
            "the session still held the advisory lock after the bounded release drain"
            if result.drain_exhausted
            else "pg_advisory_unlock returned no boolean verdict"
        )
        logger.warning(
            "migration-advisory-unlock-failed",
            lock_name=lock_name,
            reason=reason,
            outcome="unconfirmed",
            drain_exhausted=result.drain_exhausted,
            released_count=result.released_count,
            backend_pid=backend_pid,
            error_type="AdvisoryUnlockUnconfirmed",
            error=detail,
        )
        return
    if result.outcome == "error":
        err = result.error
        logger.warning(
            "migration-advisory-unlock-failed",
            lock_name=lock_name,
            reason=reason,
            outcome="error",
            backend_pid=backend_pid,
            error_type=type(err).__name__ if err is not None else "Exception",
            error=(safe_exception_message(err) or type(err).__name__)
            if err is not None
            else "advisory unlock failed",
        )
        return
    assert_never(result.outcome)


async def _rollback_advisory_probe_savepoint(conn: asyncpg.Connection) -> None:
    """Roll back and release the advisory-probe savepoint within :data:`CLOSE_TIMEOUT_SECS`.

    Restores a caller-owned transaction out of aborted state (SQLSTATE 25P02)
    after a cancelled or timed-out ``pg_try_advisory_lock`` probe so the
    subsequent compensating ``pg_advisory_unlock`` can run cleanly without
    losing prior work in the caller's outer transaction.
    """
    is_closed_fn = getattr(conn, "is_closed", None)
    if callable(is_closed_fn) and bool(is_closed_fn()):
        return
    try:
        async with asyncio.timeout(CLOSE_TIMEOUT_SECS):
            await conn.execute(f"ROLLBACK TO SAVEPOINT {_ADVISORY_PROBE_SAVEPOINT}")
            await conn.execute(f"RELEASE SAVEPOINT {_ADVISORY_PROBE_SAVEPOINT}")
    except Exception as exc:
        logger.debug(
            "migration-advisory-probe-savepoint-rollback-failed",
            backend_pid=conn_backend_pid(conn),
            error_type=type(exc).__name__,
            error=safe_exception_message(exc) or type(exc).__name__,
        )


async def _compensate_abandoned_probe(
    conn: asyncpg.Connection,
    lock_name: str,
    *,
    reason: _AdvisoryUnlockReason,
    rollback_savepoint: bool,
    release_lock: bool,
) -> None:
    """Recover a caller-transaction savepoint (if active) and drain any
    server-granted advisory lock after an abandoned try-lock probe."""
    if rollback_savepoint:
        await _rollback_advisory_probe_savepoint(conn)
    if release_lock:
        await _release_advisory_lock_bounded(conn, lock_name, reason=reason)


@contextlib.asynccontextmanager
async def _migration_advisory_lock_with_capabilities(
    conn: asyncpg.Connection,
    lock_timeout: float = DEFAULT_MIGRATION_LOCK_TIMEOUT,
    *,
    schema: str,
    prefer_sql: bool = False,
) -> AsyncGenerator[PgCapabilities]:
    """Hold *schema*'s migration advisory lock on *conn*, with a bounded wait.

    Extracted so the CLI and :func:`apply_pending_locked` serialize on the same
    lock without duplicating the acquire/reset/release protocol. The CLI cannot
    delegate to ``apply_pending_locked``: it owns the connection so it
    can run ``_report_up_failure`` diagnostics on it after a failure, and
    ``apply_pending_locked`` converts failures to ``SystemExit`` before that
    could run.

    The lock key is :func:`migration_lock_name`, schema-qualified, because
    advisory locks are database-scoped and an unqualified key serializes
    every schema in the database (see that function's docstring for the
    cross-deployment failure mode and the mixed-fleet adopt note).
    ``schema`` is required, not defaulted: a silent default would point at
    one fixed schema while the caller's settings name another, the same
    defect class the qualification itself fixes.

    A caller-owned transaction is not refused: assigning ``0`` *disables* a
    running ``transaction_timeout`` timer rather than retargeting it, so the
    widening below still protects the apply body when the caller arrived with
    one. What it cannot protect is the probe and the lock wait that precede
    that widening: a caller timer shorter than those is the caller's own
    FATAL, and it surfaces as a closed connection rather than as the
    contention ``SystemExit`` below.

    ``lock_timeout`` bounds the capability probe and the non-blocking
    ``pg_try_advisory_lock`` poll loop via a monotonic client deadline. Idle
    waiting sessions never open a transaction or hold a snapshot while
    contended, preventing ``40P01`` deadlocks against
    ``CREATE INDEX CONCURRENTLY``'s ``WaitForOlderSnapshots`` (a caller-owned
    connection that arrived already inside an open transaction polls inside
    that transaction until :func:`apply_pending` refuses any pending
    non-transactional migration). Session timeout GUCs (``lock_timeout``,
    ``statement_timeout``, ``transaction_timeout``) are widened to unlimited
    (``0``) **only after acquiring the lock**, so a caller-owned connection
    that loses the race is returned untouched. On the winning connection, those
    widened ``0`` values are deliberately **not** restored on exit and persist
    on the connection afterward; callers supplying a reusable connection must
    close it or restore those GUCs themselves before returning it to a pool.
    ``0`` waits indefinitely for both the probe and lock; negative, non-finite,
    and sub-millisecond values are refused with ``ValueError``, the same rule
    ``ddl_lock_timeout`` follows.

    Raises :class:`SystemExit` on contention rather than blocking until the
    container platform kills the process.
    """
    lock_name = migration_lock_name(schema)
    _validate_timeout_bound(lock_timeout, "lock_timeout")
    # Refuse an unsupported server before changing session state or waiting
    # behind another migrator. Otherwise lock contention masks the actionable
    # version refusal with a misleading timeout. Yield the answer so the apply
    # does not repeat the pooler fallback query. The existing lock bound also
    # covers the probe; zero is the caller's explicit unlimited-wait choice.
    try:
        if lock_timeout > 0:
            async with asyncio.timeout(lock_timeout):
                capabilities = require_supported_pg(
                    await probe_pg_capabilities(conn, prefer_sql=prefer_sql)
                )
        else:
            capabilities = require_supported_pg(
                await probe_pg_capabilities(conn, prefer_sql=prefer_sql)
            )
    except TimeoutError as exc:
        timing = f" after {lock_timeout}s" if lock_timeout > 0 else ""
        raise _CapabilityProbeTimeoutError(
            f"PostgreSQL capability probe timed out before migration lock "
            f"acquisition{timing}; check the server or pooler connection, then retry."
        ) from exc

    contention_msg = (
        f"could not acquire the migration advisory lock within {lock_timeout}s: "
        "another process is applying migrations (or is wedged holding the lock), "
        "or the database/pooler connection or lock-probe query stalled or timed out. "
        "Migrations must run once, from a single pre-deploy job or init "
        "container -- not from every replica."
    )
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    deadline = started_at + lock_timeout if lock_timeout > 0 else None
    delay = _ADVISORY_POLL_INITIAL_DELAY_SECS
    last_waiting_log_at: float | None = None

    is_in_tx_fn = getattr(conn, "is_in_transaction", None)

    while True:
        # Scope the try-lock probe in an explicit SQL SAVEPOINT whenever the
        # caller arrived inside an open transaction (covering both BEGIN and
        # asyncpg conn.transaction()). A cancelled or timed-out probe aborts
        # only the subtransaction, so rolling back to the savepoint clears
        # 25P02 and allows the compensating pg_advisory_unlock to succeed while
        # preserving the caller's outer transaction.
        in_tx = callable(is_in_tx_fn) and bool(is_in_tx_fn())
        savepoint_active = False
        lock_maybe_held = False
        probe_timeout: asyncio.Timeout | None = None
        probe_phase = True
        try:
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise SystemExit(contention_msg)
                probe_timeout = asyncio.timeout(remaining)

            async with probe_timeout if probe_timeout is not None else contextlib.nullcontext():
                if in_tx:
                    await conn.execute(f"SAVEPOINT {_ADVISORY_PROBE_SAVEPOINT}")
                    savepoint_active = True
                lock_maybe_held = True
                acquired = bool(await conn.fetchval(_MIGRATION_TRY_LOCK_SQL, lock_name))
                if not acquired:
                    lock_maybe_held = False
            probe_phase = False

            if savepoint_active:
                async with asyncio.timeout(CLOSE_TIMEOUT_SECS):
                    await conn.execute(f"RELEASE SAVEPOINT {_ADVISORY_PROBE_SAVEPOINT}")
                savepoint_active = False
        except TimeoutError as exc:
            # If the probe (or post-grant savepoint cleanup) timed out while in
            # flight, Postgres may already have granted the session lock; recover
            # the savepoint (if inside a caller transaction) and release the lock
            # so a caller-owned connection cannot exit as a wedged holder. Only
            # convert to the lock-deadline SystemExit when our bounded probe
            # deadline actually expired; driver query timeouts and savepoint
            # cleanup timeouts propagate directly instead of blaming contention.
            if savepoint_active or lock_maybe_held:
                await shield_until_complete(
                    _compensate_abandoned_probe(
                        conn,
                        lock_name,
                        reason="abandoned_probe_timeout",
                        rollback_savepoint=savepoint_active,
                        release_lock=lock_maybe_held,
                    )
                )
            if probe_phase and probe_timeout is not None and probe_timeout.expired():
                raise SystemExit(contention_msg) from exc
            raise
        except asyncio.CancelledError:
            if savepoint_active or lock_maybe_held:
                await shield_until_complete(
                    _compensate_abandoned_probe(
                        conn,
                        lock_name,
                        reason="abandoned_probe_cancelled",
                        rollback_savepoint=savepoint_active,
                        release_lock=lock_maybe_held,
                    )
                )
            raise
        except BaseException:
            if savepoint_active:
                await shield_until_complete(_rollback_advisory_probe_savepoint(conn))
            raise
        if acquired:
            break
        now = loop.time()
        if deadline is not None and now >= deadline:
            raise SystemExit(contention_msg)
        if (
            last_waiting_log_at is None
            or (now - last_waiting_log_at) >= _ADVISORY_WAITING_LOG_INTERVAL_SECS
        ):
            logger.info(
                "migration-advisory-lock-waiting",
                schema=schema,
                elapsed_s=round(now - started_at, 3),
                timeout_s=lock_timeout,
            )
            last_waiting_log_at = now
        jitter = 1.0 + random.uniform(  # noqa: S311  # Why: non-cryptographic poll backoff jitter.
            -_ADVISORY_POLL_JITTER_FRACTION, _ADVISORY_POLL_JITTER_FRACTION
        )
        sleep_for = delay * jitter
        if deadline is not None:
            sleep_for = min(sleep_for, max(0.0, deadline - now))
        if sleep_for > 0:
            await asyncio.sleep(sleep_for)
        delay = min(delay * _ADVISORY_POLL_BACKOFF_FACTOR, _ADVISORY_POLL_MAX_DELAY_SECS)

    # Lock is held from this point forward; ensure unlock on every exit path,
    # including cancellation during post-acquire GUC widening.
    try:
        # Reset/widen session GUCs only after winning the lock so a contended
        # caller-owned connection is returned without mutated session state.
        try:
            await conn.execute("SET lock_timeout = 0")
        except Exception as exc:
            logger.warning(
                "migration-lock-timeout-reset-failed",
                operation="widen_after_advisory_lock",
                target_lock_timeout="0",
                residual_lock_timeout="unchanged",
                backend_pid=conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        try:
            await conn.execute("SET statement_timeout = 0")
        except Exception as exc:
            logger.warning(
                "migration-statement-timeout-widen-failed",
                backend_pid=conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        try:
            await conn.execute("SET transaction_timeout = 0")
        except Exception as exc:
            logger.warning(
                "migration-transaction-timeout-widen-failed",
                backend_pid=conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        yield capabilities
    finally:
        await shield_until_complete(
            _release_advisory_lock_bounded(conn, lock_name, reason="normal_release")
        )


async def apply_pending_locked(
    dsn: str | None = None,
    *,
    schema: str,
    phase: Phase | None = "pre",
    target: str | None = None,
    max_steps: int | None = None,
    conn: asyncpg.Connection | None = None,
    conn_factory: ConnFactory | None = None,
    pg_provider: PgCredentialProvider | None = None,
    close_pg_provider: bool = False,
    lock_timeout: float = DEFAULT_MIGRATION_LOCK_TIMEOUT,
    ddl_lock_timeout: float = DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT,
    allow_checksum_drift: bool = False,
    direct_tls: bool = False,
    prefer_sql: bool = False,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    on_migration_start: Callable[[Migration], None] | None = None,
) -> list[Migration]:
    """Apply pending migrations under a session-level advisory lock.

    Polls ``pg_try_advisory_lock`` with jittered exponential backoff to
    prevent concurrent startup races while keeping idle waiters free of open
    transactions or snapshots (preventing ``WaitForOlderSnapshots`` deadlocks
    against ``CREATE INDEX CONCURRENTLY``), applies pending migrations, and
    releases the lock.

    *connect_timeout* bounds the ``dsn`` source's TCP/TLS handshake per host
    (``TASKQ_PG_CONNECT_TIMEOUT``); on the ``pg_provider`` source it bounds
    the credential fetch and that handshake under one envelope. The other two
    sources bring their own connection. Without it a black-holed endpoint
    costs asyncpg's 60 s default before startup gives up, on the very path a
    rollout waits on.

    *prefer_sql* asks the server for its version instead of trusting the
    startup packet's (see ``probe_pg_capabilities``): the one-shot CLI/UI
    connection dials the configured DSN, which the operator's ``pg_is_pooled``
    declaration says may be a transaction-mode pooler whose startup answer is
    not evidence about the server behind it.

    ``lock_timeout`` bounds the capability probe and the ``pg_try_advisory_lock``
    poll loop via a monotonic client-side deadline (contenders that time out
    leave caller-owned session GUCs untouched). Only **after** acquiring the
    lock are the session's ``lock_timeout``, ``statement_timeout``, and
    ``transaction_timeout`` GUCs widened to unlimited (``0``) so caller- or
    role-supplied defaults cannot abort a long DDL statement or kill the
    session mid-build (either would fail identically on every retry). On a
    winning caller-owned connection (``conn=``), those widened ``0`` session
    GUCs are deliberately **not** restored on exit and persist after this call
    returns — callers reusing that connection must close it or restore those
    GUCs themselves — whereas a losing contender connection is returned
    untouched. Each migration then bounds its own DDL lock waits with
    ``ddl_lock_timeout`` (see :func:`apply_pending`): plain table-scan work is
    not interrupted by ``lock_timeout``, while ``CREATE INDEX CONCURRENTLY``
    honours ``lock_timeout`` during its internal lock acquisitions and
    older-writer snapshot waits (pass ``ddl_lock_timeout=0`` for the explicit
    unlimited-wait opt-out). Pass ``lock_timeout=0`` to wait indefinitely for
    both the probe and advisory lock. A caller-owned connection that arrives already
    inside an open transaction polls inside that transaction until
    :func:`apply_pending` refuses any pending non-transactional migration.
    Losing the race raises :class:`SystemExit` naming the contention, rather
    than hanging until the platform kills the container.

    ``allow_checksum_drift`` passes through to :func:`apply_pending`: a
    ledger checksum that no longer matches the bundled files refuses the
    run (as :class:`ChecksumDriftError`, converted to ``SystemExit`` by
    this wrapper's failure handling) unless the flag is set. Startup
    callers (``--migrate``, ``TASKQ_MIGRATE_ON_START``) should leave it
    False: a drifted ledger is exactly the state a fleet must not start
    on.

    ``on_migration_start`` passes through to :func:`apply_pending`: a
    synchronous, fast, nonblocking hook called once per migration about to
    execute, after its ``migration-starting`` log line and before its first
    statement.

    Connection sources (mutually exclusive):
    * ``conn``, pre-constructed, caller-owned; not closed here.
    * ``conn_factory``, zero-arg async factory; closed in ``finally``.
    * ``dsn``, ``asyncpg.connect(dsn)``; closed in ``finally``.
    * ``dsn`` with ``pg_provider``, a dedicated connection built through
      :func:`taskq.auth.make_dedicated_conn_factory`, so every physical
      connection authenticates with a freshly issued credential; closed in
      ``finally``.

    ``direct_tls`` applies to both ``dsn`` sources (the caller owns the
    credential and transport of the other two): it opts the migration
    connection into PostgreSQL direct TLS and validates the DSN's sslmode
    through :func:`taskq.connections.direct_tls_kwargs`, so a migrate-on-start
    path never negotiates a different TLS mode than the pools it precedes. A
    misconfigured DSN is refused with :class:`ValueError` before any
    credential is fetched or any connection opened.

    ``pg_provider`` supplies the connection's password and, when its
    username wins the standard role-precedence rules, its user. It requires
    ``dsn`` and is mutually exclusive with ``conn`` and ``conn_factory``.

    ``close_pg_provider`` hands the provider's teardown to this call, exactly
    as ``TaskQ(close_pg_provider=True)`` does. It defaults to False because
    ownership is never inferred from an opaque provider: the caller keeps it
    and may back several connections with the same instance. An opted-in
    provider is released after the connection it authenticated, each bounded
    by :data:`CLOSE_TIMEOUT_SECS` (5 s by default; up to two sequential close
    bounds when both an owned connection and an opted-in provider close).
    Connection-source validation, credential-factory construction and
    direct-TLS validation happen before ownership transfers, so those
    rejections never close it. Later migration validation and runtime
    failures close it normally once ownership has transferred. To reuse a
    provider across calls, leave ``close_pg_provider=False`` on every call.
    Once ownership transfers, an opted-in provider is released on every exit
    (normal return, error, or cancellation); use a fresh provider for the
    next call.

    Error and cancellation contract (this is the recommended entry point for
    CLI ``--migrate`` and admin sidecar ``TASKQ_MIGRATE_ON_START`` paths):

    * Pre-ownership configuration rejections escape directly before any
      credential fetch, socket open, or provider ownership transfer:
      :class:`TypeError` for a non-``bool`` ``close_pg_provider``;
      :class:`ValueError` for invalid connection-source combinations,
      ``close_pg_provider=True`` without ``pg_provider``, or an unusable
      ``direct_tls`` configuration on either static or provider-backed DSN.
    * Post-transfer operational failures (credential fetch, connect, lock
      contention, capability-probe timeout, migration validation, or SQL
      errors) are converted to :class:`SystemExit` so the calling process
      aborts cleanly.
    * Three post-transfer exits propagate without conversion to
      :class:`SystemExit`: :class:`UnsupportedPostgresVersionError` (the
      diagnosis machinery reports schema state, which says nothing useful
      about a server that is merely too old, and the typed error already
      carries the actionable remedy), :class:`MigrationStartCallbackError`
      (an ``on_migration_start`` hook raised before any SQL for that
      migration ran, which diagnosis would misreport as a failed migration),
      and :class:`asyncio.CancelledError`.

    Cleanup still runs on every post-transfer exit (including those three
    propagating exits): ``_migration_advisory_lock_with_capabilities``'s
    ``finally`` releases any held advisory lock, and
    ``apply_pending_locked``'s outer ``finally`` closes any owned connection
    and then any opted-in provider, connection first so the provider
    outlives everything it authenticated. Both close attempts are bounded
    and shielded from cancellation, so teardown cannot wedge startup or skip
    the provider, and close failures do not mask the primary outcome. A
    timeout bounds the attempt; it does not guarantee that the underlying
    resource finished closing.

    ``phase`` defaults to ``"pre"`` because this entry point fires on
    process lifecycle events nobody sequences, a pod restart, a rollout,
    an autoscale event, not on an operator's decision. A post-phase
    migration exists precisely to be withheld until the whole fleet is
    confirmed upgraded, and no single process can know that, so applying
    one here would let a restart close a rolling-deploy overlap window
    mid-rollout. Dropping the old single-column idempotency index while
    the not-yet-upgraded half of the fleet is still issuing
    ``ON CONFLICT (idempotency_key)`` takes that half's ENTIRE enqueue
    path down: the arbiter index is resolved at plan time, so every
    enqueue fails regardless of row values. The post phase stays behind
    the operator's explicit ``taskq migrate up --phase post``; pass
    ``phase=None`` to apply every phase from a context that has that
    knowledge.
    """
    if not isinstance(close_pg_provider, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime boundary guard; an untyped truthy value must not silently transfer ownership.
        raise TypeError(
            "apply_pending_locked: 'close_pg_provider' must be a bool, "
            f"got {type(close_pg_provider).__name__}"
        )
    if close_pg_provider and pg_provider is None:
        raise ValueError("apply_pending_locked: 'close_pg_provider=True' requires 'pg_provider'")
    if pg_provider is not None:
        if conn is not None or conn_factory is not None:
            raise ValueError(
                "apply_pending_locked: 'pg_provider' is mutually exclusive with "
                "'conn' and 'conn_factory'"
            )
        if dsn is None:
            raise ValueError("apply_pending_locked: 'pg_provider' requires 'dsn'")
    if conn is not None and conn_factory is not None:
        raise ValueError("apply_pending_locked: provide 'conn' or 'conn_factory', not both")
    if dsn is not None and (conn is not None or conn_factory is not None):
        raise ValueError(
            "apply_pending_locked: 'dsn' is mutually exclusive with 'conn' and 'conn_factory'"
        )
    if conn is None and conn_factory is None and dsn is None:
        raise ValueError("apply_pending_locked: provide 'dsn', 'conn', or 'conn_factory'")

    owns_conn = conn is None  # factory/provider/DSN -> we close; caller-owned -> we don't
    # Everything the connection source needs is prepared before the try: a
    # rejection here must surface as ValueError/TypeError, not the SystemExit
    # below, and must leave the caller's provider untouched.
    provider_factory: ConnFactory | None = None
    tls_kwargs: DirectTlsKwargs = {}
    if pg_provider is not None:
        assert dsn is not None  # guarded by validation above
        provider_factory = make_dedicated_conn_factory(
            dsn, pg_provider, connect_timeout=connect_timeout, direct_tls=direct_tls
        )
    elif pg_provider is None and conn is None and conn_factory is None:
        assert dsn is not None  # guarded by validation above
        tls_kwargs = direct_tls_kwargs(direct_tls, dsn=dsn)

    c: asyncpg.Connection | None = None
    try:
        if conn is not None:
            c = conn
        elif conn_factory is not None:
            c = await conn_factory()
        elif provider_factory is not None:
            # The credential fetch happens inside the factory, before asyncpg
            # parses the DSN, so it shares the connect budget here or a hung
            # token endpoint parks startup for as long as it takes to answer.
            c = await open_within_connect_budget(provider_factory(), budget=connect_timeout)
        else:
            assert dsn is not None  # guarded by validation above
            c = await asyncpg.connect(dsn, timeout=connect_timeout, **tls_kwargs)
        async with _migration_advisory_lock_with_capabilities(
            c, lock_timeout, schema=schema, prefer_sql=prefer_sql
        ) as capabilities:
            applied = await apply_pending(
                c,
                schema=schema,
                phase=phase,
                target=target,
                max_steps=max_steps,
                ddl_lock_timeout=ddl_lock_timeout,
                allow_checksum_drift=allow_checksum_drift,
                _pg_capabilities=capabilities,
                on_migration_start=on_migration_start,
            )
        if applied:
            logger.info("migrations-applied-before-startup", count=len(applied))
        else:
            logger.info("no-pending-migrations")
        return applied
    except SystemExit:
        # Lock-contention exit above is already precise; do not re-wrap it as
        # "migration failed", which would misreport a queueing problem as a
        # broken migration.
        raise
    except _CapabilityProbeTimeoutError as exc:
        # The probe connection is wedged, not merely a migration in a failed
        # state. Running diagnostics on it would hang past the probe's bound.
        raise SystemExit(str(exc)) from exc
    except UnsupportedPostgresVersionError:
        # Same reasoning, for the server-version refusal: the message names
        # the detected version, the floor, and the upgrade path, and the
        # diagnosis below would staple unrelated schema state onto it.
        raise
    except MigrationStartCallbackError:
        # The callback ran before any SQL for that migration, so the diagnosis
        # below would report a failed migration that never started. The cause
        # that made the callback raise is already on __cause__.
        raise
    except Exception as exc:
        if c is None:
            # The conn was never acquired (conn_factory, provider_factory, or
            # asyncpg.connect raised): there is nothing to diagnose on, keep
            # the generic wrap.
            raise SystemExit(f"migration failed, aborting startup: {exc}") from exc
        diagnosis: ApplyFailureDiagnosis | None = None
        with contextlib.suppress(Exception):
            # Best-effort: the conn is still open (both apply paths leave it
            # reusable), so report which migration failed and what state the
            # schema is in instead of escaping a raw error. Diagnosis must
            # never mask the original error, any surprise falls back to the
            # generic wrap below.
            diagnosis = await diagnose_apply_failure(c, schema, exc)
        if diagnosis is None:
            raise SystemExit(f"migration failed, aborting startup: {exc}") from exc
        # Why one ", "-joined line: startup logs are grepped, not read as
        # paragraphs, and the prefix stays stable for existing alerting
        # rules pinned on it.
        raise SystemExit(
            "migration failed, aborting startup: "
            + ", ".join(render_apply_failure_lines(diagnosis, startup=True))
        ) from exc
    finally:
        # LIFO: the connection was authenticated by a credential the provider
        # issued, so it drains first and the provider outlives it. The nested
        # try/finally keeps a failing or cancelled connection close from
        # skipping the provider release. Both closes are bounded because this
        # finally runs before any lifespan exit stack exists, so an unbounded
        # close would wedge CLI/UI startup forever, and shielded so an outer
        # cancellation settles them before it propagates. The advisory unlock
        # belongs to migration_advisory_lock's own finally, so only owned
        # teardown remains here.
        try:
            if c is not None and owns_conn:
                await shield_until_complete(close_conn_bounded(c, "migrate", CLOSE_TIMEOUT_SECS))
        finally:
            if close_pg_provider and pg_provider is not None:
                await shield_until_complete(
                    close_provider_bounded(pg_provider, "migrate", CLOSE_TIMEOUT_SECS)
                )

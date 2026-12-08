"""Migration runner.

Forward-only by design. The runner:

1. Discovers ``*.sql`` files under :mod:`taskq.migrations` in lexicographic
   order, the naming convention is ``{ver}_{nn}_{pre|post}_{description}.sql``.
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
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Final, Literal, TypeAlias

import asyncpg
import structlog

from taskq._advisory import release_session_advisory_lock_bounded
from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq.backend._pg_capabilities import (
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.connections import DEFAULT_PG_CONNECT_TIMEOUT, direct_tls_kwargs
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
    "Phase",
    "SchemaStatus",
    "apply_pending",
    "apply_pending_locked",
    "checksum_drifts",
    "diagnose_apply_failure",
    "discover",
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

_DOLLAR_TAG_RE = re.compile(
    r"\$[^\W\d][\w]*\$|\$\$"
)  # tags follow identifier rules (Unicode-aware, no digits first)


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
    regular tables."""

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
#: Bounds the wait only: a statement that already holds its lock (an index
#: build) is never interrupted by ``lock_timeout``. Override per call with
#: ``apply_pending(..., ddl_lock_timeout=...)``; ``0`` waits indefinitely.
DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT: float = 30.0


class MigrationLockTimeoutError(RuntimeError):
    """A migration run's DDL waited ``ddl_lock_timeout`` for a table lock and
    gave up.

    ``migration`` is the migration whose DDL timed out, or ``None`` when the
    wait was the runner's own upgrade of the ``schema_migrations`` ledger.
    ``rolled_back`` is ``True`` for transactional migrations, downgraded
    transactional blocking fallbacks, and the ledger upgrade, and ``False``
    for autocommit ``-- taskq:no-transaction`` statements (prior statements or
    an ``INVALID`` index may remain, and re-running is safe and self-healing).
    ``prior_preflight_drop_committed`` is ``True`` only when a downgraded
    transactional fallback rolled back after an earlier preflight transaction
    had already committed dropping pre-existing ``INVALID`` index debris.
    Raised in place of the driver's ``LockNotAvailableError`` (kept as the
    cause) so the report names what waited, the bound that expired, and the
    remedy rather than the bare ``canceling statement due to lock timeout``.
    """

    def __init__(
        self,
        migration: Migration | None,
        timeout: float,
        *,
        rolled_back: bool = True,
        prior_preflight_drop_committed: bool = False,
    ) -> None:
        self.migration = migration
        self.timeout = timeout
        self.rolled_back = rolled_back
        self.prior_preflight_drop_committed = prior_preflight_drop_committed
        if migration is not None:
            subject = f"migration {migration.filename}"
            what = "a lock on a table it alters"
            if rolled_back and prior_preflight_drop_committed:
                outcome = (
                    "The downgraded transactional build rolled back and the migration was "
                    "NOT recorded in the ledger, though an earlier preflight transaction "
                    "already dropped the pre-existing INVALID index debris. Re-running is "
                    "safe and self-healing."
                )
            elif rolled_back:
                outcome = "The migration rolled back and nothing was applied."
            else:
                outcome = (
                    "It ran WITHOUT a transaction (-- taskq:no-transaction), so it did "
                    "NOT roll back: prior statements or an INVALID index may remain, "
                    "and the migration was NOT recorded in the ledger. Re-running is "
                    "safe and self-healing."
                )
        else:
            subject = "the schema_migrations ledger upgrade"
            what = "a lock on the ledger table"
            outcome = "It rolled back; no migration was applied or recorded."
        super().__init__(
            f"{subject} waited {timeout}s for {what} and gave up (ddl_lock_timeout): "
            "another session holds a conflicting lock on it, a long-running or "
            "idle-in-transaction connection, pg_dump, or an admin query. "
            f"{outcome} Find the holder in pg_stat_activity / pg_locks and end it or "
            "wait for it, then re-run; to wait longer, raise ddl_lock_timeout "
            "(apply_pending / apply_pending_locked), 0 waits indefinitely, at the cost "
            "of parking every statement on the table behind the queued DDL."
        )


class InvalidIndexAfterMigrationError(RuntimeError):
    """A concurrent index migration completed its SQL statements, but the
    target index was missing or not valid/ready/live in ``pg_index`` during
    atomic post-flight verification.

    The ledger transaction rolls back so the migration is NOT recorded in
    ``schema_migrations``; re-running drops the invalid debris and rebuilds.
    """

    def __init__(self, migration: Migration, *, schema: str, index_name: str) -> None:
        self.migration = migration
        self.schema = schema
        self.index_name = index_name
        super().__init__(
            f"migration {migration.filename} finished without leaving a valid index "
            f'"{schema}"."{index_name}" (pg_index requires indisvalid, indisready, '
            "and indislive). The migration was NOT recorded in schema_migrations; "
            "re-running will drop any invalid index debris and rebuild it."
        )


class HypertableConcurrentIndexError(RuntimeError):
    """A non-transactional ``CONCURRENTLY`` index migration targeted a
    TimescaleDB hypertable or native PostgreSQL partitioned table without
    opting into the blocking fallback directive.

    PostgreSQL and TimescaleDB reject ``CREATE/DROP INDEX CONCURRENTLY`` on
    partitioned tables and hypertables. Add
    ``-- taskq:hypertable-fallback=blocking`` in the migration's leading
    comment block to allow a lock-bounded transactional fallback on those
    tables while preserving true ``CONCURRENTLY`` on regular tables.
    """

    def __init__(
        self,
        migration: Migration,
        *,
        schema: str,
        table_name: str,
        index_name: str,
        reason: str,
    ) -> None:
        self.migration = migration
        self.schema = schema
        self.table_name = table_name
        self.index_name = index_name
        self.reason = reason
        self.__dict__["taskq_guard_rejection"] = True
        self.__dict__["taskq_guard_action"] = (
            "Action: add `-- taskq:hypertable-fallback=blocking` to the migration "
            "file's leading comment block and re-run `taskq migrate up`."
        )
        table_kind = (
            "TimescaleDB hypertable" if reason == "timescaledb_hypertable" else "partitioned table"
        )
        super().__init__(
            f"migration {migration.filename} cannot run CONCURRENTLY index DDL "
            f'for "{schema}"."{index_name}" on {table_kind} "{schema}"."{table_name}": '
            "PostgreSQL and TimescaleDB forbid CONCURRENTLY on hypertables and "
            "partitioned tables. Add `-- taskq:hypertable-fallback=blocking` to the "
            "migration's leading comment block to allow a lock-bounded plain index "
            "fallback on hypertables/partitioned tables while keeping CONCURRENTLY "
            "on regular tables."
        )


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


@contextlib.asynccontextmanager
async def _lock_bounded_transaction(
    conn: asyncpg.Connection, ddl_lock_timeout: float
) -> AsyncGenerator[None]:
    """One transaction whose lock waits are bounded by ``ddl_lock_timeout``.

    ``SET LOCAL`` scopes the bound to this transaction, so the session's
    own ``lock_timeout`` (reset to unlimited by
    :func:`migration_advisory_lock` for the no-transaction files) is
    untouched. ``0`` is stated explicitly (``SET LOCAL lock_timeout = 0``):
    skipping the SET would let a session-level ``lock_timeout`` (a role
    default, a DSN options clause) bound the wait after all, silently
    inverting 0's documented "wait indefinitely".
    """
    async with conn.transaction():
        await conn.execute(f"SET LOCAL lock_timeout = {int(ddl_lock_timeout * 1000)}")
        yield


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


def discover() -> list[Migration]:
    """Return all bundled migrations sorted by version, then ``pre`` before ``post``.

    Raises :class:`ValueError` when two bundled files map to one ledger
    identity (see :func:`_refuse_duplicate_ledger_keys`).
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
    return found


def render(template: str, schema: str) -> str:
    """Substitute ``{schema}`` in a SQL template.

    SQL files escape literal curly braces by doubling them (``{{`` → ``{``)
    because :func:`str.format` is the substitution engine.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    return template.format(schema=schema)


def split_statements(sql: str) -> list[str]:
    """Split a SQL script into individual statements, without their ``;``.

    Non-transactional migrations are executed statement by statement: a
    multi-statement string sent through Postgres' simple query protocol runs
    as one implicit transaction, which would defeat the point (``CREATE
    INDEX CONCURRENTLY`` would still be "inside a transaction block").

    Splitting understands single-quoted strings (including ``E'...'``
    backslash escapes and ``''`` doubling), ``"..."``-quoted identifiers,
    ``--`` line comments, nested ``/* ... */`` block comments, and
    dollar-quoted bodies (``$$...$$`` / ``$tag$...$tag$``). Leading comments
    stay attached to the statement that follows them; comment-only chunks
    are dropped. Unterminated constructs yield one trailing chunk, leaving
    the syntax error to Postgres, same as executing the file whole.
    """
    statements: list[str] = []
    buf: list[str] = []
    has_content = False  # any non-comment, non-whitespace char in the chunk
    i = 0
    n = len(sql)
    state = "normal"
    backslash_escapes = False  # inside E'...' strings only
    block_depth = 0
    dollar_tag = ""

    def flush() -> None:
        nonlocal buf, has_content
        chunk = "".join(buf).strip()
        if has_content:
            statements.append(chunk)
        buf = []
        has_content = False

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if state == "normal":
            if ch == "'":
                # E'...' (E directly before the quote, not part of a longer
                # identifier) uses backslash escapes; plain '...' does not
                # (standard_conforming_strings=on).
                backslash_escapes = buf[-1:] in (["e"], ["E"]) and (
                    len(buf) < 2 or not (buf[-2].isalnum() or buf[-2] in "_$")
                )
                state = "squote"
                has_content = True
                buf.append(ch)
                i += 1
            elif ch == '"':
                state = "dquote"
                has_content = True
                buf.append(ch)
                i += 1
            elif ch == "-" and nxt == "-":
                state = "line_comment"
                buf.append(ch)
                buf.append(nxt)
                i += 2
            elif ch == "/" and nxt == "*":
                state = "block_comment"
                block_depth = 1
                buf.append(ch)
                buf.append(nxt)
                i += 2
            elif (
                ch == "$"
                # A dollar-quote tag cannot immediately follow an identifier
                # char, ``a$b$c`` is a legal identifier, not a quoted body
                # (same rule as the E'...' detection above). buf holds
                # everything since the last flush; empty buf (right after a
                # ``;``) means no previous char, so the branch stays allowed.
                # Why: isalnum() approximates PG's identifier-char rule (any
                # char >= 0x80 counts as an identifier char there), close
                # enough for a splitter, and consistent with the E'...' gate.
                and not (buf and (buf[-1].isalnum() or buf[-1] in "_$"))
                and (m := _DOLLAR_TAG_RE.match(sql, i)) is not None
            ):
                state = "dollar"
                dollar_tag = m.group(0)
                has_content = True
                buf.append(dollar_tag)
                i = m.end()
            elif ch == ";":
                flush()
                i += 1
            else:
                if not ch.isspace():
                    has_content = True
                buf.append(ch)
                i += 1
        elif state == "squote":
            buf.append(ch)
            if backslash_escapes and ch == "\\" and i + 1 < n:
                buf.append(sql[i + 1])
                i += 2
            elif ch == "'":
                if nxt == "'":  # '' escape inside the string
                    buf.append(nxt)
                    i += 2
                else:
                    state = "normal"
                    i += 1
            else:
                i += 1
        elif state == "dquote":
            buf.append(ch)
            if ch == '"':
                if nxt == '"':  # "" escape inside the identifier
                    buf.append(nxt)
                    i += 2
                else:
                    state = "normal"
                    i += 1
            else:
                i += 1
        elif state == "line_comment":
            buf.append(ch)
            if ch == "\n" or ch == "\r":  # Postgres ends -- comments at cr too (cr-only files)
                state = "normal"
            i += 1
        elif state == "block_comment":
            if ch == "/" and nxt == "*":
                block_depth += 1
                buf.append(ch)
                buf.append(nxt)
                i += 2
            elif ch == "*" and nxt == "/":
                block_depth -= 1
                buf.append(ch)
                buf.append(nxt)
                i += 2
                if block_depth == 0:
                    state = "normal"
            else:
                buf.append(ch)
                i += 1
        else:  # dollar-quoted body: verbatim until the matching closing tag
            if ch == "$" and sql.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                state = "normal"
            else:
                buf.append(ch)
                i += 1

    flush()
    return statements


def _skip_sql_trivia(sql: str, i: int) -> int:
    """Advance past whitespace and comments (``--`` line, nested ``/* */``).

    Comments are valid trivia here because Postgres treats them as
    whitespace when scanning keywords, ``SET /* x */ LOCAL`` is the same
    statement to the server as ``SET LOCAL``, and block comments NEST, which
    no single regex can skip. The guard must therefore skip exactly what the
    server skips, or comment-wrapped forms slide past as silent no-ops.
    """
    n = len(sql)
    while i < n:
        if sql[i].isspace():
            i += 1
        elif sql.startswith("--", i):
            # Postgres ends -- comments at cr too (cr-only files).
            end = i + 2
            while end < n and sql[end] not in "\r\n":
                end += 1
            i = end
        elif sql.startswith("/*", i):
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                elif sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            # An unterminated block comment consumes the rest of the
            # statement; the word read after it finds nothing and the guard
            # defers to Postgres' own syntax error, same as split_statements.
        else:
            break
    return i


def _quote_ident(ident: str) -> str:
    """Double-quote a PostgreSQL identifier, escaping embedded double quotes."""
    return '"' + ident.replace('"', '""') + '"'


def _read_sql_word(sql: str, i: int) -> tuple[str, int]:
    """Read one keyword-shaped word (identifier chars) starting at ``i``,
    lowercased, plus the index just past it."""
    start = i
    n = len(sql)
    while i < n and (sql[i].isalnum() or sql[i] in "_$"):
        i += 1
    return sql[start:i].lower(), i


def _read_sql_ident(sql: str, i: int) -> tuple[str | None, int]:
    """Read one PostgreSQL identifier starting at ``i``.

    Double-quoted identifiers preserve case and unescape ``""`` to ``"``;
    unquoted identifiers fold to lowercase to match PostgreSQL's catalog
    representation. Returns ``(None, i)`` when no valid identifier starts at
    ``i`` (or when a quoted identifier is empty or unterminated).
    """
    n = len(sql)
    if i >= n:
        return None, i
    if sql[i] == '"':
        chars: list[str] = []
        j = i + 1
        while j < n:
            ch = sql[j]
            if ch == '"':
                if j + 1 < n and sql[j + 1] == '"':
                    chars.append('"')
                    j += 2
                    continue
                ident = "".join(chars)
                if not ident:
                    return None, i
                return ident, j + 1
            chars.append(ch)
            j += 1
        return None, i
    if not (sql[i].isalpha() or sql[i] == "_"):
        return None, i
    j = i + 1
    while j < n and (sql[j].isalnum() or sql[j] in "_$"):
        j += 1
    return sql[i:j].lower(), j


def _read_qualified_ident(sql: str, i: int) -> tuple[str | None, str | None, int]:
    """Read an unqualified (``name``) or schema-qualified (``schema.name``)
    PostgreSQL identifier starting at ``i``.

    Returns ``(schema, name, next_index)`` where ``schema`` is ``None`` for an
    unqualified name, or ``(None, None, i)`` when parsing fails.
    """
    first, j = _read_sql_ident(sql, i)
    if first is None:
        return None, None, i
    k = _skip_sql_trivia(sql, j)
    if k < len(sql) and sql[k] == ".":
        k = _skip_sql_trivia(sql, k + 1)
        second, m = _read_sql_ident(sql, k)
        if second is None:
            return None, None, i
        return first, second, m
    return None, first, j


def _strip_concurrently(statement: str) -> str:
    """Remove ``CONCURRENTLY`` from a leading ``CREATE [UNIQUE] INDEX`` or
    ``DROP INDEX`` statement, leaving comments and string literals intact.

    Used by transactional scratch rebuilds (``disable_hypertables``), private
    empty template builds (``_plain_concurrent_indexes``), and opted-in
    hypertable/partitioned blocking fallbacks. Non-index statements are
    returned unchanged.
    """
    i = _skip_sql_trivia(statement, 0)
    first, j = _read_sql_word(statement, i)
    if first == "create":
        k = _skip_sql_trivia(statement, j)
        word, k2 = _read_sql_word(statement, k)
        if word == "unique":
            k = _skip_sql_trivia(statement, k2)
            word, k2 = _read_sql_word(statement, k)
        if word != "index":
            return statement
        after_index = k2
    elif first == "drop":
        k = _skip_sql_trivia(statement, j)
        word, k2 = _read_sql_word(statement, k)
        if word != "index":
            return statement
        after_index = k2
    else:
        return statement

    conc_start = _skip_sql_trivia(statement, after_index)
    conc_word, conc_end = _read_sql_word(statement, conc_start)
    if conc_word != "concurrently":
        return statement
    if after_index < conc_start and statement[after_index:conc_start].isspace():
        return statement[:after_index] + statement[conc_end:]
    return statement[:conc_start] + statement[conc_end:]


@dataclass(frozen=True, slots=True)
class _ConcurrentIndexCreate:
    """Parsed header of a ``CREATE [UNIQUE] INDEX CONCURRENTLY`` statement."""

    index_name: str
    table_schema: str
    table_name: str


@dataclass(frozen=True, slots=True)
class _ConcurrentIndexDrop:
    """Parsed header of a ``DROP INDEX CONCURRENTLY`` statement."""

    targets: tuple[tuple[str, str], ...]
    has_if_exists: bool


@dataclass(frozen=True, slots=True)
class _NoTransactionIndexPlan:
    """Validated concurrent-index execution plan for one no-transaction migration."""

    create: _ConcurrentIndexCreate | None
    drops: tuple[_ConcurrentIndexDrop, ...]
    has_concurrently: bool


@dataclass(frozen=True, slots=True)
class _PreflightResult:
    """Outcome of :func:`_preflight_concurrent_index_create`."""

    dropped_invalid: bool = False


def _guard_error(message: str, *, action: str | None = None) -> ValueError:
    """Build a pre-execution guard rejection tagged for failure diagnosis."""
    exc = ValueError(message)
    exc.__dict__["taskq_guard_rejection"] = True
    if action is not None:
        exc.__dict__["taskq_guard_action"] = action
    return exc


def _preflight_guard_error(message: str) -> RuntimeError:
    """Build a pre-execution preflight refusal tagged for failure diagnosis."""
    exc = RuntimeError(message)
    exc.__dict__["taskq_guard_rejection"] = True
    exc.__dict__["taskq_guard_action"] = (
        "Action: resolve the conflicting schema object or update the migration file "
        "and re-run `taskq migrate up`."
    )
    return exc


def _parse_concurrent_index_statement(
    migration: Migration,
    statement: str,
    *,
    schema: str,
) -> _ConcurrentIndexCreate | _ConcurrentIndexDrop | None:
    """Parse and validate a leading ``CREATE/DROP INDEX CONCURRENTLY`` statement.

    Returns the parsed target descriptor when the statement is a concurrent
    index create or drop, ``None`` for any other statement, and raises a
    guard-tagged ``ValueError`` when a concurrent index statement violates the
    runner's safety grammar.
    """
    i = _skip_sql_trivia(statement, 0)
    first, j = _read_sql_word(statement, i)
    if first == "create":
        k = _skip_sql_trivia(statement, j)
        word, k2 = _read_sql_word(statement, k)
        if word == "unique":
            k = _skip_sql_trivia(statement, k2)
            word, k2 = _read_sql_word(statement, k)
        if word != "index":
            return None
        k = _skip_sql_trivia(statement, k2)
        conc_word, k2 = _read_sql_word(statement, k)
        if conc_word != "concurrently":
            return None

        pos = _skip_sql_trivia(statement, k2)
        has_if_not_exists = False
        if pos < len(statement) and statement[pos] != '"':
            maybe_if, after_if = _read_sql_word(statement, pos)
            if maybe_if == "if":
                pos_not = _skip_sql_trivia(statement, after_if)
                w_not, after_not = _read_sql_word(statement, pos_not)
                pos_exists = _skip_sql_trivia(statement, after_not)
                w_exists, after_exists = _read_sql_word(statement, pos_exists)
                if w_not != "not" or w_exists != "exists":
                    raise _guard_error(
                        f"migration {migration.filename!r} contains malformed "
                        "CREATE INDEX CONCURRENTLY IF clause; expected IF NOT EXISTS"
                    )
                has_if_not_exists = True
                pos = _skip_sql_trivia(statement, after_exists)

        if pos < len(statement) and statement[pos] != '"':
            maybe_on, _ = _read_sql_word(statement, pos)
            if maybe_on == "on":
                raise _guard_error(
                    f"migration {migration.filename!r} contains an unnamed "
                    "CREATE INDEX CONCURRENTLY statement; an explicit index name "
                    "is required for INVALID-index recovery and post-flight validation"
                )

        index_name, after_index_name = _read_sql_ident(statement, pos)
        if index_name is None:
            raise _guard_error(
                f"migration {migration.filename!r} contains a CREATE INDEX CONCURRENTLY "
                "statement with an unparseable index name"
            )

        if not has_if_not_exists:
            raise _guard_error(
                f"migration {migration.filename!r} contains CREATE INDEX CONCURRENTLY "
                f"{index_name!r} without IF NOT EXISTS; IF NOT EXISTS is required so "
                "re-runs and pre-built valid indexes converge safely"
            )

        pos = _skip_sql_trivia(statement, after_index_name)
        if pos < len(statement) and statement[pos] == ".":
            raise _guard_error(
                f"migration {migration.filename!r} schema-qualified the index name in "
                "CREATE INDEX CONCURRENTLY; qualify only the table after ON"
            )
        if pos >= len(statement) or statement[pos] == '"':
            raise _guard_error(
                f"migration {migration.filename!r} contains malformed "
                f"CREATE INDEX CONCURRENTLY {index_name!r}; expected ON <schema>.<table>"
            )
        on_word, after_on = _read_sql_word(statement, pos)
        if on_word != "on":
            raise _guard_error(
                f"migration {migration.filename!r} contains malformed "
                f"CREATE INDEX CONCURRENTLY {index_name!r}; expected ON, got {on_word!r}"
            )

        pos = _skip_sql_trivia(statement, after_on)
        if pos < len(statement) and statement[pos] != '"':
            maybe_only, _ = _read_sql_word(statement, pos)
            if maybe_only == "only":
                raise _guard_error(
                    f"migration {migration.filename!r} uses ON ONLY in "
                    f"CREATE INDEX CONCURRENTLY {index_name!r}; ONLY is forbidden "
                    "because it can leave an invalid partitioned parent index"
                )

        table_schema, table_name, _ = _read_qualified_ident(statement, pos)
        if table_name is None:
            raise _guard_error(
                f"migration {migration.filename!r} contains CREATE INDEX CONCURRENTLY "
                f"{index_name!r} with an unparseable target table"
            )
        if table_schema is None or table_schema != schema:
            raise _guard_error(
                f"migration {migration.filename!r} targets table schema {table_schema!r} "
                f"in CREATE INDEX CONCURRENTLY {index_name!r}, expected {schema!r}"
            )
        return _ConcurrentIndexCreate(
            index_name=index_name,
            table_schema=table_schema,
            table_name=table_name,
        )

    if first == "drop":
        k = _skip_sql_trivia(statement, j)
        word, k2 = _read_sql_word(statement, k)
        if word != "index":
            return None
        k = _skip_sql_trivia(statement, k2)
        conc_word, k2 = _read_sql_word(statement, k)
        if conc_word != "concurrently":
            return None

        pos = _skip_sql_trivia(statement, k2)
        has_if_exists = False
        if pos < len(statement) and statement[pos] != '"':
            maybe_if, after_if = _read_sql_word(statement, pos)
            if maybe_if == "if":
                pos_exists = _skip_sql_trivia(statement, after_if)
                w_exists, after_exists = _read_sql_word(statement, pos_exists)
                if w_exists != "exists":
                    raise _guard_error(
                        f"migration {migration.filename!r} contains malformed "
                        "DROP INDEX CONCURRENTLY IF clause; expected IF EXISTS"
                    )
                has_if_exists = True
                pos = _skip_sql_trivia(statement, after_exists)

        targets: list[tuple[str, str]] = []
        while True:
            target_schema, target_name, next_pos = _read_qualified_ident(statement, pos)
            if target_name is None:
                raise _guard_error(
                    f"migration {migration.filename!r} contains DROP INDEX CONCURRENTLY "
                    "with an unparseable target index"
                )
            if target_schema is None or target_schema != schema:
                raise _guard_error(
                    f"migration {migration.filename!r} targets index schema "
                    f"{target_schema!r} in DROP INDEX CONCURRENTLY {target_name!r}, "
                    f"expected {schema!r}"
                )
            targets.append((target_schema, target_name))
            pos = _skip_sql_trivia(statement, next_pos)
            if pos < len(statement) and statement[pos] == ",":
                pos = _skip_sql_trivia(statement, pos + 1)
                continue
            break
        return _ConcurrentIndexDrop(targets=tuple(targets), has_if_exists=has_if_exists)

    return None


def _validate_no_transaction_index_statements(
    migration: Migration,
    statements: list[str],
    *,
    schema: str,
) -> _NoTransactionIndexPlan:
    """Validate concurrent index statements in a ``-- taskq:no-transaction`` file.

    Enforces:
    * Every ``CREATE [UNIQUE] INDEX CONCURRENTLY`` is named, carries
      ``IF NOT EXISTS``, omits ``ONLY``, and targets ``schema``.
    * Every ``DROP INDEX CONCURRENTLY`` carries ``IF EXISTS`` and targets
      ``schema``.
    * At most one ``CREATE [UNIQUE] INDEX CONCURRENTLY`` per file, with no
      unrelated statements alongside it (a preceding legacy
      ``DROP INDEX CONCURRENTLY IF EXISTS`` of the exact same index remains
      accepted).
    * Multiple ``DROP INDEX CONCURRENTLY IF EXISTS`` statements remain
      supported when no concurrent create is present (e.g. retiring several
      indexes in one file).
    """
    creates: list[tuple[int, _ConcurrentIndexCreate]] = []
    drops: list[tuple[int, _ConcurrentIndexDrop]] = []
    other_indices: list[int] = []

    for idx, statement in enumerate(statements):
        parsed = _parse_concurrent_index_statement(migration, statement, schema=schema)
        if isinstance(parsed, _ConcurrentIndexCreate):
            creates.append((idx, parsed))
        elif isinstance(parsed, _ConcurrentIndexDrop):
            drops.append((idx, parsed))
        else:
            other_indices.append(idx)

    for _, drop in drops:
        if not drop.has_if_exists:
            targets = ", ".join(f'"{s}"."{n}"' for s, n in drop.targets)
            raise _guard_error(
                f"migration {migration.filename!r} contains DROP INDEX CONCURRENTLY "
                f"({targets}) without IF EXISTS; IF EXISTS is required so re-runs "
                "converge safely after a partial failure"
            )

    if len(creates) > 1:
        names = ", ".join(c.index_name for _, c in creates)
        raise _guard_error(
            f"migration {migration.filename!r} contains {len(creates)} "
            f"CREATE INDEX CONCURRENTLY statements ({names}); at most one "
            "CREATE INDEX CONCURRENTLY target is allowed per -- taskq:no-transaction "
            "migration file"
        )

    if len(creates) == 1:
        create_idx, create = creates[0]
        if other_indices:
            raise _guard_error(
                f"migration {migration.filename!r} mixes CREATE INDEX CONCURRENTLY "
                f"{create.index_name!r} with unrelated statements; keep each "
                "concurrent index build in its own -- taskq:no-transaction file"
            )
        for drop_idx, drop in drops:
            if (
                drop_idx >= create_idx
                or not drop.has_if_exists
                or drop.targets != ((schema, create.index_name),)
            ):
                raise _guard_error(
                    f"migration {migration.filename!r} combines CREATE INDEX CONCURRENTLY "
                    f"{create.index_name!r} with an incompatible DROP INDEX CONCURRENTLY "
                    "statement; only a preceding DROP INDEX CONCURRENTLY IF EXISTS of "
                    "the same index is permitted"
                )
        return _NoTransactionIndexPlan(
            create=create,
            drops=tuple(drop for _, drop in drops),
            has_concurrently=True,
        )

    return _NoTransactionIndexPlan(
        create=None,
        drops=tuple(drop for _, drop in drops),
        has_concurrently=bool(drops),
    )


_TXN_CONTROL_WORDS = frozenset(
    {"begin", "commit", "rollback", "end", "abort", "start", "savepoint", "release"}
)


def _transaction_control_word(statement: str) -> str | None:
    """Uppercase transaction-control keyword the statement opens with
    (``'SET LOCAL'`` / ``'SET TRANSACTION'`` for the two-word forms), or
    ``None`` when the statement is allowed.

    Beyond BEGIN/COMMIT and friends this covers SAVEPOINT/RELEASE (only
    valid inside a transaction) and SET LOCAL / SET TRANSACTION (silent
    no-ops outside one, the author believes a setting applied when it did
    not). Plain SET / SET SESSION stays allowed: it is session-scoped and
    behaves identically either way.
    """
    i = _skip_sql_trivia(statement, 0)
    word, i = _read_sql_word(statement, i)
    if word in _TXN_CONTROL_WORDS:
        return word.upper()
    if word == "set":
        second, _ = _read_sql_word(statement, _skip_sql_trivia(statement, i))
        if second in ("local", "transaction"):
            return f"SET {second.upper()}"
    return None


def _reject_transaction_control(migration: Migration, statements: list[str]) -> None:
    """Forbid transaction-control statements in a non-transactional migration.

    ``BEGIN``/``COMMIT`` and friends would silently re-open an explicit
    transaction (defeating ``CREATE INDEX CONCURRENTLY``) and, on failure,
    leave the caller's connection in an aborted transaction. ``SET LOCAL`` /
    ``SET TRANSACTION`` are rejected for the opposite reason: outside a
    transaction they are SILENT no-ops (server WARNING only), so an author
    could believe e.g. ``statement_timeout`` was disabled for a long index
    build when it was not. ``SAVEPOINT``/``RELEASE`` would fail loudly at
    execution time, but the guard's value is rejecting the whole file before
    any statement executes, a rejected file applies nothing.

    A rejection raises ``ValueError`` tagged ``taskq_guard_rejection`` so the
    failure report can distinguish it from a mid-file execution failure: a
    rejected file executes zero statements and does not heal on re-run
    until the statement is removed.
    """
    for statement in statements:
        word = _transaction_control_word(statement)
        if word is not None:
            exc = ValueError(
                f"migration {migration.filename!r} is marked no-transaction but contains "
                f"transaction-control statement {word!r}; remove it, "
                "the runner manages transactions"
            )
            exc.__dict__["taskq_guard_rejection"] = True
            raise exc


@dataclass(frozen=True, slots=True)
class SchemaStatus:
    """Phase-aware migration status snapshot for one PostgreSQL schema.

    Returned by :func:`schema_status`. Captures the discovered bundled
    migrations, the ledger keys recorded in ``{schema}.schema_migrations``,
    and any applied checksum drifts from a single read-only pass.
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


def _accepted_checksums(m: Migration, schema: str) -> set[str]:
    """Every ledger checksum this migration's history legitimately
    produced: the current file's, plus each published variant's."""
    accepted = {m.checksum(schema)}
    for template in _variant_templates(m.filename):
        accepted.add(hashlib.sha256(render(template, schema).encode("utf-8")).hexdigest())
    return accepted


def _detect_checksum_drifts(
    all_migrations: list[Migration],
    applied_checksums: dict[str, str],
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


async def schema_status(
    conn: asyncpg.Connection,
    *,
    schema: str = "taskq",
) -> SchemaStatus:
    """Inspect migration readiness and currency for *schema*.

    Read-only: performs one :func:`discover` pass and at most two lightweight
    ``SELECT`` queries against ``information_schema.tables`` and
    ``{schema}.schema_migrations`` with zero writes, zero transactions, and
    zero advisory locks.

    An uninitialized schema (or missing ``schema_migrations`` table) returns an
    empty ``applied`` set with all discovered migrations in ``pending``,
    ``is_ready=False``, and ``is_current=False``. Database and discovery errors
    propagate directly so an unreadable ledger never reports as healthy.
    """
    _, applied_checksums = await _read_ledger_checksums(conn, schema)
    all_migrations = discover()
    drifts = tuple(_detect_checksum_drifts(all_migrations, applied_checksums, schema))
    return SchemaStatus(
        schema=schema,
        discovered=tuple(m.key for m in all_migrations),
        applied=frozenset(applied_checksums),
        drifts=drifts,
    )


async def list_invalid_indexes(conn: asyncpg.Connection, schema: str) -> list[str]:
    """Return the names of orphaned INVALID indexes in ``schema``, sorted by name.

    An interrupted ``CREATE INDEX CONCURRENTLY`` leaves an INVALID index
    behind: the query planner ignores it, but writers still maintain it, so
    it is pure overhead (and blocks the re-run's ``IF NOT EXISTS``). Indexes
    currently being built (present in ``pg_stat_progress_create_index``) are
    excluded so an active concurrent build is never misreported as debris
    while it is still in flight. The CLI surfaces orphaned INVALID indexes in
    ``migrate status`` and failure reports so operators never have to query
    the catalogs by hand.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    rows = await conn.fetch(
        """
        SELECT c.relname
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND NOT i.indisvalid
          AND NOT EXISTS (
              SELECT 1
              FROM pg_catalog.pg_stat_progress_create_index p
              WHERE p.index_relid = i.indexrelid
          )
        ORDER BY c.relname
        """,
        schema,
    )
    return [r["relname"] for r in rows]


_ConcurrentBlockReason: TypeAlias = Literal["partitioned_table", "timescaledb_hypertable"]  # noqa: UP040  # Why: consistent with Phase TypeAlias style in this module.


def _conn_backend_pid(conn: object) -> int | None:
    """Return the PostgreSQL backend server PID for *conn*, or ``None`` when unavailable."""
    getter = getattr(conn, "get_server_pid", None)
    if not callable(getter):
        return None
    try:
        pid = getter()
    except Exception:
        return None
    return pid if isinstance(pid, int) and not isinstance(pid, bool) else None


async def _execute_concurrent_statement(
    conn: asyncpg.Connection,
    statement: str,
    *,
    migration: Migration,
    ddl_lock_timeout: float,
    prior_preflight_drop_committed: bool = False,
) -> None:
    """Execute one ``CONCURRENTLY`` DDL statement outside a transaction with a
    scoped session ``lock_timeout``.

    Captures the connection's prior session ``lock_timeout`` before overriding
    it and restores that exact prior value in ``finally``.
    ``ddl_lock_timeout == 0`` explicitly sets ``SET lock_timeout = 0`` before
    the DDL so an ambient role or session ``lock_timeout`` cannot override the
    documented unlimited-wait opt-out; under :func:`apply_pending_locked` the
    prior value is already ``'0'``, while direct :func:`apply_pending` callers
    preserve their ambient session ``lock_timeout`` after return.
    """
    prior_lock_timeout = await conn.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
    applied_lock_timeout_ms = int(ddl_lock_timeout * 1000)
    await conn.execute(f"SET lock_timeout = {applied_lock_timeout_ms}")
    try:
        await conn.execute(statement)
    except asyncpg.LockNotAvailableError as exc:
        raise MigrationLockTimeoutError(
            migration,
            ddl_lock_timeout,
            rolled_back=False,
            prior_preflight_drop_committed=prior_preflight_drop_committed,
        ) from exc
    finally:
        is_closed_fn = getattr(conn, "is_closed", None)
        if not (callable(is_closed_fn) and bool(is_closed_fn())):
            target_lock_timeout = str(prior_lock_timeout) if prior_lock_timeout is not None else "0"
            try:
                if prior_lock_timeout is not None:
                    await conn.execute(
                        "SELECT pg_catalog.set_config('lock_timeout', $1, false)",
                        target_lock_timeout,
                    )
                else:
                    await conn.execute("SET lock_timeout = 0")
            except Exception as reset_exc:
                logger.warning(
                    "migration-lock-timeout-reset-failed",
                    operation="restore_prior_lock_timeout",
                    target_lock_timeout=target_lock_timeout,
                    residual_lock_timeout=f"{applied_lock_timeout_ms}ms",
                    backend_pid=_conn_backend_pid(conn),
                    error_type=type(reset_exc).__name__,
                    error=safe_exception_message(reset_exc) or type(reset_exc).__name__,
                )


async def _classify_table_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    table_relkind: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> _ConcurrentBlockReason | None:
    """Return why ``CONCURRENTLY`` cannot run on ``schema.table_name``, or ``None``."""
    if table_relkind == "p":
        return "partitioned_table"
    if await is_timescaledb_installed():
        is_hypertable = bool(
            await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM _timescaledb_catalog.hypertable
                    WHERE schema_name = $1 AND table_name = $2
                )
                """,
                schema,
                table_name,
            )
        )
        if is_hypertable:
            return "timescaledb_hypertable"
    return None


async def _detect_table_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> _ConcurrentBlockReason | None:
    """Return why ``CONCURRENTLY`` cannot run on ``schema.table_name``, or ``None``."""
    relkind = await conn.fetchval(
        """
        SELECT c.relkind::text
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        table_name,
    )
    if relkind is None:
        return None
    return await _classify_table_concurrent_block_reason(
        conn, schema, table_name, str(relkind), is_timescaledb_installed
    )


async def _detect_index_parent_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    index_name: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> tuple[str, _ConcurrentBlockReason] | None:
    """Return ``(table_name, reason)`` if ``schema.index_name`` belongs to a
    partitioned table or TimescaleDB hypertable, else ``None``."""
    row = await conn.fetchrow(
        """
        SELECT
            tbl.relname AS table_name,
            tbl.relkind::text AS table_relkind
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
        JOIN pg_catalog.pg_class tbl ON tbl.oid = ix.indrelid
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        index_name,
    )
    if row is None:
        return None
    table_name = str(row["table_name"])
    reason = await _classify_table_concurrent_block_reason(
        conn, schema, table_name, str(row["table_relkind"]), is_timescaledb_installed
    )
    if reason is not None:
        return table_name, reason
    return None


async def _preflight_concurrent_index_create(
    conn: asyncpg.Connection,
    *,
    migration: Migration,
    schema: str,
    create: _ConcurrentIndexCreate,
    downgrade_reason: _ConcurrentBlockReason | None,
    ddl_lock_timeout: float,
    has_preceding_drop: bool = False,
) -> _PreflightResult:
    """Inspect ``pg_class``/``pg_index`` before running ``CREATE INDEX CONCURRENTLY``.

    * Absent: ready to build (``dropped_invalid=False``).
    * Non-index relation or index on a different table: refuse loudly before
      dropping anything (tagged as a pre-execution guard rejection).
    * Valid, ready, and live on the target table:
      - Single-statement ``CREATE INDEX CONCURRENTLY IF NOT EXISTS``: preserve
        untouched (``dropped_invalid=False``).
      - Combined ``DROP INDEX CONCURRENTLY IF EXISTS; CREATE INDEX CONCURRENTLY
        IF NOT EXISTS`` pair: fail closed before executing any DDL with a
        guard-tagged ``ValueError``, because a combined drop/create pair cannot
        safely distinguish preserving a pre-built index from redefining it.
    * Invalid / incomplete debris on the target table: warn and drop first so
      ``IF NOT EXISTS`` rebuilds cleanly (``dropped_invalid=True``).
    """
    row = await conn.fetchrow(
        """
        SELECT
            c.relkind::text AS relkind,
            tbl.relname AS table_name,
            tbl_ns.nspname AS table_schema,
            ix.indisvalid AS indisvalid,
            ix.indisready AS indisready,
            ix.indislive AS indislive
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
        LEFT JOIN pg_catalog.pg_class tbl ON tbl.oid = ix.indrelid
        LEFT JOIN pg_catalog.pg_namespace tbl_ns ON tbl_ns.oid = tbl.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        create.index_name,
    )
    if row is None:
        return _PreflightResult()

    relkind = str(row["relkind"])
    if relkind not in ("i", "I"):
        raise _preflight_guard_error(
            f"migration {migration.filename} cannot create index "
            f'"{schema}"."{create.index_name}": a non-index relation '
            f"(relkind={relkind!r}) already occupies that name; refusing to drop it"
        )
    actual_table_schema = row["table_schema"]
    actual_table_name = row["table_name"]
    if actual_table_schema != schema or actual_table_name != create.table_name:
        raise _preflight_guard_error(
            f"migration {migration.filename} cannot create index "
            f'"{schema}"."{create.index_name}" on "{schema}"."{create.table_name}": '
            f"an index with that name already exists on a different table "
            f'("{actual_table_schema}"."{actual_table_name}"); refusing to drop an '
            "unrelated index"
        )
    if bool(row["indisvalid"]) and bool(row["indisready"]) and bool(row["indislive"]):
        if has_preceding_drop:
            raise _guard_error(
                f"migration {migration.filename} combines DROP INDEX CONCURRENTLY IF EXISTS "
                f'with CREATE INDEX CONCURRENTLY IF NOT EXISTS for "{schema}"."{create.index_name}", '
                f'which already exists as a valid index on "{schema}"."{create.table_name}": '
                "a combined DROP; CREATE pair cannot safely distinguish preserving a "
                "pre-built index from redefining it",
                action=(
                    "Action: use a single-statement CREATE INDEX CONCURRENTLY IF NOT EXISTS "
                    "migration to preserve pre-built valid indexes, or replace an index "
                    "definition via separate migrations or a new index name."
                ),
            )
        return _PreflightResult()

    logger.warning(
        "migration-dropping-invalid-index",
        migration=migration.key,
        schema=schema,
        table=create.table_name,
        index=create.index_name,
    )
    qualified_index = f"{_quote_ident(schema)}.{_quote_ident(create.index_name)}"
    if downgrade_reason is not None:
        try:
            async with _lock_bounded_transaction(conn, ddl_lock_timeout):
                await conn.execute(f"DROP INDEX IF EXISTS {qualified_index}")
        except asyncpg.LockNotAvailableError as exc:
            err = MigrationLockTimeoutError(migration, ddl_lock_timeout, rolled_back=True)
            err.__dict__["taskq_ran_in_transaction"] = True
            raise err from exc
        except Exception as exc:
            exc.__dict__["taskq_ran_in_transaction"] = True
            raise
    else:
        await _execute_concurrent_statement(
            conn,
            f"DROP INDEX CONCURRENTLY IF EXISTS {qualified_index}",
            migration=migration,
            ddl_lock_timeout=ddl_lock_timeout,
        )
    return _PreflightResult(dropped_invalid=True)


async def _verify_index_valid_in_transaction(
    conn: asyncpg.Connection,
    *,
    migration: Migration,
    schema: str,
    create: _ConcurrentIndexCreate,
) -> None:
    """Acquire ``SHARE UPDATE EXCLUSIVE`` on the target table and verify that
    the created index is valid, ready, and live inside the caller's transaction."""
    await conn.execute(
        f"LOCK TABLE {_quote_ident(schema)}.{_quote_ident(create.table_name)} "
        "IN SHARE UPDATE EXCLUSIVE MODE"
    )
    row = await conn.fetchrow(
        """
        SELECT
            ix.indisvalid AS indisvalid,
            ix.indisready AS indisready,
            ix.indislive AS indislive
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid
        JOIN pg_catalog.pg_class tbl ON tbl.oid = ix.indrelid
        JOIN pg_catalog.pg_namespace tbl_ns ON tbl_ns.oid = tbl.relnamespace
        WHERE n.nspname = $1
          AND c.relname = $2
          AND tbl_ns.nspname = $1
          AND tbl.relname = $3
        """,
        schema,
        create.index_name,
        create.table_name,
    )
    if row is None or not (
        bool(row["indisvalid"]) and bool(row["indisready"]) and bool(row["indislive"])
    ):
        raise InvalidIndexAfterMigrationError(
            migration, schema=schema, index_name=create.index_name
        )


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
    *migration* atomically inside one ``_lock_bounded_transaction``.

    Translates ``LockNotAvailableError`` into :class:`MigrationLockTimeoutError`
    with accurate rollback state and tags failures escaping a transactional
    execution so diagnosis reflects the branch that actually ran rather than
    inferring from :attr:`Migration.use_transaction`. Returns ``True`` (the
    updated ``ledger_ready`` state) on commit.
    """
    try:
        async with _lock_bounded_transaction(conn, ddl_lock_timeout):
            await body()
            if not ledger_ready:
                await _ensure_ledger_use_transaction_column(conn, schema)
            await _record_applied(conn, schema, migration)
    except asyncpg.LockNotAvailableError as exc:
        err = MigrationLockTimeoutError(
            migration,
            ddl_lock_timeout,
            rolled_back=rolled_back,
            prior_preflight_drop_committed=prior_preflight_drop_committed,
        )
        if rolled_back:
            err.__dict__["taskq_ran_in_transaction"] = True
        if prior_preflight_drop_committed:
            err.__dict__["taskq_preflight_drop_committed"] = True
        raise err from exc
    except Exception as exc:
        if rolled_back:
            exc.__dict__["taskq_ran_in_transaction"] = True
        if prior_preflight_drop_committed:
            exc.__dict__["taskq_preflight_drop_committed"] = True
        raise
    return True


async def _execute_stripped_statements_transactional(
    conn: asyncpg.Connection,
    *,
    schema: str,
    migration: Migration,
    statements: list[str],
    ddl_lock_timeout: float,
    ledger_ready: bool,
    verify_create: _ConcurrentIndexCreate | None = None,
    prior_preflight_drop_committed: bool = False,
) -> bool:
    """Run ``statements`` with leading ``CONCURRENTLY`` stripped inside one
    lock-bounded transaction, optionally verifying a created index before
    recording the migration in ``schema_migrations``."""

    async def _body() -> None:
        for statement in statements:
            await conn.execute(_strip_concurrently(statement))
        if verify_create is not None:
            await _verify_index_valid_in_transaction(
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


def _will_run_non_transactionally(
    migration: Migration,
    *,
    schema: str,
    transactional_scratch: bool,
    plain_concurrent_indexes: bool,
) -> bool:
    """Return True when *migration* will execute outside a transaction under the active mode."""
    if migration.use_transaction or transactional_scratch:
        return False
    if not plain_concurrent_indexes:
        return True
    statements = split_statements(migration.render(schema))
    try:
        _reject_transaction_control(migration, statements)
        plan = _validate_no_transaction_index_statements(migration, statements, schema=schema)
    except ValueError:
        # Defer malformed files to the per-migration loop so tagged guard diagnosis runs.
        return False
    return not plan.has_concurrently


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
    :param target: stop after applying this version (inclusive). Must
        name a version in the discovered set: an unknown target, a
        deleted or renumbered migration, raises ``ValueError`` rather
        than silently applying every pending migration.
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

    # A target the runner no longer bundles must fail loudly. The
    # truncation loop below only stops when it sees the target, so an
    # unknown one falls through and silently applies every pending
    # migration: the exact inversion of what a caller passing a target
    # expects, and reachable the moment any release deletes or renumbers
    # files (a deleted 01.00.11_01 or renumbered 01.00.12_05:post is a
    # target no longer bundled). Refuse before anything is applied.
    if target is not None and target not in {m.version for m in all_migrations}:
        range_hint = (
            f"discovered versions run {all_migrations[0].version} through "
            f"{all_migrations[-1].version}"
            if all_migrations
            else "no migrations are bundled"
        )
        raise ValueError(
            f"unknown migration target {target!r}: not in the bundled migration "
            f"set ({range_hint}). A target the runner no longer bundles is a "
            "deleted or renumbered migration; refusing instead of silently "
            "applying every pending migration. List the discovered versions "
            "with `taskq migrate status`."
        )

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
        raise ChecksumDriftError(drifts)

    pending = [m for m in all_migrations if m.key not in applied_keys]
    if phase is not None:
        pending = [m for m in pending if m.phase == phase]

    # Truncate to the prefix this run will actually apply (target is
    # inclusive; max_steps caps the count) before validating phase ordering,
    # so the guard below reasons about exactly this run's apply list and
    # cannot refuse over a migration the truncation would have skipped.
    effective: list[Migration] = []
    for migration in pending:
        effective.append(migration)
        if target is not None and migration.version == target:
            break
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
                # Why tag: this raises before the per-migration loop, so the
                # loop's except-clause tagging never runs and the diagnosis
                # would fall back to the first-unrecorded heuristic, which
                # blames an unrelated, earlier-version file under --phase.
                # Same mechanism the loop uses (tag, not wrap) so the
                # caller-visible exception type is unchanged.
                exc.__dict__["taskq_failed_migration"] = m
                raise exc
        eligible_keys.add(m.key)

    # Fail fast before any ledger write or earlier migration runs when the
    # caller holds an open transaction and this run includes migrations that
    # will execute non-transactionally (which cannot run inside a transaction
    # block).
    if conn.is_in_transaction():
        first_nt = next(
            (
                m
                for m in effective
                if _will_run_non_transactionally(
                    m,
                    schema=schema,
                    transactional_scratch=_transactional_scratch,
                    plain_concurrent_indexes=_plain_concurrent_indexes,
                )
            ),
            None,
        )
        if first_nt is not None:
            raise ValueError(
                f"cannot apply non-transactional migration {first_nt.filename!r} "
                f"({first_nt.key}) while the connection is already inside a transaction: "
                "commit or roll back the caller-owned transaction before calling "
                "apply_pending()"
            )

    # The ledger must be able to record each migration file's declared mode. An
    # existing ledger is upgraded once, up front, outside any migration
    # transaction (pre-upgrade ledgers lack the column); a fresh install has no
    # ledger until the initial migration creates one mid-loop, so the ensure
    # runs lazily on the first record instead.
    ledger_ready = False
    if exists and pending:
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
        for migration in effective:
            current_migration_key[0] = migration.key
            try:
                if migration.use_transaction:
                    rendered_sql = migration.render(schema)

                    async def _exec_transactional(sql: str = rendered_sql) -> None:
                        await conn.execute(sql)

                    ledger_ready = await _run_in_bounded_transaction_and_record(
                        conn,
                        schema=schema,
                        migration=migration,
                        ddl_lock_timeout=ddl_lock_timeout,
                        ledger_ready=ledger_ready,
                        body=_exec_transactional,
                        rolled_back=True,
                    )
                else:
                    # No wrapping transaction: each statement commits on its own, so
                    # the ledger is written only after every statement succeeds. A
                    # failure leaves earlier statements in place and nothing recorded;
                    # idempotency makes the re-run safe (see module docstring).
                    logger.warning(
                        "migration-no-transaction",
                        key=migration.key,
                        filename=migration.filename,
                    )
                    statements = split_statements(migration.render(schema))
                    _reject_transaction_control(migration, statements)
                    index_plan = _validate_no_transaction_index_statements(
                        migration, statements, schema=schema
                    )
                    if _transactional_scratch or (
                        _plain_concurrent_indexes and index_plan.has_concurrently
                    ):
                        # Private empty schema (disable_hypertables scratch rebuild or
                        # testing template DB): plain index DDL is equivalent and
                        # records the identical checksum + use_transaction=False.
                        ledger_ready = await _execute_stripped_statements_transactional(
                            conn,
                            schema=schema,
                            migration=migration,
                            statements=statements,
                            ddl_lock_timeout=ddl_lock_timeout,
                            ledger_ready=ledger_ready,
                        )
                        applied_now.append(migration)
                        continue

                    if index_plan.create is not None:
                        create = index_plan.create
                        downgrade_reason = await _detect_table_concurrent_block_reason(
                            conn, schema, create.table_name, _is_timescaledb_installed
                        )
                        if (
                            downgrade_reason is not None
                            and not migration.hypertable_fallback_blocking
                        ):
                            raise HypertableConcurrentIndexError(
                                migration,
                                schema=schema,
                                table_name=create.table_name,
                                index_name=create.index_name,
                                reason=downgrade_reason,
                            )
                        preflight = await _preflight_concurrent_index_create(
                            conn,
                            migration=migration,
                            schema=schema,
                            create=create,
                            downgrade_reason=downgrade_reason,
                            ddl_lock_timeout=ddl_lock_timeout,
                            has_preceding_drop=bool(index_plan.drops),
                        )
                        mode = "blocking_fallback" if downgrade_reason is not None else "concurrent"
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
                            mode=mode,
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
                                        await _execute_concurrent_statement(
                                            conn,
                                            statement,
                                            migration=migration,
                                            ddl_lock_timeout=ddl_lock_timeout,
                                            prior_preflight_drop_committed=preflight.dropped_invalid,
                                        )
                                except Exception as exc:
                                    if preflight.dropped_invalid:
                                        exc.__dict__["taskq_preflight_drop_committed"] = True
                                    raise

                                async def _verify_concurrent_create(
                                    mig: Migration = migration,
                                    target_create: _ConcurrentIndexCreate = create,
                                ) -> None:
                                    await _verify_index_valid_in_transaction(
                                        conn,
                                        migration=mig,
                                        schema=schema,
                                        create=target_create,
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
                            duration_ms = round(
                                (asyncio.get_running_loop().time() - started) * 1000, 2
                            )
                            if outcome == "ok":
                                logger.info(
                                    "migration-concurrent-index-completed",
                                    migration=migration.key,
                                    schema=schema,
                                    table=create.table_name,
                                    index=create.index_name,
                                    mode=mode,
                                    duration_ms=duration_ms,
                                    outcome=outcome,
                                )
                            else:
                                logger.warning(
                                    "migration-concurrent-index-completed",
                                    migration=migration.key,
                                    schema=schema,
                                    table=create.table_name,
                                    index=create.index_name,
                                    mode=mode,
                                    duration_ms=duration_ms,
                                    outcome=outcome,
                                    error_type=(
                                        type(failed_exc).__name__
                                        if failed_exc is not None
                                        else "UnknownError"
                                    ),
                                    error=(
                                        safe_exception_message(failed_exc)
                                        or type(failed_exc).__name__
                                        if failed_exc is not None
                                        else ""
                                    ),
                                )
                        applied_now.append(migration)
                        continue

                    if index_plan.drops:
                        blocked_drops: list[tuple[str, str, _ConcurrentBlockReason]] = []
                        for drop in index_plan.drops:
                            for target_schema, target_index in drop.targets:
                                blocked = await _detect_index_parent_concurrent_block_reason(
                                    conn, target_schema, target_index, _is_timescaledb_installed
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

                            ledger_ready = await _execute_stripped_statements_transactional(
                                conn,
                                schema=schema,
                                migration=migration,
                                statements=statements,
                                ddl_lock_timeout=ddl_lock_timeout,
                                ledger_ready=ledger_ready,
                            )
                            applied_now.append(migration)
                            continue

                        for statement in statements:
                            if (
                                _parse_concurrent_index_statement(
                                    migration, statement, schema=schema
                                )
                                is not None
                            ):
                                await _execute_concurrent_statement(
                                    conn,
                                    statement,
                                    migration=migration,
                                    ddl_lock_timeout=ddl_lock_timeout,
                                )
                            else:
                                await conn.execute(statement)
                        ledger_ready = await _record_non_transactional_applied(
                            conn,
                            schema=schema,
                            migration=migration,
                            ddl_lock_timeout=ddl_lock_timeout,
                            ledger_ready=ledger_ready,
                        )
                        applied_now.append(migration)
                        continue

                    for statement in statements:
                        await conn.execute(statement)
                    ledger_ready = await _record_non_transactional_applied(
                        conn,
                        schema=schema,
                        migration=migration,
                        ddl_lock_timeout=ddl_lock_timeout,
                        ledger_ready=ledger_ready,
                    )
            except Exception as exc:
                # Why tag and re-raise: diagnose_apply_failure's first-unrecorded
                # heuristic misattributes the failure under --phase (an
                # earlier-version pending migration of the other phase sorts
                # first in discover() order). The exception object itself is the
                # reliable channel to the diagnosis, tagging, not wrapping, so
                # the caller-visible exception type is unchanged.
                exc.__dict__["taskq_failed_migration"] = migration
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
        async with _lock_bounded_transaction(conn, ddl_lock_timeout):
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
    ``taskq_failed_migration`` tag when :func:`apply_pending` attached one,
    else the first unrecorded migration in ``discover()`` order (a heuristic
    that misattributes under ``--phase``); ``None`` when it could not be
    determined."""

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
    (:func:`_reject_transaction_control`,
    :func:`_validate_no_transaction_index_statements`,
    :class:`HypertableConcurrentIndexError`, or preflight relation/table
    conflict detection in :func:`_preflight_concurrent_index_create`) rather
    than a statement failing mid-file. The report then says nothing was
    executed and names the required correction instead of the generic
    no-transaction wording ("statements before the failure remain applied",
    "re-run, the migration is idempotent"), both false for a pre-execution
    refusal."""

    guard_action: str | None = None
    """Optional guard-specific action line (e.g. adding the hypertable
    fallback directive or resolving a conflicting schema object). When
    ``None``, guard rejections render the default fix-file action."""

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

    failed: Migration | None = None
    # apply_pending tags the exception with the migration that failed before
    # re-raising, trust the tag over any heuristic. The isinstance guard
    # keeps an exotic/mocked attribute from steering the report.
    tagged = getattr(exc, "taskq_failed_migration", None)
    if isinstance(tagged, Migration):
        failed = tagged
    else:
        applied: set[str] | None = None
        with contextlib.suppress(Exception):
            applied = await list_applied(conn, schema)
        if applied is not None:
            # Fallback for exceptions from non-loop paths (e.g. the ledger
            # ensure): apply_pending applies in discover() order and stops
            # at the first failure, so the first unrecorded migration is the
            # one that failed. Best-effort only, this misattributes under
            # --phase, which is exactly why the loop tags.
            with contextlib.suppress(Exception):
                failed = next((m for m in discover() if m.key not in applied), None)

    # Guard rejections carry their own tag (or typed class such as
    # HypertableConcurrentIndexError), preserved by the loop's re-raise of
    # the same object; `is True` keeps an exotic/mocked attribute from
    # steering the report, mirroring the Migration tag guard above.
    guard_rejected = (
        isinstance(exc, HypertableConcurrentIndexError)
        or getattr(exc, "taskq_guard_rejection", False) is True
    )
    raw_guard_action = getattr(exc, "taskq_guard_action", None)
    guard_action = raw_guard_action if isinstance(raw_guard_action, str) else None

    ran_in_tx_tag = getattr(exc, "taskq_ran_in_transaction", None)
    if isinstance(ran_in_tx_tag, bool):
        ran_in_transaction: bool | None = ran_in_tx_tag
    elif isinstance(exc, MigrationLockTimeoutError) and exc.migration is not None:
        ran_in_transaction = exc.rolled_back
    else:
        ran_in_transaction = failed.use_transaction if failed is not None else None

    preflight_drop_committed = getattr(exc, "taskq_preflight_drop_committed", False) is True or (
        isinstance(exc, MigrationLockTimeoutError) and exc.prior_preflight_drop_committed
    )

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
        ran_in_transaction=ran_in_transaction,
        preflight_drop_committed=preflight_drop_committed,
    )


def render_apply_failure_lines(d: ApplyFailureDiagnosis, *, startup: bool = False) -> list[str]:
    """Render a diagnosis as report lines (CLI stderr / startup SystemExit).

    ``startup=False`` reproduces the ``migrate up`` CLI report verbatim;
    ``startup=True`` swaps only the action line for the restart-safe
    variant (:data:`_STARTUP_ACTION_LINE`), except for guard rejections,
    where neither action line is truthful (nothing executed, and re-run or
    restart fails identically until the file or schema conflict is fixed),
    so the guard branch renders the same corrective guidance either way.
    """
    if d.failed_filename is not None and d.guard_rejected:
        guard_action = (
            d.guard_action
            or "Action: fix the rejected migration file and re-run `taskq migrate up`."
        )
        return [
            f"migration {d.failed_filename} failed: {d.headline}",
            "Nothing was executed: the file was rejected by the pre-execution "
            "migration guard before any statement ran.",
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


async def _release_advisory_lock_bounded(
    conn: asyncpg.Connection,
    lock_name: str,
    *,
    reason: str = "normal_release",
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
    if result.outcome == "session_closed" and result.error is None:
        return
    if result.outcome == "not_held" and reason != "normal_release":
        # Abandoned in-flight probe may not have acquired the lock server-side.
        return

    backend_pid = _conn_backend_pid(conn)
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
            outcome="unconfirmed",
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
        "another process is applying migrations (or is wedged holding the lock). "
        "Migrations must run once, from a single pre-deploy job or init "
        "container -- not from every replica."
    )
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    deadline = started_at + lock_timeout if lock_timeout > 0 else None
    delay = _ADVISORY_POLL_INITIAL_DELAY_SECS
    last_waiting_log_at: float | None = None

    while True:
        probe_in_flight = False
        try:
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise SystemExit(contention_msg)
                async with asyncio.timeout(remaining):
                    probe_in_flight = True
                    acquired = bool(await conn.fetchval(_MIGRATION_TRY_LOCK_SQL, lock_name))
                    probe_in_flight = False
            else:
                probe_in_flight = True
                acquired = bool(await conn.fetchval(_MIGRATION_TRY_LOCK_SQL, lock_name))
                probe_in_flight = False
        except TimeoutError as exc:
            # If the probe timed out while in flight, Postgres may already have
            # granted the session lock before the reply reached us; release it
            # so a caller-owned connection cannot exit as a wedged holder.
            if probe_in_flight:
                await _release_advisory_lock_bounded(
                    conn, lock_name, reason="abandoned_probe_timeout"
                )
            raise SystemExit(contention_msg) from exc
        except asyncio.CancelledError:
            if probe_in_flight:
                await _release_advisory_lock_bounded(
                    conn, lock_name, reason="abandoned_probe_cancelled"
                )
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
                backend_pid=_conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        try:
            await conn.execute("SET statement_timeout = 0")
        except Exception as exc:
            logger.warning(
                "migration-statement-timeout-widen-failed",
                backend_pid=_conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        try:
            await conn.execute("SET transaction_timeout = 0")
        except Exception as exc:
            logger.warning(
                "migration-transaction-timeout-widen-failed",
                backend_pid=_conn_backend_pid(conn),
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )
        yield capabilities
    finally:
        await _release_advisory_lock_bounded(conn, lock_name, reason="normal_release")


async def apply_pending_locked(
    dsn: str | None = None,
    *,
    schema: str,
    phase: Phase | None = "pre",
    target: str | None = None,
    max_steps: int | None = None,
    conn: asyncpg.Connection | None = None,
    conn_factory: Callable[[], Awaitable[asyncpg.Connection]] | None = None,
    lock_timeout: float = DEFAULT_MIGRATION_LOCK_TIMEOUT,
    ddl_lock_timeout: float = DEFAULT_MIGRATION_DDL_LOCK_TIMEOUT,
    allow_checksum_drift: bool = False,
    direct_tls: bool = False,
    prefer_sql: bool = False,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
) -> list[Migration]:
    """Apply pending migrations under a session-level advisory lock.

    Polls ``pg_try_advisory_lock`` with jittered exponential backoff to
    prevent concurrent startup races while keeping idle waiters free of open
    transactions or snapshots (preventing ``WaitForOlderSnapshots`` deadlocks
    against ``CREATE INDEX CONCURRENTLY``), applies pending migrations, and
    releases the lock.

    *connect_timeout* bounds the ``dsn`` source's TCP/TLS handshake per host
    (``TASKQ_PG_CONNECT_TIMEOUT``); the other two sources bring their own
    connection. Without it a black-holed endpoint costs asyncpg's 60 s
    default before startup gives up, on the very path a rollout waits on.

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
    untouched. Each migration then bounds its own table-lock waits with
    ``ddl_lock_timeout`` (see :func:`apply_pending`), which never interrupts a
    statement that already holds its lock. Pass ``0`` to wait indefinitely for
    both the probe and lock. A caller-owned connection that arrives already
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

    Connection sources (mutually exclusive):
    * ``conn``, pre-constructed, caller-owned; not closed here.
    * ``conn_factory``, zero-arg async factory; closed in ``finally``.
    * ``dsn``, ``asyncpg.connect(dsn)``; closed in ``finally``.

    ``direct_tls`` applies to the ``dsn`` source only (the caller owns the
    credential and transport of the other two): it opts the migration
    connection into PostgreSQL direct TLS and validates the DSN's sslmode
    through :func:`taskq.connections.direct_tls_kwargs`, so a migrate-on-start
    path never negotiates a different TLS mode than the pools it precedes.

    Raises :class:`SystemExit` on failure so the calling process aborts
    cleanly.  This is the recommended entry point for CLI ``--migrate``
    and admin sidecar ``TASKQ_MIGRATE_ON_START`` paths.

    One failure keeps its typed form: a server below TaskQ's PostgreSQL
    floor raises :class:`UnsupportedPostgresVersionError` out of this
    wrapper rather than being converted. The diagnosis machinery below
    reports schema state, which says nothing useful about a server that
    is merely too old, and the typed error already carries the actionable
    remedy.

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
    if conn is not None and conn_factory is not None:
        raise ValueError("apply_pending_locked: provide 'conn' or 'conn_factory', not both")
    if dsn is not None and (conn is not None or conn_factory is not None):
        raise ValueError(
            "apply_pending_locked: 'dsn' is mutually exclusive with 'conn' and 'conn_factory'"
        )
    if conn is None and conn_factory is None and dsn is None:
        raise ValueError("apply_pending_locked: provide 'dsn', 'conn', or 'conn_factory'")

    owns_conn = conn is None  # factory/DSN → we close; caller-owned → we don't
    c: asyncpg.Connection | None = None
    try:
        if conn is not None:
            c = conn
        elif conn_factory is not None:
            c = await conn_factory()
        else:
            assert dsn is not None  # guarded by validation above
            c = await asyncpg.connect(
                dsn, timeout=connect_timeout, **direct_tls_kwargs(direct_tls, dsn=dsn)
            )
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
    except Exception as exc:
        if c is None:
            # The conn was never acquired (conn_factory/asyncpg.connect
            # raised): there is nothing to diagnose on, keep the generic
            # wrap.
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
        if c is not None and owns_conn:
            # The advisory unlock now belongs to migration_advisory_lock's own
            # finally (bounded there for the same reason), so only the owned
            # connection close remains here. Unlocking again would fire
            # pg_advisory_unlock on a lock this session no longer holds, which
            # Postgres answers with a warning and a false return.
            #
            # Why bounded: contextlib.suppress catches errors but cannot stop a
            # call that never returns, and this finally runs before any lifespan
            # exit stack exists, so an unbounded close would wedge CLI/UI
            # startup forever. close_conn_bounded terminates on timeout.
            await close_conn_bounded(c, "migrate", CLOSE_TIMEOUT_SECS)

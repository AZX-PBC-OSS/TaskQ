"""Concurrent-index SQL parsing, preflight recovery, post-flight verification,
and typed migration failure context.

Internal subsystem of :mod:`taskq.migrate`. Keeps the shared PostgreSQL lexical
scanner (used by both :func:`split_statements` and the concurrent-index /
transaction-control guards so the two can never diverge), concurrent-index
validation and runtime helpers, and typed failure metadata in one cohesive
module with no runtime import back into :mod:`taskq.migrate`.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final, Literal

import asyncpg
import structlog

from taskq.obs._redact_exc import safe_exception_message

if TYPE_CHECKING:
    from taskq.migrate import Migration

logger = structlog.get_logger("taskq.migrate")

type ConcurrentBlockReason = Literal["partitioned_table", "timescaledb_hypertable"]

type _SqlTokenKind = Literal[
    "whitespace",
    "comment",
    "squote",
    "dquote",
    "dollar",
    "semicolon",
    "word",
    "punct",
]

# Dollar-quote tags follow PostgreSQL identifier rules (Unicode-aware, no digits first).
_DOLLAR_TAG_RE: Final[re.Pattern[str]] = re.compile(r"\$[^\W\d][\w]*\$|\$\$")

_TXN_CONTROL_WORDS: Final[frozenset[str]] = frozenset(
    {"begin", "commit", "rollback", "end", "abort", "start", "savepoint", "release"}
)

_FAILURE_CONTEXT_ATTR: Final[str] = "_taskq_migration_failure_context"

#: SQL predicate matching an index OID currently being built by an active
#: ``CREATE INDEX [CONCURRENTLY]`` session in ``pg_stat_progress_create_index``.
#: Shared by :func:`preflight_concurrent_index_create` and
#: :func:`taskq.migrate.list_invalid_indexes` so both classify in-flight builds
#: identically against ``pg_class c``.
INDEX_BUILD_IN_PROGRESS_SQL: Final[str] = (
    "EXISTS (SELECT 1 FROM pg_catalog.pg_stat_progress_create_index p WHERE p.index_relid = c.oid)"
)

_PREFLIGHT_INDEX_SQL: Final[str] = (
    "SELECT\n"
    "    c.relkind::text AS relkind,\n"
    "    tbl.relname AS table_name,\n"
    "    tbl_ns.nspname AS table_schema,\n"
    "    ix.indisvalid AS indisvalid,\n"
    "    ix.indisready AS indisready,\n"
    "    ix.indislive AS indislive,\n"
    "    " + INDEX_BUILD_IN_PROGRESS_SQL + " AS build_in_progress\n"
    "FROM pg_catalog.pg_class c\n"
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace\n"
    "LEFT JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid\n"
    "LEFT JOIN pg_catalog.pg_class tbl ON tbl.oid = ix.indrelid\n"
    "LEFT JOIN pg_catalog.pg_namespace tbl_ns ON tbl_ns.oid = tbl.relnamespace\n"
    "WHERE n.nspname = $1 AND c.relname = $2"
)


# ── Typed failure context & migration exceptions ─────────────────────────────


@dataclass(frozen=True, slots=True, kw_only=True)
class MigrationFailureContext:
    """Typed execution-branch failure metadata attached to migration exceptions.

    Preserves the caller-visible exception class (``ValueError``,
    ``RuntimeError``, ``asyncpg.PostgresError``, etc.) while giving
    :func:`~taskq.migrate.diagnose_apply_failure` one typed record of which
    migration failed and which execution branch actually ran.
    """

    failed_migration: Migration | None = None
    ran_in_transaction: bool | None = None
    preflight_drop_committed: bool = False
    is_guard_error: bool = False
    pre_execution_refusal: bool = False
    guard_action: str | None = None


def get_failure_context(exc: BaseException) -> MigrationFailureContext | None:
    """Return the typed :class:`MigrationFailureContext` attached to *exc*, if any."""
    ctx = getattr(exc, _FAILURE_CONTEXT_ATTR, None)
    return ctx if isinstance(ctx, MigrationFailureContext) else None


def attach_failure_context(
    exc: Exception,
    *,
    failed_migration: Migration | None = None,
    ran_in_transaction: bool | None = None,
    preflight_drop_committed: bool | None = None,
    is_guard_error: bool | None = None,
    pre_execution_refusal: bool | None = None,
    guard_action: str | None = None,
) -> None:
    """Attach or merge typed failure metadata onto *exc* without wrapping its class."""
    base = get_failure_context(exc) or MigrationFailureContext()
    merged = replace(
        base,
        failed_migration=(base.failed_migration if failed_migration is None else failed_migration),
        ran_in_transaction=(
            base.ran_in_transaction if ran_in_transaction is None else ran_in_transaction
        ),
        preflight_drop_committed=(
            base.preflight_drop_committed
            if preflight_drop_committed is None
            else preflight_drop_committed
        ),
        is_guard_error=base.is_guard_error if is_guard_error is None else is_guard_error,
        pre_execution_refusal=(
            base.pre_execution_refusal if pre_execution_refusal is None else pre_execution_refusal
        ),
        guard_action=base.guard_action if guard_action is None else guard_action,
    )
    setattr(exc, _FAILURE_CONTEXT_ATTR, merged)


def _guard_error(message: str, *, action: str | None = None) -> ValueError:
    """Build a pre-execution guard rejection tagged with typed failure metadata."""
    exc = ValueError(message)
    attach_failure_context(exc, is_guard_error=True, guard_action=action)
    return exc


def _preflight_guard_error(message: str, *, action: str | None = None) -> RuntimeError:
    """Build a pre-execution preflight refusal tagged with typed failure metadata."""
    exc = RuntimeError(message)
    attach_failure_context(
        exc,
        is_guard_error=True,
        guard_action=action
        or (
            "Action: resolve the conflicting schema object or update the migration file "
            "and re-run `taskq migrate up`."
        ),
    )
    return exc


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
        attach_failure_context(
            self,
            failed_migration=migration,
            ran_in_transaction=rolled_back if migration is not None else None,
            preflight_drop_committed=prior_preflight_drop_committed,
        )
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
    post-flight verification.

    The ledger transaction rolls back so the migration is NOT recorded in
    ``schema_migrations``; re-running drops the invalid debris and rebuilds.
    """

    def __init__(self, migration: Migration, *, schema: str, index_name: str) -> None:
        self.migration = migration
        self.schema = schema
        self.index_name = index_name
        attach_failure_context(self, failed_migration=migration)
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
        attach_failure_context(
            self,
            failed_migration=migration,
            is_guard_error=True,
            guard_action=(
                "Action: add `-- taskq:hypertable-fallback=blocking` to the migration "
                "file's leading comment block and re-run `taskq migrate up`."
            ),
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


# ── Unified PostgreSQL lexical scanner ───────────────────────────────────────


def _is_ident_char(ch: str) -> bool:
    """Return whether *ch* is a PostgreSQL unquoted identifier continuation character."""
    return ch.isalnum() or ch in "_$"


def _is_escape_string_prefix(sql: str, quote_index: int) -> bool:
    """Return True when ``sql[quote_index]`` opens an ``E'...'`` escape string."""
    return (
        quote_index >= 1
        and sql[quote_index - 1] in ("e", "E")
        and (quote_index < 2 or not _is_ident_char(sql[quote_index - 2]))
    )


def _scan_line_comment(sql: str, i: int) -> int:
    """Advance past a ``--`` line comment starting at *i*, stopping before ``\\r``/``\\n``."""
    n = len(sql)
    end = i + 2
    while end < n and sql[end] not in "\r\n":
        end += 1
    return end


def _scan_block_comment(sql: str, i: int) -> int:
    """Advance past a nested ``/* ... */`` block comment starting at *i*.

    Raises a guard-tagged :class:`ValueError` if end-of-input is reached while
    any ``/*`` remains unclosed, preventing :func:`split_statements` from
    silently discarding statements swallowed inside an unterminated comment.
    """
    n = len(sql)
    depth = 1
    j = i + 2
    while j < n and depth > 0:
        if sql.startswith("/*", j):
            depth += 1
            j += 2
        elif sql.startswith("*/", j):
            depth -= 1
            j += 2
        else:
            j += 1
    if depth > 0:
        raise _guard_error(
            f"unterminated /* ... */ block comment in SQL (unclosed depth {depth} at offset {i})"
        )
    return j


def _scan_single_quoted(sql: str, i: int, *, backslash_escapes: bool) -> int:
    """Advance past a single-quoted string starting at *i*."""
    n = len(sql)
    j = i + 1
    while j < n:
        ch = sql[j]
        if backslash_escapes and ch == "\\" and j + 1 < n:
            j += 2
        elif ch == "'":
            if j + 1 < n and sql[j + 1] == "'":
                j += 2
            else:
                return j + 1
        else:
            j += 1
    return n


def _scan_double_quoted(sql: str, i: int) -> tuple[str | None, int]:
    """Scan a ``"..."`` double-quoted identifier starting at *i*.

    Returns ``(unescaped_ident, next_index)`` when properly closed and non-empty,
    or ``(None, next_index)`` when empty (``""``) or unterminated.
    """
    n = len(sql)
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
            return (ident if ident else None), j + 1
        chars.append(ch)
        j += 1
    return None, n


def _match_dollar_tag(sql: str, i: int) -> str | None:
    """Return the dollar-quote tag opening at *i*, or ``None`` if not a dollar quote.

    A dollar-quote tag cannot immediately follow an identifier character
    (``a$b$c`` is a legal identifier, not a dollar-quoted body).
    """
    if sql[i] != "$":
        return None
    if i > 0 and _is_ident_char(sql[i - 1]):
        return None
    match = _DOLLAR_TAG_RE.match(sql, i)
    return match.group(0) if match is not None else None


def _scan_dollar_quoted(sql: str, i: int, tag: str) -> int:
    """Advance past a dollar-quoted body starting at *i* with opening *tag*."""
    close_at = sql.find(tag, i + len(tag))
    return close_at + len(tag) if close_at != -1 else len(sql)


def _scan_sql_token(sql: str, i: int) -> tuple[_SqlTokenKind, int]:
    """Scan one PostgreSQL lexical token starting at *i* (``i < len(sql)``).

    Single source of truth for whitespace, ``--`` line comments, nested
    ``/* ... */`` block comments, single-quoted strings (including ``E'...'``),
    double-quoted identifiers, dollar-quoted bodies, semicolons, and unquoted
    identifier/keyword words. Used by both :func:`split_statements` and the
    concurrent-index / transaction-control statement parsers.
    """
    n = len(sql)
    ch = sql[i]
    if ch.isspace():
        j = i + 1
        while j < n and sql[j].isspace():
            j += 1
        return "whitespace", j
    if ch == "-" and i + 1 < n and sql[i + 1] == "-":
        return "comment", _scan_line_comment(sql, i)
    if ch == "/" and i + 1 < n and sql[i + 1] == "*":
        return "comment", _scan_block_comment(sql, i)
    if ch == "'":
        return "squote", _scan_single_quoted(
            sql, i, backslash_escapes=_is_escape_string_prefix(sql, i)
        )
    if ch == '"':
        _, end = _scan_double_quoted(sql, i)
        return "dquote", end
    if (tag := _match_dollar_tag(sql, i)) is not None:
        return "dollar", _scan_dollar_quoted(sql, i, tag)
    if ch == ";":
        return "semicolon", i + 1
    if _is_ident_char(ch):
        j = i + 1
        while j < n and _is_ident_char(sql[j]):
            j += 1
        return "word", j
    return "punct", i + 1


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
    are dropped. Unterminated block comments (``/* ...``) raise
    :class:`ValueError` so comment-only skipping cannot silently discard
    swallowed statements; unterminated quoted strings and identifiers yield one
    trailing chunk, leaving the syntax error to Postgres, same as executing the
    file whole.
    """
    statements: list[str] = []
    chunk_start = 0
    has_content = False
    i = 0
    n = len(sql)

    while i < n:
        kind, end = _scan_sql_token(sql, i)
        if kind == "semicolon":
            if has_content:
                statements.append(sql[chunk_start:i].strip())
            chunk_start = end
            has_content = False
        elif kind not in ("whitespace", "comment"):
            has_content = True
        i = end

    if has_content:
        statements.append(sql[chunk_start:n].strip())
    return statements


def _skip_sql_trivia(sql: str, i: int) -> int:
    """Advance past whitespace and comments (``--`` line, nested ``/* */``)."""
    n = len(sql)
    while i < n:
        kind, end = _scan_sql_token(sql, i)
        if kind in ("whitespace", "comment"):
            i = end
        else:
            break
    return i


def _quote_ident(ident: str) -> str:
    """Double-quote a PostgreSQL identifier, escaping embedded double quotes.

    Distinct from ``taskq.constants.quote_ident`` (which restricts to
    ``_IDENT_RE``): parsed quoted SQL identifiers may legally contain uppercase
    characters, punctuation, or embedded double quotes.
    """
    return '"' + ident.replace('"', '""') + '"'


def _read_sql_word(sql: str, i: int) -> tuple[str, int]:
    """Read one keyword-shaped word starting at *i*, lowercased, plus next index."""
    if i >= len(sql):
        return "", i
    kind, end = _scan_sql_token(sql, i)
    if kind != "word":
        return "", i
    return sql[i:end].lower(), end


def _read_sql_ident(sql: str, i: int) -> tuple[str | None, int]:
    """Read one PostgreSQL identifier starting at *i*.

    Double-quoted identifiers preserve case and unescape ``""`` to ``"``;
    unquoted identifiers fold to lowercase to match PostgreSQL's catalog
    representation. Returns ``(None, i)`` when no valid identifier starts at
    *i* (or when a quoted identifier is empty or unterminated).
    """
    if i >= len(sql):
        return None, i
    if sql[i] == '"':
        ident, end = _scan_double_quoted(sql, i)
        if ident is None:
            return None, i
        return ident, end
    kind, end = _scan_sql_token(sql, i)
    if kind == "word" and (sql[i].isalpha() or sql[i] == "_"):
        return sql[i:end].lower(), end
    return None, i


def _read_qualified_ident(sql: str, i: int) -> tuple[str | None, str | None, int]:
    """Read an unqualified (``name``) or schema-qualified (``schema.name``)
    PostgreSQL identifier starting at *i*.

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


def strip_concurrently(statement: str) -> str:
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


# ── Transaction-control & concurrent-index statement validation ──────────────


@dataclass(frozen=True, slots=True)
class ConcurrentIndexCreate:
    """Parsed header of a ``CREATE [UNIQUE] INDEX CONCURRENTLY`` statement."""

    index_name: str
    table_schema: str
    table_name: str


@dataclass(frozen=True, slots=True)
class ConcurrentIndexDrop:
    """Parsed header of a ``DROP INDEX CONCURRENTLY`` statement."""

    targets: tuple[tuple[str, str], ...]
    has_if_exists: bool


@dataclass(frozen=True, slots=True)
class PlannedNoTransactionStatement:
    """One statement in a validated ``-- taskq:no-transaction`` file paired with
    its parsed concurrent-index descriptor (or ``None`` for non-index SQL)."""

    sql: str
    parsed: ConcurrentIndexCreate | ConcurrentIndexDrop | None = None


@dataclass(frozen=True, slots=True)
class NoTransactionIndexPlan:
    """Validated concurrent-index execution plan for one no-transaction migration."""

    create: ConcurrentIndexCreate | None
    drops: tuple[ConcurrentIndexDrop, ...]
    has_concurrently: bool
    planned_statements: tuple[PlannedNoTransactionStatement, ...] = ()


@dataclass(frozen=True, slots=True)
class PreflightResult:
    """Outcome of :func:`preflight_concurrent_index_create`."""

    dropped_invalid: bool = False


def parse_concurrent_index_statement(
    migration: Migration,
    statement: str,
    *,
    schema: str,
) -> ConcurrentIndexCreate | ConcurrentIndexDrop | None:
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
        return ConcurrentIndexCreate(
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
        return ConcurrentIndexDrop(targets=tuple(targets), has_if_exists=has_if_exists)

    return None


def validate_no_transaction_index_statements(
    migration: Migration,
    statements: Sequence[str],
    *,
    schema: str,
) -> NoTransactionIndexPlan:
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
    creates: list[tuple[int, ConcurrentIndexCreate]] = []
    drops: list[tuple[int, ConcurrentIndexDrop]] = []
    other_indices: list[int] = []
    planned_statements: list[PlannedNoTransactionStatement] = []

    for idx, statement in enumerate(statements):
        parsed = parse_concurrent_index_statement(migration, statement, schema=schema)
        planned_statements.append(PlannedNoTransactionStatement(sql=statement, parsed=parsed))
        if isinstance(parsed, ConcurrentIndexCreate):
            creates.append((idx, parsed))
        elif isinstance(parsed, ConcurrentIndexDrop):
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
        return NoTransactionIndexPlan(
            create=create,
            drops=tuple(drop for _, drop in drops),
            has_concurrently=True,
            planned_statements=tuple(planned_statements),
        )

    return NoTransactionIndexPlan(
        create=None,
        drops=tuple(drop for _, drop in drops),
        has_concurrently=bool(drops),
        planned_statements=tuple(planned_statements),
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


def reject_transaction_control(migration: Migration, statements: Sequence[str]) -> None:
    """Forbid transaction-control statements in a non-transactional migration.

    ``BEGIN``/``COMMIT`` and friends would silently re-open an explicit
    transaction (defeating ``CREATE INDEX CONCURRENTLY``) and, on failure,
    leave the caller's connection in an aborted transaction. ``SET LOCAL`` /
    ``SET TRANSACTION`` are rejected because outside a transaction they are
    silent no-ops. A rejection raises a guard-tagged ``ValueError`` before any
    statement executes.
    """
    for statement in statements:
        word = _transaction_control_word(statement)
        if word is not None:
            raise _guard_error(
                f"migration {migration.filename!r} is marked no-transaction but contains "
                f"transaction-control statement {word!r}; remove it, "
                "the runner manages transactions"
            )


# ── Concurrent-index runtime helpers ─────────────────────────────────────────


def conn_backend_pid(conn: object) -> int | None:
    """Return the PostgreSQL backend server PID for *conn*, or ``None`` when unavailable."""
    getter = getattr(conn, "get_server_pid", None)
    if not callable(getter):
        return None
    try:
        pid = getter()
    except Exception:
        return None
    return pid if isinstance(pid, int) and not isinstance(pid, bool) else None


@contextlib.asynccontextmanager
async def lock_bounded_transaction(
    conn: asyncpg.Connection, ddl_lock_timeout: float
) -> AsyncGenerator[None]:
    """One transaction whose lock waits are bounded by ``ddl_lock_timeout``.

    ``SET LOCAL`` scopes the bound to a top-level transaction, so the session's
    own ``lock_timeout`` is untouched. When composed inside a caller-owned
    transaction (where asyncpg opens a savepoint and ``SET LOCAL`` persists
    across ``RELEASE SAVEPOINT``), saves and restores the enclosing
    transaction's ``lock_timeout`` before release so later caller statements
    keep their original bound. ``0`` is stated explicitly
    (``SET LOCAL lock_timeout = 0``) so an ambient session ``lock_timeout``
    cannot silently override the documented unlimited-wait opt-out.
    """
    is_in_tx_fn = getattr(conn, "is_in_transaction", None)
    in_outer_tx = callable(is_in_tx_fn) and bool(is_in_tx_fn())
    prior_lock_timeout: str | None = None
    async with conn.transaction():
        if in_outer_tx:
            raw_prior = await conn.fetchval("SELECT current_setting('lock_timeout')")
            prior_lock_timeout = str(raw_prior) if raw_prior is not None else "0"
        await conn.execute(f"SET LOCAL lock_timeout = {int(ddl_lock_timeout * 1000)}")
        yield
        if prior_lock_timeout is not None:
            await conn.execute("SELECT set_config('lock_timeout', $1, true)", prior_lock_timeout)


async def execute_concurrent_statement(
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
                    backend_pid=conn_backend_pid(conn),
                    error_type=type(reset_exc).__name__,
                    error=safe_exception_message(reset_exc) or type(reset_exc).__name__,
                )


async def _classify_table_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    table_relkind: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> ConcurrentBlockReason | None:
    """Return why ``CONCURRENTLY`` cannot run on ``schema.table_name``, or ``None``."""
    if table_relkind == "p":
        return "partitioned_table"
    if await is_timescaledb_installed():
        is_hypertable = bool(
            await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM timescaledb_information.hypertables
                    WHERE hypertable_schema = $1 AND hypertable_name = $2
                )
                """,
                schema,
                table_name,
            )
        )
        if is_hypertable:
            return "timescaledb_hypertable"
    return None


async def detect_table_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> ConcurrentBlockReason | None:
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


async def detect_index_parent_concurrent_block_reason(
    conn: asyncpg.Connection,
    schema: str,
    index_name: str,
    is_timescaledb_installed: Callable[[], Awaitable[bool]],
) -> tuple[str, ConcurrentBlockReason] | None:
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


async def preflight_concurrent_index_create(
    conn: asyncpg.Connection,
    *,
    migration: Migration,
    schema: str,
    create: ConcurrentIndexCreate,
    downgrade_reason: ConcurrentBlockReason | None,
    ddl_lock_timeout: float,
    has_preceding_drop: bool = False,
) -> PreflightResult:
    """Inspect ``pg_class``/``pg_index`` before running ``CREATE INDEX CONCURRENTLY``.

    * Absent: ready to build (``dropped_invalid=False``).
    * Non-index relation or index on a different table: refuse loudly before
      dropping anything (tagged as a pre-execution guard rejection).
    * Valid, ready, and live on the target table:
      - Single-statement ``CREATE INDEX CONCURRENTLY IF NOT EXISTS``: preserve
        untouched (``dropped_invalid=False``).
      - Combined ``DROP INDEX CONCURRENTLY IF EXISTS; CREATE INDEX CONCURRENTLY
        IF NOT EXISTS`` pair: fail closed before executing any DDL with a
        guard-tagged ``ValueError``.
    * Currently being built by another session (``pg_stat_progress_create_index``):
      refuse cleanly before issuing any DDL (tagged as a pre-execution guard
      rejection) so the active build is never dropped or contended with.
    * Invalid / incomplete debris on the target table: warn and drop first so
      ``IF NOT EXISTS`` rebuilds cleanly (``dropped_invalid=True``).
    """
    row = await conn.fetchrow(_PREFLIGHT_INDEX_SQL, schema, create.index_name)
    if row is None:
        return PreflightResult()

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
    qualified_index = f"{_quote_ident(schema)}.{_quote_ident(create.index_name)}"
    if bool(row["indisvalid"]) and bool(row["indisready"]) and bool(row["indislive"]):
        if has_preceding_drop:
            regclass_literal = qualified_index.replace("'", "''")
            drop_cmd = (
                f"DROP INDEX {qualified_index}"
                if downgrade_reason is not None
                else f"DROP INDEX CONCURRENTLY {qualified_index}"
            )
            drop_qual = (
                "under a lock_timeout bound with" if downgrade_reason is not None else "online with"
            )
            raise _guard_error(
                f"migration {migration.filename} combines DROP INDEX CONCURRENTLY IF EXISTS "
                f"with CREATE INDEX CONCURRENTLY IF NOT EXISTS for {qualified_index}, "
                f'which already exists as a valid index on "{schema}"."{create.table_name}": '
                "a combined DROP; CREATE pair cannot safely distinguish preserving a "
                "pre-built or already-completed index from redefining it",
                action=(
                    "Action (operators): inspect the existing index with "
                    f"`SELECT pg_get_indexdef('{regclass_literal}'::regclass)`, verify it is "
                    f"safe to recreate, drop it {drop_qual} "
                    f"`{drop_cmd}`, and re-run "
                    "`taskq migrate up` so the runner rebuilds it and records the ledger row "
                    "(do not edit shipped migrations or hand-edit schema_migrations). "
                    "Action (migration authors): use a single-statement "
                    "CREATE INDEX CONCURRENTLY IF NOT EXISTS migration for new indexes, or "
                    "replace an index definition via separate migrations (new index name + "
                    "separate drop migration)."
                ),
            )
        return PreflightResult()
    if bool(row["build_in_progress"]):
        raise _preflight_guard_error(
            f"migration {migration.filename} cannot proceed because index "
            f'{qualified_index} on "{schema}"."{create.table_name}" is currently '
            "being built by another session (pg_stat_progress_create_index); "
            "refusing to drop an active build",
            action=(
                f"Action: wait for the active index build of {qualified_index} to "
                "complete (monitor pg_stat_progress_create_index), then re-run "
                "`taskq migrate up`."
            ),
        )
    if relkind == "I":
        raise _preflight_guard_error(
            f"migration {migration.filename} cannot drop staged partitioned index "
            f'{qualified_index} on "{schema}"."{create.table_name}" (relkind=\'I\', '
            "indisvalid=false): a partitioned parent index created with ON ONLY is "
            "intentionally invalid until all child partition indexes are attached, and "
            "dropping it would cascade-drop attached child indexes",
            action=(
                f"Action: finish attaching and validating remaining child partition "
                f"indexes for {qualified_index} (or explicitly drop the staged parent "
                "once verified unused), then re-run `taskq migrate up`."
            ),
        )

    logger.warning(
        "migration-dropping-invalid-index",
        migration=migration.key,
        schema=schema,
        table=create.table_name,
        index=create.index_name,
    )
    if downgrade_reason is not None:
        try:
            async with lock_bounded_transaction(conn, ddl_lock_timeout):
                await conn.execute(f"DROP INDEX IF EXISTS {qualified_index}")
        except asyncpg.LockNotAvailableError as exc:
            raise MigrationLockTimeoutError(migration, ddl_lock_timeout, rolled_back=True) from exc
        except Exception as exc:
            attach_failure_context(exc, ran_in_transaction=True)
            raise
    else:
        await execute_concurrent_statement(
            conn,
            f"DROP INDEX CONCURRENTLY IF EXISTS {qualified_index}",
            migration=migration,
            ddl_lock_timeout=ddl_lock_timeout,
        )
    return PreflightResult(dropped_invalid=True)


async def verify_index_valid_in_transaction(
    conn: asyncpg.Connection,
    *,
    migration: Migration,
    schema: str,
    create: ConcurrentIndexCreate,
) -> None:
    """Verify inside the caller's transaction that the created index is valid,
    ready, and live in ``pg_index``.

    An already-committed ``CREATE INDEX CONCURRENTLY`` build is authoritative
    in a fresh catalog read without taking a table lock (acquiring
    ``SHARE UPDATE EXCLUSIVE`` here would contend with routine autovacuum,
    ``ANALYZE``, or concurrent DDL after the build has already committed).
    """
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

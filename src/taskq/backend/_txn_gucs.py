"""Bounded transaction-GUC lifecycle (``statement_timeout`` + ``transaction_timeout``) for maintenance batches."""

from __future__ import annotations

import random
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

import structlog

if TYPE_CHECKING:
    from asyncpg.transaction import Transaction

from taskq.backend._protocol import ConnLike
from taskq.constants import validate_positive
from taskq.obs import get_logger

type BatchIsolation = Literal["read_committed", "repeatable_read", "serializable"]

__all__ = [
    "TRANSACTION_TIMEOUT_MARGIN_MS",
    "BatchGucScope",
    "BatchIsolation",
    "bounded_batch_gucs",
    "deadlock_backoff_seconds",
    "is_transaction_timeout",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

TRANSACTION_TIMEOUT_MARGIN_MS: Final[int] = 5_000
_INT4_MAX_MS: Final[int] = 2_147_483_647


def deadlock_backoff_seconds(
    attempt: int,
    *,
    base: float = 0.1,
    jitter: float | None = 0.05,
) -> float:
    """Compute jittered exponential backoff (seconds) for a PostgreSQL deadlock retry.

    With a numeric *jitter* (default), adds ``random() * jitter`` to
    ``base * 2**attempt``. With ``jitter=None``, applies multiplicative jitter
    in ``[0.5, 1.5)``.
    """
    delay = base * (2**attempt)
    if jitter is None:
        return delay * (0.5 + random.random())  # noqa: S311  # Why: timing jitter for deadlock retry backoff, not cryptography.
    return delay + random.random() * jitter  # noqa: S311  # Why: timing jitter for deadlock retry backoff, not cryptography.


class _DerivedTransactionTimeoutError(RuntimeError):
    """Attached as ``__cause__`` when an idle dead-socket abort outlives the armed transaction bound."""


def _capture_and_bound_sql(
    *,
    bounds_transaction: bool,
    force_custom_plan: bool,
    bounds_lock: bool = False,
) -> str:
    """Single-statement GUC capture + ``SET LOCAL`` apply via MATERIALIZED CTE (read-before-write)."""
    plan_capture = (
        ",\n           current_setting('plan_cache_mode') AS prev_plan_cache_mode"
        if force_custom_plan
        else ""
    )
    lock_capture = (
        ",\n           current_setting('lock_timeout') AS prev_lock_timeout" if bounds_lock else ""
    )
    plan_select = "\n       a.prev_plan_cache_mode," if force_custom_plan else ""
    lock_select = "\n       a.prev_lock_timeout," if bounds_lock else ""
    plan_set = (
        ",\n       set_config('plan_cache_mode', 'force_custom_plan', true)"
        " AS plan_cache_mode_applied"
        if force_custom_plan
        else ""
    )
    transaction = (
        ",\n       set_config('transaction_timeout', $2, true) AS transaction_timeout_applied"
        if bounds_transaction
        else ""
    )
    lock_param = "$3" if bounds_transaction else "$2"
    lock_set = (
        f",\n       set_config('lock_timeout', {lock_param}, true) AS lock_timeout_applied"
        if bounds_lock
        else ""
    )
    scaffold = """
WITH p AS MATERIALIZED (
    SELECT current_setting('statement_timeout') AS prev_statement_timeout,
           current_setting('transaction_timeout') AS prev_transaction_timeout,
           round(extract(epoch FROM current_setting('transaction_timeout')::interval) * 1000)::bigint
               AS prev_transaction_timeout_ms__PLAN_CAPTURE____LOCK_CAPTURE__
),
a AS (
    SELECT p.*,
           CASE
               WHEN p.prev_transaction_timeout_ms > 1
                    AND p.prev_transaction_timeout_ms <= $1::int
                   THEN p.prev_transaction_timeout_ms - 1
               ELSE $1::int
           END AS applied_statement_timeout_ms
    FROM p
)
SELECT a.prev_statement_timeout,
       a.prev_transaction_timeout,
       a.prev_transaction_timeout_ms,
       a.applied_statement_timeout_ms,__PLAN_SELECT____LOCK_SELECT__
       set_config('statement_timeout', a.applied_statement_timeout_ms::text, true)
           AS statement_timeout_applied__PLAN_SET____TRANSACTION____LOCK_SET__
FROM a
"""
    return (
        scaffold.replace("__PLAN_CAPTURE__", plan_capture)
        .replace("__LOCK_CAPTURE__", lock_capture)
        .replace("__PLAN_SELECT__", plan_select)
        .replace("__LOCK_SELECT__", lock_select)
        .replace("__PLAN_SET__", plan_set)
        .replace("__TRANSACTION__", transaction)
        .replace("__LOCK_SET__", lock_set)
    )


@dataclass(frozen=True, slots=True)
class BatchGucScope:
    """Transaction ownership for the batch: owned transactions revert ``SET LOCAL`` on exit; nested savepoints restore."""

    owns_transaction: bool


@dataclass(frozen=True, slots=True)
class _CapturedBounds:
    prev_statement_timeout: str
    statement_timeout_ms: int
    derived_bound_armed: bool
    existing_transaction_timeout: str
    existing_transaction_timeout_ms: int
    prev_plan_cache_mode: str | None = None
    prev_lock_timeout: str | None = None


def _derive_transaction_timeout_ms(statement_timeout_ms: int, statement_count: int) -> int:
    total = statement_timeout_ms * (statement_count + 1) + TRANSACTION_TIMEOUT_MARGIN_MS
    return min(total, _INT4_MAX_MS)


def _walk_exception_chain(exc: BaseException, target: tuple[type[BaseException], ...]) -> bool:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, target):
            return True
        seen.add(id(current))
        current = current.__cause__ if current.__cause__ is not None else current.__context__
    return False


def is_transaction_timeout(exc: BaseException) -> bool:
    """Return True when *exc* or its cause chain is a PostgreSQL ``transaction_timeout`` (25P04)."""
    import asyncpg

    return _walk_exception_chain(
        exc, (asyncpg.TransactionTimeoutError, _DerivedTransactionTimeoutError)
    )


def _socket_is_gone(conn: ConnLike) -> bool:
    import asyncpg

    try:
        return conn.is_closed()
    except asyncpg.InterfaceError:
        return True


async def _capture_and_bound(
    conn: ConnLike,
    statement_timeout_ms: int,
    transaction_timeout_ms: int | None,
    *,
    force_custom_plan: bool,
    lock_timeout_ms: int | None = None,
) -> _CapturedBounds:
    extra_params: list[str] = []
    if transaction_timeout_ms is not None:
        extra_params.append(str(transaction_timeout_ms))
    if lock_timeout_ms is not None:
        extra_params.append(str(lock_timeout_ms))
    rows = await conn.fetch(
        _capture_and_bound_sql(
            bounds_transaction=transaction_timeout_ms is not None,
            force_custom_plan=force_custom_plan,
            bounds_lock=lock_timeout_ms is not None,
        ),
        statement_timeout_ms,
        *extra_params,
    )
    if not rows:
        raise RuntimeError("current_setting('statement_timeout') returned no value")
    row = rows[0]
    derived_bound_armed = transaction_timeout_ms is not None
    existing = str(row["prev_transaction_timeout"])
    existing_ms = int(row["prev_transaction_timeout_ms"])
    applied_ms = int(row["applied_statement_timeout_ms"])
    if transaction_timeout_ms is not None and existing_ms > 0:
        derived_bound_armed = False
        logger.debug(
            "batch-transaction-timeout-already-armed",
            kind="batch",
            statement_timeout_ms=statement_timeout_ms,
            transaction_timeout_ms=transaction_timeout_ms,
            existing_transaction_timeout=existing,
        )
    if existing_ms > 0 and existing_ms <= statement_timeout_ms:
        if existing_ms <= 1:
            logger.warning(
                "batch-statement-timeout-incompatible-with-transaction-timeout",
                kind="batch",
                statement_timeout_ms=statement_timeout_ms,
                existing_transaction_timeout=existing,
            )
            raise ValueError(
                f"operator transaction_timeout {existing!r} leaves no positive "
                "statement_timeout strictly below it; raise the operator bound "
                "to at least 2ms or remove it before running bounded batches"
            )
        logger.warning(
            "batch-statement-timeout-below-transaction-timeout",
            kind="batch",
            statement_timeout_ms=statement_timeout_ms,
            applied_statement_timeout_ms=applied_ms,
            existing_transaction_timeout=existing,
        )
    return _CapturedBounds(
        prev_statement_timeout=str(row["prev_statement_timeout"]),
        statement_timeout_ms=applied_ms,
        derived_bound_armed=derived_bound_armed,
        existing_transaction_timeout=existing,
        existing_transaction_timeout_ms=existing_ms,
        prev_plan_cache_mode=(str(row["prev_plan_cache_mode"]) if force_custom_plan else None),
        prev_lock_timeout=(str(row["prev_lock_timeout"]) if lock_timeout_ms is not None else None),
    )


async def _restore_nested_gucs(conn: ConnLike, captured: _CapturedBounds) -> None:
    if _socket_is_gone(conn):
        return
    calls = ["set_config('statement_timeout', $1, true)"]
    params: list[str] = [captured.prev_statement_timeout]
    if captured.prev_plan_cache_mode is not None:
        params.append(captured.prev_plan_cache_mode)
        calls.append(f"set_config('plan_cache_mode', ${len(params)}, true)")
    if captured.prev_lock_timeout is not None:
        params.append(captured.prev_lock_timeout)
        calls.append(f"set_config('lock_timeout', ${len(params)}, true)")
    await conn.execute(f"SELECT {', '.join(calls)}", *params)


async def _end_transaction(conn: ConnLike, txn: Transaction, *, commit: bool) -> None:
    import asyncpg

    if _socket_is_gone(conn):
        if not commit:
            return
        raise asyncpg.ConnectionDoesNotExistError(
            "batch transaction abandoned before commit: the connection closed"
        )
    try:
        if commit:
            await txn.commit()
        else:
            await txn.rollback()
    except Exception as exc:
        if commit:
            raise
        logger.warning("batch-transaction-rollback-failed", kind="batch", error=repr(exc))


def _elapsed_past_armed_bound(
    conn: ConnLike,
    *,
    elapsed_ms: int,
    transaction_timeout_ms: int | None,
    derived_bound_armed: bool,
    existing_transaction_timeout_ms: int,
) -> bool:
    if derived_bound_armed and transaction_timeout_ms is not None:
        armed_ms = transaction_timeout_ms
    elif existing_transaction_timeout_ms > 0:
        armed_ms = existing_transaction_timeout_ms
    else:
        return False
    return elapsed_ms >= armed_ms and _socket_is_gone(conn)


def _record_timeout_abort(
    conn: ConnLike,
    exc: BaseException,
    *,
    elapsed_ms: int,
    statement_timeout_ms: int,
    transaction_timeout_ms: int | None,
    derived_bound_armed: bool,
    existing_transaction_timeout: str,
    existing_transaction_timeout_ms: int,
    statement_count: int,
) -> None:
    import asyncpg

    past_bound = _elapsed_past_armed_bound(
        conn,
        elapsed_ms=elapsed_ms,
        transaction_timeout_ms=transaction_timeout_ms,
        derived_bound_armed=derived_bound_armed,
        existing_transaction_timeout_ms=existing_transaction_timeout_ms,
    )
    if not is_transaction_timeout(exc) and past_bound:
        marker = _DerivedTransactionTimeoutError(
            "batch outlived the transaction_timeout armed for it"
        )
        marker.__cause__ = exc.__cause__
        exc.__cause__ = marker
        exc.__suppress_context__ = True

    fields: dict[str, object] = {
        "kind": "batch",
        "elapsed_ms": elapsed_ms,
        "statement_timeout_ms": statement_timeout_ms,
        "transaction_timeout_ms": transaction_timeout_ms,
        "derived_bound_armed": derived_bound_armed,
        "statement_count": statement_count,
    }
    if existing_transaction_timeout_ms > 0:
        fields["existing_transaction_timeout"] = existing_transaction_timeout
        fields["existing_transaction_timeout_ms"] = existing_transaction_timeout_ms

    if _walk_exception_chain(exc, (asyncpg.TransactionTimeoutError,)):
        logger.warning("batch-transaction-timeout", **fields)
    elif is_transaction_timeout(exc) or past_bound:
        logger.warning("batch-socket-lost-past-derived-bound", **fields)


@asynccontextmanager
async def bounded_batch_gucs(
    conn: ConnLike,
    *,
    statement_timeout_ms: int,
    statement_count: int,
    force_custom_plan: bool = False,
    lock_timeout_ms: int | None = None,
    isolation: BatchIsolation | None = None,
) -> AsyncGenerator[BatchGucScope, None]:
    """Open a bounded maintenance batch transaction with ``statement_timeout`` and cumulative ``transaction_timeout``.

    *isolation* is applied only when this helper opens the transaction (an
    autocommit connection); the nested savepoint path leaves the caller-owned
    transaction's isolation unchanged. A batch that depends on seeing commits
    that land while it waits on an advisory lock passes
    ``isolation="read_committed"`` so a session, database, or role default
    stable snapshot cannot freeze its view before the wait.
    """
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    validate_positive("statement_count", statement_count)
    if lock_timeout_ms is not None:
        validate_positive("lock_timeout_ms", lock_timeout_ms)
    bounds_transaction = not conn.is_in_transaction()
    transaction_timeout_ms = (
        _derive_transaction_timeout_ms(statement_timeout_ms, statement_count)
        if bounds_transaction
        else None
    )

    txn = (
        conn.transaction(isolation=isolation)
        if bounds_transaction and isolation is not None
        else conn.transaction()
    )
    started = time.monotonic()
    await txn.start()
    commit = True
    derived_bound_armed = False
    applied_statement_timeout_ms = statement_timeout_ms
    existing_transaction_timeout = "0"
    existing_transaction_timeout_ms = 0
    try:
        captured = await _capture_and_bound(
            conn,
            statement_timeout_ms,
            transaction_timeout_ms,
            force_custom_plan=force_custom_plan,
            lock_timeout_ms=lock_timeout_ms,
        )
        derived_bound_armed = captured.derived_bound_armed
        applied_statement_timeout_ms = captured.statement_timeout_ms
        existing_transaction_timeout = captured.existing_transaction_timeout
        existing_transaction_timeout_ms = captured.existing_transaction_timeout_ms
        yield BatchGucScope(owns_transaction=bounds_transaction)
        if not bounds_transaction:
            await _restore_nested_gucs(conn, captured)
    except BaseException as exc:
        commit = False
        _record_timeout_abort(
            conn,
            exc,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            statement_timeout_ms=applied_statement_timeout_ms,
            transaction_timeout_ms=transaction_timeout_ms,
            derived_bound_armed=derived_bound_armed,
            existing_transaction_timeout=existing_transaction_timeout,
            existing_transaction_timeout_ms=existing_transaction_timeout_ms,
            statement_count=statement_count,
        )
        raise
    finally:
        try:
            await _end_transaction(conn, txn, commit=commit)
        except BaseException as exc:
            if commit:
                _record_timeout_abort(
                    conn,
                    exc,
                    elapsed_ms=int((time.monotonic() - started) * 1000),
                    statement_timeout_ms=applied_statement_timeout_ms,
                    transaction_timeout_ms=transaction_timeout_ms,
                    derived_bound_armed=derived_bound_armed,
                    existing_transaction_timeout=existing_transaction_timeout,
                    existing_transaction_timeout_ms=existing_transaction_timeout_ms,
                    statement_count=statement_count,
                )
            raise

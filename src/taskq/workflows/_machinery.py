"""The machinery boundary's marker: which ``TimeoutError`` is which.

The machinery's own database work and the author's body both raise
``TimeoutError``, with opposite dispositions: a body's spends the retry
ladder, while an expired machinery checkout or statement records ``crashed``
and re-pends the node with the ladder untouched
(:func:`taskq.workflows.api._runner_ladder.is_infra_fault`). The runner's
body boundary does not classify arbitrary ``TimeoutError`` instances raised by
the body; instead, the helpers below mark the machinery's own work as :class:`MachineryTimeoutError`. The body boundaries re-raise an
unwrapped or ``BaseExceptionGroup``-embedded :class:`MachineryTimeoutError` to
the outer machinery boundary, while an author exception that catches and wraps
a machinery expiry via ``__cause__`` remains a body failure and spends the
retry ladder. The reclaim path persists the underlying public exception class
(such as ``TimeoutError``) while keeping the marker's operation description
(:func:`recorded_fault`).

Each helper marks the width its seat allows: one database call
(:func:`machinery_statement`, for a block that also runs author code), a
transaction's control statements (:func:`machinery_transaction`), a checkout
plus the statements inside it (:func:`machinery_region`, for a block that is
pure machinery), or the acquire alone (:func:`machinery_checkout`, for a
block that hands the connection to author code). Run creation, a child join,
and the wait site all run author code while holding the connection, and
marking that as machinery would reclaim a deterministic failure forever
without ever spending an attempt.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Awaitable

import asyncpg

from taskq.backend._protocol import ConnLike
from taskq.connections import CheckoutPool
from taskq.obs import safe_str

__all__ = [
    "MachineryTimeoutError",
    "machinery_checkout",
    "machinery_region",
    "machinery_statement",
    "machinery_transaction",
    "recorded_fault",
]


class MachineryTimeoutError(TimeoutError):
    """A machinery checkout or statement ran out of its bound.

    Raised by the workflow machinery's timeout helpers. The body boundaries
    re-raise an unwrapped or ``BaseExceptionGroup``-embedded marker to the
    machinery boundary, which reclaims the attempt (``crashed`` on the ledger,
    the ladder unspent) instead of spending an author retry on a saturated pool
    or a stalled database. Because this class inherits from ``TimeoutError``, an
    author ``except TimeoutError`` around a context helper can catch it; if the
    author re-raises a different exception chaining it via ``__cause__``, the
    body boundary treats that as an author failure rather than a reclaim. The
    message names the seat that ran out of time, so both logs and persisted
    reclaim records identify which helper lost its bound."""


async def machinery_statement[T](statement: Awaitable[T], *, operation: str) -> T:
    """Await one of the machinery's own database statements.

    The exact width for a seat that also carries author code (the child join,
    the wait hold), where :func:`machinery_region` would be too wide: an
    unmarked expiry would surface in the author's frames and the ladder would
    charge the body for the stall. The awaitable was created by the caller, so
    its arguments were already computed and only the statement's own execution
    is marked.
    """
    try:
        return await statement
    except MachineryTimeoutError:
        # A nested helper already marked this one; restating the message would
        # bury the seat that actually expired.
        raise
    except TimeoutError as exc:
        raise MachineryTimeoutError(f"the {operation} statement expired") from exc


@contextlib.asynccontextmanager
async def machinery_checkout(
    pool: CheckoutPool,
    *,
    # Why: mirrors asyncpg.Pool.acquire, the seam this helper wraps.
    timeout: float | None,  # noqa: ASYNC109
    operation: str,
) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy, None]:
    """Check a connection out for the machinery, marking the acquire alone.

    Stands in for ``async with pool.acquire(timeout=...)`` at a seat that
    hands the connection to author code; the expiry is re-raised as
    :class:`MachineryTimeoutError` here, where it is known to be the
    machinery's, rather than surfacing past the author's frames.

    The connection is entered and released by hand so a ``TimeoutError``
    raised inside the caller's block propagates unchanged (both pool surfaces
    in the tree release unconditionally, so entering by hand changes which
    errors are marked and nothing about release). Both acquisition shapes are
    covered: a pool may wait inside ``__aenter__``, or a delegating wrapper
    may refuse as soon as ``acquire()`` is called; either raise is the
    checkout's.
    """
    try:
        acquired = pool.acquire(timeout=timeout)
        conn = await acquired.__aenter__()
    except TimeoutError as exc:
        raise MachineryTimeoutError(f"the {operation} checkout expired") from exc
    try:
        yield conn
    finally:
        await machinery_statement(
            acquired.__aexit__(None, None, None), operation=f"{operation} release"
        )


@contextlib.asynccontextmanager
async def machinery_transaction(
    conn: ConnLike,
    *,
    operation: str,
    readonly: bool = False,
) -> AsyncGenerator[None, None]:
    """Mark a transaction's control statements, never its enclosed block.

    ``BEGIN``, ``COMMIT``, and ``ROLLBACK`` are database statements too, but an
    acquire-only mark does not cover asyncpg's transaction context manager. The
    block's original exception is passed into ``__aexit__`` through the
    statement marker: an author ``TimeoutError`` still propagates unchanged,
    while an expiry committing or rolling back the machinery's own transaction
    is reclaimed. ``readonly=True`` opens the transaction ``READ ONLY`` — the
    mode a pure read pass uses so its own server-side ceilings and snapshots
    are transaction-scoped.
    """
    transaction = conn.transaction(readonly=readonly)
    await machinery_statement(transaction.__aenter__(), operation=f"{operation} begin")
    try:
        yield
    except BaseException as exc:
        suppress = await machinery_statement(
            transaction.__aexit__(type(exc), exc, exc.__traceback__),
            operation=f"{operation} rollback",
        )
        if not suppress:
            raise
    else:
        await machinery_statement(
            transaction.__aexit__(None, None, None),
            operation=f"{operation} commit",
        )


@contextlib.asynccontextmanager
async def machinery_region(
    pool: CheckoutPool,
    *,
    # Why: mirrors asyncpg.Pool.acquire, the seam this helper wraps.
    timeout: float | None,  # noqa: ASYNC109
    operation: str,
) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy, None]:
    """Check a connection out and mark the block the machinery owns whole.

    The region is the machinery's: the acquire and every statement inside it,
    including one that outlives a pool's ``command_timeout``. Only use it at a
    seat whose block runs no author callable; at one that does, use
    :func:`machinery_checkout` and :func:`machinery_statement`. Composed from
    :func:`machinery_checkout`, so an already-marked failure keeps the
    innermost seat's message.
    """
    try:
        async with machinery_checkout(pool, timeout=timeout, operation=operation) as conn:
            yield conn
    except MachineryTimeoutError:
        raise
    except TimeoutError as exc:
        raise MachineryTimeoutError(f"the {operation} statement expired") from exc


def recorded_fault(exc: Exception) -> tuple[str, str]:
    """Return ``(error_class, error_message)`` to persist for *exc*.

    For a :class:`MachineryTimeoutError`, unwraps the marker chain to the
    underlying public exception class (such as ``TimeoutError``, never this
    module's internal marker class) while retaining the innermost marker's
    operation description. When the inner exception carries its own message
    (such as driver detail or ``_pool_target``'s remedy diagnosis), both are
    preserved; when the inner exception is message-less (as with bare
    ``TimeoutError()`` from ``asyncio.wait_for`` or asyncpg), the marker's
    operation description is persisted instead of an empty string. Every other
    exception records its own class name and :func:`taskq.obs.safe_str`
    message."""
    marker_message: str | None = None
    current: Exception = exc
    while isinstance(current, MachineryTimeoutError):
        marker_text = safe_str(current).strip()
        if marker_text:
            marker_message = marker_text
        cause = current.__cause__
        if not isinstance(cause, Exception):
            break
        current = cause

    error_class = (
        "TimeoutError" if isinstance(current, MachineryTimeoutError) else type(current).__name__
    )
    inner_message = safe_str(current)
    if marker_message is None:
        return error_class, inner_message
    if not inner_message.strip():
        return error_class, marker_message
    if marker_message in inner_message:
        return error_class, inner_message
    return error_class, f"{marker_message}: {inner_message}"

"""The machinery boundary's marker: which ``TimeoutError`` is which.

The machinery's own database work and the author's body both raise
``TimeoutError``, with opposite dispositions: a body's spends the retry
ladder, while an expired machinery checkout or statement records ``crashed``
and re-pends the node with the ladder untouched
(:func:`taskq.workflows.api._runner_ladder.is_infra_fault`). The runner's
body boundary must not read the class of an exception the body raised (a body
could forge a reclaim), so the helpers below attach the information where it
is known: they mark the machinery's own work as
:class:`MachineryTimeoutError`, the body boundaries re-raise that marker
unclassified, and the original ``TimeoutError`` stays the marker's cause and
is what the reclaim records (:func:`recorded_fault`).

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

    Raised only by the machinery, never by author code. The body boundaries
    re-raise it to the machinery boundary, which reclaims the attempt
    (``crashed`` on the ledger, the ladder unspent) instead of spending an
    author retry on a saturated pool or a stalled database. The message names
    the seat that ran out of time, so an escape that reaches the driver's log
    says which helper lost its bound."""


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
) -> AsyncGenerator[None, None]:
    """Mark a transaction's control statements, never its enclosed block.

    ``BEGIN``, ``COMMIT``, and ``ROLLBACK`` are database statements too, but an
    acquire-only mark does not cover asyncpg's transaction context manager. The
    block's original exception is passed into ``__aexit__`` through the
    statement marker: an author ``TimeoutError`` still propagates unchanged,
    while an expiry committing or rolling back the machinery's own transaction
    is reclaimed.
    """
    transaction = conn.transaction()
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


def recorded_fault(exc: Exception) -> Exception:
    """The failure a machinery reclaim records for *exc*.

    The record names the original ``TimeoutError`` (the class and message the
    operator greps for), not this module's plumbing; a marker may wrap another
    when a helper restates the message, so the unwrap walks the chain. Every
    other fault records itself."""
    cause = exc.__cause__
    while isinstance(exc, MachineryTimeoutError) and isinstance(cause, Exception):
        exc = cause
        cause = exc.__cause__
    return exc

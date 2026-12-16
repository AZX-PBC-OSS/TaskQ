"""The admin's bounded read contract: one short read-only transaction per statement.

Every operational admin page reads Postgres through a
:class:`~taskq.web._pool.BoundedPool` checkout, and two independent bounds keep
that read inside the constitution's budget:

* **One statement, one transaction.** Each read opens its own ``READ ONLY``
  transaction preceded by a transaction-local ``statement_timeout`` set through
  ``set_config(..., true)``. A statement that overruns its 2 s bound is cancelled
  by Postgres, and the bound reverts with the transaction so it never leaks onto
  the pooled connection. Sequential reads are deliberately *not* wrapped in one
  longer transaction: these are exact aggregates over windows and limits rather
  than row batches, so an overrun aborts the whole request instead of holding a
  transaction open while it reads.
* **One aggregate deadline per read sequence.** :func:`bounded_reads` wraps all
  of one page's reads in a single ``asyncio.timeout``, so several near-limit
  statements - or a wedged socket - cannot pin one of the admin pool's
  connections past one tight wall-clock budget. A deadline that fires is logged
  with the operation and the facts it was reading, then re-raised as
  ``TimeoutError`` with its cause attached; a ``QueryCanceledError`` from a
  statement bound travels the same way. The admin error boundary maps both to
  its 503 timeout surface, while ordinary SQL errors stay 500s.

Both call styles the admin routes use are first class on :class:`BoundedReader`:
:meth:`~BoundedReader.read` runs an ``async def fetch(conn, **kwargs)`` helper
(the pattern :mod:`taskq.insights` and the per-page fetchers use), and
:meth:`~BoundedReader.fetch`, :meth:`~BoundedReader.fetchrow` and
:meth:`~BoundedReader.fetchval` run a statement the page spells out itself.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from functools import partial
from typing import TYPE_CHECKING, Any, Concatenate

from taskq.obs import get_logger
from taskq.web._pool import BoundedPool

if TYPE_CHECKING:
    import asyncpg
    from asyncpg.pool import PoolConnectionProxy

__all__ = ["PAGE_READ_DEADLINE_S", "SINGLE_READ_DEADLINE_S", "BoundedReader", "bounded_reads"]

logger = get_logger(__name__)

#: One statement's bound inside its own read-only transaction. The reads are
#: exact and LIMIT/window-bounded, so what this catches is a plan that went
#: wrong (a missing index, a hypertable pruned to the wrong chunks) rather than
#: a backlog that needs draining in batches.
_STATEMENT_TIMEOUT: str = "2000ms"

#: Aggregate deadline across one page's whole read sequence. Sized for several
#: sequential statements at their individual 2 s bound, so a wedged connection
#: cannot hold a pooled checkout indefinitely. An endpoint whose sequence is a
#: single statement passes :data:`SINGLE_READ_DEADLINE_S` instead.
PAGE_READ_DEADLINE_S: float = 6.0

#: Aggregate deadline for an endpoint whose read sequence is a single statement.
#: One statement is already capped at 2 s by its own bound, so this leaves
#: headroom for cancellation and timeout reporting after it.
SINGLE_READ_DEADLINE_S: float = 2.5

_SET_STATEMENT_TIMEOUT: str = "SELECT set_config('statement_timeout', $1, true)"


class BoundedReader:
    """One checked-out connection whose every read is bounded on both axes.

    Yields from :func:`bounded_reads` and keeps its connection private: reading
    through it directly would step outside the per-statement bound, which is the
    one thing this type exists to apply. Hold it inside the ``async with`` block;
    after that the connection has gone back to the pool.
    """

    __slots__ = ("_conn",)

    def __init__(self, conn: PoolConnectionProxy) -> None:
        self._conn = conn

    async def read[T, **P](
        self,
        fetch: Callable[Concatenate[PoolConnectionProxy, P], Awaitable[T]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        """Run one ``fetch(conn, **kwargs)`` helper in its own bounded transaction."""
        conn = self._conn
        return await _statement(conn, partial(fetch, conn, *args, **kwargs))

    async def fetch(self, query: str, *args: Any) -> list[asyncpg.Record]:
        """Run one ``SELECT`` in its own bounded transaction."""
        conn = self._conn
        return await _statement(conn, partial(conn.fetch, query, *args))

    async def fetchrow(self, query: str, *args: Any) -> asyncpg.Record | None:
        """Run one single-row ``SELECT`` in its own bounded transaction."""
        conn = self._conn
        return await _statement(conn, partial(conn.fetchrow, query, *args))

    async def fetchval(self, query: str, *args: Any) -> Any:
        """Run one scalar ``SELECT`` in its own bounded transaction."""
        conn = self._conn
        return await _statement(conn, partial(conn.fetchval, query, *args))


async def _statement[T](conn: PoolConnectionProxy, run: Callable[[], Awaitable[T]]) -> T:
    """Run *run* in its own ``READ ONLY`` transaction under the statement bound.

    The timeout is transaction-local (``set_config``'s third argument), so it
    reverts on commit or rollback and never becomes the pooled connection's
    session bound - including when a cancelled statement aborts the transaction.
    """
    async with conn.transaction(readonly=True):
        await conn.execute(_SET_STATEMENT_TIMEOUT, _STATEMENT_TIMEOUT)
        return await run()


@asynccontextmanager
async def bounded_reads(
    pool: BoundedPool,
    *,
    operation: str,
    deadline_s: float,
    **context: object,
) -> AsyncGenerator[BoundedReader]:
    """One checkout whose read sequence runs under an aggregate *deadline_s*.

    *operation* names the read sequence in the timeout warning and its error;
    *context* is the structured-log detail that makes the warning actionable
    (the schema, window, or page the reads were answering for). Checkout
    acquisition keeps its own bound (:data:`BoundedPool.acquire`), so this
    deadline covers the reads, never the wait for a connection.
    """
    async with pool.acquire() as conn:
        deadline = asyncio.timeout(deadline_s)
        try:
            async with deadline:
                yield BoundedReader(conn=conn)
        except TimeoutError as exc:
            if not deadline.expired():
                # A TimeoutError the read raised itself: the aggregate budget is
                # not what ended it, so it travels unchanged and its own message
                # stays the one the operator reads.
                raise
            logger.warning(
                "admin-read-timeout",
                operation=operation,
                deadline_s=deadline_s,
                **context,
            )
            raise TimeoutError(
                f"{operation} read sequence exceeded its {deadline_s:g}s deadline{_facts(context)}"
            ) from exc


def _facts(context: Mapping[str, object]) -> str:
    """The parenthesised log context as the timeout error spells it."""
    if not context:
        return ""
    return " (" + ", ".join(f"{key}={value}" for key, value in context.items()) + ")"

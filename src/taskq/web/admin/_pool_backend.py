"""The read-only backend the admin pages read through when the host supplies none.

The admin router is frequently mounted standalone (``taskq ui serve``), where
the host passes no ``backend=``: the mutation routes fail closed with ``503``
by contract, but the dead-letter read pages still have to render the queue they
describe. Those reads go through the same read seams the client and the CLI
use -- the keyset DLQ pagination, the filter SQL, the ``jobs`` ->
``jobs_archive`` fallback -- over the admin pool, so the page cannot drift from
the operator surfaces and there is no second query implementation to maintain.

The adapter owns no resources and resolves the pool on every checkout, exactly
like the long-lived admin routes: ``taskq ui serve`` swaps ``app.state.taskq_pg_pool``
on a credential rotation, and an adapter that captured the pool it was built
with would keep reading from a closed one.
"""

from collections.abc import Callable
from typing import Protocol
from uuid import UUID

import asyncpg

from taskq.backend._protocol import JobId, JobRow
from taskq.backend.postgres import PostgresReadBackend
from taskq.dlq import DeadLetterEntry, DeadLetterFilter, DeadLetterPage
from taskq.web._pool import BoundedPool

__all__ = ["AdminReadBackend", "read_backend_over_pool"]


class AdminReadBackend(Protocol):
    """The read-only slice of the ``Backend`` protocol the admin pages depend on.

    Narrow on purpose. The standalone mount can serve these three reads and
    nothing else -- the full backend's other verbs need worker pools, a
    dispatcher pool, and sweeps this mount never configures -- so naming only
    the reads makes an accidental mutation on a read page a static error
    instead of a runtime ``TypeError`` or ``AssertionError``. The ``Backend``
    itself satisfies this protocol, so the embedded deployment hands its
    backend straight through.
    """

    async def get(self, job_id: JobId) -> JobRow | None: ...

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage: ...

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None: ...


def read_backend_over_pool(
    resolve_pool: Callable[[], asyncpg.Pool], *, schema: str, acquire_timeout: float
) -> AdminReadBackend:
    """Build a read backend that borrows whatever pool *resolve_pool* answers.

    Every checkout goes through the admin's bounded pool wrapper carrying
    *acquire_timeout*, so pool exhaustion produces the same bounded ``503`` as
    the router's direct query paths. *schema* is validated at construction, so
    an invalid schema fails at router construction (startup) rather than on the
    first page view.
    """
    return PostgresReadBackend(
        lambda: BoundedPool(resolve_pool(), acquire_timeout=acquire_timeout, role="admin"),
        schema=schema,
    )

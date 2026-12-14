"""Narrow admin backend protocols and bounded PostgreSQL read adapter.

Defines :class:`AdminMutationBackend` (the nine ``CheckoutPool``-safe verbs
admin mutation routes invoke) and :class:`AdminReadBackend` (the three reads
the dead-letter pages invoke), along with :func:`read_backend_over_pool`.

Both standalone mounts (``taskq ui serve``, where ``backend=None`` and mutation
routes fail closed with ``503``) and concrete :class:`PostgresBackend`
deployments route their dead-letter read pages through the shared PostgreSQL
read adapter over the live admin pool. Those reads go through the same read
seams the client and CLI use -- the keyset DLQ pagination, the filter SQL, and
the ``jobs`` -> ``jobs_archive`` fallback -- so the pages cannot drift from the
operator surfaces and every checkout stays bounded by
``TASKQ_ADMIN_ACQUIRE_TIMEOUT``.

The adapter owns no resources and resolves both the live pool and the current
acquire timeout on every checkout, so credential rotations and settings updates
take effect on the next read.
"""

from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Protocol
from uuid import UUID

import asyncpg

from taskq.backend._protocol import ConnLike, EnqueueArgs, JobId, JobRow, OperatorSnoozeResult
from taskq.backend.postgres import PostgresReadBackend
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.web._pool import BoundedPool

__all__ = ["AdminMutationBackend", "AdminReadBackend", "read_backend_over_pool"]


class AdminMutationBackend(Protocol):
    """The narrow mutation slice of the ``Backend`` protocol the admin UI invokes.

    Covers only the nine ``CheckoutPool``-safe verbs called by admin routes,
    satisfied by both :class:`~taskq.backend._protocol.Backend` and
    :class:`~taskq.backend.postgres.PostgresMutationView`.
    """

    async def get(self, job_id: JobId) -> JobRow | None: ...

    async def enqueue(self, args: EnqueueArgs) -> JobRow: ...

    async def write_cancel_request(
        self,
        job_id: JobId,
        reason: str | None,
    ) -> bool: ...

    async def retry_job(self, job_id: JobId) -> bool: ...

    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult: ...

    async def snooze_job_with_conn(
        self,
        conn: ConnLike,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult: ...

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome: ...

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 100,
        batch_size: int = 100,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult: ...

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = 100,
        batch_size: int = 100,
        dry_run: bool = False,
    ) -> DiscardBatchResult: ...


class AdminReadBackend(Protocol):
    """The read-only slice of the ``Backend`` protocol the admin pages depend on.

    Narrow on purpose. The standalone mount can serve these three reads and
    nothing else -- the full backend's other verbs need worker pools, a
    dispatcher pool, and sweeps this mount never configures -- so naming only
    the reads makes an accidental mutation on a read page a static error
    instead of a runtime ``TypeError`` or ``AssertionError``. The ``Backend``
    itself satisfies this protocol, so non-PostgreSQL backends pass straight
    through.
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
    resolve_pool: Callable[[], asyncpg.Pool],
    *,
    schema: str,
    acquire_timeout: Callable[[], float],
) -> AdminReadBackend:
    """Build a read backend that borrows whatever pool *resolve_pool* answers.

    Every checkout goes through the admin's bounded pool wrapper carrying the
    current timeout returned by *acquire_timeout*, so pool exhaustion produces
    the same bounded ``503`` as the router's direct query paths. *schema* is
    validated at construction, so an invalid schema fails at router
    construction (startup) rather than on the first page view.
    """
    return PostgresReadBackend(
        lambda: BoundedPool(resolve_pool(), acquire_timeout=acquire_timeout(), role="admin-read"),
        schema=schema,
    )

"""A :class:`~taskq.backend._protocol.Backend` over the admin's own pool.

The admin router is frequently mounted standalone (``taskq ui serve``), where
the host supplies no ``backend=``: the mutation routes fail closed with ``503``
by contract, but the dead-letter read pages still have to render the queue they
describe. Those reads go through the same ``PostgresBackend`` the client and the
CLI use, built over the admin pool, so the read model has exactly one
implementation and the admin page cannot drift from the operator surfaces.

The adapter owns no resources and resolves the pool on every checkout, exactly
like the long-lived admin routes: ``taskq ui serve`` swaps ``app.state.pg_pool``
on a credential rotation, and an adapter that captured the pool it was built
with would keep reading from a closed one.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta

import asyncpg

from taskq.backend._pg_capabilities import (
    PgCapabilities,  # pyright: ignore[reportPrivateUsage]  # Why: the BackendDeps protocol's own annotation type for the capability snapshot lives in the backend package's internal module; there is no public re-export.
)
from taskq.backend._protocol import BackendSettings
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.web._pool import BoundedPool

__all__ = ["postgres_backend_over_pool"]


@dataclass(frozen=True, slots=True)
class _LivePoolBackendDeps:
    """The ``BackendDeps`` shape over a pool resolved per checkout.

    ``PostgresBackend`` reads the schema and the event-writer statement bound
    from *settings* and every connection from ``worker_pool``/``heartbeat_pool``;
    both roles resolve *resolve_pool* at access time so a pool swapped in by the
    host is observed by the next statement. ``pg_capabilities`` stays ``None``
    so the backend probes the server on first use, exactly as it does for any
    deps object that did not probe at startup.
    """

    settings: BackendSettings
    resolve_pool: Callable[[], asyncpg.Pool]
    acquire_timeout: float
    dispatcher_pool: asyncpg.Pool | None = None
    pg_capabilities: PgCapabilities | None = field(default=None)

    def _bounded_pool(self) -> BoundedPool:
        return BoundedPool(self.resolve_pool(), acquire_timeout=self.acquire_timeout, role="admin")

    @property
    def worker_pool(self) -> asyncpg.Pool:
        return self._bounded_pool()  # pyright: ignore[reportReturnType]  # Why: the read backend's _bounded_checkout consumes BoundedPool's async-context-manager acquire surface; this wrapper carries the admin timeout and 503 contract.

    @property
    def heartbeat_pool(self) -> asyncpg.Pool:
        return self._bounded_pool()  # pyright: ignore[reportReturnType]  # Why: same read-only pool adapter as worker_pool above.


def postgres_backend_over_pool(
    resolve_pool: Callable[[], asyncpg.Pool], *, schema: str, acquire_timeout: float
) -> PostgresBackend:
    """Build a backend that borrows whatever pool *resolve_pool* answers.

    Every checkout uses the admin's bounded pool wrapper, so pool exhaustion
    produces the same bounded 503 as the router's direct query paths. *schema*
    is validated by ``PostgresBackend`` itself, so an invalid schema fails at
    router construction (startup) rather than on the first page view.
    """
    # Why WorkerSettings and not the router's TaskQSettings: the backend reads
    # its event-writer statement bound off BackendSettings, which TaskQSettings
    # does not declare. The dict-only load keeps the schema and takes every
    # other knob at its documented default, so the adapter introduces no second
    # settings source.
    settings = WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": schema})
    return PostgresBackend(
        _LivePoolBackendDeps(
            settings=settings, resolve_pool=resolve_pool, acquire_timeout=acquire_timeout
        ),
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=settings.cancellation_grace_period),
        cleanup_grace_period=timedelta(seconds=settings.cleanup_grace_period),
    )

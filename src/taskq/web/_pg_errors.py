"""Shared PostgreSQL outage exception classification for web routers.

Kept as a small neutral leaf so lightweight routers such as
:mod:`taskq.web.enqueue` and :mod:`taskq.web.progress` can share one canonical
outage tuple with :mod:`taskq.web.admin` without pulling in admin templates or
worker modules.

A general :class:`asyncpg.PostgresError` is deliberately excluded: syntax,
constraint, and other SQL errors are defects that must surface rather than
masquerade as a database outage.
"""

from typing import Final

import asyncpg

__all__ = ["PG_UNAVAILABLE_EXCEPTIONS"]

PG_UNAVAILABLE_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.CannotConnectNowError,
    asyncpg.exceptions.TooManyConnectionsError,
    asyncpg.exceptions.QueryCanceledError,
    asyncpg.exceptions.InterfaceError,
    ConnectionError,
    OSError,
    TimeoutError,
)

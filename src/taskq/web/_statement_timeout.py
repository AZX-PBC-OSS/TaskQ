"""Shared transaction-local PostgreSQL statement timeout setup."""

from typing import Any, Protocol

STATEMENT_TIMEOUT_SQL = "SELECT set_config('statement_timeout', $1, true)"


class _TimeoutConnection(Protocol):
    async def execute(self, query: str, *args: Any) -> Any: ...


async def set_statement_timeout(conn: _TimeoutConnection, statement_timeout: str) -> None:
    """Set a timeout that expires with the current transaction."""
    await conn.execute(STATEMENT_TIMEOUT_SQL, statement_timeout)

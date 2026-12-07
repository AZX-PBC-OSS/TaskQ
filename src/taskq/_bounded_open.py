"""Bound a provider-backed resource open by the operator's connect budget.

Leaf module by design (mirrors ``taskq._close`` and ``taskq._shield``): imports
only asyncio, so the CLI adapters and the worker supervisor can share it
without either package depending on the other.

Why this exists: a pool or connection built through a credential provider
fetches its credential *inside* the factory, before asyncpg parses the DSN.
asyncpg's own ``timeout=`` therefore covers only the TCP/TLS handshake that
follows, and a credential source that never answers (a black-holed token
endpoint, a wedged Vault agent) parks the caller for as long as it takes -
startup, or a credential rotation that should be invisible, never returns.
Every consumer that opens through a provider applies the same
``TASKQ_PG_CONNECT_TIMEOUT`` budget here so the credential fetch is bounded
exactly like the handshake after it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable

__all__ = ["open_within_connect_budget"]


async def open_within_connect_budget[T](opening: Awaitable[T], *, budget: float) -> T:
    """Await a provider-backed *opening* within the operator's *budget*.

    ``wait_for`` alone would surface a bare ``TimeoutError`` naming neither
    the budget nor what was being waited on; *opening* is whatever the caller
    builds through the provider — a dedicated connection, a client, a pool —
    because the credential fetch is the first thing each of them does.
    Cancellation of ``opening`` mid-flight is safe for asyncpg: a pool whose
    initialisation is cancelled terminates the connections it had opened.
    """
    try:
        return await asyncio.wait_for(opening, timeout=budget)
    except TimeoutError as exc:
        raise TimeoutError(
            f"opening the Postgres connection did not complete within {budget}s "
            "(TASKQ_PG_CONNECT_TIMEOUT); the host or the credential provider "
            "behind it is black-holed."
        ) from exc

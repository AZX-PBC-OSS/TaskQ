"""Doubles for the supervisor's health-check pool and its credential provider.

Every arm of the suite's health-pool coverage ends at one seam: the
``asyncpg.create_pool`` call that a static-DSN pool makes directly, or that
:func:`taskq.auth.make_pg_pool_factory` makes on behalf of a provider-backed
one. Patching that call is therefore enough to drive the whole lifecycle - the
bounded open, the capability probe, the credential rotation, and the LIFO
release - without a server, and the doubles below record the three things
those behaviours are observed through: the pool's own close calls, the order
they happened in, and how often the provider was consulted.

The pool answers the capability probe from connection metadata through
``tests._pg_capability_stub`` rather than inventing a server version, so a
version-floor test only has to pick the number the double reports.
"""

from __future__ import annotations

import asyncio
from collections.abc import MutableSequence
from typing import Any

from taskq.auth import PgCredential
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM, pg_capability_checkout

__all__ = ["HealthPoolDouble", "HealthProviderDouble"]


class HealthPoolDouble:
    """Fake ``asyncpg.Pool`` for the supervisor's health-pool lifecycle.

    ``close()`` blocks while ``close_wait`` is cleared (a dead server the
    bounded close has to terminate). ``events`` is an optional shared log the
    double appends ``"pool-close"`` / ``"pool-terminate"`` to, which is how a
    test asserts one resource was released before another without reaching
    into the owner's private state.
    """

    def __init__(
        self,
        *,
        server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
        events: MutableSequence[str] | None = None,
    ) -> None:
        self.close_calls = 0
        self.close_wait = asyncio.Event()
        self.close_wait.set()  # close() completes instantly by default
        self.closed = False
        self.terminated = False
        self.server_version_num = server_version_num
        self.events = events

    def acquire(self, timeout: float | None = None) -> Any:
        # The only checkout production takes is the capability probe (see
        # tests/_pg_capability_stub); the health query itself is stubbed by
        # the tests that need it.
        return pg_capability_checkout(self.server_version_num)

    async def close(self) -> None:
        self.close_calls += 1
        await self.close_wait.wait()
        self.closed = True
        if self.events is not None:
            self.events.append("pool-close")

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.close_wait.set()
        if self.events is not None:
            self.events.append("pool-terminate")


class HealthProviderDouble:
    """A ``PgCredentialProvider`` double recording its fetches and its close.

    ``hang`` makes every fetch wait on an event nothing sets, which is how the
    bounded-open tests prove the credential fetch is budgeted like the
    handshake after it; ``fail`` raises instead, so a rotation's failure path
    needs no network. The issued credential carries no username and no lease -
    a token credential, which needs no rotation of its own and emits no
    pinning warning.
    """

    def __init__(self) -> None:
        # Why a literal: a fake credential, never a real secret - it never
        # leaves this process's faked connections.
        self.credential = PgCredential(password="managed-identity-token")
        self.fetch_calls = 0
        self.close_calls = 0
        self.hang = False
        self.fail = False
        self.events: MutableSequence[str] | None = None

    async def get_pg_credential(self) -> PgCredential:
        self.fetch_calls += 1
        if self.hang:
            await asyncio.Event().wait()
        if self.fail:
            raise RuntimeError("credential source unavailable")
        return self.credential

    async def aclose(self) -> None:
        self.close_calls += 1
        if self.events is not None:
            self.events.append("provider-close")

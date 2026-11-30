"""A connection stand-in for the PostgreSQL capability probe.

``open_worker_deps``, ``TaskQ.open``, the migration lock boundary and a
backend's first pool checkout all ask the server for its version before
handing anything a connection. Tests that drive those paths over a
hand-rolled double (no server behind it) answer the probe with this module:
it reports a supported PostgreSQL 18 baseline on the metadata path, so the
probe settles without issuing a statement.

Any other statement raises: a test that routes real SQL into this stub must
fail loudly rather than read a made-up answer.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import NamedTuple

#: ``server_version_num`` of a supported PG 18 baseline (18.6, the version
#: managed clouds run). Doubles report it; live cases read the server's own
#: answer instead of assuming a patch release.
SUITE_PG_SERVER_VERSION_NUM = 180006


class StubServerVersion(NamedTuple):
    """The shape ``asyncpg.Connection.get_server_version()`` returns.

    asyncpg maps PG 10+'s ``major.minor`` onto ``major=N, minor=0,
    micro=<minor>``, so the release minor rides on ``micro``.
    """

    major: int
    minor: int
    micro: int
    releaselevel: str
    serial: int


class PgCapabilityConnStub:
    """Connection stand-in answering only the capability probe."""

    def __init__(self, server_version_num: int = SUITE_PG_SERVER_VERSION_NUM) -> None:
        self.server_version_num = server_version_num

    def get_server_version(self) -> StubServerVersion:
        return server_version_metadata(self.server_version_num)

    async def fetchval(self, sql: str) -> object:
        raise AssertionError(
            f"the capability stub answers from connection metadata; unexpected statement: {sql}"
        )


def server_version_metadata(
    server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
) -> StubServerVersion:
    """The ``get_server_version()`` answer for *server_version_num*.

    For doubles that model other connection behaviour but still sit behind
    a backend's version guard: reporting metadata keeps the probe off the
    statement path, so it cannot disturb what the double records.
    """
    major, minor = divmod(server_version_num, 10000)
    return StubServerVersion(major=major, minor=0, micro=minor, releaselevel="final", serial=0)


@asynccontextmanager
async def pg_capability_checkout(
    server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
) -> AsyncGenerator[PgCapabilityConnStub]:
    """One stub connection, released when the caller's block exits."""
    yield PgCapabilityConnStub(server_version_num)

"""The system-e2e tier's fixtures: the effects ledger and the client.

The tier builds on the MAIN suite's container fixtures (``pg_dsn`` for a
module-scoped database on the shared Postgres container,
``module_pg_schema`` for a migrated per-module schema, the redis fixtures
for the broker workloads) and adds only what is specific to simulating
the system: the body-run effects table every scenario's exactly-once
invariant reconciles against, and the production client opened on the
real DSN.

Workers are real subprocesses (see :mod:`tests.system_e2e._harness`), so
unlike tests/e2e there are no containers to build and no opt-in image
machinery - the tier's own opt-in flag (``--system-e2e``, root
conftest.py) gates collection, and Docker is required only for the
containers the fixtures below already own.
"""

from __future__ import annotations

import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio

from taskq import TaskQ
from tests.system_e2e._toxiproxy import Toxiproxy, start_toxiproxy

if TYPE_CHECKING:
    import asyncpg

    from taskq.testing.fixtures import ModulePgSchema

_EFFECTS_DDL = """
CREATE TABLE IF NOT EXISTS "{schema}".sys_effects (
    job_id  UUID NOT NULL,
    attempt INT NOT NULL,
    actor   TEXT NOT NULL,
    kind    TEXT NOT NULL,
    at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
"""


@pytest_asyncio.fixture
async def sys_ledger(
    pg_dsn: str, module_pg_schema: ModulePgSchema
) -> AsyncIterator[asyncpg.Connection]:
    """A raw connection with the module's effects table created.

    The table is a per-TEST clean slate: setup is IF not EXISTS (a
    crashed prior run's leftovers cannot poison the population) and
    teardown DROPs it, so no effects row can outlive the test that
    owned its jobs. Scenario bodies use the connection for seeding,
    chaos SQL and invariant reads; per-scenario tags keep the DELETEs
    bounded.

    The connection carries a server-side ``statement_timeout`` (30s):
    every ledger statement this tier issues is a plain read or a
    teardown delete — never a legitimately-long query — and the tier's
    per-test budgets (240s) must be spent on the SCENARIO, not on one
    statement the server wedged on. The dead-socket half (the server
    never sees the statement at all) is the client-side bounds' job —
    see ``delete_tagged_resilient`` and the rejected module's read
    bounds (the PG17 lane's silently-dead-socket finding).
    """
    import asyncpg as _asyncpg

    conn = await _asyncpg.connect(pg_dsn, server_settings={"statement_timeout": "30000"})
    try:
        await conn.execute(_EFFECTS_DDL.format(schema=module_pg_schema.schema_name))
        yield conn
    finally:
        primary_failure = sys.exc_info()[0] is not None
        drop_failed = True
        try:
            await conn.execute(f'DROP TABLE IF EXISTS "{module_pg_schema.schema_name}".sys_effects')
            drop_failed = False
        except Exception as exc:
            if not primary_failure:
                raise
            # A teardown failure must not replace the scenario's own failure.
            print(f"[sys-ledger] dropping the effects table failed: {exc!r}", flush=True)
        finally:
            try:
                await conn.close()
            except Exception as exc:
                if not (primary_failure or drop_failed):
                    raise
                # Closing must not replace an earlier scenario or teardown failure.
                print(f"[sys-ledger] closing the connection failed: {exc!r}", flush=True)


@pytest_asyncio.fixture
async def sys_client(pg_dsn: str, module_pg_schema: ModulePgSchema) -> AsyncIterator[TaskQ]:
    """The production client on the module's DSN and schema: the real
    HTTP-free surface an operator's process would hold. Scenarios that
    need a SECOND concurrent client open their own (a rolling deploy has
    two generations of everything, clients included)."""
    async with TaskQ(dsn=pg_dsn, schema=module_pg_schema.schema_name) as client:
        yield client


@pytest.fixture(scope="session")
def toxiproxy() -> Iterator[Toxiproxy]:
    """One toxiproxy server per session (per xdist worker): the partition
    campaign's weather engine, see :mod:`tests.system_e2e._toxiproxy`.

    The server itself carries no weather - individual tests create the
    proxies they need (per-worker cuts a container outage cannot express)
    and clear them in their own ``finally``; the session teardown stops
    the container. Skips with a reason (never errors) when the Docker
    daemon is unreachable, the same contract every container fixture
    here honors.
    """
    from taskq.testing._shared_containers import skip_test_without_docker

    skip_test_without_docker()
    weather = start_toxiproxy()
    try:
        yield weather
    finally:
        weather.stop()


@pytest.fixture(scope="module")
def log_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The tier suites' own temp root: every worker log lands here, nowhere
    else."""
    return tmp_path_factory.mktemp("p2-system-logs")

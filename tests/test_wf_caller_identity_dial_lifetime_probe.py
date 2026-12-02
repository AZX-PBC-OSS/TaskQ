"""Connection-lifetime pins for ``_pool_cluster_identity`` on non-happy exits.

``_pool_cluster_identity`` opens a fresh physical connection on a cache miss
and closes it in a ``finally``. These tests verify that query failures,
cancellations, and close-time errors never leak a backend connection outside
the pool's ceiling.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

import taskq.workflows._emit as emit_module
from taskq.backend._protocol import JobId
from taskq.testing.assertions import wait_for_condition
from taskq.workflows import EmitTransactionError
from taskq.workflows._emit import verify_caller_transaction
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=60)

#: Holds the dial's statement open server-side, so the page can be cancelled
#: while the identity round trip is genuinely in flight.
_SLOW_IDENTITY_SQL = (
    "SELECT (pg_catalog.pg_control_system()).system_identifier FROM pg_catalog.pg_sleep(30)"
)

#: A server-side failure that is NOT a privilege refusal: the door must let it
#: propagate (the ladder owns a transport/server fault) and still close the dial.
_FAILING_IDENTITY_SQL = """\
SELECT pg_catalog.pg_control_system()::pg_catalog.text::pg_catalog.int4
"""


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


class _DialSpy:
    """Replace ``asyncpg.connection.connect`` so the door's own dial is captured.

    ``pool._connect`` is repointed too: the door refuses a pool whose connector
    is not exactly ``asyncpg.connection.connect``, and this catches the custom
    connector on purpose.
    """

    def __init__(self, real_connect: Any) -> None:
        self._real = real_connect
        self.dials: list[asyncpg.Connection] = []
        self.refuse = False

    async def __call__(self, *args: Any, **kwargs: Any) -> asyncpg.Connection:
        if self.refuse:
            raise OSError("no route to host")
        con = await self._real(*args, **kwargs)
        self.dials.append(con)
        return con

    @property
    def dial(self) -> asyncpg.Connection:
        """The most recent dial that is not the pool's own warm connection."""
        assert len(self.dials) >= 2, f"expected a dial beyond the pool's own, got {len(self.dials)}"
        return self.dials[-1]


@pytest.fixture
def dial_spy(monkeypatch: pytest.MonkeyPatch) -> _DialSpy:
    spy = _DialSpy(asyncpg.connection.connect)
    # ``Pool.__init__`` binds ``self._connect = connection.connect`` at
    # construction, so the spy must be installed before the pool is built.
    monkeypatch.setattr(asyncpg.connection, "connect", spy)
    return spy


async def test_a_cancelled_identity_dial_closes_its_connection(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    dial_spy: _DialSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the caller page while the dial's query is in flight must still
    close the dial's connection — the ``finally`` runs in the cancelled task."""
    monkeypatch.setattr(emit_module, "CLUSTER_IDENTITY_SQL", _SLOW_IDENTITY_SQL)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, init_size=1, min_size=0, max_size=2)
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await pool.fetchval("SELECT 1")  # the pool's own connection, not a dial
        await _claimed_source(wf_conn, wf_schema, wf_sql)
        async with caller.transaction():
            task = asyncio.create_task(verify_caller_transaction(caller, pool))

            async def identity_query_is_running() -> bool:
                if len(dial_spy.dials) < 2:
                    return False
                return bool(
                    await wf_conn.fetchval(
                        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity "
                        "WHERE datname = current_database() "
                        "AND pid = $1 AND state = 'active' AND query = $2)",
                        dial_spy.dials[-1].get_server_pid(),
                        _SLOW_IDENTITY_SQL,
                    )
                )

            await wait_for_condition(
                identity_query_is_running,
                description="the identity dial's pg_sleep query becoming observable",
                timeout=10.0,
            )
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            dial = dial_spy.dial
            closed = dial.is_closed()
            usable = await caller.fetchval("SELECT 1")
    finally:
        await caller.close()
        await pool.close()

    assert usable == 1, "the caller's transaction did not survive a cancelled identity dial"
    assert closed, "a cancelled identity dial left its connection open outside the pool's ceiling"


async def test_a_failed_identity_query_closes_its_connection_and_propagates(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    dial_spy: _DialSpy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-privilege failure of the dial's query is not a misuse refusal: it
    propagates as itself (so the ladder owns it) and the dial still closes."""
    monkeypatch.setattr(emit_module, "CLUSTER_IDENTITY_SQL", _FAILING_IDENTITY_SQL)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, init_size=1, min_size=0, max_size=2)
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await pool.fetchval("SELECT 1")
        await _claimed_source(wf_conn, wf_schema, wf_sql)
        async with caller.transaction():
            with pytest.raises(asyncpg.PostgresError) as caught:
                await verify_caller_transaction(caller, pool)
            dial = dial_spy.dial
            closed = dial.is_closed()
            usable = await caller.fetchval("SELECT 1")
    finally:
        await caller.close()
        await pool.close()

    assert not isinstance(caught.value, EmitTransactionError), (
        "a server fault on the identity dial was dressed as the deterministic misuse refusal"
    )
    assert usable == 1
    assert closed, "a failed identity query left its connection open"


async def test_a_failed_identity_connect_leaks_nothing(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    dial_spy: _DialSpy,
) -> None:
    """A dial that cannot connect propagates as itself and leaves no connection."""
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, init_size=1, min_size=0, max_size=2)
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await pool.fetchval("SELECT 1")
        await _claimed_source(wf_conn, wf_schema, wf_sql)
        dials_before = len(dial_spy.dials)
        dial_spy.refuse = True
        async with caller.transaction():
            with pytest.raises(OSError):
                await verify_caller_transaction(caller, pool)
            usable = await caller.fetchval("SELECT 1")
            produced = len(dial_spy.dials) - dials_before
    finally:
        dial_spy.refuse = False
        await caller.close()
        await pool.close()

    assert usable == 1
    assert produced == 0, f"a failed identity connect produced {produced} connection(s)"

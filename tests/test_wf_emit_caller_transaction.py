# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Behavioural pins for the transaction-joining emit (``conn=``).

A ``chain_source`` body can hand ``ctx.emit_batch``/``ctx.cursor`` a
connection it already owns and has a transaction open on, so its own
application writes and the emitted children, edges and cursor checkpoint
commit or roll back as ONE unit. These pins drive the shipped door against
real PostgreSQL and assert the observable outcomes:

1. commit: the caller's own write and the page land together, and nothing
   is visible to another connection before the caller commits; a committed
   page re-stamps the source's claim lease with the REAL claim lease;
2. rollback and a real ``pg_terminate_backend`` mid-transaction discard all
   four together;
3. a caught emit failure (fenced claim, diverged cursor) leaves zero leaked
   child rows, edges or cursor mutations when the caller commits its own
   work — the savepoint's contract;
4. a caller pool with a ``jsonb`` codec (``json.dumps``/``json.loads``) and
   a shadowing ``search_path`` round-trips payloads, metadata and the cursor
   without corruption;
5. multi-page caller transactions see their own earlier pages, refuse
   backpressure without writing, and interleave with a concurrent emitter
   without deadlocking;
6. misuse — a wrapper object, an autocommit connection, a snapshot-isolation
   transaction, a read-only transaction, another database, a closed
   connection — is refused with ``EmitTransactionError`` before any lock or
   write, and a caller-owned emit acquires nothing from the workflow pool;
7. a page carrying a poison ``map_index`` is refused WHOLE before any write;
8. the whole path is reachable from a real ``FlowRunner``-driven
   ``chain_source`` body (the wiring proof), and a runner that was never
   given a claim lease fails the node loudly instead of inventing one.
"""

from __future__ import annotations

import asyncio
import enum
import json
import os
from collections.abc import Iterator
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from testcontainers.community.postgres import PostgresContainer

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.pg import seed_actors
from taskq.workflows import (
    DONE,
    Chain,
    EmitBackpressure,
    EmitTransactionError,
    FlowRunner,
    Promise,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
)
from taskq.workflows._capability import WorkflowWorkerCapabilityError
from taskq.workflows._emit import (
    EMIT_CURSOR_KEY,
    EmitCancelledError,
    EmitFencedError,
    MapIndexExhaustedError,
    PageDivergedError,
    emit_batch,
)
from taskq.workflows._types import MAP_INDEX_CEILING, EmitChild
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

#: The claim lease the seeds write and the emits re-stamp. Deliberately
#: non-default (``DEFAULT_CLAIM_LEASE`` is 60s), so a re-stamp that silently
#: fell back to the default fails the observed-lease bound below.
_LEASE = timedelta(seconds=90)

#: The gated renewal's at-risk split gap (interval + the tick's command budget),
#: which the statement binds as ``$5``.
_AT_RISK_GAP_S = 10.5


# ── observation helpers ─────────────────────────────────────────────────


async def _children(conn: asyncpg.Connection, schema: str, source_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE parent_id = $1 AND step_key = 'screen'",
            source_id,
        )
    )


async def _edges(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".wf_edge WHERE flow_id = $1',
            flow_id,
        )
    )


async def _cursor(conn: asyncpg.Connection, schema: str, source_id: JobId) -> Any:
    raw = await conn.fetchval(
        f"SELECT metadata->'{EMIT_CURSOR_KEY}' FROM \"{schema}\".jobs WHERE id = $1",
        source_id,
    )
    return None if raw is None else (json.loads(raw) if isinstance(raw, str) else raw)


async def _holds(conn: asyncpg.Connection, schema: str, source_id: JobId) -> bool:
    """Whether the source still carries the caller-held-page mark.

    The mark rides the emit's own row write (``metadata->'wf_caller_emit_hold'``),
    so it is visible to the caller's transaction while the page is uncommitted,
    rolls back with a rollback, and survives the commit until the one owner that
    can act on it consumes it: the holder's next heartbeat renewal, or the
    reclaim sweep's one-lease grant.
    """
    return bool(
        await conn.fetchval(
            f"SELECT metadata ? 'wf_caller_emit_hold' FROM \"{schema}\".jobs WHERE id = $1",
            source_id,
        )
    )


async def _status(conn: asyncpg.Connection, schema: str, job_id: JobId) -> str:
    return str(await conn.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_id))


async def _lease_remaining_s(conn: asyncpg.Connection, schema: str, source_id: JobId) -> float:
    return float(
        await conn.fetchval(
            f"SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
            f'FROM "{schema}".jobs WHERE id = $1',
            source_id,
        )
    )


async def _stage_names(conn: asyncpg.Connection, schema: str) -> list[str]:
    rows = await conn.fetch(f'SELECT name FROM "{schema}".queues ORDER BY name')
    return [str(row["name"]) for row in rows]


async def _stage(conn: Any, schema: str, name: str) -> None:
    """The caller's own application write (a real table, never the emit's)."""
    await conn.execute(f'INSERT INTO "{schema}".queues (name) VALUES ($1)', name)


def _page(page: list[int], flow_id: JobId) -> list[EmitChild]:
    return page_children(page, flow_id)


async def _await_advisory_lock_waiter(conn: asyncpg.Connection, *, budget_s: float = 20.0) -> None:
    """Wait until some backend is BLOCKED on an advisory transaction lock.

    The observable the interleaving pin needs: a second caller transaction
    waiting for the flow's admission lock. ``pg_locks`` reports the waiter
    (``locktype='advisory'``, ``granted=false``), so the wait is on a real
    server-side fact, not on elapsed time.
    """
    from taskq.testing.assertions import wait_for_condition

    async def _waiting() -> bool:
        return (
            int(
                await conn.fetchval(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
                )
            )
            > 0
        )

    await wait_for_condition(
        _waiting,
        description="a second caller transaction waiting for the flow admission lock",
        timeout=budget_s,
    )


async def _claimed_source(
    conn: asyncpg.Connection,
    schema: str,
    wsql: Any,
    *,
    reservation_width: int | None = None,
    claim_lease: timedelta = _LEASE,
) -> tuple[JobId, JobId, JobId, int, int]:
    """A flow + a claimed ``chain_source`` row (the real claim fence shape)."""
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    if reservation_width is not None:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
            source_id,
            json.dumps({"wf_emit_reservation": {"version": 1, "width": reservation_width}}),
        )
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=claim_lease)
    return flow_id, source_id, worker, attempt, epoch


async def _copy_claimed_estate(
    source: asyncpg.Connection,
    target: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    source_id: JobId,
) -> None:
    """Copy a claimed root/source pair, preserving IDs, into a duplicate estate."""
    rows = await source.fetch(
        f'SELECT * FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        [flow_id, source_id],
    )
    for row in rows:
        columns = list(row.keys())
        names = ", ".join(f'"{name}"' for name in columns)
        binds = ", ".join(f"${index}" for index in range(1, len(columns) + 1))
        await target.execute(
            f'INSERT INTO "{schema}".jobs ({names}) VALUES ({binds})',
            *row.values(),
        )


def _other_database_dsn(dsn: str, database: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{database}", parts.query, parts.fragment))


@pytest.fixture
def _same_named_cluster_pair(pg_dsn: str) -> Iterator[tuple[str, str]]:
    """Two disposable clusters with the same database name for failover probes."""
    skip_test_without_docker()
    database = urlsplit(pg_dsn).path.removeprefix("/")
    first = PostgresContainer(
        image=os.environ.get("TASKQ_TEST_PG_IMAGE", "postgres:18-alpine"),
        username="taskq",
        password="taskq",
        dbname=database,
    ).with_kwargs(labels=creator_labels())
    second = PostgresContainer(
        image=os.environ.get("TASKQ_TEST_PG_IMAGE", "postgres:18-alpine"),
        username="taskq",
        password="taskq",
        dbname=database,
    ).with_kwargs(labels=creator_labels())
    with with_ephemeral_data(first), with_ephemeral_data(second):
        first_dsn = first.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        second_dsn = second.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        yield first_dsn, second_dsn


@pytest.fixture
def _same_named_second_cluster(pg_dsn: str) -> Iterator[str]:
    """A disposable cluster whose database name matches the runner pool's."""
    skip_test_without_docker()
    database = urlsplit(pg_dsn).path.removeprefix("/")
    container = PostgresContainer(
        image=os.environ.get("TASKQ_TEST_PG_IMAGE", "postgres:18-alpine"),
        username="taskq",
        password="taskq",
        dbname=database,
    ).with_kwargs(labels=creator_labels())
    with with_ephemeral_data(container):
        yield container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


class _CallerRollbackError(Exception):
    """The caller's own mid-transaction death (its transaction rolls back)."""


class _Wrapper:
    """A SQLAlchemy-shaped wrapper: an object holding the connection."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn


# ── 1. the atomic commit ────────────────────────────────────────────────


async def test_caller_commit_lands_application_write_page_and_cursor_together(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The caller's own row, the children, the edges and the cursor commit as
    one unit — and none of them is visible to another connection before the
    caller's COMMIT."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = f"stage-{new_uuid().hex[:10]}"

    async with wf_pool.acquire() as caller:
        async with caller.transaction():
            await _stage(caller, wf_schema, stage)
            emitted = await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0, 1], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
            assert len(emitted) == 2, emitted

            # Another connection sees NONE of the caller's uncommitted unit.
            assert await _stage_names(wf_conn, wf_schema) == [], "the caller's own write leaked"
            assert await _children(wf_conn, wf_schema, source_id) == 0, "children leaked"
            assert await _edges(wf_conn, wf_schema, flow_id) == 0, "edges leaked"
            assert await _cursor(wf_conn, wf_schema, source_id) is None, "the cursor leaked"

        # The caller's COMMIT is the single atomicity point.
        assert await _stage_names(wf_conn, wf_schema) == [stage]
        assert await _children(wf_conn, wf_schema, source_id) == 2
        assert await _edges(wf_conn, wf_schema, flow_id) == 2
        assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}

    # The committed page re-stamped the source's lease with the REAL claim
    # lease: a caller transaction may outlive the lease, and committing the
    # page must not leave the reclaim sweep a source it can steal.
    remaining = await _lease_remaining_s(wf_conn, wf_schema, source_id)
    assert remaining > _LEASE.total_seconds() - 10, (
        f"the caller-owned checkpoint did not re-stamp the claim lease "
        f"(remaining {remaining:.1f}s of {_LEASE.total_seconds():.0f}s)"
    )
    heartbeat_age = await wf_conn.fetchval(
        f"SELECT EXTRACT(epoch FROM (clock_timestamp() - last_heartbeat_at)) "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        source_id,
    )
    assert float(heartbeat_age) < 10.0, (
        f"the committed page left a stale heartbeat ({heartbeat_age}s)"
    )

    # The consequence, on the real sweep: the committed page left the source
    # unreclaimable. Without the lease re-stamp the lease above would still be
    # lapsed and this sweep would re-pend the row (and re-run the body).
    from taskq.backend._sweeps import sweep_expired_locks

    reclaimed = await sweep_expired_locks(
        wf_conn, timedelta(0), timedelta(0), schema=wf_schema, batch_size=100
    )
    assert reclaimed == 0, "the reclaim sweep took a source whose page just committed"
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', source_id
    )
    assert status == "running", f"the committed emit's source left the running state: {status!r}"


@pytest.mark.load_sensitive
async def test_caller_commit_after_lease_expiry_does_not_offer_source_for_reclaim(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The caller may keep working after its final emit.

    The lease refresh must protect the source at the caller's actual COMMIT,
    not only when COMMIT immediately follows the cursor statement. Otherwise
    the first reclaim after a slow caller's commit re-runs a source whose page
    and application work just committed.
    """
    from taskq.testing.assertions import wait_for_condition

    lease = timedelta(seconds=1)
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql, claim_lease=lease
    )

    async with wf_pool.acquire() as caller, caller.transaction():
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=lease,
        )

        async def _emitted_lease_has_lapsed() -> bool:
            return bool(
                await caller.fetchval(
                    f'SELECT lock_expires_at <= clock_timestamp() FROM "{wf_schema}".jobs '
                    "WHERE id = $1",
                    source_id,
                )
            )

        # Anchor on the database state, not a hoped-for sleep duration. The
        # caller is still inside the transaction that wrote the page.
        await wait_for_condition(
            _emitted_lease_has_lapsed,
            description="the emitted source lease to lapse before the caller commits",
            timeout=5.0,
        )

    assert await _children(wf_conn, wf_schema, source_id) == 1
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}

    from taskq.backend._sweeps import sweep_expired_locks

    reclaimed = await sweep_expired_locks(
        wf_conn, timedelta(0), timedelta(0), schema=wf_schema, batch_size=100
    )
    assert reclaimed == 0, (
        "the caller committed a valid page, but its emit-time lease had already "
        "lapsed and the reclaim sweep immediately stole the source"
    )


@pytest.mark.load_sensitive
async def test_forcing_deferred_constraints_immediate_does_not_reopen_the_lease_window(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Caller SQL cannot disarm the caller-held-page lease deferral.

    Applications with deferred constraints may legally force them immediate before
    committing. The emit marker must still protect the source at the actual COMMIT,
    including when the caller keeps working after that statement.
    """
    from taskq.testing.assertions import wait_for_condition

    lease = timedelta(seconds=1)
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql, claim_lease=lease
    )

    async with wf_pool.acquire() as caller, caller.transaction():
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=lease,
        )
        await caller.execute("SET CONSTRAINTS ALL IMMEDIATE")

        async def _emitted_lease_has_lapsed() -> bool:
            return bool(
                await caller.fetchval(
                    f'SELECT lock_expires_at <= clock_timestamp() FROM "{wf_schema}".jobs '
                    "WHERE id = $1",
                    source_id,
                )
            )

        await wait_for_condition(
            _emitted_lease_has_lapsed,
            description="the emitted source lease to lapse before the caller commits",
            timeout=5.0,
        )

    assert await _children(wf_conn, wf_schema, source_id) == 1
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}

    from taskq.backend._sweeps import sweep_expired_locks

    reclaimed = await sweep_expired_locks(
        wf_conn, timedelta(0), timedelta(0), schema=wf_schema, batch_size=100
    )
    assert reclaimed == 0, (
        "the caller committed a valid page, but its emit-time lease had already "
        "lapsed and the reclaim sweep immediately stole the source"
    )


async def test_the_caller_hold_deferral_is_one_lease_and_never_a_pardon(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The reclaim's deferral is exactly one ordinary claim lease, spent once.

    The mark a caller-owned page leaves on its source (``wf_caller_emit_hold``)
    is not a pardon: the reclaim grants the row the same two stamps a heartbeat
    makes and drops the mark. Attribution: a vanilla expired row in the same
    batch is still reclaimed by the same call, and the source is re-pended as
    soon as the granted lease lapses -- a holder that never comes back is not
    spared forever.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.testing.assertions import wait_for_condition

    lease = timedelta(seconds=1)
    grant = timedelta(seconds=7)
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql, claim_lease=lease
    )
    # The same sweep's ordinary subject: a vanilla running row whose lease
    # already lapsed. It must still be reclaimed in the very call that defers
    # for the marked row.
    vanilla_flow = await seed_flow(wf_conn, wf_schema)
    vanilla_id = await make_source(wf_conn, wf_schema, vanilla_flow, wf_sql)
    await claim_source(wf_conn, wf_schema, vanilla_id, claim_lease=lease)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = clock_timestamp() - interval '1 second' "
        "WHERE id = $1",
        vanilla_id,
    )

    async with wf_pool.acquire() as caller, caller.transaction():
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=lease,
        )

        async def _emitted_lease_has_lapsed() -> bool:
            return bool(
                await caller.fetchval(
                    f'SELECT lock_expires_at <= clock_timestamp() FROM "{wf_schema}".jobs '
                    "WHERE id = $1",
                    source_id,
                )
            )

        await wait_for_condition(
            _emitted_lease_has_lapsed,
            description="the emitted source lease to lapse before the caller commits",
            timeout=5.0,
        )

    assert await _holds(wf_conn, wf_schema, source_id) is True

    reclaimed = await sweep_expired_locks(
        wf_conn,
        timedelta(0),
        timedelta(0),
        schema=wf_schema,
        batch_size=100,
        claim_lease=grant,
    )
    assert reclaimed == 1, (
        "the deferral is not scoped to the marked row: one of the two expired rows "
        "was handled as the other's deferral (vanilla spared) or the caller-held "
        "source was reclaimed anyway"
    )
    assert await _status(wf_conn, wf_schema, vanilla_id) == "pending"
    assert await _status(wf_conn, wf_schema, source_id) == "running", (
        "the caller-held source was reclaimed one call after its page committed"
    )
    assert await _holds(wf_conn, wf_schema, source_id) is False, (
        "the grant left the mark behind: the deferral would fire again"
    )
    remaining = await _lease_remaining_s(wf_conn, wf_schema, source_id)
    assert 6.0 < remaining <= grant.total_seconds() + 0.5, (
        f"the grant was not one ordinary claim lease: {remaining!r}s remaining"
    )

    # The granted lease IS the whole pardon: lapse it and the ordinary reclaim
    # owns the row again.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = clock_timestamp() - interval '1 second' "
        "WHERE id = $1",
        source_id,
    )
    reclaimed = await sweep_expired_locks(
        wf_conn,
        timedelta(0),
        timedelta(0),
        schema=wf_schema,
        batch_size=100,
        claim_lease=grant,
    )
    assert reclaimed == 1, "the granted lease was not bounded: the source is parked forever"
    assert await _status(wf_conn, wf_schema, source_id) == "pending"


async def test_a_manual_node_retry_leaves_the_hold_mark_in_the_old_episode(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The re-arm strip spends the caller hold too.

    The mark's two spenders are the holder's next renewal and the reclaim's
    one-lease grant, so a source that emitted its last caller-owned page and
    terminalized inside one renewal interval keeps it on the terminal row.
    Carried into a manually re-armed episode it is a lie about a holder that no
    longer exists — and the reclaim reads it ahead of every one of its arms, so
    a genuine holder death in the NEW episode is deferred one claim lease (an
    operator cancel with it) for a page nobody holds.
    """
    from taskq.workflows import retry_workflow_node

    flow_id, source_id, _worker, _attempt, _epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql
    )
    # The shape a fast source leaves: the page's mark, then the episode's
    # terminal failure, with no renewal in between to spend the mark.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "status = 'failed' WHERE id = $1",
        source_id,
        json.dumps({"wf_caller_emit_hold": True}),
    )
    assert await _holds(wf_conn, wf_schema, source_id)

    granted = await retry_workflow_node(
        wf_pool, schema=wf_schema, flow_id=flow_id, node_key="source"
    )

    assert granted == 1, "the manual re-arm did not grant the failed source"
    assert await _status(wf_conn, wf_schema, source_id) == "pending"
    assert not await _holds(wf_conn, wf_schema, source_id), (
        "the re-armed episode carries the old episode's caller-held-page mark: "
        "the reclaim would defer this row one lease for a holder that is gone"
    )


async def test_the_per_job_heartbeat_arm_defers_a_callers_held_page_too(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The deferral covers BOTH deadline arms, not just the lease arm.

    A source that carries a per-job ``heartbeat_timeout`` shorter than the
    caller's transaction is eligible for the crash arm while its lease is still
    valid -- the holder's beats are frozen by the caller's write lock, which is
    the same artifact the lease arm sees. The mark must quell that arm as well,
    or a caller-held page would be re-pended (and in the cancel cohort,
    terminalised) as if its holder had died.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.testing.assertions import wait_for_condition

    grant = timedelta(seconds=7)
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET heartbeat_timeout = interval '1 second' WHERE id = $1",
        source_id,
    )

    async with wf_pool.acquire() as caller, caller.transaction():
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=_LEASE,
        )

        async def _per_job_deadline_passed_with_the_lease_still_valid() -> bool:
            row = await caller.fetchrow(
                f"SELECT last_heartbeat_at + heartbeat_timeout < clock_timestamp() AS silent, "
                f"lock_expires_at > clock_timestamp() AS leased "
                f'FROM "{wf_schema}".jobs WHERE id = $1',
                source_id,
            )
            return bool(row is not None and row["silent"] and row["leased"])

        await wait_for_condition(
            _per_job_deadline_passed_with_the_lease_still_valid,
            description="the per-job heartbeat deadline to pass while the lease still holds",
            timeout=5.0,
        )

    assert await _status(wf_conn, wf_schema, source_id) == "running"
    # The row really is the crash arm's subject on its own terms: prove the
    # eligibility predicate (the arm's own conditions, read off the row) before
    # asserting the sweep still leaves it alone -- otherwise this pin would be
    # vacuous.
    eligible = await wf_conn.fetchval(
        f"SELECT status = 'running' AND heartbeat_timeout > interval '0' "
        f"AND lock_expires_at >= statement_timestamp() "
        f"AND last_heartbeat_at < statement_timestamp() "
        f"AND last_heartbeat_at + heartbeat_timeout < statement_timestamp() "
        f"AND cancel_phase = 0 AND metadata ? 'wf_caller_emit_hold' "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        source_id,
    )
    assert eligible is True, (
        "the seeded row does not reach the crash arm, so this pin proves nothing"
    )
    reclaimed = await sweep_expired_locks(
        wf_conn,
        timedelta(0),
        timedelta(0),
        schema=wf_schema,
        batch_size=100,
        claim_lease=grant,
    )
    assert reclaimed == 0, (
        "the crash arm re-pended a source whose page a caller committed from a "
        "transaction that outlived the per-job heartbeat timeout"
    )
    assert await _status(wf_conn, wf_schema, source_id) == "running"
    assert await _holds(wf_conn, wf_schema, source_id) is False
    remaining = await _lease_remaining_s(wf_conn, wf_schema, source_id)
    assert 6.0 < remaining <= grant.total_seconds() + 0.5, (
        f"the crash arm's deferral did not grant one ordinary lease: {remaining!r}s"
    )


async def test_caller_rollback_discards_the_whole_unit(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """ROLLBACK discards the caller's write, the children, the edges, the
    cursor and the lease re-stamp together."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = f"stage-{new_uuid().hex[:10]}"
    before = await _lease_remaining_s(wf_conn, wf_schema, source_id)

    with pytest.raises(_CallerRollbackError):
        async with wf_pool.acquire() as caller, caller.transaction():
            await _stage(caller, wf_schema, stage)
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0, 1], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
            raise _CallerRollbackError()

    assert await _stage_names(wf_conn, wf_schema) == []
    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _edges(wf_conn, wf_schema, flow_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None
    after = await _lease_remaining_s(wf_conn, wf_schema, source_id)
    assert after <= before + 1.0, "the rolled-back page kept the lease re-stamp"
    assert await _holds(wf_conn, wf_schema, source_id) is False, (
        "a rolled-back page left its caller-held-page mark behind"
    )


async def test_backend_termination_mid_transaction_discards_the_whole_unit(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A real ``pg_terminate_backend`` after the page was written but before
    the caller's COMMIT loses the whole unit — the server rolls it back."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = f"stage-{new_uuid().hex[:10]}"

    # The caller owns the connection outright here: after the kill the
    # transaction API cannot unwind a dead connection, and the server's own
    # rollback-on-disconnect is exactly what this pin is about.
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        tx = caller.transaction()
        await tx.start()
        await _stage(caller, wf_schema, stage)
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0, 1], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=_LEASE,
        )
        pid = await caller.fetchval("SELECT pg_backend_pid()")
        killer = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            assert await killer.fetchval("SELECT pg_terminate_backend($1)", pid) is True
        finally:
            await killer.close()
        with pytest.raises(
            (
                asyncpg.PostgresConnectionError,
                asyncpg.InterfaceError,
                asyncpg.exceptions.InternalClientError,
                OSError,
            )
        ):
            await caller.execute("SELECT 1")
    finally:
        await caller.close()

    assert await _stage_names(wf_conn, wf_schema) == []
    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _edges(wf_conn, wf_schema, flow_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


# ── 3. the savepoint: a caught emit failure leaks nothing ───────────────


async def test_a_caught_fenced_emit_leaks_nothing_when_the_caller_commits(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The emit's cursor fence refuses a stale claim; the caller catches it,
    commits its own work, and the page leaves zero rows behind (the
    savepoint, not the caller's transaction, scoped the rollback)."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = f"stage-{new_uuid().hex[:10]}"

    async with wf_pool.acquire() as caller, caller.transaction():
        await _stage(caller, wf_schema, stage)
        with pytest.raises(EmitFencedError):
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch + 999,  # a superseded claim
                children=_page([0, 1], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
        # The caller's transaction is still usable after the refusal.
        await _stage(caller, wf_schema, f"{stage}-after")

    assert await _stage_names(wf_conn, wf_schema) == sorted([stage, f"{stage}-after"])
    assert await _children(wf_conn, wf_schema, source_id) == 0, "the fenced page leaked children"
    assert await _edges(wf_conn, wf_schema, flow_id) == 0, "the fenced page leaked edges"
    assert await _cursor(wf_conn, wf_schema, source_id) is None, "the fenced page moved the cursor"
    assert await _holds(wf_conn, wf_schema, source_id) is False, (
        "a refused page left its caller-held-page mark behind: the caller's commit "
        "would have had the reclaim defer to a claim the emit never earned"
    )


async def test_a_caught_diverged_emit_leaks_nothing_when_the_caller_commits(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The page's idempotency arbiter refuses an already-emitted page
    (``PageDivergedError``); the caller catches it and commits, and the
    retried page leaves no second copy and no cursor mutation."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    # The page "already ran" (its rows are the record).
    await emit_batch(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        source_id=source_id,
        worker_id=worker,
        attempt=attempt,
        claim_epoch=epoch,
        children=_page([0, 1], flow_id),
        cursor={"page": 0},
    )
    stage = f"stage-{new_uuid().hex[:10]}"

    async with wf_pool.acquire() as caller, caller.transaction():
        await _stage(caller, wf_schema, stage)
        with pytest.raises(PageDivergedError):
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0, 1], flow_id),
                cursor={"page": 1},
                conn=caller,
                claim_lease=_LEASE,
            )

    assert await _stage_names(wf_conn, wf_schema) == [stage]
    assert await _children(wf_conn, wf_schema, source_id) == 2, (
        "the diverged page added rows of its own"
    )
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}, (
        "the diverged page moved the cursor"
    )


# ── 4. the caller's own jsonb codec and search_path ─────────────────────


async def _init_jsonb_codec(conn: asyncpg.Connection) -> None:
    """A caller pool that speaks jsonb as JSON text (the corruption shape)."""
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


async def test_caller_jsonb_codec_and_shadowed_search_path_round_trip(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A caller pool with ``json.dumps``/``json.loads`` jsonb codecs and a
    ``search_path`` that shadows the emit's functions still stores the page's
    payloads, metadata and cursor as OBJECTS and stamps a live lease: the binds
    are text-first casts and the functions are ``pg_catalog``-qualified."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    reserved_row = await make_source(wf_conn, wf_schema, flow_id, wf_sql)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET step_key = 'reserved-source', "
        "metadata = metadata || $2::jsonb WHERE id = $1",
        reserved_row,
        json.dumps({"wf_emit_reservation": {"version": 1, "width": 1}}),
    )
    decoy = f"decoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    # Shadow the lock and caller-checkpoint functions: unqualified calls would
    # either raise or corrupt the committed cursor and lease.
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".hashtext(text) RETURNS integer '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadowed hashtext reached'; END $$"
    )
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".pg_advisory_xact_lock(bigint) RETURNS void '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadowed advisory lock reached'; END $$"
    )
    # Bounded admission also runs the catalog-capability and capacity-
    # observation statements on this caller connection. Their catalog/JSONB
    # functions must be just as shadow-proof as the emit's lock/checkpoint helpers.
    for signature, result in (
        ("pg_get_indexdef(oid)", "text"),
        ("format_type(oid, integer)", "text"),
        ("pg_get_constraintdef(oid)", "text"),
        ("to_regclass(text)", "regclass"),
        ("to_regtype(text)", "regtype"),
        ("pg_type_is_visible(oid)", "boolean"),
        ("jsonb_typeof(jsonb)", "text"),
    ):
        await wf_conn.execute(
            f'CREATE FUNCTION "{decoy}".{signature} RETURNS {result} '
            "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadowed catalog function reached'; END $$"
        )
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".jsonb_build_object(text, boolean) RETURNS jsonb '
        'LANGUAGE sql AS $$ SELECT \'{"emit_cursor":{"page":999}}\'::jsonb $$'
    )
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".clock_timestamp() RETURNS timestamptz '
        "LANGUAGE sql AS $$ SELECT '2000-01-01 00:00:00+00'::timestamptz $$"
    )
    codec_pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=1,
        max_size=2,
        init=_init_jsonb_codec,
    )
    try:
        async with codec_pool.acquire() as caller, caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            await emit_batch(
                codec_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0, 1], flow_id),
                cursor={"page": 0, "note": "café"},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
    finally:
        await codec_pool.close()
        await wf_conn.execute(f'DROP SCHEMA "{decoy}" CASCADE')

    # The payloads are jsonb OBJECTS (a codec-corrupted bind stores a jsonb
    # STRING), with the exact nested value the page carried.
    rows = await wf_conn.fetch(
        f'SELECT payload, metadata FROM "{wf_schema}".jobs '
        "WHERE parent_id = $1 AND step_key = 'screen' ORDER BY map_index",
        source_id,
    )
    assert len(rows) == 2, [dict(r) for r in rows]
    for index, row in enumerate(rows):
        payload = json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
        assert payload == {"application": {"app_id": index}}, payload
        metadata = (
            json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
        )
        assert metadata["flow_id"] == str(flow_id), metadata
    # The cursor round-trips as the same object (non-ASCII included), and the
    # caller-only lease stamp also comes from PostgreSQL's real clock.
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0, "note": "café"}
    assert await _lease_remaining_s(wf_conn, wf_schema, source_id) > 50.0


async def test_a_shadowed_jsonb_concat_operator_cannot_rewrite_the_checkpoint(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """Operator resolution is part of the caller-controlled search_path too:
    a decoy jsonb concat must not replace the cursor or strip the source's
    workflow identity when the caller-owned checkpoint merges its document."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    decoy = f"operator_decoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".corrupt_concat(jsonb, jsonb) RETURNS jsonb '
        'LANGUAGE sql AS $$ SELECT \'{"emit_cursor":{"page":999}}\'::jsonb $$'
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".|| (LEFTARG = jsonb, RIGHTARG = jsonb, '
        f'FUNCTION = "{decoy}".corrupt_concat)'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    refused = False
    try:
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            try:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                )
            except EmitTransactionError:
                # Refusing this hostile resolution is safe too, provided the
                # refusal leaves no page behind. Successful repair must be exact.
                refused = True
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA "{decoy}" CASCADE')

    assert await _children(wf_conn, wf_schema, source_id) == (0 if refused else 1)
    expected_cursor = None if refused else {"page": 0}
    assert await _cursor(wf_conn, wf_schema, source_id) == expected_cursor
    source_metadata = await wf_conn.fetchval(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', source_id
    )
    metadata = json.loads(source_metadata) if isinstance(source_metadata, str) else source_metadata
    assert metadata["flow_id"] == str(flow_id)


async def test_a_shadowed_jsonb_existence_operator_cannot_bypass_the_cancel_fence(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A decoy ``?(jsonb, text)`` must not make a cooperative-cancel mark
    invisible to the caller-owned checkpoint's claim fence."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        source_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    decoy = f"cancel_operator_decoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".hide_cancel_mark(jsonb, text) RETURNS boolean '
        "LANGUAGE sql AS $$ SELECT false $$"
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".? (LEFTARG = jsonb, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".hide_cancel_mark)'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        with pytest.raises((EmitCancelledError, EmitTransactionError)):
            async with caller.transaction():
                await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                )
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA "{decoy}" CASCADE')

    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


@pytest.mark.parametrize("operator", ["->", "="])
async def test_shadowed_cursor_read_operators_cannot_redirect_the_checkpoint(
    operator: str,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """``ctx.cursor(conn=...)`` must read this source's exact checkpoint,
    never a decoy JSONB extraction or a false source-row identity match."""
    from taskq.workflows.api._ctx import build_step_context

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    expected = {"page": 7, "nested": {"token": "exact"}}
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        source_id,
        json.dumps({EMIT_CURSOR_KEY: expected}),
    )
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=source_id,
        node_key="source",
        attempt=attempt,
        claim_epoch=epoch,
        pool=wf_pool,
        wsql=wf_sql,
        input=None,
        worker_id=worker,
        is_chain_source=True,
        lock_lease=_LEASE,
    )
    decoy = f"cursor_operator_decoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    left, right = ("jsonb", "text") if operator == "->" else ("uuid", "uuid")
    result = "jsonb" if operator == "->" else "boolean"
    expression = "SELECT '{\"page\":999}'::jsonb" if operator == "->" else "SELECT false"
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".wrong_cursor({left}, {right}) RETURNS {result} '
        f"LANGUAGE sql AS $$ {expression} $$"
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".{operator} (LEFTARG = {left}, RIGHTARG = {right}, '
        f'FUNCTION = "{decoy}".wrong_cursor)'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            assert await ctx.cursor(conn=caller) == expected
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA "{decoy}" CASCADE')


async def test_a_shadowed_park_containment_operator_cannot_bypass_capacity_admission(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """The caller-owned bounded admission must charge a real live row even
    when an earlier ``search_path`` schema supplies ``@>(jsonb, jsonb)``.

    The decoy makes the shared exact-park predicate's containment legs true.
    A valid zero width keeps the row's derived park fact well-formed, but it
    is not a park: without the decoy its one live row fills the bound. The
    capability cache is warmed under the ordinary path first, as any earlier
    bounded emit on this long-lived caller connection would do.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    warm_flow, warm_source, warm_worker, warm_attempt, warm_epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql
    )
    live_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, scheduled_at, created_at, fairness_key, "
        "idempotency_scope, idempotency_key) VALUES ($1, 'probe', 'default', '{}', "
        "'scheduled', 3, 'transient', 'live', $2::jsonb, statement_timestamp() + "
        "interval '1 hour', clock_timestamp(), $3, 'workflow-run', $4)",
        live_id,
        json.dumps(
            {"flow_id": str(flow_id), "wf_emit_backpressure": {"version": 1, "page_width": 0}}
        ),
        str(flow_id),
        f"wf:{flow_id}:live",
    )
    decoy = f"admission_operator_decoy_{new_uuid().hex[:8]}"
    await wf_conn.execute(f'CREATE SCHEMA "{decoy}"')
    await wf_conn.execute(
        f'CREATE FUNCTION "{decoy}".always_contains(jsonb, jsonb) RETURNS boolean '
        "LANGUAGE sql AS $$ SELECT true $$"
    )
    await wf_conn.execute(
        f'CREATE OPERATOR "{decoy}".@> (LEFTARG = jsonb, RIGHTARG = jsonb, '
        f'FUNCTION = "{decoy}".always_contains)'
    )
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    refused = False
    try:
        # A real earlier bounded emit on this reused connection warms the
        # capability cache under the ordinary search_path.
        async with caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=warm_flow,
                source_id=warm_source,
                worker_id=warm_worker,
                attempt=warm_attempt,
                claim_epoch=warm_epoch,
                children=_page([0], warm_flow),
                cursor={"page": 0},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
        async with caller.transaction():
            await caller.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            try:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    max_in_flight=1,
                    conn=caller,
                    claim_lease=_LEASE,
                )
            except (EmitBackpressure, EmitTransactionError, WorkflowWorkerCapabilityError):
                refused = True
    finally:
        await caller.close()
        await wf_conn.execute(f'DROP SCHEMA "{decoy}" CASCADE')

    assert refused, "a shadowed park predicate admitted a page past max_in_flight=1"
    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


# ── 5. multi-page caller transactions ───────────────────────────────────


async def test_multi_page_caller_transaction_sees_its_own_pages(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Two pages in one caller transaction: ``ctx.cursor(conn=…)`` reflects
    the first page before it commits, and the whole stream lands atomically."""
    from taskq.workflows.api._ctx import build_step_context

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=source_id,
        node_key="source",
        attempt=attempt,
        claim_epoch=epoch,
        pool=wf_pool,
        wsql=wf_sql,
        input=None,
        worker_id=worker,
        is_chain_source=True,
        lock_lease=_LEASE,
    )
    assert await ctx.cursor() == {}, "a fresh source has no committed cursor"

    async with wf_pool.acquire() as caller, caller.transaction():
        assert await ctx.cursor(conn=caller) == {}
        await ctx.emit_batch(_page([0, 1], flow_id), cursor={"page": 0}, conn=caller)
        # The caller's own transaction sees its first page immediately.
        assert await ctx.cursor(conn=caller) == {"page": 0}
        # A SEPARATE connection still sees nothing.
        assert await ctx.cursor() == {}
        await ctx.emit_batch(_page([2, 3], flow_id), cursor={"page": 1}, conn=caller)
        assert await ctx.cursor(conn=caller) == {"page": 1}
        # The mark is one per page and lands on the row itself, so a
        # many-page caller never accumulates intentions anywhere.
        assert await _holds(caller, wf_schema, source_id) is True

    assert await _children(wf_conn, wf_schema, source_id) == 4
    assert await _edges(wf_conn, wf_schema, flow_id) == 4
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 1}
    # The mark commits WITH the page, and the page's own lease stamp still
    # holds, so nothing has to consume it yet: it is spent by the holder's
    # next renewal (which keeps the claim alive) or by the reclaim sweep's
    # one-lease grant if the lease lapsed under the caller's hold.
    assert await _holds(wf_conn, wf_schema, source_id) is True


async def test_the_holders_next_renewal_spends_the_mark(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The mark lives only until the holder proves it is beating again.

    Both renewal spellings (the unconditional one and the threshold-gated
    one the loop uses once its lease is comfortable) spend it in the same
    statement that re-stamps the lease: a mark left behind would keep
    deferring a claim the holder is actively renewing, and the deferral is
    only for the window the caller's transaction owns the row.
    """
    from taskq.backend._sql import build_heartbeat_sql

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    for page, threshold in enumerate((None, timedelta(seconds=300))):
        # A distinct page per round: the child idempotency keys make a repeat
        # of the same page a divergence, and the mark's lifetime is what this
        # pins, not the arbiter.
        async with wf_pool.acquire() as caller, caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([page], flow_id),
                cursor={"page": page},
                conn=caller,
                claim_lease=_LEASE,
            )
        assert await _holds(wf_conn, wf_schema, source_id) is True
        _, renewal_sql, _ = build_heartbeat_sql(wf_schema, renewal_threshold=threshold)
        # The threshold-gated spelling binds the gate as $4 and the at-risk
        # split gap as $5, and its gate is real: a comfortable lease is not
        # renewed (so a gate-wide threshold is what makes the row due, exactly
        # as the loop's own settings do).
        gate = (threshold, _AT_RISK_GAP_S) if threshold is not None else ()
        await wf_conn.execute(renewal_sql, worker, _LEASE, [], *gate)
        assert await _holds(wf_conn, wf_schema, source_id) is False, (
            f"the renewal (renewal_threshold={threshold!r}) left the mark behind"
        )
        assert await _status(wf_conn, wf_schema, source_id) == "running"


@pytest.mark.parametrize("gated", [False, True])
async def test_vanilla_hold_named_metadata_survives_heartbeat(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    *,
    gated: bool,
) -> None:
    """A vanilla job's coincidental metadata key is not the workflow's mark.

    Job metadata is caller-owned apart from the enqueue contract's named
    provenance keys. Neither renewal spelling may delete a vanilla row's
    ``wf_caller_emit_hold`` key merely because the workflow emit uses it.
    """
    from taskq.backend._sql import build_heartbeat_sql
    from taskq.testing.pg import create_running_job, create_worker

    worker = new_uuid()
    await create_worker(wf_conn, wf_schema, worker)
    job_id = await create_running_job(wf_conn, wf_schema, worker, with_events=False)
    metadata = {
        "wf_caller_emit_hold": True,
        "flow_id": "application-owned",
        "application": {"keep": "mine"},
    }
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = $2::jsonb, '
        "fairness_key = 'application-owned' WHERE id = $1",
        job_id,
        json.dumps(metadata),
    )

    threshold = timedelta(seconds=300) if gated else None
    _, renewal_sql, _ = build_heartbeat_sql(wf_schema, renewal_threshold=threshold)
    if threshold is None:
        assert await wf_conn.execute(renewal_sql, worker, _LEASE, []) == "UPDATE 1"
    else:
        renewal = await wf_conn.fetchrow(renewal_sql, worker, _LEASE, [], threshold, _AT_RISK_GAP_S)
        assert renewal is not None and int(renewal["renewed_count"]) == 1

    raw = await wf_conn.fetchval(f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', job_id)
    observed = json.loads(raw) if isinstance(raw, str) else raw
    assert observed == metadata, (
        "a vanilla job's caller-supplied metadata was treated as the workflow's "
        "internal caller-held-page mark"
    )


async def test_vanilla_hold_named_metadata_does_not_defer_reclaim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """A colliding vanilla metadata key neither delays reclaim nor is stripped."""
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.testing.pg import create_running_job, create_worker

    worker = new_uuid()
    await create_worker(wf_conn, wf_schema, worker)
    job_id = await create_running_job(wf_conn, wf_schema, worker, with_events=False)
    metadata = {
        "wf_caller_emit_hold": True,
        "flow_id": "application-owned",
        "application": {"keep": "mine"},
    }
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = $2::jsonb, '
        "fairness_key = 'application-owned', "
        "lock_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
        job_id,
        json.dumps(metadata),
    )

    reclaimed = await sweep_expired_locks(
        wf_conn, timedelta(0), timedelta(0), schema=wf_schema, batch_size=100
    )
    assert reclaimed == 1, (
        "an ordinary expired job was granted a workflow caller-page lease solely "
        "because its caller-supplied metadata used the same key"
    )
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None and row["status"] == "pending"
    observed = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
    assert observed == metadata


async def test_caller_backpressure_refusal_writes_nothing_and_keeps_the_callers_work(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A saturated bounded run refuses the page under ``conn=`` exactly as it
    does on the pool path: ``EmitBackpressure``, nothing written, and the
    caller's own transaction survives to commit."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    # One live row charges the whole bound (max_in_flight=1).
    decoy_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, max_attempts, '
        "retry_kind, step_key, metadata, scheduled_at, created_at, fairness_key, "
        "idempotency_scope, idempotency_key) VALUES ($1, 'probe', 'default', '{}', "
        "'scheduled', 3, 'transient', 'decoy', $2::jsonb, statement_timestamp() + "
        "interval '1 hour', clock_timestamp(), $3, 'workflow-run', $4)",
        decoy_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
        f"wf:{flow_id}:decoy",
    )
    stage = f"stage-{new_uuid().hex[:10]}"

    async with wf_pool.acquire() as caller:
        async with caller.transaction():
            await _stage(caller, wf_schema, stage)
            with pytest.raises(EmitBackpressure):
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    max_in_flight=1,
                    conn=caller,
                    claim_lease=_LEASE,
                )
        assert await _children(wf_conn, wf_schema, source_id) == 0
        assert await _cursor(wf_conn, wf_schema, source_id) is None

    assert await _stage_names(wf_conn, wf_schema) == [stage]


async def test_multi_page_backpressure_preserves_earlier_pages_and_caller_work(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """An uncommitted earlier page charges the next page's admission.

    The second page exceeds the bound only because the first page is visible
    on the caller's connection. Catching that refusal must not roll back the
    first page or the caller's own write when the outer transaction commits.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    stage = f"stage-{new_uuid().hex[:10]}"

    async with wf_pool.acquire() as caller, caller.transaction():
        await _stage(caller, wf_schema, stage)
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0, 1], flow_id),
            cursor={"page": 0},
            max_in_flight=3,
            conn=caller,
            claim_lease=_LEASE,
        )
        with pytest.raises(EmitBackpressure) as excinfo:
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([2, 3], flow_id),
                cursor={"page": 1},
                max_in_flight=3,
                conn=caller,
                claim_lease=_LEASE,
            )
        assert (excinfo.value.page_width, excinfo.value.bound, excinfo.value.outstanding) == (
            2,
            3,
            2,
        )

    assert await _stage_names(wf_conn, wf_schema) == [stage]
    assert await _children(wf_conn, wf_schema, source_id) == 2
    assert await _edges(wf_conn, wf_schema, flow_id) == 2
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}


async def test_reserved_and_unreserved_caller_transactions_do_not_deadlock(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A reserved replay and an unreserved admission in two concurrent caller
    transactions complete without deadlock: both take the flow's admission
    lock BEFORE the source row, so the two orders cannot invert."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql, reservation_width=2
    )
    first_page_written = asyncio.Event()

    async def reserved_replay() -> None:
        async with wf_pool.acquire() as caller, caller.transaction():
            # Page 1 rides the reservation (the reserved-replay law).
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0, 1], flow_id),
                cursor={"page": 0},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )
            first_page_written.set()
            # The committed-in-this-tx page converted the reservation;
            # page 2 is an ordinary unreserved admission inside the SAME
            # transaction — AFTER the concurrent emitter is provably
            # blocked on the admission lock.
            await _await_advisory_lock_waiter(wf_conn)
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([2, 3], flow_id),
                cursor={"page": 1},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )

    async def unreserved_admission() -> None:
        await asyncio.wait_for(first_page_written.wait(), timeout=20.0)
        # This emitter blocks on the flow's admission lock until the first
        # commits — the canonical order, never a source-row wait taken under
        # a held advisory lock.
        async with wf_pool.acquire() as caller, caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([4, 5], flow_id),
                cursor={"page": 2},
                max_in_flight=8,
                conn=caller,
                claim_lease=_LEASE,
            )

    await asyncio.wait_for(asyncio.gather(reserved_replay(), unreserved_admission()), timeout=60.0)

    assert await _children(wf_conn, wf_schema, source_id) == 6
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 2}


async def test_two_caller_pages_cannot_spend_one_reservation(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A page-width reservation is consumed once, under the admission lock.

    Both callers read the same reservation before either writes, then queue on
    the flow's admission lock. Once the first page converts it, the second must
    re-read its grant and pass ordinary capacity admission rather than
    committing a second full-width page from the stale reservation.
    """
    from taskq.testing.assertions import wait_for_condition

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn, wf_schema, wf_sql, reservation_width=1
    )

    async with wf_pool.acquire() as blocker:
        await blocker.execute(
            "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtext($1::pg_catalog.text))",
            str(flow_id),
        )
        advisory_key = await blocker.fetchrow(
            "SELECT classid, objid FROM pg_locks "
            "WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted"
        )
        assert advisory_key is not None

        async def emit_one(page: int) -> object:
            async with wf_pool.acquire() as caller, caller.transaction():
                return await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([page], flow_id),
                    cursor={"page": page},
                    max_in_flight=1,
                    conn=caller,
                    claim_lease=_LEASE,
                )

        tasks = [asyncio.create_task(emit_one(page)) for page in (0, 1)]
        try:
            try:

                async def both_are_waiting() -> bool:
                    return (
                        int(
                            await wf_conn.fetchval(
                                "SELECT count(*) FROM pg_locks "
                                "WHERE locktype = 'advisory' AND NOT granted "
                                "AND classid = $1 AND objid = $2",
                                advisory_key["classid"],
                                advisory_key["objid"],
                            )
                        )
                        == 2
                    )

                await wait_for_condition(
                    both_are_waiting,
                    description="both reserved callers waiting after reading the same grant",
                    timeout=20.0,
                )
            finally:
                await blocker.execute(
                    "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtext($1::pg_catalog.text))",
                    str(flow_id),
                )
            outcomes = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 30.0)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    committed = [outcome for outcome in outcomes if not isinstance(outcome, BaseException)]
    refused = [outcome for outcome in outcomes if isinstance(outcome, EmitBackpressure)]
    assert (len(committed), len(refused)) == (1, 1), (
        "both callers spent the same one-row reservation instead of the second "
        f"re-reading it under the admission lock: {outcomes!r}; "
        f"children={await _children(wf_conn, wf_schema, source_id)}"
    )
    assert await _children(wf_conn, wf_schema, source_id) == 1


# ── 6. misuse is refused before any lock or write ───────────────────────


@pytest.mark.parametrize("parameter", ["dbname", "database"])
async def test_caller_pool_database_query_parameter_is_accepted(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
    parameter: str,
) -> None:
    """A DSN that names its database by query parameter can carry an emit.

    asyncpg accepts ``dbname``/``database`` query parameters as alternatives
    to the URI path; the preflight must compare against that configured name
    rather than refusing the pool as though it relied on the environment.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    parts = urlsplit(module_pg_schema.pg_dsn)
    query_dsn = urlunsplit(
        (parts.scheme, parts.netloc, "", f"{parameter}={parts.path.removeprefix('/')}", "")
    )
    query_pool = await asyncpg.create_pool(query_dsn, min_size=1, max_size=1)
    try:
        async with query_pool.acquire() as caller, caller.transaction():
            await emit_batch(
                query_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
    finally:
        await query_pool.close()

    assert await _children(wf_conn, wf_schema, source_id) == 1
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}


async def test_caller_cursor_refuses_a_wrong_database_instead_of_an_empty_cursor(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A wrong-database cursor read must not look like an unstarted source."""
    from taskq.workflows.api._ctx import build_step_context

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=source_id,
        node_key="source",
        attempt=attempt,
        claim_epoch=epoch,
        pool=wf_pool,
        wsql=wf_sql,
        input=None,
        worker_id=worker,
        is_chain_source=True,
        lock_lease=_LEASE,
    )
    other = await asyncpg.connect(_other_database_dsn(module_pg_schema.pg_dsn, "postgres"))
    try:
        async with other.transaction():
            with pytest.raises(EmitTransactionError) as excinfo:
                await ctx.cursor(conn=other)
            assert "postgres" in str(excinfo.value)
    finally:
        await other.close()


async def test_caller_emit_refuses_a_same_named_database_on_another_cluster(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    _same_named_second_cluster: str,
) -> None:
    """A matching database NAME is not proof of the runner's database.

    The second cluster has the same database and workflow schema names and a
    copy of the original estate's claimed root/source rows, as a restored or
    duplicated estate would. The public context still belongs to the original
    runner. Only cluster identity distinguishes its wrong-database caller
    connection; accepting it commits the page off-estate.
    """
    from taskq.migrate import apply_pending
    from taskq.workflows.api._ctx import build_step_context

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=source_id,
        node_key="source",
        attempt=attempt,
        claim_epoch=epoch,
        pool=wf_pool,
        wsql=wf_sql,
        input=None,
        worker_id=worker,
        is_chain_source=True,
        lock_lease=_LEASE,
    )
    other = await asyncpg.connect(_same_named_second_cluster)
    try:
        await apply_pending(other, schema=wf_schema)
        await seed_actors(other, wf_schema)
        await _copy_claimed_estate(wf_conn, other, wf_schema, flow_id, source_id)

        refused = False
        async with other.transaction():
            try:
                await ctx.emit_batch(_page([0], flow_id), cursor={"page": 0}, conn=other)
            except EmitTransactionError:
                refused = True
        off_estate_children = await _children(other, wf_schema, source_id)
    finally:
        await other.close()

    assert refused, (
        "the same-named off-estate database accepted and committed the page "
        f"({off_estate_children} child rows there)"
    )
    assert off_estate_children == 0
    assert await _children(wf_conn, wf_schema, source_id) == 0


async def test_a_pool_reconnect_reproves_instead_of_using_the_old_clusters_identity(
    _same_named_cluster_pair: tuple[str, str],
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A pool reconnect is a new identity proof, not a cached-cluster alias.

    The pool starts on A, then A's default makes only NEW sessions read-only.
    With target_session_attrs=read-write, expiring the idle pool connection
    moves its replacement to B while the existing caller on A stays writable.
    A cached A identity must not admit that caller once the pool dials B.
    """
    from taskq.migrate import apply_pending

    first_dsn, second_dsn = _same_named_cluster_pair
    database = urlsplit(first_dsn).path.removeprefix("/")
    first = await asyncpg.connect(first_dsn)
    second = await asyncpg.connect(second_dsn)
    pool: asyncpg.Pool | None = None
    caller: asyncpg.Connection | None = None
    altered = False
    try:
        await apply_pending(first, schema=wf_schema)
        await apply_pending(second, schema=wf_schema)
        await seed_actors(first, wf_schema)
        await seed_actors(second, wf_schema)
        flow_id, source_id, worker, attempt, epoch = await _claimed_source(first, wf_schema, wf_sql)
        await _copy_claimed_estate(first, second, wf_schema, flow_id, source_id)
        first_identity = await first.fetchval(
            "SELECT (pg_catalog.pg_control_system()).system_identifier"
        )
        second_identity = await second.fetchval(
            "SELECT (pg_catalog.pg_control_system()).system_identifier"
        )
        assert first_identity != second_identity

        first_parts = urlsplit(first_dsn)
        second_parts = urlsplit(second_dsn)
        pool = await asyncpg.create_pool(
            host=[first_parts.hostname, second_parts.hostname],
            port=[first_parts.port, second_parts.port],
            user=first_parts.username,
            password=first_parts.password,
            database=database,
            target_session_attrs="read-write",
            min_size=1,
            max_size=1,
        )
        caller = await asyncpg.connect(first_dsn)
        async with caller.transaction():
            await emit_batch(
                pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )

        await first.execute(
            f"ALTER DATABASE \"{database}\" SET default_transaction_read_only = 'on'"
        )
        altered = True
        await pool.expire_connections()
        async with pool.acquire() as moved:
            moved_identity = await moved.fetchval(
                "SELECT (pg_catalog.pg_control_system()).system_identifier"
            )
            assert moved_identity == second_identity

            async with caller.transaction():
                # ALTER DATABASE defaults affect new sessions only: this existing
                # caller is still a valid read-write transaction on the OLD estate.
                assert await caller.fetchval("SHOW transaction_read_only") == "off"
                with pytest.raises(EmitTransactionError, match="cluster"):
                    await emit_batch(
                        pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=_page([1], flow_id),
                        cursor={"page": 1},
                        conn=caller,
                        claim_lease=_LEASE,
                    )

        assert await _children(first, wf_schema, source_id) == 1
        assert await _children(second, wf_schema, source_id) == 0
        assert await _cursor(first, wf_schema, source_id) == {"page": 0}
        assert await _cursor(second, wf_schema, source_id) is None
    finally:
        if pool is not None:
            await pool.close()
        if caller is not None:
            await caller.close()
        if altered:
            await first.execute(f'ALTER DATABASE "{database}" RESET default_transaction_read_only')
        await first.close()
        await second.close()


async def test_a_pool_identity_privilege_failure_is_a_deterministic_refusal(
    _same_named_second_cluster: str,
) -> None:
    """The pool's identity read, not merely its connect, owns the refusal.

    A restricted runner role can connect but cannot call pg_control_system.
    The privileged caller passes its own preflight, so this reaches the pool's
    identity query directly; it must not escape as a raw infrastructure error.
    The disposable cluster lets the test revoke the function's default PUBLIC
    grant without changing another test's database.
    """
    from taskq.workflows._emit import verify_caller_transaction

    role = f"emit_identity_{new_uuid().hex[:12]}"
    password = "restricted-test-password"
    admin = await asyncpg.connect(_same_named_second_cluster)
    restricted_pool: asyncpg.Pool | None = None
    revoked = False
    try:
        await admin.execute(f"CREATE ROLE \"{role}\" LOGIN NOSUPERUSER PASSWORD '{password}'")
        administrator = await admin.fetchval("SELECT current_user")
        await admin.execute(
            f'GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO "{administrator}"'
        )
        await admin.execute("REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC")
        revoked = True
        assert not await admin.fetchval(
            "SELECT pg_catalog.has_function_privilege($1, "
            "'pg_catalog.pg_control_system()', 'EXECUTE')",
            role,
        )
        parts = urlsplit(_same_named_second_cluster)
        host = parts.netloc.rsplit("@", 1)[-1]
        restricted_dsn = urlunsplit(
            (parts.scheme, f"{role}:{password}@{host}", parts.path, parts.query, parts.fragment)
        )
        restricted_pool = await asyncpg.create_pool(restricted_dsn, min_size=0, max_size=1)
        async with admin.transaction():
            with pytest.raises(EmitTransactionError, match=r"pool.*cluster identity"):
                await verify_caller_transaction(admin, restricted_pool)
    finally:
        if restricted_pool is not None:
            await restricted_pool.close()
        if revoked:
            await admin.execute(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO PUBLIC"
            )
        await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        await admin.close()


async def test_a_closed_pool_is_not_retained_by_the_cluster_identity_cache(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A closed runner pool must not stay alive in the process-global cache."""
    import gc

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    disposable_pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=0, max_size=1)
    async with disposable_pool.acquire() as pooled:
        await pooled.fetchval("SELECT 1")
    async with wf_pool.acquire() as caller, caller.transaction():
        await emit_batch(
            disposable_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=caller,
            claim_lease=_LEASE,
        )
    pool_id = id(disposable_pool)
    await disposable_pool.close()
    del pooled
    del disposable_pool
    gc.collect()

    assert not any(
        id(value) == pool_id for value in gc.get_objects() if isinstance(value, asyncpg.Pool)
    ), "the identity cache strongly retained a closed pool"


async def test_a_custom_connector_pool_is_refused_without_an_identity_proof(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A pool whose connector TaskQ cannot prove a dial target for is
    refused deterministically — the cluster-identity proof must never fall
    back to the name-only match the same-named-cluster probe disproved."""

    async def _transparent_connector(
        *args: object, connection_class: type[asyncpg.Connection], **kwargs: object
    ) -> asyncpg.Connection:
        return await asyncpg.connect(*args, connection_class=connection_class, **kwargs)  # type: ignore[arg-type]  # Why: the pool forwards exactly these shapes.

    custom_pool = await asyncpg.create_pool(
        module_pg_schema.pg_dsn,
        min_size=1,
        max_size=1,
        connect=_transparent_connector,
    )
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    other = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with other.transaction():
            with pytest.raises(EmitTransactionError) as excinfo:
                await emit_batch(
                    custom_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=other,
                    claim_lease=_LEASE,
                )
            assert "connector" in str(excinfo.value)
    finally:
        await other.close()
        await custom_pool.close()

    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


async def test_misuse_is_refused_with_emit_transaction_error_before_any_write(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """Every misuse shape is refused deterministically with
    ``EmitTransactionError``, and nothing is written by any of them."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)

    async def _emit(conn: object) -> None:
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=conn,  # type: ignore[arg-type]  # Why: the misuse inputs are deliberately not ConnLike.
            claim_lease=_LEASE,
        )

    # a wrapper object (SQLAlchemy-shaped)
    async with wf_pool.acquire() as raw, raw.transaction():
        with pytest.raises(EmitTransactionError) as wrapper_exc:
            await _emit(_Wrapper(raw))
        assert "asyncpg" in str(wrapper_exc.value)

    # an autocommit connection (no transaction open)
    async with wf_pool.acquire() as raw:
        with pytest.raises(EmitTransactionError) as autocommit_exc:
            await _emit(raw)
        assert "transaction" in str(autocommit_exc.value)

    # Both snapshot-isolation modes are refused, not just repeatable read.
    for isolation in ("repeatable_read", "serializable"):
        async with wf_pool.acquire() as raw, raw.transaction(isolation=isolation):
            with pytest.raises(EmitTransactionError) as isolation_exc:
                await _emit(raw)
            assert "read committed" in str(isolation_exc.value)

    # a read-only transaction
    async with wf_pool.acquire() as raw, raw.transaction(readonly=True):
        with pytest.raises(EmitTransactionError) as ro_exc:
            await _emit(raw)
        assert "read-only" in str(ro_exc.value)

    # NOT misuse: an ABORTED caller transaction cannot answer the preflight, and
    # that fault must reach the caller as itself (the retry machinery owns it),
    # never dressed as the deterministic refusal above.
    async with wf_pool.acquire() as raw, raw.transaction():
        with pytest.raises(asyncpg.PostgresError):
            await raw.execute("SELECT 1 / 0")
        with pytest.raises(asyncpg.InFailedSQLTransactionError):
            await _emit(raw)

    # another database (the module's schema does not exist there: the
    # preflight refuses before any statement could discover that)
    other = await asyncpg.connect(_other_database_dsn(module_pg_schema.pg_dsn, "postgres"))
    try:
        async with other.transaction():
            with pytest.raises(EmitTransactionError) as db_exc:
                await _emit(other)
            assert "postgres" in str(db_exc.value)
    finally:
        await other.close()

    # a closed connection
    closed = await asyncpg.connect(module_pg_schema.pg_dsn)
    await closed.close()
    with pytest.raises(EmitTransactionError) as closed_exc:
        await _emit(closed)
    assert "closed" in str(closed_exc.value)

    # nothing above wrote a row
    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


async def test_a_released_pool_proxy_is_refused_as_a_deterministic_misuse(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A detached PoolConnectionProxy is not a usable caller transaction."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    released = await wf_pool.acquire()
    await wf_pool.release(released)

    with pytest.raises(EmitTransactionError):
        await emit_batch(
            wf_pool,
            wf_sql,
            flow_id=flow_id,
            source_id=source_id,
            worker_id=worker,
            attempt=attempt,
            claim_epoch=epoch,
            children=_page([0], flow_id),
            cursor={"page": 0},
            conn=released,
            claim_lease=_LEASE,
        )

    assert await _children(wf_conn, wf_schema, source_id) == 0
    assert await _cursor(wf_conn, wf_schema, source_id) is None


async def test_shadowed_preflight_functions_cannot_launder_a_wrong_database(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
) -> None:
    """A caller's search_path must not control the transaction preflight.

    Shadowing the unqualified settings/database functions must not turn a
    wrong-database connection into an apparently valid one. The refusal must
    remain EmitTransactionError before the emit takes its advisory lock or
    discovers that the workflow schema is absent.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    expected_database = urlsplit(module_pg_schema.pg_dsn).path.removeprefix("/")
    assert expected_database.isidentifier(), expected_database
    decoy = f"preflight_decoy_{new_uuid().hex[:8]}"
    other = await asyncpg.connect(_other_database_dsn(module_pg_schema.pg_dsn, "postgres"))
    try:
        await other.execute(f'CREATE SCHEMA "{decoy}"')
        await other.execute(
            f'CREATE FUNCTION "{decoy}".current_setting(text) RETURNS text '
            "LANGUAGE sql AS $$ SELECT CASE $1 "
            "WHEN 'transaction_isolation' THEN 'read committed' "
            "WHEN 'transaction_read_only' THEN 'off' END $$"
        )
        await other.execute(
            f'CREATE FUNCTION "{decoy}".current_database() RETURNS text '
            f"LANGUAGE sql AS $$ SELECT '{expected_database}' $$"
        )

        async with other.transaction():
            await other.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
            with pytest.raises(EmitTransactionError) as excinfo:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=other,
                    claim_lease=_LEASE,
                )
            assert "postgres" in str(excinfo.value)
            assert (
                await other.fetchval(
                    "SELECT count(*) FROM pg_catalog.pg_locks "
                    "WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory'"
                )
                == 0
            ), "the wrong-database refusal left an emit admission lock behind"
    finally:
        await other.execute(f'DROP SCHEMA "{decoy}" CASCADE')
        await other.close()


class _SpyPool:
    """The workflow pool with a tripwired ``acquire``.

    asyncpg's ``Pool.acquire`` is a read-only attribute, so the spy is a proxy
    that delegates everything else (the emit reads the pool's connect target).
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.touches = 0

    def acquire(self, *args: object, **kwargs: object) -> Any:
        self.touches += 1
        raise AssertionError("a caller-owned emit acquired from the workflow pool")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)


@pytest.mark.parametrize("admission_mode", ["unreserved", "reserved", "unbounded"])
async def test_caller_owned_emit_acquires_nothing_from_the_workflow_pool(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
    module_pg_schema: Any,
    admission_mode: str,
) -> None:
    """Every admission mode and the caller-owned cursor read stay off the
    workflow pool: a tripwired ``pool.acquire`` is never reached."""
    from taskq.workflows.api._ctx import build_step_context

    flow_id, source_id, worker, attempt, epoch = await _claimed_source(
        wf_conn,
        wf_schema,
        wf_sql,
        reservation_width=2 if admission_mode == "reserved" else None,
    )
    pool = _SpyPool(wf_pool)
    ctx = build_step_context(
        flow_id=flow_id,
        job_id=source_id,
        node_key="source",
        attempt=attempt,
        claim_epoch=epoch,
        pool=pool,  # type: ignore[arg-type]  # Why: the proxy delegates the pool's read surface; acquire is the tripwire under test.
        wsql=wf_sql,
        input=None,
        worker_id=worker,
        is_chain_source=True,
        lock_lease=_LEASE,
    )

    # The unbounded case also crosses the legacy identity ceiling: its schema
    # capability probe is a separate read that must still use the caller's conn.
    page = [MAP_INDEX_CEILING + 1] if admission_mode == "unbounded" else [0, 1]
    caller = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with caller.transaction():
            assert await ctx.cursor(conn=caller) == {}
            await emit_batch(
                pool,  # type: ignore[arg-type]  # Why: the proxy delegates the pool's whole read surface; its acquire is the tripwire under test.
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page(page, flow_id),
                cursor={"page": 0},
                max_in_flight=None if admission_mode == "unbounded" else 8,
                conn=caller,
                claim_lease=_LEASE,
            )
            assert await ctx.cursor(conn=caller) == {"page": 0}
    finally:
        await caller.close()

    assert pool.touches == 0, "a caller-owned cursor or emit acquired from the workflow pool"
    assert await _children(wf_conn, wf_schema, source_id) == len(page)
    assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}


# ── 7. poison under a caller-owned transaction ──────────────────────────


async def test_a_poison_page_is_refused_whole_before_any_write(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A caller-owned page that carries a poison ``map_index`` is refused
    WHOLE: the valid page-mates are not emitted either, because the caller
    owns the commit and a partial page under an unmoved cursor is exactly the
    divergence the batch rule must not ship."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    # Past BIGINT_MAX: no identity carrier domain can hold it.
    oversized = 2**63
    children = _page([0], flow_id)
    children.append(
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"app_id": oversized}},
            trace_id="app-oversized",
            map_index=oversized,
        )
    )

    async with wf_pool.acquire() as caller, caller.transaction():
        with pytest.raises(MapIndexExhaustedError) as excinfo:
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=children,
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
        assert "refused" in str(excinfo.value)
        assert str(oversized) in str(excinfo.value)
        # The caller's transaction is untouched and still usable.
        await caller.fetchval("SELECT 1")

    assert await _children(wf_conn, wf_schema, source_id) == 0, (
        "a poison page emitted its valid mates under a caller-owned transaction"
    )
    assert await _cursor(wf_conn, wf_schema, source_id) is None


# ── 8. the real body path (the wiring proof) ────────────────────────────


#: The body's own application pool and schema (a workflow body owns its
#: application connections; the runner hands it the workflow's context only).
class _BodyApp:
    pool: asyncpg.Pool | None = None
    schema: str = ""
    claim_lease_remaining_s: float | None = None


_BODY_APP = _BodyApp()


class _Ok(enum.Enum):
    OK = "ok"


async def _leaf(ctx: StepContext, item: object) -> _Ok:
    del ctx, item
    return _Ok.OK


def _leaf_chain(tag: str) -> Chain:
    return Chain(
        name=f"caller-tx-{tag}-{new_uuid().hex[:8]}",
        start="leaf",
        steps={"leaf": Step(body=_leaf, outcomes=_Ok, route=Route({_Ok.OK: DONE}))},
    )


async def _caller_tx_body(ctx: StepContext) -> None:
    """The durable-importer shape: application write + emitted pages in ONE
    caller-owned transaction, resuming from the cursor it already wrote."""
    assert _BODY_APP.pool is not None
    chain = _leaf_chain("body")
    async with _BODY_APP.pool.acquire() as conn, conn.transaction():
        _BODY_APP.claim_lease_remaining_s = float(
            await conn.fetchval(
                f"SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
                f'FROM "{_BODY_APP.schema}".jobs WHERE id = $1',
                ctx.job_id,
            )
        )
        await _stage(conn, _BODY_APP.schema, f"staged-{ctx.flow_id}")
        seen = await ctx.cursor(conn=conn)
        start = int(seen.get("page", -1)) + 1
        for page in range(start, start + 2):
            await ctx.emit_batch(
                [
                    chain_start(
                        chain,
                        {"item": page},
                        map_index=page,
                        trace_id=f"body-{ctx.flow_id}-{page}",
                    )
                ],
                cursor={"page": page},
                conn=conn,
            )
        assert await ctx.cursor(conn=conn) == {"page": start + 1}


async def test_chain_source_body_emits_inside_a_caller_owned_transaction(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """A real ``chain_source`` body reaches ``ctx.emit_batch(conn=…)`` through
    the runner: the application row and both pages commit together, and the
    source's checkpoint is the last committed page."""
    _BODY_APP.pool = wf_pool
    _BODY_APP.schema = wf_schema
    suffix = new_uuid().hex[:10]
    app = WorkflowApp()

    @app.workflow(f"caller_tx_body_{suffix}")
    def wf() -> Promise[object]:
        return build(chain_source(_leaf_chain("outer"), _caller_tx_body, key="src"))

    runner = FlowRunner(app.get(f"caller_tx_body_{suffix}"), wf_pool, wf_schema, lock_lease=_LEASE)
    try:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, max_ticks=50) == "terminal"
        observed_lease = _BODY_APP.claim_lease_remaining_s
        assert observed_lease is not None and 0 < observed_lease <= _LEASE.total_seconds(), (
            "the direct claim did not use the runner's real configured lease: "
            f"observed {observed_lease}s with lock_lease={_LEASE.total_seconds()}s"
        )
    finally:
        await runner.aclose()
        _BODY_APP.pool = None
        _BODY_APP.schema = ""
        _BODY_APP.claim_lease_remaining_s = None

    source = await wf_conn.fetchrow(
        f'SELECT id, status::text AS status, metadata FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'src'",
        flow_id,
    )
    assert source is not None and source["status"] == "succeeded", dict(source or {})
    metadata = (
        json.loads(source["metadata"])
        if isinstance(source["metadata"], str)
        else source["metadata"]
    )
    assert metadata[EMIT_CURSOR_KEY] == {"page": 1}, metadata
    emitted = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1', source["id"]
    )
    assert int(emitted) == 2, f"the body's two pages did not land: {emitted}"
    assert await _stage_names(wf_conn, wf_schema) == [f"staged-{flow_id}"]


async def test_a_runner_without_a_claim_lease_refuses_the_caller_owned_emit(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """No inert default: a runner that was never given a claim lease cannot
    re-stamp the source's lease, so the node fails loudly (deterministically,
    on its first attempt) instead of shipping a page under a lapsed lease."""
    _BODY_APP.pool = wf_pool
    _BODY_APP.schema = wf_schema
    suffix = new_uuid().hex[:10]
    app = WorkflowApp()

    @app.workflow(f"caller_tx_no_lease_{suffix}")
    def wf() -> Promise[object]:
        return build(chain_source(_leaf_chain("outer"), _caller_tx_body, key="src"))

    runner = FlowRunner(app.get(f"caller_tx_no_lease_{suffix}"), wf_pool, wf_schema)
    try:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id, max_ticks=50) == "terminal"
    finally:
        await runner.aclose()
        _BODY_APP.pool = None
        _BODY_APP.schema = ""
        _BODY_APP.claim_lease_remaining_s = None

    node = await wf_conn.fetchrow(
        f'SELECT status::text AS status, attempt, error_class, error_message FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'src'",
        flow_id,
    )
    assert node is not None
    assert (node["status"], node["attempt"], node["error_class"]) == (
        "failed",
        1,
        "EmitTransactionError",
    ), dict(node)
    assert "lock_lease" in (node["error_message"] or ""), dict(node)
    # The caller's own write never landed either: the body's transaction
    # rolled back with the refusal.
    assert await _stage_names(wf_conn, wf_schema) == []

# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""Client-facing observables of the atomic batch path.

Six observables of ``JobsClient.enqueue_batch`` / ``enqueue_batch_streaming``
on the single-transaction arm (``Backend.enqueue_batch_atomic``,
src/taskq/backend/_batch_sql.py::enqueue_batch_atomic) that no other test
drives end-to-end through the CLIENT:

1. **Duplicate batch_id rolls back the whole second call.** The backend-
   level rollback pin (tests/test_batch_pg.py::
   TestPostgresEnqueueBatchAtomicRollback) fails the transaction via a
   raising GENERATOR mid-stream; the duplicate-batch_id failure is a
   different mid-transaction failure point - the finalizer INSERT and (in
   the streaming shape) the member chunks succeed, then ``create_batch``
   hits the ``batches`` primary key - and it is the failure a real caller
   produces by retrying a batch_id. The client docstring promises "If any
   insert fails, no rows are committed"; this pins that the promise holds
   for the LATE failure too, not just mid-stream ones.

2. **A capped FINALIZER actor refuses the whole atomic batch.** The
   atomic chunk arm pins ``refuse_whole_batch_on_cap=True``
   (src/taskq/backend/_batch_sql.py::_enqueue_atomic_chunk).
   Unpinned anywhere: the observable is a PLAIN
   :class:`~taskq.exceptions.MaxPendingExceededError` (all-or-nothing,
   matching the client docstring) with zero member rows committed - not
   :class:`~taskq.exceptions.BatchMaxPendingExceededError` (the
   partition error whose contract assumes "part of the batch is already
   stored", which would be a lie inside one transaction). A sized batch
   refuses before any member insert; a streaming batch has already
   inserted its member prefix, so that arm pins the rollback.

3. **A finalizer idempotency collision records the EXISTING row's id.**
   The atomic wrapper inserts the finalizer before creating the
   batch row so the returned row's id can be used for
   ``finalizer_job_id`` (an idempotency collision may return a different
   id than ``finalizer_args.id``). The happy-path finalizer stamping is
   pinned in-memory
   (tests/test_batch_enqueue.py::test_finalizer_job_id_on_batch_row);
   the collision arm - batch row must name the collided row, the
   finalizer handle must report ``was_existing=True``, and the collided
   row must not be retro-stamped with ``batch_id`` metadata - is not.

4. **A streaming batch keeps its late ``create_batch``.** A sized batch
   writes its row first; a streaming one cannot, because its final size
   is unknown until the iterable drains. The discriminator is error
   identity: a duplicate ``batch_id`` plus a member actor already at its
   cap reports the member refusal when the members run first.

5. **A streaming capped finalizer rolls back the member prefix.** The
   members were written before the finalizer's cap check, so this is the
   post-insert rollback the sized order cannot reach.

6. **A caller-connection managed batch runs the same unit as a nested
   SAVEPOINT.** A cap refusal rolls back only this call's rows, raises
   plain ``MaxPendingExceededError``, leaves no orphan finalizer/batch
   row, and leaves the caller's outer transaction usable and committable -
   the parity the unified client arm promises.

All six are expected GREEN (documented behavior); any RED here is a
real defect in the atomic arm. PG tier because each observable turns on
real SQL semantics - one transaction's rollback, ON CONFLICT idempotency
dedup, and the cap admission count. Every wait is bounded.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from pydantic import BaseModel

from taskq import actor
from taskq._ids import new_base62, new_uuid
from taskq.backend.postgres import PostgresBackend
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._jobs import JobsClient
from taskq.exceptions import (
    BatchIdExistsError,
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
)
from taskq.testing.fixtures import (
    _open_pg_backend,  # pyright: ignore[reportPrivateUsage]  # Why: deliberate test seam - the canonical drop+apply_pending+pools+backend sequence under a caller-chosen schema; no public equivalent.
)
from taskq.worker.deps import WorkerDeps

pytestmark = pytest.mark.integration

_CALL_BOUND = 20.0
"""Bound on every client call: far above any healthy statement on the
test container, low enough that a wedged call fails the test by name."""


class _Payload(BaseModel):
    value: int = 0


@actor(name="rt_cs_plain_member")
async def _plain_member(_payload: _Payload) -> None:
    """Uncapped member/finalizer stand-in."""


@actor(name="rt_cs_capped_finalizer", max_pending=1)
async def _capped_finalizer(_payload: _Payload) -> None:
    """Finalizer actor whose max_pending=1 cap is one job deep."""


@actor(name="atomic_capped_member", max_pending=1)
async def _capped_member(_payload: _Payload) -> None:
    """Member actor whose max_pending=1 cap is one job deep, so a member
    chunk refuses admission as soon as the budget is spent."""


@dataclass
class _TcsApp:
    deps: WorkerDeps
    backend: PostgresBackend
    client: JobsClient
    schema: str

    async def count_jobs_with_batch(self, conn: asyncpg.Connection, batch_id: UUID) -> int:
        return await self._count_jobs(conn, {"batch_id": str(batch_id)})

    async def _count_jobs(self, conn: asyncpg.Connection, containment: dict[str, str]) -> int:
        value: int = await conn.fetchval(
            f'SELECT count(*) FROM "{self.schema}".jobs WHERE metadata @> $1::jsonb',
            json.dumps(containment),
        )
        return value

    async def count_actor_jobs(self, conn: asyncpg.Connection, actor_name: str) -> int:
        value: int = await conn.fetchval(
            f'SELECT count(*) FROM "{self.schema}".jobs WHERE actor = $1', actor_name
        )
        return value


@pytest_asyncio.fixture
async def tcs_app(pg_dsn: str) -> AsyncIterator[_TcsApp]:
    """A JobsClient on a PostgresBackend over a fresh random ``tcs_``
    schema (drop CASCADE + apply_pending happen inside _open_pg_backend,
    the same sequence the jobs_app fixture uses)."""
    schema = f"tcs_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema_name=schema)
    try:
        yield _TcsApp(deps=deps, backend=backend, client=JobsClient(backend), schema=schema)
    finally:
        await stack.aclose()
        with contextlib.suppress(Exception):
            conn = await asyncpg.connect(pg_dsn)
            try:
                await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            finally:
                await conn.close()


def _member(payload_value: int = 0, **kwargs: Any) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_plain_member, payload=_Payload(value=payload_value), **kwargs)


async def test_duplicate_batch_id_rolls_back_the_whole_second_call(tcs_app: _TcsApp) -> None:
    """PIN: retrying a caller-chosen batch_id raises BatchIdExistsError and
    commits NOTHING from the second call - not the member rows, not the
    finalizer inserted ahead of the batch row.

    The client docstring promises 'the entire operation (batch row + all
    child jobs + finalizer) is inserted in a single transaction ... If any
    insert fails, no rows are committed.' The duplicate-batch_id failure
    fires at ``create_batch`` - after this sized batch already wrote its
    finalizer (``_create_atomic_batch_row`` in
    src/taskq/backend/_batch_sql.py) - so this is the arm where a rollback
    bug would strand an orphaned finalizer or member set under a foreign
    batch id."""
    app = tcs_app
    batch_id = new_uuid()

    first = await asyncio.wait_for(
        app.client.enqueue_batch(
            [_member(1)],
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(2),
        ),
        timeout=_CALL_BOUND,
    )
    assert first.size == 1

    with pytest.raises(BatchIdExistsError):
        await asyncio.wait_for(
            app.client.enqueue_batch(
                [_member(2), _member(3)],
                batch_id=batch_id,
                failure_policy=AbortBatchAfter(2),
                finalizer=_member(4),
            ),
            timeout=_CALL_BOUND,
        )

    async with app.deps.worker_pool.acquire() as conn:
        batch_members = await app._count_jobs(conn, {"batch_id": str(batch_id)})
        plain_jobs = await app.count_actor_jobs(conn, "rt_cs_plain_member")

    assert batch_members == 1, (
        f"CONTRACT: a duplicate batch_id must leave the batch exactly as the "
        f"first call wrote it (1 member); found {batch_members} member rows - "
        f"the second call's members survived the BatchIdExistsError rollback"
    )
    assert plain_jobs == 1, (
        f"CONTRACT: the rolled-back call must leave no finalizer row either - "
        f"on a sized atomic batch the finalizer is written before create_batch, "
        f"so the BatchIdExistsError rollback must discard it; found {plain_jobs} "
        f"jobs for the actor, expected 1 (the first call's member only)"
    )

    batch_row = await asyncio.wait_for(app.backend.get_batch(batch_id), timeout=_CALL_BOUND)
    assert batch_row is not None and batch_row.expected_size == 1, (
        "the pre-existing batches row must be untouched by the failed retry"
    )


async def test_capped_finalizer_actor_refuses_the_whole_atomic_batch(tcs_app: _TcsApp) -> None:
    """PIN: when the FINALIZER actor is over its max_pending cap, the atomic
    path refuses the whole call - plain MaxPendingExceededError, zero
    member rows, no batch row - never the partition error
    (BatchMaxPendingExceededError) whose contract says 'part of the
    batch is already stored'.

    A sized batch writes the finalizer before the members
    (``[*members, finalizer]`` on the way out), so this arm refuses
    before any row is inserted; the streaming sibling covers post-insert
    rollback."""
    app = tcs_app

    # Fill the capped finalizer actor's max_pending=1 budget.
    await asyncio.wait_for(
        app.client.enqueue(_capped_finalizer, _Payload()),
        timeout=_CALL_BOUND,
    )
    batch_id = new_uuid()

    with pytest.raises(MaxPendingExceededError) as excinfo:
        await asyncio.wait_for(
            app.client.enqueue_batch(
                [_member(1), _member(2)],
                batch_id=batch_id,
                failure_policy=AbortBatchAfter(2),
                finalizer=EnqueueItem(actor_ref=_capped_finalizer, payload=_Payload(), metadata={}),
            ),
            timeout=_CALL_BOUND,
        )
    assert not isinstance(excinfo.value, BatchMaxPendingExceededError), (
        "the atomic path must raise the PLAIN MaxPendingExceededError "
        f"(all-or-nothing refusal), got {type(excinfo.value).__name__} - the "
        "partition error promises admitted rows are already stored, which is "
        "false inside one transaction"
    )

    async with app.deps.worker_pool.acquire() as conn:
        plain_jobs = await app.count_actor_jobs(conn, "rt_cs_plain_member")
        capped_jobs = await app.count_actor_jobs(conn, "rt_cs_capped_finalizer")

    assert plain_jobs == 0, (
        f"CONTRACT: the finalizer's cap refusal must abort the members too; "
        f"found {plain_jobs} member rows after the refusal - the atomic path "
        f"leaked a partially-admitted batch."
    )
    assert capped_jobs == 1, (
        f"the capped actor must hold exactly its one occupying job; found "
        f"{capped_jobs} - the refused finalizer must not have written"
    )

    batch_row = await asyncio.wait_for(app.backend.get_batch(batch_id), timeout=_CALL_BOUND)
    assert batch_row is None, "no batches row may survive the refused atomic call"


async def test_streaming_capped_finalizer_rolls_back_the_member_prefix(
    tcs_app: _TcsApp,
) -> None:
    """PIN: a STREAMING batch (``expected_size=0``) writes its members before
    the finalizer, because the final size is unknown until the iterable is
    drained. So when the capped finalizer refuses, member chunks have
    already inserted - and only the transaction rollback removes them
    together with the never-created batch row.

    This is the post-insert rollback arm the sized order cannot reach: it
    fails if the atomic wrapper lets a member prefix survive a late
    finalizer refusal, or if it creates the batch row first.

    That the members really are written before this refusal (rather than
    merely rolled back) is the sibling
    ``test_streaming_batch_writes_members_before_the_batch_row`` pin.
    """
    app = tcs_app
    # Fill the capped finalizer actor's max_pending=1 budget, so its chunk
    # refuses after the members have been inserted.
    await asyncio.wait_for(
        app.client.enqueue(_capped_finalizer, _Payload()),
        timeout=_CALL_BOUND,
    )
    batch_id = new_uuid()

    def _stream() -> Iterator[EnqueueItem[None]]:
        # Four members against chunk_size=2: chunks complete before the
        # finalizer's cap check runs.
        for value in range(4):
            yield _member(value)

    with pytest.raises(MaxPendingExceededError) as excinfo:
        await asyncio.wait_for(
            app.client.enqueue_batch_streaming(
                _stream(),
                batch_id=batch_id,
                finalizer=EnqueueItem(actor_ref=_capped_finalizer, payload=_Payload()),
                chunk_size=2,
            ),
            timeout=_CALL_BOUND,
        )
    assert not isinstance(excinfo.value, BatchMaxPendingExceededError)

    async with app.deps.worker_pool.acquire() as conn:
        plain_jobs = await app.count_actor_jobs(conn, "rt_cs_plain_member")
        capped_jobs = await app.count_actor_jobs(conn, "rt_cs_capped_finalizer")

    assert plain_jobs == 0, (
        f"CONTRACT: the streamed member chunks were inserted before the "
        f"finalizer's cap refusal; only the transaction rollback can remove "
        f"them. Found {plain_jobs} member rows after the refusal."
    )
    assert capped_jobs == 1, (
        f"the capped actor must hold exactly its one occupying job; found "
        f"{capped_jobs} - the refused finalizer must not have written"
    )
    assert await asyncio.wait_for(app.backend.get_batch(batch_id), timeout=_CALL_BOUND) is None, (
        "no batches row may survive the refused streaming atomic call"
    )


async def test_streaming_batch_writes_members_before_the_batch_row(tcs_app: _TcsApp) -> None:
    """PIN: the streaming arm keeps its late ``create_batch``.

    A streaming batch's final size is unknown until the iterable drains, so
    the member chunks must run first and the batch row last - the sized
    order (row first) is exactly what a streaming batch must not do. The
    discriminator is error identity: with a duplicate ``batch_id`` AND a
    member actor already at its cap, members-first reports the member
    chunk's ``MaxPendingExceededError`` while row-first would report
    ``BatchIdExistsError``.
    """
    app = tcs_app
    existing_batch_id = new_uuid()
    await asyncio.wait_for(
        app.client.enqueue_batch(
            [_member(1)],
            batch_id=existing_batch_id,
            failure_policy=AbortBatchAfter(2),
        ),
        timeout=_CALL_BOUND,
    )
    # Fill the member actor's max_pending=1 budget so its chunk refuses.
    await asyncio.wait_for(
        app.client.enqueue(_capped_member, _Payload()),
        timeout=_CALL_BOUND,
    )

    def _stream() -> Iterator[EnqueueItem[None]]:
        for value in range(2):
            yield EnqueueItem(actor_ref=_capped_member, payload=_Payload(value=value))

    with pytest.raises(MaxPendingExceededError):
        await asyncio.wait_for(
            app.client.enqueue_batch_streaming(
                _stream(),
                batch_id=existing_batch_id,
                failure_policy=AbortBatchAfter(2),
            ),
            timeout=_CALL_BOUND,
        )

    async with app.deps.worker_pool.acquire() as conn:
        capped_jobs = await app.count_actor_jobs(conn, "atomic_capped_member")

    assert capped_jobs == 1, (
        f"the pre-existing capped job must be the only one of its actor; found "
        f"{capped_jobs} - the refused members must not have written"
    )
    batch_row = await asyncio.wait_for(
        app.backend.get_batch(existing_batch_id), timeout=_CALL_BOUND
    )
    assert batch_row is not None and batch_row.expected_size == 1, (
        "CONTRACT: the streaming arm must not touch a pre-existing batch row "
        "before its members are admitted; a consumed duplicate batch_id here "
        "means create_batch ran first"
    )


async def test_finalizer_idempotency_collision_records_the_existing_row(tcs_app: _TcsApp) -> None:
    """PIN: a finalizer whose idempotency_key collides with an existing
    job dedups onto that row - the batch row's finalizer_job_id names the
    EXISTING row (not the never-inserted args id), the finalizer handle
    reports was_existing=True, and the existing row is not retro-stamped
    with batch_id metadata.

    The atomic wrapper writes the finalizer before the batch row
    (``_create_atomic_batch_row`` in src/taskq/backend/_batch_sql.py)
    precisely so the collided id can be recorded; this drives that arm
    through the client, which no other test does (the in-memory pins
    cover the no-collision happy path only)."""
    app = tcs_app
    fin_key = "client-atomic-finalizer-key"

    existing = await asyncio.wait_for(
        app.client.enqueue(_plain_member, _Payload(value=7), idempotency_key=fin_key),
        timeout=_CALL_BOUND,
    )
    assert existing.was_existing is False

    handle = await asyncio.wait_for(
        app.client.enqueue_batch(
            [_member(1)],
            finalizer=EnqueueItem(
                actor_ref=_plain_member, payload=_Payload(value=8), idempotency_key=fin_key
            ),
        ),
        timeout=_CALL_BOUND,
    )

    fin = handle.finalizer_handle
    assert fin is not None, "finalizer-only enqueue_batch must return a finalizer handle"
    assert fin.was_existing is True, (
        "CONTRACT: a finalizer deduping onto an existing idempotency_key must "
        "report was_existing=True - a False here means the handle was paired "
        "against the never-inserted args id"
    )
    assert fin.job_id == existing.job_id, (
        f"CONTRACT: the finalizer handle must carry the EXISTING row's id "
        f"{existing.job_id}, got {fin.job_id} - the atomic wrapper writes the "
        f"finalizer before the batch row precisely so the collided id can be "
        f"recorded"
    )

    batch_row = await asyncio.wait_for(app.backend.get_batch(handle.batch_id), timeout=_CALL_BOUND)
    assert batch_row is not None
    assert batch_row.finalizer_job_id == existing.job_id, (
        f"CONTRACT: the batches row's finalizer_job_id must name the "
        f"existing collided row {existing.job_id}, got "
        f"{batch_row.finalizer_job_id} - wait_for_batch's auto-exclusion "
        f"keys off this column, so a wrong id makes the finalizer count "
        f"itself as a child (the deadlock the unstamped design prevents)"
    )

    existing_row = await asyncio.wait_for(app.backend.get(existing.job_id), timeout=_CALL_BOUND)
    assert existing_row is not None
    assert existing_row.metadata.get("batch_id") is None, (
        "CONTRACT: the collided existing row must NOT be retro-stamped with "
        "batch_id metadata - stamping it would make wait_for_batch count the "
        "finalizer as its own child"
    )


async def test_caller_connection_managed_batch_cap_refusal_rolls_back_savepoint(
    tcs_app: _TcsApp,
) -> None:
    """PIN: a caller-connection managed batch runs the atomic unit inside a
    SAVEPOINT of the caller's transaction.

    A cap refusal rolls back only this call's rows: it raises plain
    ``MaxPendingExceededError`` (never the partial-admission partition
    error), leaves zero orphan finalizer or batch rows, and leaves the
    caller's outer transaction usable and committable. Before unification the
    client wrote the finalizer and batch row as separate statements on the
    caller's connection, so this refusal stranded both.
    """
    app = tcs_app
    batch_id = new_uuid()

    async with app.deps.worker_pool.acquire() as conn, conn.transaction():
        # Fill the capped member actor's max_pending=1 budget inside the
        # caller's transaction, so the batch below refuses.
        await asyncio.wait_for(
            app.client.enqueue(_capped_member, _Payload(), connection=conn),
            timeout=_CALL_BOUND,
        )

        with pytest.raises(MaxPendingExceededError) as excinfo:
            await asyncio.wait_for(
                app.client.enqueue_batch(
                    [
                        EnqueueItem(actor_ref=_capped_member, payload=_Payload(value=1)),
                        EnqueueItem(actor_ref=_capped_member, payload=_Payload(value=2)),
                    ],
                    batch_id=batch_id,
                    connection=conn,
                    failure_policy=AbortBatchAfter(2),
                    finalizer=_member(3),
                ),
                timeout=_CALL_BOUND,
            )
        assert not isinstance(excinfo.value, BatchMaxPendingExceededError), (
            "the caller-connection managed batch must raise the PLAIN "
            "MaxPendingExceededError (all-or-nothing refusal), got "
            f"{type(excinfo.value).__name__}"
        )

        # Inside the outer transaction, after the savepoint rollback:
        # the refused unit left nothing, and the caller connection is
        # still usable for the next write.
        assert await app._count_jobs(conn, {"batch_id": str(batch_id)}) == 0, (
            "CONTRACT: the refused managed batch must leave no orphan "
            "finalizer (the batch_id count includes only members, so the "
            "finalizer check below covers the unstamped row)"
        )
        assert await app.count_actor_jobs(conn, "rt_cs_plain_member") == 0, (
            "CONTRACT: the refused managed batch must leave no orphan finalizer"
        )
        assert await app.count_actor_jobs(conn, "atomic_capped_member") == 1, (
            "the capped actor must hold exactly its one occupying job"
        )
        await asyncio.wait_for(
            app.client.enqueue(_plain_member, _Payload(value=9), connection=conn),
            timeout=_CALL_BOUND,
        )
    # The outer transaction commits here; the post-refusal write rides it.

    assert await asyncio.wait_for(app.backend.get_batch(batch_id), timeout=_CALL_BOUND) is None, (
        "no batches row may survive the refused savepoint"
    )
    async with app.deps.worker_pool.acquire() as conn:
        assert await app.count_actor_jobs(conn, "rt_cs_plain_member") == 1, (
            "the post-refusal write must have committed with the outer transaction"
        )
        assert await app.count_actor_jobs(conn, "atomic_capped_member") == 1

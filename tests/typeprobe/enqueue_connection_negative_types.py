"""Static type checks for ``connection=`` on the public enqueue doors.

Run:  uv run --isolated --locked --offline --group typeprobe python tests/typeprobe/_gate.py

``JobsClient.enqueue``, ``TaskQ.enqueue``, ``SubJobEnqueuer.enqueue`` and
``SubJobEnqueuer.enqueue_batch`` accept a keyword-only
``connection: ConnLike | None = None`` parameter (an ``asyncpg.Connection``
or a pool-acquired ``asyncpg.pool.PoolConnectionProxy``) while preserving
the actor's generic result type (``JobHandle[R]`` or ``BatchHandle[R]``).
Passing a valid connection, proxy, or ``None`` checks cleanly; passing a
non-connection
value or supplying ``connection`` positionally must fail on both Pyright
and ``ty``.
"""

from __future__ import annotations

from typing import assert_type

import asyncpg
import asyncpg.pool
from pydantic import BaseModel

from taskq import BatchHandle, JobHandle, JobsClient, SubJobEnqueuer, TaskQ, actor
from taskq.batch import EnqueueItem


class Payload(BaseModel):
    value: int = 0


class ResultA(BaseModel):
    a: int = 0


@actor(name="enqueue_connection_typed_actor")
async def produce_a(payload: Payload) -> ResultA:
    return ResultA(a=payload.value)


# ── Valid usage ──────────────────────────────────────────────────────────


async def jobs_client_enqueue_with_connection_preserves_handle_type(
    client: JobsClient,
    conn: asyncpg.Connection,
    proxy: asyncpg.pool.PoolConnectionProxy[asyncpg.Record],
) -> None:
    """``JobsClient.enqueue`` preserves ``JobHandle[ResultA]`` for ``conn``, ``PoolConnectionProxy``, and ``None``."""
    with_conn = await client.enqueue(produce_a, Payload(), connection=conn)
    assert_type(with_conn, JobHandle[ResultA])

    with_proxy = await client.enqueue(produce_a, Payload(), connection=proxy)
    assert_type(with_proxy, JobHandle[ResultA])

    with_none = await client.enqueue(produce_a, Payload(), connection=None)
    assert_type(with_none, JobHandle[ResultA])


async def jobs_client_enqueue_accepts_acquire_timeout(
    client: JobsClient,
) -> None:
    """A finite positive checkout bound preserves ``JobHandle[ResultA]``."""
    with_timeout = await client.enqueue(produce_a, Payload(), acquire_timeout=1.5)
    assert_type(with_timeout, JobHandle[ResultA])


async def taskq_enqueue_accepts_acquire_timeout(client: TaskQ) -> None:
    """``TaskQ.enqueue`` accepts ``acquire_timeout`` and preserves the handle type."""
    with_timeout = await client.enqueue(produce_a, Payload(), acquire_timeout=1.5)
    assert_type(with_timeout, JobHandle[ResultA])


async def taskq_enqueue_with_connection_preserves_handle_type(
    client: TaskQ,
    conn: asyncpg.Connection,
    proxy: asyncpg.pool.PoolConnectionProxy[asyncpg.Record],
) -> None:
    """``TaskQ.enqueue`` preserves ``JobHandle[ResultA]`` for ``conn``, ``PoolConnectionProxy``, ``None``, and ``allow_unregistered``."""
    with_conn = await client.enqueue(
        produce_a,
        Payload(),
        allow_unregistered=True,
        connection=conn,
    )
    assert_type(with_conn, JobHandle[ResultA])

    with_proxy = await client.enqueue(produce_a, Payload(), connection=proxy)
    assert_type(with_proxy, JobHandle[ResultA])

    with_none = await client.enqueue(produce_a, Payload(), connection=None)
    assert_type(with_none, JobHandle[ResultA])


async def sub_job_enqueuer_doors_accept_pool_connection_proxy(
    enqueuer: SubJobEnqueuer,
    conn: asyncpg.Connection,
    proxy: asyncpg.pool.PoolConnectionProxy[asyncpg.Record],
) -> None:
    """``SubJobEnqueuer.enqueue`` preserves ``JobHandle[ResultA]`` and
    ``SubJobEnqueuer.enqueue_batch`` a ``BatchHandle[ResultA]`` for
    ``asyncpg.Connection``, ``PoolConnectionProxy``, and ``None``."""
    with_conn = await enqueuer.enqueue(produce_a, Payload(), connection=conn)
    assert_type(with_conn, JobHandle[ResultA])

    with_proxy = await enqueuer.enqueue(produce_a, Payload(), connection=proxy)
    assert_type(with_proxy, JobHandle[ResultA])

    with_none = await enqueuer.enqueue(produce_a, Payload(), connection=None)
    assert_type(with_none, JobHandle[ResultA])

    # Annotated items give both checkers the ``EnqueueItem[ResultA]`` that
    # solves ``enqueue_batch``'s result parameter; a bare literal leaves
    # ``ty`` with an unsolved type parameter.
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    batch_via_conn = await enqueuer.enqueue_batch(items, connection=conn)
    assert_type(batch_via_conn, BatchHandle[ResultA])

    batch_via_proxy = await enqueuer.enqueue_batch(items, connection=proxy)
    assert_type(batch_via_proxy, BatchHandle[ResultA])


async def batch_doors_accept_pool_connection_proxy(
    client: JobsClient,
    taskq: TaskQ,
    proxy: asyncpg.pool.PoolConnectionProxy[asyncpg.Record],
) -> None:
    """Every public batch facade accepts the proxy returned by ``pool.acquire()``.

    The result annotations remain intact alongside the widened connection
    parameter: batch handles keep their item result type and COPY keeps its
    inserted-row count.
    """
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]

    batch = await client.enqueue_batch(items, connection=proxy)
    assert_type(batch, BatchHandle[ResultA])
    streamed = await client.enqueue_batch_streaming(items, connection=proxy)
    assert_type(streamed, BatchHandle[ResultA])
    copied = await client.enqueue_batch_fast(items, connection=proxy)
    assert_type(copied, int)

    taskq_batch = await taskq.enqueue_batch(items, connection=proxy)
    assert_type(taskq_batch, BatchHandle[ResultA])
    taskq_streamed = await taskq.enqueue_batch_streaming(items, connection=proxy)
    assert_type(taskq_streamed, BatchHandle[ResultA])
    taskq_copied = await taskq.enqueue_batch_fast(items, connection=proxy)
    assert_type(taskq_copied, int)


# ── Invalid usage ────────────────────────────────────────────────────────


async def jobs_client_enqueue_rejects_invalid_connection_arguments(
    client: JobsClient,
    conn: asyncpg.Connection,
) -> None:
    """``JobsClient.enqueue`` rejects non-connection values and positional passing."""
    await client.enqueue(
        produce_a,
        Payload(),
        connection="bad",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): str is not ConnLike | None

    await client.enqueue(
        produce_a,
        Payload(),
        connection=123,
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): int is not ConnLike | None

    await client.enqueue(
        produce_a,
        Payload(),
        conn,
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): connection is keyword-only


async def jobs_client_and_taskq_reject_invalid_acquire_timeout(
    client: JobsClient,
    taskq: TaskQ,
) -> None:
    """``acquire_timeout`` must be numeric at the typed boundary."""
    await client.enqueue(
        produce_a,
        Payload(),
        acquire_timeout="slow",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): str is not float | None

    await taskq.enqueue(
        produce_a,
        Payload(),
        acquire_timeout="slow",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): str is not float | None


async def taskq_enqueue_rejects_invalid_connection_arguments(
    client: TaskQ,
    conn: asyncpg.Connection,
) -> None:
    """``TaskQ.enqueue`` rejects non-connection values and positional passing."""
    await client.enqueue(
        produce_a,
        Payload(),
        connection="bad",
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): str is not ConnLike | None

    await client.enqueue(
        produce_a,
        Payload(),
        connection=123,
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): int is not ConnLike | None

    await client.enqueue(
        produce_a,
        Payload(),
        conn,
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): connection is keyword-only

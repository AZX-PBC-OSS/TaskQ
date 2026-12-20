"""Workloads for the partition fairness and actor operations system scenarios.

The workers spawned by ``test_partition_fairness.py`` and
``test_actor_operations.py`` import this module through
``_partition_ops_entry.py``: the registry the worker serves and the registry
the test process enqueues against are the same objects, so actor names,
payload models, and the boot-synced declarations cannot drift.

Every workload is deterministic. Gate waits are driven by rows in the
scenario's ``ops_gates`` table (set by the test), failure decisions by rows in
``ops_decisions``, and every body records its run in the tier's ``sys_effects``
table so the system invariants reconcile it against the attempt ledger. The
support tables are created by :func:`reset_support_tables` before each
scenario and are never part of the shipped migrations.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import os
from datetime import timedelta
from typing import Any

import asyncpg
from pydantic import BaseModel, Field

from taskq import ActorRef, JobContext, RetryPolicy, actor, cron

PARTITION_QUEUE = "partition_fairness"
DEFAULTS_QUEUE = "actor_defaults"
CRON_QUEUE = "actor_defaults_cron"
DLQ_QUEUE = "dlq_operations"
EVENT_QUEUE = "event_churn"

_FAST_RETRY = RetryPolicy(
    kind="transient",
    max_attempts=5,
    base=timedelta(seconds=1),
    jitter=0.0,
)

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class PartitionJobPayload(BaseModel):
    """A gated job that can also record a keyed idempotent side effect."""

    gate: str | None = None
    effect_key: str | None = None


class ActorDefaultsProducerPayload(BaseModel):
    marker: str = "producer"


class ActorDefaultsParentPayload(BaseModel):
    child_tags: list[str] = Field(default_factory=list)


class ActorDefaultsChildPayload(BaseModel):
    marker: str = "child"


class ActorDefaultsCronPayload(BaseModel):
    source: str = "cron"


class DlqOperationPayload(BaseModel):
    decision_key: str


class EventChurnPayload(BaseModel):
    gate: str | None = None


_SUPPORT_TABLES_SQL = """
DROP TABLE IF EXISTS "{schema}".ops_gates;
CREATE TABLE "{schema}".ops_gates (
    gate_id  TEXT PRIMARY KEY,
    released BOOLEAN NOT NULL DEFAULT FALSE
);
DROP TABLE IF EXISTS "{schema}".ops_idempotent_effects;
CREATE TABLE "{schema}".ops_idempotent_effects (
    effect_key TEXT PRIMARY KEY,
    job_id     UUID NOT NULL
);
DROP TABLE IF EXISTS "{schema}".ops_decisions;
CREATE TABLE "{schema}".ops_decisions (
    decision_key TEXT PRIMARY KEY,
    should_fail  BOOLEAN NOT NULL
);
"""


async def reset_support_tables(conn: asyncpg.Connection, schema: str) -> None:
    """Recreate the scenario-owned support tables on a clean schema."""
    await conn.execute(_SUPPORT_TABLES_SQL.format(schema=schema))


async def _connect() -> asyncpg.Connection:
    return await asyncpg.connect(os.environ["TASKQ_PG_DSN"])


async def _record(
    conn: asyncpg.Connection,
    schema: str,
    actor_name: str,
    job_id: object,
    attempt: int,
    kind: str,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".sys_effects (job_id, attempt, actor, kind) '
        "VALUES ($1, $2, $3, $4)",
        job_id,
        attempt,
        actor_name,
        kind,
    )


async def _await_gate(conn: asyncpg.Connection, schema: str, gate_id: str) -> None:
    deadline = asyncio.get_running_loop().time() + 180.0
    while asyncio.get_running_loop().time() < deadline:
        released = await conn.fetchval(
            f'SELECT released FROM "{schema}".ops_gates WHERE gate_id = $1', gate_id
        )
        if released:
            return
        await asyncio.sleep(0.05)
    raise RuntimeError(f"gate {gate_id!r} was never released")


@actor(name="partition_fair_job", queue=PARTITION_QUEUE, retry=_FAST_RETRY)
async def partition_fair_job(
    payload: PartitionJobPayload, ctx: JobContext[PartitionJobPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "partition_fair_job", ctx.job_id, ctx.attempt, "start")
        if payload.effect_key is not None:
            await conn.execute(
                f'INSERT INTO "{schema}".ops_idempotent_effects (effect_key, job_id) '
                "VALUES ($1, $2) ON CONFLICT (effect_key) DO NOTHING",
                payload.effect_key,
                ctx.job_id,
            )
        if payload.gate is not None:
            await _await_gate(conn, schema, payload.gate)
        await _record(conn, schema, "partition_fair_job", ctx.job_id, ctx.attempt, "done")
        return {"effect_key": payload.effect_key or ""}
    finally:
        await conn.close()


@actor(
    name="actor_defaults_producer",
    queue=DEFAULTS_QUEUE,
    priority=2,
    tags=("declared-producer",),
)
async def actor_defaults_producer(
    payload: ActorDefaultsProducerPayload, ctx: JobContext[ActorDefaultsProducerPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "actor_defaults_producer", ctx.job_id, ctx.attempt, "done")
        return {"marker": payload.marker}
    finally:
        await conn.close()


@actor(
    name="actor_defaults_parent",
    queue=DEFAULTS_QUEUE,
    priority=1,
    tags=("declared-parent",),
)
async def actor_defaults_parent(
    payload: ActorDefaultsParentPayload, ctx: JobContext[ActorDefaultsParentPayload]
) -> dict[str, int]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    await ctx.jobs.enqueue(
        actor_defaults_child, ActorDefaultsChildPayload(), tags=payload.child_tags
    )
    conn = await _connect()
    try:
        await _record(conn, schema, "actor_defaults_parent", ctx.job_id, ctx.attempt, "done")
        return {"child_tags": len(payload.child_tags)}
    finally:
        await conn.close()


@actor(
    name="actor_defaults_child",
    queue=DEFAULTS_QUEUE,
    priority=3,
    tags=("declared-child",),
)
async def actor_defaults_child(
    payload: ActorDefaultsChildPayload, ctx: JobContext[ActorDefaultsChildPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "actor_defaults_child", ctx.job_id, ctx.attempt, "done")
        return {"marker": payload.marker}
    finally:
        await conn.close()


@actor(
    name="actor_defaults_cron",
    queue=CRON_QUEUE,
    priority=2,
    tags=("declared-cron",),
)
async def actor_defaults_cron(
    payload: ActorDefaultsCronPayload, ctx: JobContext[ActorDefaultsCronPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "actor_defaults_cron", ctx.job_id, ctx.attempt, "done")
        return {"source": payload.source}
    finally:
        await conn.close()


cron(
    "0 0 1 1 *",
    actor_defaults_cron,
    static_payload=ActorDefaultsCronPayload(),
    name="actor-defaults-yearly",
)


@actor(name="dlq_operation_job", queue=DLQ_QUEUE, retry=_NO_RETRY)
async def dlq_operation_job(
    payload: DlqOperationPayload, ctx: JobContext[DlqOperationPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "dlq_operation_job", ctx.job_id, ctx.attempt, "run")
        should_fail = await conn.fetchval(
            f'SELECT should_fail FROM "{schema}".ops_decisions WHERE decision_key = $1',
            payload.decision_key,
        )
        if should_fail is None:
            raise RuntimeError(f"decision key {payload.decision_key!r} is not armed")
        if should_fail:
            raise RuntimeError(f"decision gate {payload.decision_key!r} failed")
        await _record(conn, schema, "dlq_operation_job", ctx.job_id, ctx.attempt, "done")
        return {"decision_key": payload.decision_key}
    finally:
        await conn.close()


@actor(name="event_churn_job", queue=EVENT_QUEUE, retry=_FAST_RETRY)
async def event_churn_job(
    payload: EventChurnPayload, ctx: JobContext[EventChurnPayload]
) -> dict[str, bool]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "event_churn_job", ctx.job_id, ctx.attempt, "start")
        if payload.gate is not None:
            await _await_gate(conn, schema, payload.gate)
        await _record(conn, schema, "event_churn_job", ctx.job_id, ctx.attempt, "done")
        return {"ok": True}
    finally:
        await conn.close()


ACTORS: dict[str, ActorRef[Any, Any]] = {
    "partition_fair_job": partition_fair_job,
    "actor_defaults_producer": actor_defaults_producer,
    "actor_defaults_parent": actor_defaults_parent,
    "actor_defaults_child": actor_defaults_child,
    "actor_defaults_cron": actor_defaults_cron,
    "dlq_operation_job": dlq_operation_job,
    "event_churn_job": event_churn_job,
}

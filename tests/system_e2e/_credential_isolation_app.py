"""Workloads for the credential reload and keyed cost admission scenarios.

The worker subprocesses spawned for these scenarios import this module through
``_credential_isolation_entry.py`` and the test process imports the same
module, so actor names, payload models, queues, and rate-limit declarations
cannot drift between producer and consumer.

The credential reload workers publish a small observation snapshot of their
live worker deps through ``snapshot_worker_state``: the scenario needs to
prove that in-place rotation kept leadership (demotion count, election
instant) and swapped every pool, dedicated connection, and Redis client on
the same process. The snapshot is test-only observation wired by the custom
worker entry; production code never sees it.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING, Any

import asyncpg
from pydantic import BaseModel

from taskq import ActorRef, JobContext, actor
from taskq.ratelimit import KeyedRateLimitRef

if TYPE_CHECKING:
    from taskq.worker.deps import WorkerDeps
    from taskq.worker.leader import MaintenanceLeader

RELOAD_LEADER_QUEUE = "credential_reload_leader"
RELOAD_FOLLOWER_QUEUE = "credential_reload_follower"
ADMISSION_QUEUE = "credential_admission"

RELOAD_RATE_BASE = "credential-reload-tenant"
RELOAD_RATE_TENANT = "shared-tenant"
ADMISSION_RATE_BASE = "credential-admission-cost"


class ReloadWorkPayload(BaseModel):
    """A gated job admitted through the shared Redis-backed keyed rate limit."""

    tenant_id: str = RELOAD_RATE_TENANT
    gate_id: str | None = None


class KeyedCostPayload(BaseModel):
    """A job whose keyed bucket charges ``tokens`` from the validated payload."""

    tenant_id: str
    tokens: float


class WorkerObservationPayload(BaseModel):
    """Empty payload for the worker state observation actor."""


RELOAD_RATE_LIMIT = KeyedRateLimitRef.typed(
    ReloadWorkPayload,
    base_name=RELOAD_RATE_BASE,
    key_fn=lambda payload: payload.tenant_id,
    capacity=4.0,
    refill_per_second=0.0,
    backend="redis",
)

KEYED_COST_LIMIT = KeyedRateLimitRef.typed(
    KeyedCostPayload,
    base_name=ADMISSION_RATE_BASE,
    key_fn=lambda payload: payload.tenant_id,
    cost_fn=lambda payload: payload.tokens,
    capacity=10.0,
    refill_per_second=0.0,
    backend="postgres",
)


_SUPPORT_TABLES_SQL = """
DROP TABLE IF EXISTS "{schema}".credential_gates;
CREATE TABLE "{schema}".credential_gates (
    gate_id  TEXT PRIMARY KEY,
    released BOOLEAN NOT NULL DEFAULT FALSE
);
"""


async def reset_support_tables(conn: asyncpg.Connection, schema: str) -> None:
    """Recreate the scenario support tables on a freshly reset schema."""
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
            f'SELECT released FROM "{schema}".credential_gates WHERE gate_id = $1',
            gate_id,
        )
        if released:
            return
        await asyncio.sleep(0.05)
    raise RuntimeError(f"credential gate {gate_id!r} was never released")


async def _run_reload_job(
    actor_name: str, payload: ReloadWorkPayload, ctx: JobContext[ReloadWorkPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, actor_name, ctx.job_id, ctx.attempt, "start")
        if payload.gate_id is not None:
            await _await_gate(conn, schema, payload.gate_id)
        await _record(conn, schema, actor_name, ctx.job_id, ctx.attempt, "done")
        return {"tenant_id": payload.tenant_id, "gate_id": payload.gate_id or ""}
    finally:
        await conn.close()


@actor(
    name="credential_reload_leader_job",
    queue=RELOAD_LEADER_QUEUE,
    rate_limits=[RELOAD_RATE_LIMIT],
)
async def credential_reload_leader_job(
    payload: ReloadWorkPayload, ctx: JobContext[ReloadWorkPayload]
) -> dict[str, str]:
    return await _run_reload_job("credential_reload_leader_job", payload, ctx)


@actor(
    name="credential_reload_follower_job",
    queue=RELOAD_FOLLOWER_QUEUE,
    rate_limits=[RELOAD_RATE_LIMIT],
)
async def credential_reload_follower_job(
    payload: ReloadWorkPayload, ctx: JobContext[ReloadWorkPayload]
) -> dict[str, str]:
    return await _run_reload_job("credential_reload_follower_job", payload, ctx)


@actor(name="credential_cost_job", queue=ADMISSION_QUEUE, rate_limits=[KEYED_COST_LIMIT])
async def credential_cost_job(
    payload: KeyedCostPayload, ctx: JobContext[KeyedCostPayload]
) -> dict[str, object]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await _connect()
    try:
        await _record(conn, schema, "credential_cost_job", ctx.job_id, ctx.attempt, "start")
        await _record(conn, schema, "credential_cost_job", ctx.job_id, ctx.attempt, "done")
        return {"tenant_id": payload.tenant_id, "tokens": payload.tokens}
    finally:
        await conn.close()


_observed_deps: WorkerDeps | None = None
_observed_leader: MaintenanceLeader | None = None


def bind_observed_deps(deps: WorkerDeps | None) -> None:
    """Record the live worker deps on this process for observation actors."""
    global _observed_deps
    _observed_deps = deps


def bind_observed_leader(leader: MaintenanceLeader | None) -> None:
    """Record the live maintenance leader on this process for observation actors."""
    global _observed_leader
    _observed_leader = leader


def _server_pid(conn: object | None) -> int | None:
    if conn is None:
        return None
    get_pid = getattr(conn, "get_server_pid", None)
    if not callable(get_pid):
        raise RuntimeError(f"connection {conn!r} does not expose get_server_pid")
    return int(get_pid())


def snapshot_worker_state() -> dict[str, object]:
    """The observation actor's answer: leadership continuity and live objects."""
    deps = _observed_deps
    if deps is None:
        raise RuntimeError("the worker deps are not observed in this process")
    leader = _observed_leader
    monitor_conn = (
        leader._leader_monitor_conn  # pyright: ignore[reportPrivateUsage]  # Why: the scenario proves the three leader-owned connections rotated in place by reading their live server pids through the maintenance leader instance.
        if leader is not None
        else None
    )
    cron_conn = (
        leader._cron_conn  # pyright: ignore[reportPrivateUsage]  # Why: same observation as the monitor connection: the cron connection is leader-owned and has no deps field.
        if leader is not None
        else None
    )
    term = deps.leader_term
    return {
        "worker_pid": os.getpid(),
        "is_leader": deps.is_leader.is_set(),
        "demotion_count": int(deps.is_leader.demotion_count),
        "elected_at": term.elected_at.isoformat() if term is not None else None,
        "object_ids": {
            "dispatcher_pool": id(deps.dispatcher_pool),
            "heartbeat_pool": id(deps.heartbeat_pool),
            "worker_pool": id(deps.worker_pool),
            "notify_conn": None if deps.notify_conn is None else id(deps.notify_conn),
            "leader_conn": None if deps.leader_conn is None else id(deps.leader_conn),
            "redis_client": None if deps.redis_client is None else id(deps.redis_client),
        },
        "leader_conn_pids": {
            "leader_conn": _server_pid(deps.leader_conn),
            "leader_monitor_conn": _server_pid(monitor_conn),
            "cron_conn": _server_pid(cron_conn),
        },
    }


@actor(name="credential_reload_leader_observation", queue=RELOAD_LEADER_QUEUE)
async def credential_reload_leader_observation(
    payload: WorkerObservationPayload, ctx: JobContext[WorkerObservationPayload]
) -> dict[str, object]:
    del payload, ctx
    return snapshot_worker_state()


@actor(name="credential_reload_follower_observation", queue=RELOAD_FOLLOWER_QUEUE)
async def credential_reload_follower_observation(
    payload: WorkerObservationPayload, ctx: JobContext[WorkerObservationPayload]
) -> dict[str, object]:
    del payload, ctx
    return snapshot_worker_state()


RELOAD_ACTORS: dict[str, ActorRef[Any, Any]] = {
    "credential_reload_leader_job": credential_reload_leader_job,
    "credential_reload_follower_job": credential_reload_follower_job,
    "credential_reload_leader_observation": credential_reload_leader_observation,
    "credential_reload_follower_observation": credential_reload_follower_observation,
}

ADMISSION_ACTORS: dict[str, ActorRef[Any, Any]] = {
    "credential_cost_job": credential_cost_job,
}

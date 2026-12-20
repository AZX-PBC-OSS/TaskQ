"""PostgreSQL-backed keyed rate limits with a per-job cost function.

A vanilla actor declares a ``KeyedRateLimitRef`` with a payload-derived
``cost_fn`` and the PostgreSQL backend. The scenario admits one exact-fit job
for a tenant, refuses an over-capacity job with the observable
``RateLimitCostExceededError`` and no actor side effect, then admits the exact
remaining balance for that tenant while a second tenant's independent bucket
also runs.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import DemoEnvironment, WorkerProcess, say, wait_until
from examples.tenant_fairness_demo.runtime import (
    reset_keyed_postgres_buckets,
    running_worker,
)
from taskq import ActorRef, RetryPolicy, TaskQ, actor
from taskq.ratelimit import KeyedRateLimitRef

COST_QUEUE = "tenant_cost"
COST_ACTOR = "tenant_cost_job"
COST_RATE_BASE = "tenant-api-cost"
COST_CAPACITY = 10.0
COST_TENANTS = ("acme", "globex")

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class CostPayload(BaseModel):
    tenant_id: str
    cost: float
    label: str
    marker_path: str


class CostResult(BaseModel):
    tenant_id: str
    label: str
    cost: float


#: One fixed-quota bucket per tenant. The job payload supplies both the key and
#: the token cost; cost above capacity is refused before any state changes.
COST_LIMIT = KeyedRateLimitRef.typed(
    CostPayload,
    base_name=COST_RATE_BASE,
    key_fn=lambda payload: payload.tenant_id,
    cost_fn=lambda payload: payload.cost,
    capacity=COST_CAPACITY,
    refill_per_second=0.0,
    backend="postgres",
)


def _write_marker(path: Path, label: str) -> None:
    pending = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    pending.write_text(label, encoding="utf-8")
    os.replace(pending, path)


@actor(name=COST_ACTOR, queue=COST_QUEUE, rate_limits=[COST_LIMIT], retry=_NO_RETRY)
async def cost_job(payload: CostPayload) -> CostResult:
    await asyncio.to_thread(_write_marker, Path(payload.marker_path), payload.label)
    return CostResult(tenant_id=payload.tenant_id, label=payload.label, cost=payload.cost)


ACTORS: dict[str, ActorRef[Any, Any]] = {COST_ACTOR: cost_job}


@dataclass(frozen=True, slots=True)
class CostEvidence:
    """Observed keyed cost admission, refusal, and per-tenant isolation."""

    rate_base: str
    rate_backend: str
    capacity: float
    fit_job_id: str
    over_capacity_job_id: str
    remainder_job_id: str
    other_tenant_job_id: str
    fit_status: str
    over_capacity_status: str
    over_capacity_error_class: str | None
    over_capacity_error_message: str | None
    over_capacity_attempt: int
    remainder_status: str
    other_tenant_status: str
    actor_started_labels: tuple[str, ...]


async def _job_row(conn: asyncpg.Connection, schema: str, job_id: Any) -> asyncpg.Record | None:
    return await conn.fetchrow(
        f"SELECT id, status::text AS status, error_class, error_message, attempt, result "  # noqa: S608  # Why: only the validated schema name is interpolated; the id is bound.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )


async def _terminal_row(
    conn: asyncpg.Connection, schema: str, job_id: Any
) -> asyncpg.Record | None:
    row = await _job_row(conn, schema, job_id)
    if row is None or str(row["status"]) not in ("succeeded", "failed", "cancelled"):
        return None
    return row


async def _wait_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    worker: WorkerProcess,
    *,
    label: str,
) -> asyncpg.Record:
    return await wait_until(
        f"{label} job {job_id} to reach a terminal state",
        lambda: _terminal_row(conn, schema, job_id),
        worker=worker,
    )


async def run_cost(environment: DemoEnvironment) -> CostEvidence:
    """Run the keyed PostgreSQL cost_fn scenario against *environment*."""
    await reset_keyed_postgres_buckets(environment, COST_LIMIT, COST_TENANTS)
    with tempfile.TemporaryDirectory(prefix="tenant-cost-") as tmp:
        workdir = Path(tmp)
        async with running_worker(
            environment,
            scenario="cost",
            queues=[COST_QUEUE],
            workflows_enabled=False,
            max_concurrency=2,
            log_path=workdir / "worker.log",
        ) as worker:
            return await _run_cost(environment, worker, workdir)


async def _run_cost(
    environment: DemoEnvironment, worker: WorkerProcess, workdir: Path
) -> CostEvidence:
    schema = environment.schema
    markers: dict[str, Path] = {
        label: workdir / f"{label}.started"
        for label in ("fit", "over-capacity", "remainder", "other-tenant")
    }

    async def _enqueue(
        client: TaskQ,
        *,
        tenant_id: str,
        cost: float,
        label: str,
    ) -> Any:
        return await client.enqueue(
            cost_job,
            CostPayload(
                tenant_id=tenant_id,
                cost=cost,
                label=label,
                marker_path=str(markers[label]),
            ),
        )

    conn = await asyncpg.connect(environment.dsn)
    try:
        async with TaskQ(dsn=environment.dsn, schema=schema, enable_redis=False) as client:
            fit = await _enqueue(client, tenant_id="acme", cost=4.0, label="fit")
            fit_row = await _wait_terminal(conn, schema, fit.job_id, worker, label="fit")
            if fit_row["status"] != "succeeded":
                raise RuntimeError(f"the fit job failed: status={fit_row['status']!r}")
            say("A 4-token job for tenant acme succeeded against the 10-token bucket.")

            over = await _enqueue(client, tenant_id="acme", cost=11.0, label="over-capacity")
            over_row = await _wait_terminal(
                conn, schema, over.job_id, worker, label="over-capacity"
            )
            if over_row["status"] != "failed":
                raise RuntimeError(
                    f"the over-capacity job did not fail: status={over_row['status']!r}"
                )
            say(
                "An 11-token job for tenant acme failed as "
                f"{over_row['error_class']} without running the actor body."
            )

            remainder = await _enqueue(client, tenant_id="acme", cost=6.0, label="remainder")
            remainder_row = await _wait_terminal(
                conn, schema, remainder.job_id, worker, label="remainder"
            )
            if remainder_row["status"] != "succeeded":
                raise RuntimeError(
                    f"the exact remainder job failed: status={remainder_row['status']!r}"
                )
            say("The remaining 6 tokens for tenant acme were still available.")

            other = await _enqueue(client, tenant_id="globex", cost=8.0, label="other-tenant")
            other_row = await _wait_terminal(
                conn, schema, other.job_id, worker, label="other-tenant"
            )
            if other_row["status"] != "succeeded":
                raise RuntimeError(f"the other tenant job failed: status={other_row['status']!r}")
            say("Tenant globex spent 8 tokens from its own independent bucket.")

            started: list[str] = []
            for label, marker in markers.items():
                if await asyncio.to_thread(marker.exists):
                    started.append(label)
            started_labels = tuple(started)
            return CostEvidence(
                rate_base=COST_RATE_BASE,
                rate_backend=COST_LIMIT.backend,
                capacity=COST_CAPACITY,
                fit_job_id=str(fit.job_id),
                over_capacity_job_id=str(over.job_id),
                remainder_job_id=str(remainder.job_id),
                other_tenant_job_id=str(other.job_id),
                fit_status=str(fit_row["status"]),
                over_capacity_status=str(over_row["status"]),
                over_capacity_error_class=(
                    None if over_row["error_class"] is None else str(over_row["error_class"])
                ),
                over_capacity_error_message=(
                    None if over_row["error_message"] is None else str(over_row["error_message"])
                ),
                over_capacity_attempt=int(over_row["attempt"]),
                remainder_status=str(remainder_row["status"]),
                other_tenant_status=str(other_row["status"]),
                actor_started_labels=started_labels,
            )
    finally:
        await conn.close()

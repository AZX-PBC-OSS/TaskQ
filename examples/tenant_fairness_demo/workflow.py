"""Multi-tenant workflow map on real worker composition.

Two tenant runs of one workflow graph each fork three map items. Every item
child carries its own tenant's concrete keyed rate limit bucket
(``tenant-api:<tenant>``), resolved by the fork from the item payload and
admitted by the real worker through the workflow claim gate. Both runs
complete through real worker processes and read back their typed results
through the public runner API.
"""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass
from pathlib import Path

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import DemoEnvironment, WorkerProcess, open_pool, say, wait_until
from examples.tenant_fairness_demo.app import (
    ITEMS_PER_TENANT,
    QUEUE,
    TENANT_API,
    tenant_app,
)
from examples.tenant_fairness_demo.runtime import (
    reset_keyed_postgres_buckets,
    running_worker,
)
from taskq.workflows import FlowRunner

TENANTS = ("acme", "globex")

_TERMINAL_STATUSES = ("succeeded", "failed", "cancelled")


@dataclass(frozen=True, slots=True)
class WorkflowEvidence:
    """Observed multi-tenant workflow completion and per-child bucket stamps."""

    queue: str
    rate_base: str
    rate_backend: str
    items_per_tenant: int
    flow_ids: dict[str, str]
    statuses: dict[str, str]
    results: dict[str, object]
    child_bucket_names: dict[str, tuple[tuple[str, ...], ...]]
    child_statuses: tuple[str, ...]


def _decode_json(value: object) -> object:
    if isinstance(value, str):
        return json.loads(value)
    return value


def _bucket_names(raw: object) -> tuple[str, ...]:
    decoded = _decode_json(raw)
    if not isinstance(decoded, list):
        raise RuntimeError(f"expected rate_limits metadata to be a list, got {decoded!r}")
    return tuple(str(name) for name in decoded)


def _result_payload(value: object) -> object:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    return value


async def _root_status(conn: asyncpg.Connection, schema: str, flow_id: str) -> str | None:
    row = await conn.fetchrow(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: only the validated schema name is interpolated; the flow id is bound.
        flow_id,
    )
    if row is None:
        return None
    return str(row["status"])


async def _wait_flows_terminal(
    conn: asyncpg.Connection,
    schema: str,
    flow_ids: dict[str, str],
    worker: WorkerProcess,
) -> dict[str, str]:
    async def _probe() -> dict[str, str] | None:
        statuses: dict[str, str] = {}
        for tenant, flow_id in flow_ids.items():
            status = await _root_status(conn, schema, flow_id)
            if status not in _TERMINAL_STATUSES:
                return None
            statuses[tenant] = status
        return statuses

    return await wait_until(
        "both tenant workflow runs to reach a terminal state",
        _probe,
        budget_seconds=120.0,
        worker=worker,
    )


async def _child_rows(
    conn: asyncpg.Connection, schema: str, flow_ids: dict[str, str]
) -> tuple[dict[str, tuple[tuple[str, ...], ...]], tuple[str, ...]]:
    rows = await conn.fetch(
        f"""SELECT (metadata->>'flow_id')::uuid AS flow_id, map_index,
                   status::text AS status, metadata->'rate_limits' AS rate_limits
            FROM "{schema}".jobs
            WHERE (metadata->>'flow_id')::uuid = ANY($1::uuid[])
              AND step_key = 'source.item'
            ORDER BY (metadata->>'flow_id')::uuid, map_index""",  # noqa: S608  # Why: only the validated schema name is interpolated; every value is bound.
        list(flow_ids.values()),
    )
    by_flow: dict[str, list[tuple[str, ...]]] = {flow_id: [] for flow_id in flow_ids.values()}
    statuses: list[str] = []
    for row in rows:
        flow_id = str(row["flow_id"])
        if flow_id in by_flow:
            by_flow[flow_id].append(_bucket_names(row["rate_limits"]))
        statuses.append(str(row["status"]))
    buckets = {tenant: tuple(by_flow[flow_id]) for tenant, flow_id in flow_ids.items()}
    return buckets, tuple(statuses)


async def run_workflow(environment: DemoEnvironment) -> WorkflowEvidence:
    """Run the multi-tenant workflow scenario against *environment*."""
    await reset_keyed_postgres_buckets(environment, TENANT_API, list(TENANTS))
    with tempfile.TemporaryDirectory(prefix="tenant-workflow-") as tmp:
        async with running_worker(
            environment,
            scenario="workflow",
            queues=[QUEUE],
            workflows_enabled=True,
            max_concurrency=4,
            log_path=Path(tmp) / "worker.log",
        ) as worker:
            return await _run_workflow(environment, worker)


async def _run_workflow(environment: DemoEnvironment, worker: WorkerProcess) -> WorkflowEvidence:
    schema = environment.schema
    async with open_pool(environment.dsn, min_size=10, max_size=10) as pool, pool.acquire() as conn:
        flow_ids: dict[str, str] = {}
        runners: dict[str, FlowRunner] = {}
        for tenant in TENANTS:
            runner = FlowRunner(tenant_app.get("tenant_pipeline"), pool, schema)
            claim = await runner.create_flow(input={"tenant": tenant})
            runners[tenant] = runner
            flow_ids[tenant] = str(claim.flow_id)
            say(f"Created tenant={tenant} run flow_id={claim.flow_id}")

        statuses = await _wait_flows_terminal(conn, schema, flow_ids, worker)
        results: dict[str, object] = {}
        for tenant in TENANTS:
            result = await runners[tenant].result(flow_ids[tenant])
            results[tenant] = _result_payload(result)
        child_bucket_names, child_statuses = await _child_rows(conn, schema, flow_ids)
        say(
            f"Both tenant runs completed with {ITEMS_PER_TENANT} keyed items each, "
            "each item stamped with its own tenant's concrete bucket name."
        )
        return WorkflowEvidence(
            queue=QUEUE,
            rate_base=TENANT_API.base_name,
            rate_backend=TENANT_API.backend,
            items_per_tenant=ITEMS_PER_TENANT,
            flow_ids=flow_ids,
            statuses=statuses,
            results=results,
            child_bucket_names=child_bucket_names,
            child_statuses=child_statuses,
        )

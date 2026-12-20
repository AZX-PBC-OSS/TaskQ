"""Shared ASGI and seed helpers for the runs-router tests."""

from __future__ import annotations

from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import httpx
from fastapi import FastAPI

from taskq._json import dumps_jsonb_str
from taskq.backend._protocol import JobStatus


def asgi_client(router: Any, *, raise_app_exceptions: bool = False) -> httpx.AsyncClient:
    """Drive one mounted runs router through its real ASGI transport."""
    app = FastAPI()
    app.include_router(router)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions)
    return httpx.AsyncClient(transport=transport, base_url="http://runs.test")


async def seed_job(
    conn: Any,
    schema: str,
    job_id: UUID,
    *,
    parent_id: UUID | None = None,
    metadata: dict[str, object] | None = None,
    step_key: str | None = None,
    status: JobStatus = "succeeded",
) -> None:
    """Seed one payload-free hot ``jobs`` row for lineage routes."""
    effective_metadata = metadata if metadata is not None else {}
    fairness_key = (
        effective_metadata.get("flow_id")
        if step_key is not None and step_key != "__flow__"
        else None
    )
    statement = (
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is a fixture identifier; every value is $N-bound.
        "retry_kind, status, priority, scheduled_at, schedule_to_close, metadata, "
        "step_key, parent_id, fairness_key) "
        f"VALUES ($1, 'runs_router_actor', 'default', '{{}}'::jsonb, 3, 'transient', "
        f"$2::{schema}.job_status, 0, now(), now() + interval '1 hour', "
        "$3::jsonb, $4, $5, $6)"
    )
    await conn.execute(
        statement,
        job_id,
        status,
        dumps_jsonb_str(effective_metadata),
        step_key,
        parent_id,
        fairness_key,
    )


async def seed_decision(
    conn: Any,
    schema: str,
    job_id: UUID,
    *,
    name: str = "decide",
    outcome: str = "ok",
    origin: str = "actor",
    detail_extra: dict[str, object] | None = None,
) -> int:
    """Seed one durable ``job_events(kind='decision')`` row."""
    envelope: dict[str, object] = {
        "version": 1,
        "origin": origin,
        "name": name,
        "outcome": outcome,
    }
    if detail_extra:
        envelope.update(detail_extra)
    statement = (
        f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '  # noqa: S608  # Why: schema is a fixture identifier; every value is $N-bound.
        "VALUES ($1, clock_timestamp(), 'decision', $2::jsonb) RETURNING id"
    )
    return int(await conn.fetchval(statement, job_id, dumps_jsonb_str(envelope)))


async def run_workflow_to_terminal(
    app: Any,
    name: str,
    pool: Any,
    schema: str,
    *,
    flow_input: object,
) -> UUID:
    """Create one workflow run for *name*, drive it to terminal, and return its flow id."""
    from taskq.workflows import FlowRunner

    runner = FlowRunner(app.get(name), pool, schema)
    claim = await runner.create_flow(input=flow_input)
    assert claim.created
    assert await runner.drive(claim.flow_id) == "terminal"
    return claim.flow_id

# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The context contract pin (the maintainer's addendum — the runtime
info on the context, surface-driven): a BODY asserting on ctx sees ALL
of it — the attempt ordinal, the node key, the map index, the run id,
the flow name, the queue, the claim timestamp, the remaining loop
budget, the consumed hold's epoch. The assertions run inside the body
on a REAL run (no mocks — a mock of the context would pin the mock)."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows import FlowRunner, Promise, WorkflowApp, build, loop, map_source, step
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api._ctx import build_step_context
from tests._wf_fixtures import (
    JSONB_DECODED_VALUES,
    JSONB_POOL_MODES,
    JSONB_ROUND_TRIP_VALUES,
    assert_json_value_equal,
    jsonb_pool,
)


class Ingest(BaseModel):
    doc_id: str


SEEN: dict[str, Any] = {}


async def test_the_context_contract_every_field_a_body_asserts_on(
    wf_pool: Any, wf_schema: str, wf_conn: Any
) -> None:
    app = WorkflowApp()

    async def asserting_body(ctx: Any, params: Ingest) -> list[str]:
        # every field the contract names, asserted on the live surface. The
        # failures are recorded (the body's exception feeds the ladder; the
        # record is what the test asserts on — the body's own verdict is the
        # pin).
        fields = {
            "flow_id": str(ctx.flow_id),
            "node_key": ctx.node_key,
            "attempt": ctx.attempt,
            "input": ctx.input,
            "flow_name": ctx.flow_name,
            "queue": ctx.queue,
            "claimed_at": str(ctx.claimed_at),
        }
        SEEN["fields"] = fields
        assert ctx.node_key == "asserting", fields
        assert ctx.attempt >= 1, fields
        assert ctx.input == {"doc_id": "d1"}, fields  # the flow input (create_flow's)
        assert ctx.flow_name == "context_contract", fields
        assert ctx.queue == "contract-q", fields
        assert isinstance(ctx.claimed_at, datetime), fields
        SEEN["step"] = True
        return ["a", "b", "c"]  # the map's source returns the list (the fork's items)

    async def map_item(ctx: Any, doc_id: str) -> str:
        assert ctx.map_index is not None, "the map item's index"
        # the fork's children run under ``<source>.item`` (the per-item ledger
        # identity), not the wiring node's key.
        if ctx.node_key != "asserting.item":
            SEEN.setdefault("child_keys", []).append(ctx.node_key)
            SEEN["child_failed"] = ctx.node_key
        else:
            SEEN.setdefault("map_indexes", []).append(ctx.map_index)
        return doc_id

    # (the asserting body returns the list the map fans over)

    app_obj = app

    @app_obj.workflow("context_contract")
    def context_contract() -> Promise[object]:
        first = step(asserting_body, Ingest(doc_id="d1"), key="asserting", queue="contract-q")

        async def tail(ctx: Any, items: list[str]) -> int:
            return len(items)

        mapped = map_source(first, map_item)
        return build(step(tail, mapped, key="tail"))

    runner = FlowRunner(app_obj.get("context_contract"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow(input=Ingest(doc_id="d1"))).flow_id
    await runner.drive(flow_id)
    root = await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    if root != "succeeded":
        errors = await wf_conn.fetch(
            f'SELECT step_key, error_class, error_message FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND error_message IS NOT NULL",
            flow_id,
        )
        pytest.fail(
            f"the run failed: {root} — " + json.dumps([dict(r) for r in errors], default=str)
        )
    assert SEEN.get("step") is True, json.dumps(SEEN, default=str)
    assert sorted(SEEN.get("map_indexes", [])) == [0, 1, 2], json.dumps(SEEN, default=str)
    assert SEEN.get("step") is True, json.dumps(SEEN, default=str)
    assert sorted(SEEN.get("map_indexes", [])) == [0, 1, 2], json.dumps(SEEN, default=str)


async def test_the_loop_ctx_carries_the_budget_wall(wf_pool: Any, wf_schema: str) -> None:
    """The loop ctx's budget_remaining_ms: the wall's on-wake read (a
    number, not None — the wall EXISTS when budget_s is set)."""
    from taskq.workflows import Done

    seen: dict[str, Any] = {}

    app = WorkflowApp()

    async def loop_body(ctx: Any, carry: int) -> Done[str]:
        seen["budget_ms"] = ctx.budget_remaining_ms
        seen["flow_name"] = ctx.flow_name
        return Done("finished")

    @app.workflow("ctx_budget")
    def ctx_budget() -> Promise[object]:
        return build(loop("the_loop", loop_body, initial=0, budget_s=3600.0))

    runner = FlowRunner(app.get("ctx_budget"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id  # no input — ctx.input is None (the honest zero)
    assert await runner.drive(flow_id) == "terminal"
    assert seen["flow_name"] == "ctx_budget"
    assert seen["budget_ms"] is not None
    assert 0 < seen["budget_ms"] <= 3600 * 1000


class _DecodedMemoConn:
    """A connection double returning an already-decoded ``jsonb`` memo row."""

    def __init__(self, job_id: JobId, step_key: str, result: object) -> None:
        self._job_id = job_id
        self._step_key = step_key
        self._result = result

    async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
        return {
            "id": new_uuid(),
            "job_id": self._job_id,
            "step_key": self._step_key,
            "attempt": 1,
            "status": "succeeded",
            "result": self._result,
            "error_class": None,
            "error_message": None,
        }


class _AcquireCtx:
    def __init__(self, conn: _DecodedMemoConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _DecodedMemoConn:
        return self._conn

    async def __aexit__(self, *_args: object) -> None:
        return None


class _DecodedMemoPool:
    def __init__(self, job_id: JobId, step_key: str, result: object) -> None:
        self._conn = _DecodedMemoConn(job_id, step_key, result)

    def acquire(self, timeout: float | None = None) -> _AcquireCtx:
        return _AcquireCtx(self._conn)


@pytest.mark.parametrize(
    "value",
    [value for _, value in JSONB_DECODED_VALUES],
    ids=[name for name, _ in JSONB_DECODED_VALUES],
)
async def test_ctx_substep_replays_already_decoded_codec_values(value: object) -> None:
    """A codec double handing back an already-decoded Python value (including
    a bare non-JSON string) replays through ``ctx.substep`` without raising."""
    job_id = JobId(new_uuid())
    ctx = build_step_context(
        flow_id=JobId(new_uuid()),
        job_id=job_id,
        node_key="solo",
        attempt=1,
        claim_epoch=0,
        input=None,
        pool=_DecodedMemoPool(job_id, f"{job_id}/replayed", value),
        wsql=WorkflowSql.build("tq_wf_context_test"),
    )
    ran: list[bool] = []

    async def body() -> str:
        ran.append(True)
        return "re-ran"

    got = await ctx.substep("replayed", body)

    assert_json_value_equal(got, value)
    assert ran == [], "a succeeded memo replay must not re-run the substep"


async def _record_value(seen: list[object], value: object) -> object:
    seen.append(value)
    return value


@pytest.mark.integration
@pytest.mark.parametrize("mode", JSONB_POOL_MODES)
async def test_ctx_substep_round_trips_json_values_across_jsonb_codec_pools(
    wf_conn: Any, wf_schema: str, pg_dsn: str, mode: str
) -> None:
    """``ctx.substep`` records and replays every JSON value with its exact
    Python type on an un-coded pool, a full ``json.dumps``/``json.loads``
    codec pool, and a decode-only codec pool."""
    wsql = WorkflowSql.build(wf_schema)
    flow_id, job_id = JobId(new_uuid()), JobId(new_uuid())
    async with jsonb_pool(pg_dsn, mode) as pool:
        ctx = build_step_context(
            flow_id=flow_id,
            job_id=job_id,
            node_key="solo",
            attempt=1,
            claim_epoch=0,
            input=None,
            pool=pool,
            wsql=wsql,
        )
        replay_ctx = build_step_context(
            flow_id=flow_id,
            job_id=job_id,
            node_key="solo",
            attempt=1,
            claim_epoch=0,
            input=None,
            pool=pool,
            wsql=wsql,
        )
        for name, value in JSONB_ROUND_TRIP_VALUES:
            produced: list[object] = []
            first = await ctx.substep(name, _record_value, produced, value)
            assert_json_value_equal(first, value)
            assert produced == [value], f"the first call did not run {name}"

            replayed: list[object] = []
            again = await replay_ctx.substep(name, _record_value, replayed, value)
            assert_json_value_equal(again, value)
            assert replayed == [], f"the resume re-executed {name}"

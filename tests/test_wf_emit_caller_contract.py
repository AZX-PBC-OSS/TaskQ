# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Behavioral pins for the ``chain_source``-only caller contract on
``StepContext.emit_batch`` and ``EmitBackpressure``.

Only a compiled ``chain_source`` node owns the durable
``wf_source_logical_attempt`` carrier, emits chain starts via
``ctx.emit_batch``, and parks/resumes across ``EmitBackpressure``.
Every other node kind (plain ``step``, ``map_source`` source/item,
``route`` source/arm, ``Chain`` step, and ``loop`` body) keeps its raw
physical ``jobs.attempt`` across claims: letting it reach
``ctx.emit_batch`` or the ``EmitBackpressure`` park resets
``jobs.attempt = 0`` without restoring a logical attempt, shrinking
``wait_signal``'s ``call:1..attempt`` window after attempt >= 2.

These pins execute the real ``FlowRunner`` against real PostgreSQL and
verify:
1. A plain step that completes two ``wait_signal`` holds (reaching
   attempt 3) and then calls ``ctx.emit_batch`` under backpressure fails
   deterministically on that attempt with ``EmitOutsideChainSourceError``
   — never parking, never resetting ``jobs.attempt = 0``, never writing
   children, and never minting a duplicate third hold.
2. Calling ``ctx.emit_batch`` from any non-``chain_source`` step kind
   (plain step, map source step, map item child, route source step,
   route arm child, chain step) fails deterministically on attempt 1
   with ``EmitOutsideChainSourceError``, zero children emitted, and no
   ``emit_cursor`` written.
3. Raising ``EmitBackpressure`` (direct, inside ``ExceptionGroup``,
   nested ``ExceptionGroup``, or explicit ``__cause__``) from a
   non-``chain_source`` step (plain step or chain step) fails closed on
   attempt 1 with ``EmitOutsideChainSourceError`` — never parking and
   never resetting ``jobs.attempt = 0``.
4. An ``ExceptionGroup`` carrying both ``EmitBackpressure`` and a
   deterministic authoring refusal (``DuplicateSubstepError``) outside
   ``chain_source`` preserves deterministic-error precedence.
5. A ``loop`` body raising ``EmitBackpressure`` (direct, in
   ``ExceptionGroup``, or via explicit ``__cause__``) exhausts on
   iteration 0 naming ``EmitOutsideChainSourceError`` in the failure
   record, without parking or resetting ``jobs.attempt = 0``.
"""

from __future__ import annotations

import asyncio
import enum
import json
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows import (
    DONE,
    Chain,
    Done,
    DuplicateSubstepError,
    EmitBackpressure,
    FlowRunner,
    HitlClient,
    Promise,
    Route,
    RouteArm,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    chain_start,
    loop,
    map_source,
    route,
    step,
)

pytestmark = pytest.mark.integration


class _FirstAnswer(BaseModel):
    verdict: str


class _SecondAnswer(BaseModel):
    verdict: str


class _RouteItem(BaseModel):
    value: int


class _Ok(enum.Enum):
    OK = "ok"


async def _leaf_ok(ctx: StepContext, item: object) -> _Ok:
    del ctx, item
    return _Ok.OK


def _leaf_chain(tag: str) -> Chain:
    return Chain(
        name=f"emit-contract-{tag}-{new_uuid().hex[:8]}",
        start="leaf",
        steps={"leaf": Step(body=_leaf_ok, outcomes=_Ok, route=Route({_Ok.OK: DONE}))},
    )


def _decode_meta(raw: Any) -> dict[str, Any]:
    return json.loads(raw) if isinstance(raw, str) else dict(raw)


async def _node_row(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, step_key: str
) -> asyncpg.Record:
    row = await conn.fetchrow(
        "SELECT id, status::text AS status, attempt::int AS attempt, "
        "error_class, error_message, metadata "
        f'FROM "{schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = $2",
        flow_id,
        step_key,
    )
    assert row is not None, f"no node row for {step_key!r} in flow {flow_id}"
    return row


async def _ledger_rows(
    conn: asyncpg.Connection, schema: str, flow_id: JobId, step_key: str
) -> list[asyncpg.Record]:
    return await conn.fetch(
        "SELECT attempt::int AS attempt, status::text AS status, error_class "
        f'FROM "{schema}".wf_step_ledger '
        "WHERE flow_id = $1::uuid AND step_key = $2 ORDER BY attempt",
        flow_id,
        step_key,
    )


async def _charge_one_decoy(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> str:
    """Insert one scheduled row for *flow_id* charging 1 against ``max_in_flight=2``."""
    decoy_id = str(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, '
        "max_attempts, retry_kind, step_key, metadata, scheduled_at, created_at, "
        "fairness_key, idempotency_scope, idempotency_key) "
        "VALUES ($1, 'probe', 'default', '{}', 'scheduled', 3, 'transient', 'decoy', "
        "$2::jsonb, statement_timestamp() + interval '1 hour', clock_timestamp(), "
        "$3, 'workflow-run', $4)",
        decoy_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
        f"wf:{flow_id}:decoy",
    )
    return decoy_id


async def _raise_backpressure_in_form(form: str) -> None:
    bp = EmitBackpressure(page_width=1, bound=2, outstanding=2)
    if form == "direct":
        raise bp
    if form == "taskgroup":

        async def _one() -> None:
            raise bp

        async with asyncio.TaskGroup() as tg:
            tg.create_task(_one())
        return
    if form == "nested_taskgroup":

        async def _inner() -> None:
            async def _leaf() -> None:
                raise bp

            async with asyncio.TaskGroup() as tg2:
                tg2.create_task(_leaf())

        async with asyncio.TaskGroup() as tg:
            tg.create_task(_inner())
        return
    if form == "cause":
        try:
            raise bp
        except EmitBackpressure as exc:
            raise RuntimeError("wrapped emit backpressure") from exc
    raise AssertionError(f"unknown form {form!r}")


async def test_plain_step_wait_signal_emit_batch_does_not_park_or_shrink_attempt_window(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A plain step that answers two ``wait_signal`` holds (reaching attempt 3)
    and then calls ``ctx.emit_batch`` under backpressure must fail
    deterministically with ``EmitOutsideChainSourceError`` on that attempt:
    it must never park, never reset ``jobs.attempt = 0``, never emit children,
    and never lose its ``call:1..attempt`` answer window."""
    suffix = new_uuid().hex[:10]
    chain = _leaf_chain("plain-wait")

    async def plain_gate(ctx: StepContext) -> str:
        first = await ctx.wait_signal(_FirstAnswer)
        assert isinstance(first, _FirstAnswer), f"expected _FirstAnswer, got {first!r}"
        second = await ctx.wait_signal(_SecondAnswer)
        assert isinstance(second, _SecondAnswer), f"expected _SecondAnswer, got {second!r}"
        await ctx.emit_batch(
            [
                chain_start(
                    chain,
                    {"item": offset},
                    map_index=offset,
                    trace_id=f"plain-wait-{suffix}-{offset}",
                )
                for offset in (0, 1)
            ],
            cursor={"page": 0},
        )
        return f"{first.verdict}:{second.verdict}"

    app = WorkflowApp()

    @app.workflow(f"plain_wait_emit_c1_{suffix}", max_in_flight=2)
    def wf() -> Promise[object]:
        return build(step(plain_gate, key="gate", max_attempts=3))

    runner = FlowRunner(app.get(f"plain_wait_emit_c1_{suffix}"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    hitl = HitlClient(wf_pool, schema=wf_schema)

    # Attempt 1: mint hold 1 (call:1:1) and resolve it.
    assert await runner.tick(flow_id) is True
    holds = await hitl.list(flow_id)
    assert len(holds) == 1, holds
    await hitl.resolve(holds[0].hold_id, {"verdict": "first"}, principal="operator")

    # Attempt 2: replay hold 1, mint hold 2 (call:2:2), and resolve it.
    assert await runner.tick(flow_id) is True
    holds = await hitl.list(flow_id)
    assert len(holds) == 1, holds
    await hitl.resolve(holds[0].hold_id, {"verdict": "second"}, principal="operator")

    # Charge 1 decoy against max_in_flight=2 so a 2-child page saturates.
    await _charge_one_decoy(wf_conn, wf_schema, flow_id)

    # Attempt 3: replays both answers, then hits ctx.emit_batch -> must fail
    # deterministically with EmitOutsideChainSourceError, never park/reset attempt=0.
    assert await runner.tick(flow_id) is True

    row = await _node_row(wf_conn, wf_schema, flow_id, "gate")
    meta = _decode_meta(row["metadata"])
    assert row["status"] == "failed", (
        f"plain step must fail deterministically instead of parking/succeeding: "
        f"status={row['status']!r} attempt={row['attempt']} "
        f"blocking_reason={meta.get('blocking_reason')!r} error_class={row['error_class']!r}"
    )
    assert row["attempt"] == 3, (
        f"plain step attempt must stay 3 (never reset to 0 by park): {dict(row)}"
    )
    assert row["error_class"] == "EmitOutsideChainSourceError", dict(row)
    assert "gate" in (row["error_message"] or ""), dict(row)
    assert "chain_source" in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta
    assert "wf_deferral" not in meta, meta
    assert "wf_emit_backpressure" not in meta, meta

    children = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs WHERE parent_id = $1 AND id <> $1',
        row["id"],
    )
    assert int(children) == 0, f"non-chain_source step emitted {children} children"

    signals = await wf_conn.fetch(
        "SELECT hold_epoch, status::text AS status, call_id "
        f'FROM "{wf_schema}".wf_signals WHERE workflow_id = $1 ORDER BY hold_epoch',
        flow_id,
    )
    assert len(signals) == 2, [dict(s) for s in signals]


@pytest.mark.parametrize(
    "caller_kind",
    [
        "plain_step",
        "map_source_step",
        "map_item",
        "route_source_step",
        "route_arm",
        "chain_step",
    ],
)
async def test_non_chain_source_steps_refuse_ctx_emit_batch(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    caller_kind: str,
) -> None:
    """Every non-``chain_source`` step body calling ``ctx.emit_batch`` fails
    deterministically on attempt 1 with ``EmitOutsideChainSourceError``,
    without burning retries, writing child rows, or checkpointing a cursor."""
    suffix = new_uuid().hex[:10]
    target_chain = _leaf_chain(caller_kind)

    async def _emit_one(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [
                chain_start(
                    target_chain,
                    {"n": 1},
                    map_index=0,
                    trace_id=f"refuse-{caller_kind}-{suffix}",
                )
            ],
            cursor={"page": 0},
        )

    app = WorkflowApp()
    wf_name = f"refuse_emit_{caller_kind}_{suffix}"
    expected_step_key = ""

    if caller_kind == "plain_step":
        expected_step_key = "plain"

        async def plain_body(ctx: StepContext) -> str:
            await _emit_one(ctx)
            return "ok"

        @app.workflow(wf_name)
        def _wf_plain() -> Promise[object]:
            return build(step(plain_body, key="plain", max_attempts=3))

    elif caller_kind == "map_source_step":
        expected_step_key = "map_src"

        async def map_src_body(ctx: StepContext) -> list[int]:
            await _emit_one(ctx)
            return [1]

        async def map_ok_item(ctx: StepContext, item: int) -> int:
            del ctx
            return item

        @app.workflow(wf_name)
        def _wf_map_src() -> Promise[object]:
            return build(map_source(step(map_src_body, key="map_src", max_attempts=3), map_ok_item))

    elif caller_kind == "map_item":
        expected_step_key = "ms.item"

        async def ms_body(ctx: StepContext) -> list[int]:
            del ctx
            return [1]

        async def emit_item_body(ctx: StepContext, item: int) -> int:
            del item
            await _emit_one(ctx)
            return 1

        @app.workflow(wf_name)
        def _wf_map_item() -> Promise[object]:
            return build(map_source(step(ms_body, key="ms"), emit_item_body, max_attempts=3))

    elif caller_kind == "route_source_step":
        expected_step_key = "route_src"

        async def route_src_body(ctx: StepContext) -> list[_RouteItem]:
            await _emit_one(ctx)
            return [_RouteItem(value=1)]

        async def route_ok_arm(ctx: StepContext, item: _RouteItem) -> int:
            del ctx
            return item.value

        @app.workflow(wf_name)
        def _wf_route_src() -> Promise[object]:
            return build(
                route(
                    step(route_src_body, key="route_src", max_attempts=3),
                    {_RouteItem: RouteArm(body=route_ok_arm)},
                )
            )

    elif caller_kind == "route_arm":
        expected_step_key = f"rs.item:{_RouteItem.__module__}.{_RouteItem.__qualname__}"

        async def rs_body(ctx: StepContext) -> list[_RouteItem]:
            del ctx
            return [_RouteItem(value=1)]

        async def emit_arm_body(ctx: StepContext, item: _RouteItem) -> int:
            del item
            await _emit_one(ctx)
            return 1

        @app.workflow(wf_name)
        def _wf_route_arm() -> Promise[object]:
            return build(
                route(
                    step(rs_body, key="rs"),
                    {_RouteItem: RouteArm(body=emit_arm_body)},
                )
            )

    elif caller_kind == "chain_step":
        expected_step_key = "bad_step"

        async def chain_step_body(ctx: StepContext, item: object) -> _Ok:
            del item
            await _emit_one(ctx)
            return _Ok.OK

        outer_chain = Chain(
            name=f"outer-chain-{suffix}",
            start="bad_step",
            steps={
                "bad_step": Step(
                    body=chain_step_body,
                    outcomes=_Ok,
                    route=Route({_Ok.OK: DONE}),
                )
            },
        )

        async def valid_source(ctx: StepContext) -> None:
            await ctx.emit_batch(
                [
                    chain_start(
                        outer_chain,
                        {"item": 0},
                        map_index=0,
                        trace_id=f"outer-{suffix}",
                    )
                ],
                cursor={"page": 0},
            )

        @app.workflow(wf_name)
        def _wf_chain_step() -> Promise[object]:
            return build(chain_source(outer_chain, valid_source, key="src"))

    else:
        raise AssertionError(f"unexpected caller_kind {caller_kind!r}")

    runner = FlowRunner(app.get(wf_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=50) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, expected_step_key)
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "EmitOutsideChainSourceError",
    ), dict(row)
    assert expected_step_key in (row["error_message"] or ""), dict(row)
    assert "chain_source" in (row["error_message"] or ""), dict(row)
    assert "emit_cursor" not in meta, meta

    ledgers = await _ledger_rows(wf_conn, wf_schema, flow_id, expected_step_key)
    assert [(r["attempt"], r["status"]) for r in ledgers] == [(1, "failed")], [
        dict(r) for r in ledgers
    ]

    emitted = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = 'leaf'",
        flow_id,
    )
    assert int(emitted) == 0, f"{caller_kind} emitted {emitted} unexpected child rows"


async def test_long_step_key_does_not_truncate_the_emit_refusal_remedy(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Terminal messages are capped at 500 characters, while wiring keys have
    no length cap. The diagnosis and remedy must precede the unbounded key so
    the durable record remains actionable instead of storing only that key."""
    suffix = new_uuid().hex[:10]
    long_key = f"long-{suffix}-" + "x" * 600

    async def plain_body(ctx: StepContext) -> None:
        await ctx.emit_batch([], cursor={})

    app = WorkflowApp()
    wf_name = f"refuse_emit_long_key_{suffix}"

    @app.workflow(wf_name)
    def wf() -> Promise[object]:
        return build(step(plain_body, key=long_key, max_attempts=3))

    runner = FlowRunner(app.get(wf_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, long_key)
    message = row["error_message"] or ""
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "EmitOutsideChainSourceError",
    ), dict(row)
    assert len(message) <= 500, dict(row)
    assert "chain_source" in message, dict(row)
    assert "Move the emit into a chain_source(...) body" in message, dict(row)
    assert "Offending node:" in message, dict(row)
    assert long_key[:32] in message, dict(row)


@pytest.mark.parametrize("form", ["direct", "taskgroup", "nested_taskgroup", "cause"])
@pytest.mark.parametrize("caller_kind", ["plain_step", "chain_step", "map_item"])
async def test_emit_backpressure_raised_outside_chain_source_fails_closed(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    caller_kind: str,
    form: str,
) -> None:
    """Direct and embedded ``EmitBackpressure`` raised from a non-``chain_source``
    step must fail closed on attempt 1 with ``EmitOutsideChainSourceError``,
    never parking and never resetting ``jobs.attempt = 0``. The ``map_item``
    case is the fork-spawned child (``node is None`` in the claim tail): the
    same refusal must hold where no compiled decl backs the row."""
    suffix = new_uuid().hex[:10]
    app = WorkflowApp()
    wf_name = f"bp_outside_{caller_kind}_{form}_{suffix}"
    expected_step_key = ""

    if caller_kind == "plain_step":
        expected_step_key = "plain_bp"

        async def plain_bp(ctx: StepContext) -> str:
            del ctx
            await _raise_backpressure_in_form(form)
            return "unreachable"

        @app.workflow(wf_name, max_in_flight=2)
        def _wf_plain() -> Promise[object]:
            return build(step(plain_bp, key="plain_bp", max_attempts=3))

    elif caller_kind == "map_item":
        expected_step_key = "mi.item"

        async def mi_source(ctx: StepContext) -> list[int]:
            del ctx
            return [1]

        async def mi_item(ctx: StepContext, item: int) -> int:
            del ctx, item
            await _raise_backpressure_in_form(form)
            return 1

        @app.workflow(wf_name, max_in_flight=2)
        def _wf_map_item() -> Promise[object]:
            return build(map_source(step(mi_source, key="mi"), mi_item, max_attempts=3))

    else:
        expected_step_key = "chain_bp"

        async def chain_bp(ctx: StepContext, item: object) -> _Ok:
            del ctx, item
            await _raise_backpressure_in_form(form)
            return _Ok.OK

        chain = Chain(
            name=f"bp-chain-{form}-{suffix}",
            start="chain_bp",
            steps={
                "chain_bp": Step(
                    body=chain_bp,
                    outcomes=_Ok,
                    route=Route({_Ok.OK: DONE}),
                )
            },
        )

        async def valid_source(ctx: StepContext) -> None:
            await ctx.emit_batch(
                [chain_start(chain, {"i": 0}, map_index=0, trace_id=f"bp-{suffix}")],
                cursor={"page": 0},
            )

        @app.workflow(wf_name, max_in_flight=2)
        def _wf_chain() -> Promise[object]:
            return build(chain_source(chain, valid_source, key="src"))

    runner = FlowRunner(app.get(wf_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id

    for _ in range(10):
        progressed = await runner.tick(flow_id)
        if not progressed:
            break

    row = await _node_row(wf_conn, wf_schema, flow_id, expected_step_key)
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "EmitOutsideChainSourceError",
    ), (
        f"non-chain_source {caller_kind} ({form}) must fail closed instead of parking: "
        f"status={row['status']!r} attempt={row['attempt']} error_class={row['error_class']!r} "
        f"blocking_reason={meta.get('blocking_reason')!r}"
    )
    assert expected_step_key in (row["error_message"] or ""), dict(row)
    assert "chain_source" in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta
    assert "wf_deferral" not in meta, meta
    assert "wf_emit_backpressure" not in meta, meta

    ledgers = await _ledger_rows(wf_conn, wf_schema, flow_id, expected_step_key)
    assert [(r["attempt"], r["status"], r["error_class"]) for r in ledgers] == [
        (1, "failed", "EmitOutsideChainSourceError")
    ], [dict(r) for r in ledgers]


async def test_exception_group_preserves_deterministic_precedence_outside_chain_source(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """When a non-``chain_source`` body raises an ``ExceptionGroup`` carrying
    ``EmitBackpressure`` BEFORE a deterministic refusal
    (``DuplicateSubstepError``), deterministic-error precedence holds: the
    node records ``DuplicateSubstepError`` on attempt 1 and never parks."""
    suffix = new_uuid().hex[:10]

    async def grouped_body(ctx: StepContext) -> str:
        del ctx
        raise ExceptionGroup(
            "mixed",
            [
                EmitBackpressure(page_width=1, bound=2, outstanding=2),
                DuplicateSubstepError("ctx.substep('dup') is already running"),
            ],
        )

    app = WorkflowApp()

    @app.workflow(f"grouped_det_prec_{suffix}", max_in_flight=2)
    def wf() -> Promise[object]:
        return build(step(grouped_body, key="mixed", max_attempts=3))

    runner = FlowRunner(app.get(f"grouped_det_prec_{suffix}"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, "mixed")
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "DuplicateSubstepError",
    ), dict(row)
    assert "dup" in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta


@pytest.mark.parametrize("node_kind", ["plain_step", "chain_source"])
async def test_direct_backpressure_preserves_deterministic_cause_precedence(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    node_kind: str,
) -> None:
    """A direct ``EmitBackpressure`` carrying a deterministic explicit cause
    must record that cause, not replace it with the emit-contract refusal.
    Deterministic-first classification applies to explicit ``__cause__``
    chains as well as exception groups."""
    suffix = new_uuid().hex[:10]
    chain = _leaf_chain(f"det-cause-{node_kind}")

    async def caused_body(ctx: StepContext) -> str:
        del ctx
        try:
            raise DuplicateSubstepError("ctx.substep('step_dup_cause') is already running")
        except DuplicateSubstepError as exc:
            raise EmitBackpressure(page_width=1, bound=2, outstanding=2) from exc

    app = WorkflowApp()

    wf_name = f"step_det_cause_prec_{node_kind}_{suffix}"

    @app.workflow(wf_name, max_in_flight=2)
    def wf() -> Promise[object]:
        if node_kind == "chain_source":
            return build(chain_source(chain, caused_body, key="mixed_cause", max_attempts=3))
        return build(step(caused_body, key="mixed_cause", max_attempts=3))

    runner = FlowRunner(app.get(wf_name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, "mixed_cause")
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "DuplicateSubstepError",
    ), dict(row)
    assert "step_dup_cause" in (row["error_message"] or ""), dict(row)
    assert "EmitOutsideChainSourceError" not in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta


@pytest.mark.parametrize("form", ["direct", "taskgroup", "cause"])
async def test_loop_body_emit_backpressure_fails_closed_as_emit_outside_chain_source(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    form: str,
) -> None:
    """A ``loop`` body raising ``EmitBackpressure`` (direct or embedded) must
    never park or reset ``jobs.attempt = 0``, and its loop-failure record must
    name ``EmitOutsideChainSourceError`` and the step key."""
    suffix = new_uuid().hex[:10]

    async def loop_bp(ctx: StepContext, carry: object) -> object:
        del ctx, carry
        await _raise_backpressure_in_form(form)
        return Done("unreachable")

    app = WorkflowApp()

    @app.workflow(f"loop_bp_{form}_{suffix}", max_in_flight=2)
    def wf() -> Promise[object]:
        return build(loop("spin", loop_bp, max_iterations=2, on_exhausted="fail"))

    runner = FlowRunner(app.get(f"loop_bp_{form}_{suffix}"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, "spin")
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "LoopBodyFailure",
    ), dict(row)
    assert "EmitOutsideChainSourceError" in (row["error_message"] or ""), dict(row)
    assert "spin" in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta
    assert "wf_deferral" not in meta, meta


async def test_loop_body_exception_group_preserves_deterministic_precedence(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """When a ``loop`` body raises an ``ExceptionGroup`` carrying
    ``EmitBackpressure`` BEFORE a deterministic refusal
    (``DuplicateSubstepError``), deterministic-error precedence holds."""
    suffix = new_uuid().hex[:10]

    async def loop_mixed(ctx: StepContext, carry: object) -> object:
        del ctx, carry
        raise ExceptionGroup(
            "mixed-loop",
            [
                EmitBackpressure(page_width=1, bound=2, outstanding=2),
                DuplicateSubstepError("ctx.substep('loop_dup') is already running"),
            ],
        )

    app = WorkflowApp()

    @app.workflow(f"loop_det_prec_{suffix}", max_in_flight=2)
    def wf() -> Promise[object]:
        return build(loop("spin", loop_mixed, max_iterations=2, on_exhausted="fail"))

    runner = FlowRunner(app.get(f"loop_det_prec_{suffix}"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, "spin")
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "LoopBodyFailure",
    ), dict(row)
    assert "DuplicateSubstepError" in (row["error_message"] or ""), dict(row)
    assert "loop_dup" in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta


async def test_loop_body_deterministic_cause_precedes_embedded_backpressure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A top-level deterministic refusal keeps precedence when its explicit
    ``__cause__`` is ``EmitBackpressure``. ``recorded is exc`` also holds
    when the deterministic refusal IS the top-level exception, so identity
    alone must not make the loop reclassify it as the emit-contract refusal."""
    suffix = new_uuid().hex[:10]

    async def loop_mixed(ctx: StepContext, carry: object) -> object:
        del ctx, carry
        try:
            raise EmitBackpressure(page_width=1, bound=2, outstanding=2)
        except EmitBackpressure as exc:
            raise DuplicateSubstepError("ctx.substep('loop_dup_cause') is already running") from exc

    app = WorkflowApp()

    @app.workflow(f"loop_det_cause_prec_{suffix}", max_in_flight=2)
    def wf() -> Promise[object]:
        return build(loop("spin", loop_mixed, max_iterations=2, on_exhausted="fail"))

    runner = FlowRunner(app.get(f"loop_det_cause_prec_{suffix}"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    assert await runner.drive(flow_id, max_ticks=20) == "terminal"

    row = await _node_row(wf_conn, wf_schema, flow_id, "spin")
    meta = _decode_meta(row["metadata"])
    assert (row["status"], row["attempt"], row["error_class"]) == (
        "failed",
        1,
        "LoopBodyFailure",
    ), dict(row)
    assert "DuplicateSubstepError" in (row["error_message"] or ""), dict(row)
    assert "loop_dup_cause" in (row["error_message"] or ""), dict(row)
    assert "EmitOutsideChainSourceError" not in (row["error_message"] or ""), dict(row)
    assert "blocking_reason" not in meta, meta

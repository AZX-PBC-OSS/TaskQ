"""Multi-process proofs for static-DAG run review, fork overrides, and run diff.

Two assembled scenarios run against real worker subprocesses on PostgreSQL:

1. A static DAG records redacted decisions on live workers and is inspected
   through ``RunReviewer`` (``get_run``, ``list_steps``, ``get_trace``,
   ``list_decisions``, and the redacted bounded ``get_step_io_view``). A
   parent/child actor fan-out through the same worker fleet is read back with
   ``JobInspector.get_job_tree``.
2. A mid-graph override fork seeds the upstream prefix at ``attempt=0`` with
   zero step-ledger and attempt rows, leaves the source run untouched, and is
   driven to completion by a live worker. The source and fork are compared with
   default zero-detoast ``diff_runs`` and a bounded, redacted ``diff_step``.

Validation, auth, redaction, pagination, and unsupported-target matrices stay
in ``tests/web_runs/`` and the workflow review PostgreSQL suites
(``tests/test_wf_review.py``, ``tests/test_wf_diff.py``,
``tests/test_wf_fork_run.py``). Streaming recovery never forks a graph and
lives in ``tests/system_e2e/test_wf_streaming_recovery.py``.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

from taskq import DecisionRecord, JobInspector, TaskQ, WalkBudget
from taskq.testing.fixtures import ModulePgSchema
from taskq.workflows import FlowRunner, RunClaim, RunReviewer, StepIOView, StepTarget
from tests._wf_fixtures import StatementRecordingPool
from tests.system_e2e._harness import WorkerProc
from tests.system_e2e._run_review_contract_app import (
    COMPILED,
    REVIEW_CANARY,
    REVIEW_CUSTOM_TOKEN,
    REVIEW_QUEUE,
    REVIEW_WORKFLOW,
    AdjustedRecord,
    ReviewInput,
)
from tests.system_e2e._run_review_contract_app import app as review_app
from tests.system_e2e._run_review_contract_lineage import (
    LINEAGE_CHILD_ACTOR,
    LINEAGE_PARENT_ACTOR,
    LineageParentPayload,
    lineage_parent,
)
from tests.system_e2e._run_review_contract_support import (
    RUN_REVIEW_WORKER_ENTRY,
    reap_workers,
    reset_contract_schema,
    spawn_contract_worker,
    wait_job_status,
    wait_jobs_terminal,
    wait_until,
)

pytestmark = [pytest.mark.system, pytest.mark.integration]

_NOTE_PADDING = "padding-" * 200


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_contract_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


def _assert_no_review_secrets(payload: object) -> None:
    rendered = payload if isinstance(payload, str) else json.dumps(payload, default=str)
    assert REVIEW_CANARY not in rendered
    assert REVIEW_CUSTOM_TOKEN not in rendered


def _json_object(raw: object) -> dict[str, Any]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict), f"expected a JSON object, got {decoded!r}"
    return decoded


async def _leader_exists(conn: asyncpg.Connection, schema: str) -> bool:
    value = await conn.fetchval(f'SELECT 1 FROM "{schema}".maintenance_leader')
    return value is not None


async def _create_flow(pool: asyncpg.Pool, schema: str, flow_input: ReviewInput) -> RunClaim:
    async with FlowRunner(COMPILED[REVIEW_WORKFLOW], pool, schema) as runner:
        return await runner.create_flow(input=flow_input)


async def _wait_root_succeeded(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: UUID,
    workers: list[WorkerProc],
) -> None:
    await wait_job_status(conn, schema, flow_id, "succeeded", workers=workers)


async def _actor_config_count(
    conn: asyncpg.Connection, schema: str, actor_names: tuple[str, ...]
) -> int:
    return int(
        await conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".actor_config WHERE actor = ANY($1::text[])',
            list(actor_names),
        )
    )


async def _child_ids(conn: asyncpg.Connection, schema: str, parent_id: UUID) -> list[UUID] | None:
    rows = await conn.fetch(
        f'SELECT id FROM "{schema}".jobs WHERE parent_id = $1 AND actor = $2 ORDER BY id',
        parent_id,
        LINEAGE_CHILD_ACTOR,
    )
    if len(rows) != 2:
        return None
    return [UUID(str(row["id"])) for row in rows]


async def _snapshot_run(
    pool: asyncpg.Pool, schema: str, flow_id: UUID
) -> tuple[tuple[object, ...], ...]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT id, step_key, map_index, status::text AS status_text, attempt, "
            "started_at, finished_at, payload::text AS payload_text, "
            "result::text AS result_text, metadata::text AS metadata_text, error_class "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 ORDER BY id",
            flow_id,
        )
    return tuple(tuple(row) for row in rows)


async def _step_rows(
    pool: asyncpg.Pool, schema: str, flow_id: UUID
) -> dict[tuple[str, int | None], asyncpg.Record]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT id, step_key, map_index, status::text AS status, attempt, "
            "started_at, finished_at, result, metadata "
            f'FROM "{schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key <> '__flow__' "
            "ORDER BY step_key, map_index",
            flow_id,
        )
    return {(str(row["step_key"]), row["map_index"]): row for row in rows}


async def _ledger_count(pool: asyncpg.Pool, schema: str, job_id: UUID) -> int:
    async with pool.acquire() as conn:
        return int(
            await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".wf_step_ledger WHERE job_id = $1', job_id
            )
        )


async def _attempt_count(pool: asyncpg.Pool, schema: str, job_id: UUID) -> int:
    async with pool.acquire() as conn:
        return int(
            await conn.fetchval(
                f'SELECT count(*)::int FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        )


@pytest.mark.timeout(300)
async def test_static_dag_review_and_actor_lineage_on_live_worker(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    workers: list[WorkerProc] = []
    conn = await asyncpg.connect(pg_dsn, server_settings={"statement_timeout": "30000"})
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker = await spawn_contract_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "review",
                entry=RUN_REVIEW_WORKER_ENTRY,
                queues=REVIEW_QUEUE,
                log_sink=tmp_path / "review.log",
            )
            workers.append(worker)
        await wait_until(
            "the worker fleet elected a maintenance leader",
            lambda: _leader_exists(conn, schema),
            workers=workers,
        )

        claim = await _create_flow(
            module_pg_pool,
            schema,
            ReviewInput(
                doc_id="doc-review",
                secret=REVIEW_CANARY,
                seed_score=10,
                note_padding=_NOTE_PADDING,
            ),
        )
        assert claim.created
        await _wait_root_succeeded(conn, schema, claim.flow_id, workers)

        reviewer = RunReviewer(module_pg_pool, schema, workflow_app=review_app)
        review = await reviewer.get_run(claim.flow_id)
        assert review is not None
        assert review.run_id == claim.flow_id
        assert review.workflow == REVIEW_WORKFLOW
        assert review.root_status == "succeeded"
        assert review.derived_status == "complete"
        assert review.step_count == 3
        assert review.steps_by_status == {"succeeded": 3}

        steps = await reviewer.list_steps(claim.flow_id)
        assert steps.next_cursor is None
        assert {item.step_key for item in steps.items} == {"intake", "transform", "finish"}
        for step in steps.items:
            assert step.status == "succeeded"
            assert step.attempt == 1
            assert step.has_result is True
            assert step.result_size_bytes is not None and step.result_size_bytes > 0
            assert step.wf_result_hash is not None

        trace = await reviewer.get_trace(claim.flow_id)
        assert trace.items
        assert all(
            earlier.occurred_at <= later.occurred_at
            for earlier, later in zip(trace.items, trace.items[1:], strict=False)
        )
        assert {"step.created", "step.started", "step.finished", "decision"} <= {
            event.kind for event in trace.items
        }
        decision_events = [event for event in trace.items if event.kind == "decision"]
        assert {event.name for event in decision_events} == {
            "intake.accepted",
            "transform.applied",
            "finish.completed",
        }
        for event in decision_events:
            assert event.origin == "actor"
            assert event.step_key in {"intake", "transform", "finish"}
            _assert_no_review_secrets(event.reason)
            _assert_no_review_secrets(event.data)
        assert any("[custom]" in (event.reason or "") for event in decision_events)

        decisions = await reviewer.list_decisions(claim.flow_id)
        assert decisions.decisions_possibly_pruned is False
        assert {record.name for record in decisions.items} == {
            "intake.accepted",
            "transform.applied",
            "finish.completed",
        }
        for record in decisions.items:
            assert isinstance(record, DecisionRecord)
            assert record.origin == "actor"
            assert record.step_key in {"intake", "transform", "finish"}
            _assert_no_review_secrets(record.reason)
            _assert_no_review_secrets(record.data)
            _assert_no_review_secrets(record.correlation_key)

        view = await reviewer.get_step_io_view(
            claim.flow_id,
            "finish",
            budget=WalkBudget(max_chars=300),
        )
        assert isinstance(view, StepIOView)
        assert view.step_key == "finish"
        assert view.status == "succeeded"
        assert view.result is not None and view.result.truncated is True
        assert view.result.redacted is True
        assert len(view.upstream) == 1
        assert view.upstream[0].step_key == "transform"
        assert view.upstream[0].value is not None
        assert view.upstream[0].value.truncated is True
        assert view.upstream[0].value.redacted is True
        serialized = json.dumps(
            {
                "input": view.input.value if view.input is not None else None,
                "result": view.result.value,
                "upstream": [
                    item.value.value if item.value is not None else None for item in view.upstream
                ],
            },
            default=str,
        )
        _assert_no_review_secrets(serialized)
        assert "[custom]" in serialized

        intake_view = await reviewer.get_step_io_view(
            claim.flow_id,
            "intake",
            budget=WalkBudget(max_chars=300),
        )
        assert intake_view is not None
        assert intake_view.input is not None and intake_view.input.truncated is True
        assert intake_view.input.redacted is True
        assert intake_view.result is not None and intake_view.result.truncated is True
        intake_serialized = json.dumps(
            {"input": intake_view.input.value, "result": intake_view.result.value},
            default=str,
        )
        _assert_no_review_secrets(intake_serialized)
        assert "[custom]" in intake_serialized

        await wait_until(
            "the worker boot sync wrote the lineage actor config rows",
            lambda: _actor_config_count(conn, schema, (LINEAGE_PARENT_ACTOR, LINEAGE_CHILD_ACTOR)),
            workers=workers,
        )
        async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
            parent = await client.enqueue(lineage_parent, LineageParentPayload(child_count=2))
        parent_id = parent.job_id
        await wait_job_status(conn, schema, parent_id, "succeeded", workers=workers)
        child_ids = await wait_until(
            "the parent body enqueued two child jobs",
            lambda: _child_ids(conn, schema, parent_id),
            workers=workers,
        )
        await wait_jobs_terminal(conn, schema, child_ids, workers=workers)

        inspector = JobInspector(module_pg_pool, schema)
        run_tree = await inspector.get_job_tree(claim.flow_id)
        assert run_tree is not None
        assert run_tree.root_job_id == claim.flow_id
        assert [node.job_id for node in run_tree.nodes] == [claim.flow_id]
        assert run_tree.lineage_complete is True

        tree = await inspector.get_job_tree(child_ids[0])
        assert tree is not None
        assert tree.requested_job_id == child_ids[0]
        assert tree.root_job_id == parent_id
        assert tree.lineage_complete is True
        assert tree.truncated is False
        assert tree.incomplete_reason is None
        nodes = {node.job_id: node for node in tree.nodes}
        assert set(nodes) == {parent_id, *child_ids}
        assert nodes[parent_id].parent_id is None
        assert nodes[parent_id].status == "succeeded"
        for child_id in child_ids:
            child = nodes[child_id]
            assert child.parent_id == parent_id
            assert child.actor == LINEAGE_CHILD_ACTOR
            assert child.status == "succeeded"
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()


@pytest.mark.timeout(300)
async def test_static_dag_fork_override_and_run_diff_on_live_worker(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    workers: list[WorkerProc] = []
    conn = await asyncpg.connect(pg_dsn, server_settings={"statement_timeout": "30000"})
    try:
        async with module_pg_pool.acquire() as spawn_conn:
            worker = await spawn_contract_worker(
                spawn_conn,
                pg_dsn,
                schema,
                "fork-review",
                entry=RUN_REVIEW_WORKER_ENTRY,
                queues=REVIEW_QUEUE,
                log_sink=tmp_path / "fork-review.log",
            )
            workers.append(worker)
        await wait_until(
            "the worker fleet elected a maintenance leader",
            lambda: _leader_exists(conn, schema),
            workers=workers,
        )

        source = await _create_flow(
            module_pg_pool,
            schema,
            ReviewInput(
                doc_id="doc-fork",
                secret=REVIEW_CANARY,
                seed_score=10,
                note_padding=_NOTE_PADDING,
            ),
        )
        assert source.created
        await _wait_root_succeeded(conn, schema, source.flow_id, workers)
        source_before = await _snapshot_run(module_pg_pool, schema, source.flow_id)

        reviewer = RunReviewer(module_pg_pool, schema, workflow_app=review_app)
        override = AdjustedRecord(
            note=f"{REVIEW_CUSTOM_TOKEN} override {REVIEW_CANARY}",
            padding="override-" * 100,
            doc_id="doc-fork",
            score=90,
        )
        fork = await reviewer.fork_run(
            source.flow_id,
            overrides={"transform": override},
            reason="replay with an adjusted transform score",
        )
        assert fork.claim.created
        assert fork.source_run_id == source.flow_id
        assert fork.seeded_steps == ("intake", "transform")
        assert fork.overridden_steps == ("transform",)
        assert fork.pending_steps == ("finish",)

        await _wait_root_succeeded(conn, schema, fork.claim.flow_id, workers)
        assert await _snapshot_run(module_pg_pool, schema, source.flow_id) == source_before

        rows = await _step_rows(module_pg_pool, schema, fork.claim.flow_id)
        assert set(rows) == {
            ("intake", None),
            ("transform", None),
            ("finish", None),
        }
        for step_key, expected_mode in (("intake", "copied"), ("transform", "overridden")):
            row = rows[(step_key, None)]
            metadata = _json_object(row["metadata"])
            seed = metadata["wf_fork_seed"]
            assert row["status"] == "succeeded"
            assert row["attempt"] == 0
            assert row["started_at"] is None
            assert seed["mode"] == expected_mode
            assert await _ledger_count(module_pg_pool, schema, row["id"]) == 0
            assert await _attempt_count(module_pg_pool, schema, row["id"]) == 0

        finish_row = rows[("finish", None)]
        assert finish_row["status"] == "succeeded"
        assert finish_row["attempt"] >= 1
        assert finish_row["started_at"] is not None
        assert await _attempt_count(module_pg_pool, schema, finish_row["id"]) >= 1

        finish_decisions = await reviewer.list_decisions(
            fork.claim.flow_id, target=StepTarget("finish")
        )
        assert [record.name for record in finish_decisions.items] == ["finish.completed"]
        finish_data = _json_object(finish_decisions.items[0].data)
        assert finish_data["score"] == 91

        recording_pool = StatementRecordingPool(module_pg_pool)
        recording_reviewer = RunReviewer(recording_pool, schema, workflow_app=review_app)
        diff = await recording_reviewer.diff_runs(source.flow_id, fork.claim.flow_id)
        assert diff.run_a == source.flow_id
        assert diff.run_b == fork.claim.flow_id
        assert diff.total_steps == 3
        assert diff.truncated is False
        by_key = {step.step_key: step for step in diff.steps}
        assert by_key["intake"].structural_status == "unchanged_seeded"
        assert by_key["intake"].value_status == "seeded_identical"
        assert by_key["transform"].structural_status == "overridden"
        assert by_key["transform"].value_status == "different"
        assert by_key["finish"].structural_status == "unchanged"
        assert by_key["finish"].value_status == "different"

        query_statements = [
            sql
            for sql, _args in recording_pool.statements
            if "from " in sql.lower() and "set_config" not in sql.lower()
        ]
        assert query_statements
        async with module_pg_pool.acquire() as inspect_conn:
            for statement in query_statements:
                prepared = await inspect_conn.prepare(statement)
                projected = {attribute.name for attribute in prepared.get_attributes()}
                assert {"payload", "result"}.isdisjoint(projected), (
                    f"default diff_runs projected payload/result columns: {projected}"
                )
        assert not any("a.result = b.result" in statement for statement in query_statements)

        step_diff = await reviewer.diff_step(
            source.flow_id,
            fork.claim.flow_id,
            "finish",
            budget=WalkBudget(max_chars=300),
            max_diff_ops=1,
        )
        assert step_diff.a is not None and step_diff.a.result is not None
        assert step_diff.b is not None and step_diff.b.result is not None
        assert step_diff.a.result.truncated is True
        assert step_diff.b.result.truncated is True
        assert len(step_diff.ops) == 1
        assert step_diff.ops_truncated is True
        assert step_diff.truncated is True
        serialized = json.dumps(
            {
                "a": step_diff.a.result.value,
                "b": step_diff.b.result.value,
                "ops": [
                    {"path": op.path, "a": op.a_value, "b": op.b_value} for op in step_diff.ops
                ],
            },
            default=str,
        )
        _assert_no_review_secrets(serialized)
        assert "[custom]" in serialized
    finally:
        try:
            reap_workers(workers)
        finally:
            await conn.close()

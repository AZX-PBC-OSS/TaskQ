"""Behavioural coverage for the workflow scale benchmark helpers."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import ClassVar

import pytest
from benchmarks import workflow_scale


def _explain_document() -> str:
    return json.dumps(
        [
            {
                "Planning Time": 0.42,
                "Execution Time": 3.5,
                "Plan": {
                    "Node Type": "Hash Join",
                    "Actual Rows": 7,
                    "Actual Loops": 1,
                    "Shared Hit Blocks": 15,
                    "Shared Read Blocks": 7,
                    "Shared Dirtied Blocks": 3,
                    "Plans": [
                        {
                            "Node Type": "Seq Scan",
                            "Relation Name": "jobs",
                            "Actual Rows": 100,
                            "Actual Loops": 1,
                            "Rows Removed by Filter": 25,
                            "Shared Hit Blocks": 10,
                            "Shared Read Blocks": 5,
                        },
                        {
                            "Node Type": "Index Scan",
                            "Relation Name": "jobs",
                            "Index Name": "jobs_pkey",
                            "Actual Rows": 7,
                            "Actual Loops": 1,
                            "Shared Hit Blocks": 1,
                            "Shared Read Blocks": 0,
                        },
                    ],
                },
            }
        ]
    )


def test_plan_summary_reports_scan_shapes_and_buffer_totals() -> None:
    summary = workflow_scale._summarize_explain(_explain_document())  # pyright: ignore[reportPrivateUsage]  # Why: the plan summarizer is the unit under test.

    assert summary["planning_time_ms"] == 0.42
    assert summary["execution_time_ms"] == 3.5
    assert summary["top_node_type"] == "Hash Join"
    assert summary["actual_rows"] == 7
    assert summary["shared_hit_blocks"] == 15
    assert summary["shared_read_blocks"] == 7
    assert summary["shared_dirtied_blocks"] == 3
    assert summary["seq_scan_relations"] == ["jobs"]
    assert summary["index_names"] == ["jobs_pkey"]
    assert summary["node_count"] == 3
    scan = next(node for node in summary["nodes"] if node["node_type"] == "Seq Scan")
    assert scan["relation"] == "jobs"
    assert scan["rows_removed_by_filter"] == 25


class _FakeTransaction:
    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def __aenter__(self) -> _FakeTransaction:
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()


class _FakeConnection:
    def transaction(self, *args: object, **kwargs: object) -> _FakeTransaction:
        return _FakeTransaction()

    async def fetch(self, sql: str, *args: object) -> list[object]:
        return []

    async def execute(self, sql: str, *args: object) -> None:
        return None

    async def fetchval(self, sql: str, *args: object) -> object:
        return _explain_document()


class _FakePool:
    open_connections: ClassVar[int] = 0

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[_FakeConnection, None]:
        _FakePool.open_connections += 1
        try:
            yield _FakeConnection()
        finally:
            _FakePool.open_connections -= 1


async def test_counting_pool_records_each_statement_and_measure_explains_queries() -> None:
    counting = workflow_scale._CountingPool(_FakePool())  # type: ignore[arg-type]  # Why: a duck-typed pool double supplies the acquire seam the proxy forwards.
    explain_conn = _FakeConnection()

    async def operation() -> int:
        async with counting.acquire(timeout=1.0) as conn:
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true)",
                "30s",
            )
            await conn.fetch("SELECT id FROM jobs WHERE id = $1", 7)
        return 7

    result, record = await workflow_scale._measure(  # pyright: ignore[reportPrivateUsage]  # Why: the measurement wrapper is the unit under test.
        "sample",
        counting,
        explain_conn,  # type: ignore[arg-type]  # Why: the fake connection supplies the explain fetchval seam.
        operation,
    )

    assert result == 7
    assert record["query_count"] == 2
    assert record["explained_statements"] == 1
    assert [plan["statement_index"] for plan in record["plans"]] == [1]
    assert counting.statements[1] == ("SELECT id FROM jobs WHERE id = $1", (7,))
    assert _FakePool.open_connections == 0


async def test_counting_pool_includes_transaction_round_trips() -> None:
    counting = workflow_scale._CountingPool(_FakePool())  # type: ignore[arg-type]  # Why: a duck-typed pool double supplies the acquire seam the proxy forwards.

    async def operation() -> None:
        async with (
            counting.acquire() as conn,
            conn.transaction(isolation="repeatable_read", readonly=True),
        ):
            await conn.fetch("SELECT id FROM jobs WHERE id = $1", 7)

    _, record = await workflow_scale._measure(  # pyright: ignore[reportPrivateUsage]  # Why: the measurement wrapper is the unit under test.
        "transactional_read",
        counting,
        _FakeConnection(),  # type: ignore[arg-type]  # Why: the fake connection supplies the explain fetchval seam.
        operation,
    )

    assert record["query_count"] == 3
    assert [sql for sql, _ in counting.statements] == [
        "BEGIN",
        "SELECT id FROM jobs WHERE id = $1",
        "COMMIT",
    ]
    assert record["explained_statements"] == 1


def test_rss_state_samples_on_cadence_and_appends_the_final_point(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    readings = iter([100, 110, 120, 130, 140])
    monkeypatch.setattr(workflow_scale, "read_rss_kib", lambda: next(readings))
    state = workflow_scale._RssState()  # pyright: ignore[reportPrivateUsage]  # Why: the sampling state is the unit under test.

    state.reset(sample_every=2)
    for _ in range(4):
        state.record_completion()
    state.finish()
    assert state.samples == [(2, 100), (4, 110)]

    state.reset(sample_every=3)
    for _ in range(4):
        state.record_completion()
    state.finish()
    assert state.samples == [(3, 120), (4, 130)]


@pytest.mark.parametrize(("keep", "expect_drop"), [(False, True), (True, False)])
async def test_managed_schema_drops_on_failure_unless_keep_is_requested(
    monkeypatch: pytest.MonkeyPatch, keep: bool, expect_drop: bool
) -> None:
    dropped: list[str] = []

    class Connection:
        async def close(self) -> None:
            pass

    async def fake_connect(dsn: str) -> Connection:
        return Connection()

    async def fake_apply_pending(conn: Connection, *, schema: str) -> None:
        pass

    async def fake_drop_schema(dsn: str, schema: str) -> None:
        dropped.append(schema)

    monkeypatch.setattr(workflow_scale.asyncpg, "connect", fake_connect)
    monkeypatch.setattr(workflow_scale, "apply_pending", fake_apply_pending)
    monkeypatch.setattr(workflow_scale, "drop_schema", fake_drop_schema)

    with pytest.raises(RuntimeError, match="body failed"):
        async with workflow_scale._managed_schema(  # pyright: ignore[reportPrivateUsage]  # Why: the cleanup context manager is the unit under test.
            "postgresql://caller-provided/taskq", "tq_test", keep=keep
        ):
            raise RuntimeError("body failed")

    assert bool(dropped) is expect_drop


def test_all_mode_expands_to_the_four_scale_modes() -> None:
    assert workflow_scale._selected_modes("all") == [  # pyright: ignore[reportPrivateUsage]  # Why: mode expansion is the unit under test.
        "dag",
        "stream",
        "rss",
        "review",
    ]
    assert workflow_scale._selected_modes("review") == ["review"]  # pyright: ignore[reportPrivateUsage]  # Why: mode expansion is the unit under test.

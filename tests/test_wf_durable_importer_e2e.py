# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The durable importer, proved end to end through the real workflow path.

The pattern this module proves is the one the transaction-joining emit and the
all-emitted barrier exist for: a paged ``chain_source`` that writes its own
application rows and the page's workflow emit in ONE caller-owned transaction
per page, crashes mid-stream, resumes from its committed checkpoint, and hands
the drained chain's exact account to a downstream commit step that commits the
final application state.

Nothing here is self-assembled: the run is created by ``FlowRunner.create_flow``,
every node is claimed and finalized by the runner, the pages are emitted by the
real ``ctx.emit_batch(..., conn=conn)``, and the barrier is released by the
engine's own reactive release. The pins are observations of PostgreSQL rows, the
app's own tables, and the body's page/attempt log — never of statement text.

The capacity arithmetic that makes the tight bound bite: the bound is
``max_in_flight=2`` and each page carries one record. A body entry that emits
three pages back to back materialises 1, then 2 live chain rows, so the third
page's whole-page admission (2 live + 1) exceeds the bound and the source is
PARKED — a real saturation park, resumable from its committed cursor, never a
ladder failure.
"""

from __future__ import annotations

import enum
import json
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.retry import RetryPolicy
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    ExecutionPolicy,
    FlowRunner,
    Promise,
    RetrySpec,
    Route,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    step,
)

pytestmark = pytest.mark.integration

#: The importer's placement — deliberately NOT the workflow default
#: ``actor="wf"`` / ``queue="default"``, so the barrier's inheritance is an
#: observable fact rather than a coincidence.
SOURCE_ACTOR = "import-runner"
SOURCE_QUEUE = "import-q"

#: The run's whole-page bound: tight on purpose (one record per page).
MAX_IN_FLIGHT = 2

#: One record per page, so page index and record identity agree and a page's
#: staging rows are the record's own application rows.
PAGES: tuple[tuple[int, ...], ...] = ((0,), (1,), (2,), (3,))

#: The page whose caller transaction is killed after the emit ran but before
#: the commit: a real mid-stream crash, with page 0 already committed.
CRASH_PAGE = 1

BARRIER_KEY = "import.barrier"
COMMIT_KEY = "commit_import"


class _Stage(enum.Enum):
    OK = "ok"


# ── the importer's application side ─────────────────────────────────────


@dataclass
class _Importer:
    """The body's own application handles (a workflow body owns its
    connections; the runner hands it only the workflow context) plus the
    observations this module reads back."""

    pool: asyncpg.Pool | None = None
    schema: str = ""
    chain: Chain | None = None
    crashed: bool = False
    emit_log: list[tuple[int, int]] = field(default_factory=list)


_IMPORTER = _Importer()


async def _stage_page(conn: asyncpg.Connection, page: int) -> None:
    """The application's own write for one page — a staging row per record."""
    await conn.executemany(
        f'INSERT INTO "{_IMPORTER.schema}".import_record (record_no, page) VALUES ($1, $2)',
        [(record_no, page) for record_no in PAGES[page]],
    )


def _crash_mid_transaction(page: int) -> bool:
    """Whether THIS page's transaction must die before the commit.

    One-shot: the first body entry that reaches the crash page kills its own
    backend, so the page's application rows, children, edges and cursor are
    rolled back by the server while every earlier page stays committed.
    """
    if _IMPORTER.crashed or page != CRASH_PAGE:
        return False
    _IMPORTER.crashed = True
    return True


async def _durable_import_body(ctx: StepContext) -> None:
    """The paged durable importer: read the committed checkpoint through the
    caller's connection, then one application-write + emit transaction per
    page, resuming after the crash page exactly where the checkpoint says."""
    assert _IMPORTER.pool is not None
    assert _IMPORTER.chain is not None
    async with _IMPORTER.pool.acquire() as conn:
        async with conn.transaction():
            seen = await ctx.cursor(conn=conn)
        start = int(seen.get("page", -1)) + 1
        for page in range(start, len(PAGES)):
            async with conn.transaction():
                await _stage_page(conn, page)
                await ctx.emit_batch(
                    [
                        chain_start(
                            _IMPORTER.chain,
                            {"record_no": record_no, "page": page},
                            map_index=record_no,
                            trace_id=f"import-record-{record_no}",
                        )
                        for record_no in PAGES[page]
                    ],
                    cursor={"page": page},
                    conn=conn,
                )
                _IMPORTER.emit_log.append((page, ctx.attempt))
                if _crash_mid_transaction(page):
                    await conn.execute(
                        "SELECT pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid())"
                    )


async def _normalize(ctx: StepContext, item: object) -> _Stage:
    return _Stage.OK


async def _load(ctx: StepContext, item: object) -> _Stage:
    return _Stage.OK


def _durable_chain() -> Chain:
    """The multi-step chain each imported record flows through."""
    return Chain(
        name="durable-import-enrichment",
        start="normalize",
        steps={
            "normalize": Step(
                body=_normalize,
                outcomes=_Stage,
                route=Route({_Stage.OK: "load"}),
            ),
            "load": Step(body=_load, outcomes=_Stage, route=Route({_Stage.OK: DONE})),
        },
    )


async def _commit_import(ctx: StepContext, summary: ChainBarrierSummary) -> dict[str, object]:
    """The downstream commit step: refuse a summary that does not account for
    the staged application rows, then commit the final state — every staged
    row's committed flag and the run's manifest — in ONE transaction."""
    assert _IMPORTER.pool is not None
    async with _IMPORTER.pool.acquire() as conn, conn.transaction():
        staged = int(
            await conn.fetchval(f'SELECT count(*) FROM "{_IMPORTER.schema}".import_record')
        )
        if staged != summary.emitted_records:
            raise AssertionError(
                f"{staged} staged application rows but the barrier accounts for "
                f"{summary.emitted_records} emitted records"
            )
        await conn.execute(
            f'UPDATE "{_IMPORTER.schema}".import_record SET committed = true WHERE NOT committed'
        )
        await conn.execute(
            f'INSERT INTO "{_IMPORTER.schema}".import_manifest '
            "(flow_id, source_key, emitted_records, succeeded_records, failed_records, "
            "cancelled_records, cursor, staged_rows) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)",
            ctx.flow_id,
            summary.source_key,
            summary.emitted_records,
            summary.succeeded_records,
            summary.failed_records,
            summary.cancelled_records,
            json.dumps(summary.cursor),
            staged,
        )
    return summary.model_dump()


def _workflow_app() -> WorkflowApp:
    app = WorkflowApp()

    @app.workflow("durable_import_flow", max_in_flight=MAX_IN_FLIGHT)
    def flow() -> Promise[dict[str, object]]:
        assert _IMPORTER.chain is not None
        src = chain_source(
            _IMPORTER.chain,
            _durable_import_body,
            key="import",
            actor=SOURCE_ACTOR,
            queue=SOURCE_QUEUE,
            policy=ExecutionPolicy(
                # The crash is a body failure, so the resume is a real retry:
                # a short curve keeps the pin fast without skipping the ladder.
                retry=RetrySpec(
                    policy=RetryPolicy(
                        max_attempts=3, base=timedelta(milliseconds=100), cap=timedelta(seconds=1)
                    )
                )
            ),
        )
        barrier = chain_barrier(src)
        committed = step(_commit_import, barrier, key=COMMIT_KEY)
        return build(committed)

    return app


# ── observation helpers ─────────────────────────────────────────────────


async def _prepare_application_tables(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{schema}".import_record ('
        "record_no bigint NOT NULL, page bigint NOT NULL, "
        "committed boolean NOT NULL DEFAULT false)"
    )
    await conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{schema}".import_manifest ('
        "flow_id uuid PRIMARY KEY, source_key text NOT NULL, "
        "emitted_records integer NOT NULL, succeeded_records integer NOT NULL, "
        "failed_records integer NOT NULL, cancelled_records integer NOT NULL, "
        "cursor jsonb NOT NULL, staged_rows integer NOT NULL, "
        "committed_at timestamptz NOT NULL DEFAULT clock_timestamp())"
    )
    await conn.execute(f'TRUNCATE "{schema}".import_record, "{schema}".import_manifest')


def _document(raw: object) -> dict[str, Any]:
    document = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(document, dict), document
    return document


async def _row(conn: asyncpg.Connection, schema: str, flow_id: JobId, key: str) -> dict[str, Any]:
    raw = await conn.fetchrow(
        f"SELECT id, status::text AS status, actor, queue, deps_pending, metadata, result "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1::uuid AND step_key = $2",
        flow_id,
        key,
    )
    assert raw is not None, f"no {key!r} row for run {flow_id}"
    record = dict(raw)
    record["metadata"] = _document(record["metadata"])
    record["result"] = _document(record["result"])
    return record


async def _chain_rows(
    conn: asyncpg.Connection, schema: str, flow_id: JobId
) -> dict[str, list[dict[str, Any]]]:
    raw = await conn.fetch(
        f"SELECT step_key, map_index, status::text AS status, trace_id "
        f"FROM \"{schema}\".jobs WHERE (metadata->>'flow_id')::uuid = $1::uuid "
        "AND step_key = ANY($2::text[]) ORDER BY step_key, map_index",
        flow_id,
        ["normalize", "load"],
    )
    grouped: dict[str, list[dict[str, Any]]] = {"normalize": [], "load": []}
    for row in raw:
        grouped[str(row["step_key"])].append(dict(row))
    return grouped


# ── the end-to-end journey ──────────────────────────────────────────────


@pytest.mark.integration
async def test_the_durable_importer_crashes_mid_stream_and_resumes_through_its_barrier(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """One paged importer run under ``max_in_flight=2``:

    1. pages commit one caller-owned transaction at a time, each staging its
       application row and emitting its chain start with the same commit;
    2. the second page's transaction dies on a real backend termination after
       its emit ran — the page's app row, child, edge and cursor all roll back
       while page 0 stays committed;
    3. the retry resumes from ``ctx.cursor(conn=conn)`` and re-emits ONLY the
       lost page, so the application rows and the chain starts each land
       exactly once;
    4. the third page of a body entry exceeds the two-row bound and the source
       is parked (never failed), then promoted back and finished;
    5. the chain's last leaf releases ``chain_barrier(src)`` once; the barrier
       inherits and executes on the source's non-default placement and hands
       its exact summary to the commit step;
    6. the commit step writes the manifest and flips every staged row's
       committed flag in one transaction, and the reconstructed application
       state agrees with the summary's counts.
    """
    await _prepare_application_tables(wf_conn, wf_schema)
    _IMPORTER.pool = wf_pool
    _IMPORTER.schema = wf_schema
    _IMPORTER.chain = _durable_chain()
    _IMPORTER.crashed = False
    _IMPORTER.emit_log = []

    app = _workflow_app()
    runner = FlowRunner(
        app.get("durable_import_flow"),
        wf_pool,
        wf_schema,
        lock_lease=timedelta(seconds=60),
    )
    try:
        flow_id = (await runner.create_flow()).flow_id
        assert await runner.drive(flow_id) == "terminal"
    finally:
        await runner.aclose()
        _IMPORTER.pool = None
        _IMPORTER.schema = ""
        _IMPORTER.chain = None

    # ── the source: real retry after the crash, final checkpoint committed ──
    source = await _row(wf_conn, wf_schema, flow_id, "import")
    assert source["status"] == "succeeded", source
    assert (source["actor"], source["queue"]) == (SOURCE_ACTOR, SOURCE_QUEUE), source
    assert source["metadata"]["emit_cursor"] == {"page": len(PAGES) - 1}, source["metadata"]

    # The crash log: page 1 was entered by the crashing attempt and again by
    # the resumed one; no other page was ever re-emitted.
    assert [page for page, _attempt in _IMPORTER.emit_log].count(CRASH_PAGE) == 2, (
        _IMPORTER.emit_log
    )
    assert [page for page, _attempt in _IMPORTER.emit_log].count(0) == 1, _IMPORTER.emit_log
    assert {attempt for page, attempt in _IMPORTER.emit_log if page == CRASH_PAGE} == {1, 2}, (
        _IMPORTER.emit_log
    )

    # ── the saturation park: durable evidence, never a ladder failure ──────
    awaited = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'import' AND status = 'awaited'",
        flow_id,
    )
    assert int(awaited) >= 1, "the over-bound page never parked the source"
    failed_ledgers = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND step_key = 'import' AND status = 'failed'",
        flow_id,
    )
    # Exactly the crashed attempt burned a ladder attempt; the park and its
    # resume are refunded, so the source's logical attempt never advances for
    # saturation.
    assert int(failed_ledgers) == 1, failed_ledgers

    # ── the barrier: released once, on the source's placement ─────────────
    barrier = await _row(wf_conn, wf_schema, flow_id, BARRIER_KEY)
    assert barrier["status"] == "succeeded", barrier
    assert (barrier["actor"], barrier["queue"]) == (SOURCE_ACTOR, SOURCE_QUEUE), barrier
    assert barrier["deps_pending"] == 0
    assert "blocking_reason" not in barrier["metadata"], barrier["metadata"]
    assert barrier["metadata"]["wf_barrier_source"] == "import", barrier["metadata"]
    released = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1',
        barrier["id"],
    )
    assert int(released) == 1, "the barrier was not released exactly once"
    executions = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_step_ledger WHERE flow_id = $1 AND step_key = $2',
        flow_id,
        BARRIER_KEY,
    )
    assert int(executions) == 1, "the barrier body did not execute exactly once"

    # ── the summary handed downstream ─────────────────────────────────────
    summary = {
        "source_key": "import",
        "emitted_records": len(PAGES),
        "succeeded_records": len(PAGES),
        "failed_records": 0,
        "cancelled_records": 0,
        "cursor": {"page": len(PAGES) - 1},
    }
    commit = await _row(wf_conn, wf_schema, flow_id, COMMIT_KEY)
    assert commit["status"] == "succeeded", commit
    assert commit["result"]["value"] == summary, commit["result"]

    # ── the run finished through the barrier ─────────────────────────────
    root_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "succeeded", root_status

    # ── the chain: every record's each hop exactly once, all succeeded ────
    hops = await _chain_rows(wf_conn, wf_schema, flow_id)
    expected_records = {record_no for page in PAGES for record_no in page}
    for step_key, rows in hops.items():
        assert len(rows) == len(expected_records), (step_key, rows)
        assert {row["map_index"] for row in rows} == expected_records, (step_key, rows)
        assert all(row["status"] == "succeeded" for row in rows), (step_key, rows)
        assert {str(row["trace_id"]) for row in rows} == {
            f"import-record-{record_no}" for record_no in expected_records
        }, (step_key, rows)

    # ── the application state, reconstructed against the summary ──────────
    staged = await wf_conn.fetch(
        f'SELECT record_no, page, committed FROM "{wf_schema}".import_record ORDER BY record_no'
    )
    assert [int(row["record_no"]) for row in staged] == sorted(expected_records), (
        "the application rows are not exactly the emitted records (a duplicate "
        "or a lost row): "
        f"{[int(row['record_no']) for row in staged]}"
    )
    assert {(int(row["record_no"]), int(row["page"])) for row in staged} == {
        (record_no, page) for page, records in enumerate(PAGES) for record_no in records
    }, "a staged row was written under the wrong page (a re-emit drifted)"
    assert all(bool(row["committed"]) for row in staged), (
        "the commit step did not commit every staged row"
    )

    manifest = await wf_conn.fetchrow(
        f"SELECT source_key, emitted_records, succeeded_records, failed_records, "
        f'cancelled_records, cursor, staged_rows FROM "{wf_schema}".import_manifest '
        "WHERE flow_id = $1",
        flow_id,
    )
    assert manifest is not None, "the commit step wrote no manifest"
    assert {
        "source_key": manifest["source_key"],
        "emitted_records": int(manifest["emitted_records"]),
        "succeeded_records": int(manifest["succeeded_records"]),
        "failed_records": int(manifest["failed_records"]),
        "cancelled_records": int(manifest["cancelled_records"]),
        "cursor": _document(manifest["cursor"]),
    } == summary, dict(manifest)
    assert int(manifest["staged_rows"]) == len(staged) == summary["emitted_records"], dict(manifest)

"""Compact, deterministic smoke tests for the retained adoption examples.

DocShelf and LedgerWatch each run one clean happy-path batch through real
worker subprocesses against a per-test migrated PostgreSQL schema. Their
chaos, crash, and soak drill modules under ``examples/*/tests`` stay intact
for human runs.
"""

# ruff: noqa: S608  # Why: SQL interpolates only the fixture-minted schema identifier; every value is bound.

from __future__ import annotations

import asyncio
import secrets
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    build_worker_env,
    decode_json_object,
    wait_until,
)

from taskq import new_uuid
from taskq.migrate import apply_pending_locked
from taskq.testing.pg import drop_schema_bounded
from taskq.workflows import FlowRunner, HitlClient

pytestmark = [pytest.mark.examples, pytest.mark.integration]

REPO_ROOT = Path(__file__).resolve().parents[1]
PROCESS_ENVIRONMENT = DemoEnvironment(
    dsn="postgresql://example.invalid/taskq", schema="adoption_process"
)
TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "crashed", "abandoned"})
POOL_CLOSE_TIMEOUT_SECONDS = 5.0

DOCSHELF_ENV: dict[str, str] = {
    "DOCSHELF_FLAKE_RATE": "0",
    "DOCSHELF_TIMEOUT_RATE": "0",
    "DOCSHELF_EXTRACT_TIMEOUT_S": "1.0",
    "DOCSHELF_DELAY_MIN_S": "0",
    "DOCSHELF_DELAY_MAX_S": "0",
    "DOCSHELF_SUB_MIN_S": "0",
    "DOCSHELF_SUB_MAX_S": "0",
    "DOCSHELF_EXTRACT_ATTEMPTS": "8",
    "DOCSHELF_INNER_RETRIES": "10",
    "DOCSHELF_MANY_CHUNKS": "4",
    "DOCSHELF_SUB_WAIT_S": "120",
    "DOCSHELF_REINDEX_CRON": "0 3 * * *",
    "DOCSHELF_HAPPY_DOCS": "50",
    "DOCSHELF_FLAKE_DOCS": "500",
}

LEDGERWATCH_ENV: dict[str, str] = {
    "LW_PROFILE": "clean",
    "LW_APPROVAL_WINDOW_S": "300",
    "LW_RECON_DELAY_S": "60",
    "LW_ENRICH_MAX_ATTEMPTS": "6",
    "LW_ENRICH_CLIENT_RETRIES": "8",
}

DOCSHELF_DOC_CHUNKS: dict[str, int] = {
    "adopt-02": 11,
    "adopt-07": 9,
    "adopt-12": 2,
}


@dataclass(frozen=True, slots=True)
class AdoptionDatabase:
    """One test's isolated schema on the module database plus its pool."""

    dsn: str
    schema: str
    pool: asyncpg.Pool


async def _finish_cleanup[T](cleanup: Awaitable[T]) -> T:
    """Finish mandatory teardown before propagating caller cancellation."""
    cleanup_task = asyncio.ensure_future(cleanup)
    try:
        return await asyncio.shield(cleanup_task)
    except asyncio.CancelledError:
        await cleanup_task
        raise


async def _cleanup_adoption_database(dsn: str, schema: str, pool: asyncpg.Pool | None) -> None:
    try:
        if pool is not None:
            try:
                await asyncio.wait_for(pool.close(), timeout=POOL_CLOSE_TIMEOUT_SECONDS)
            except (TimeoutError, asyncio.CancelledError):
                pool.terminate()
                raise
    finally:
        await drop_schema_bounded(dsn, schema)


@pytest_asyncio.fixture
async def adoption_database(pg_dsn: str) -> AsyncIterator[AdoptionDatabase]:
    """Create, migrate, and drop a dedicated PostgreSQL schema per test."""
    schema = f"adoption_{secrets.token_hex(6)}"
    pool: asyncpg.Pool | None = None
    try:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f'CREATE SCHEMA "{schema}"'
            )  # Why: the schema is a locally minted token_hex identifier, never caller input.
        finally:
            await conn.close()
        await apply_pending_locked(pg_dsn, schema=schema, phase="pre")
        await apply_pending_locked(pg_dsn, schema=schema, phase="post")
        pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=8)
        assert pool is not None
        yield AdoptionDatabase(dsn=pg_dsn, schema=schema, pool=pool)
    finally:
        await _finish_cleanup(_cleanup_adoption_database(pg_dsn, schema, pool))


@asynccontextmanager
async def running_worker(
    environment: DemoEnvironment,
    *,
    name: str,
    argv: Sequence[str],
    queues: Sequence[str],
    log_path: Path,
    extra_env: Mapping[str, str],
) -> AsyncGenerator[WorkerProcess, None]:
    """Run one real worker subprocess and tear it down on every exit path."""
    env = build_worker_env(
        environment,
        queues=queues,
        workflows_enabled=True,
        max_concurrency=8,
        extra_env=extra_env,
    )
    label = f"adoption-{name}-{new_uuid()}"
    env["TASKQ_WORKER_LABEL"] = label
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_handle = log_path.open("ab")
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=str(REPO_ROOT),
            env=env,
            stdout=log_handle,
            stderr=log_handle,
            start_new_session=True,
        )
    finally:
        log_handle.close()

    worker = WorkerProcess(proc=proc, log_path=log_path, worker_label=label)
    try:
        yield worker
    except BaseException:
        await _finish_cleanup(worker.stop())
        raise
    else:
        returncode = await _finish_cleanup(worker.stop())
        if returncode != 0:
            raise RuntimeError(
                f"worker pid {worker.pid} exited {returncode} during shutdown; "
                f"log tail:\n{worker.log_tail()}"
            )


async def test_running_worker_stops_process_when_body_fails(
    tmp_path: Path,
) -> None:
    """A failing caller still reaps the worker it started."""
    workers: list[WorkerProcess] = []
    try:
        with pytest.raises(RuntimeError, match="stop the worker body"):
            async with running_worker(
                PROCESS_ENVIRONMENT,
                name="body-failure",
                argv=[
                    sys.executable,
                    "-c",
                    "import threading; threading.Event().wait()",
                ],
                queues=(),
                log_path=tmp_path / "body-failure.log",
                extra_env={},
            ) as worker:
                workers.append(worker)
                raise RuntimeError("stop the worker body")
        assert workers[0].proc.returncode is not None
    finally:
        if workers and workers[0].is_running():
            workers[0].proc.kill()
        if workers:
            await workers[0].proc.wait()


async def test_running_worker_completes_shutdown_when_caller_is_cancelled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation during shutdown cannot abandon a live worker process."""
    stop_started = asyncio.Event()
    finish_stop = asyncio.Event()
    stop_finished = asyncio.Event()
    real_stop = WorkerProcess.stop

    async def stop_after_release(worker: WorkerProcess) -> int:
        stop_started.set()
        await finish_stop.wait()
        returncode = await real_stop(worker)
        stop_finished.set()
        return returncode

    monkeypatch.setattr(WorkerProcess, "stop", stop_after_release)
    workers: list[WorkerProcess] = []
    ready_path = tmp_path / "shutdown-child-ready"

    async def child_ready() -> bool | None:
        return ready_path.exists() or None

    async def run_worker() -> None:
        async with running_worker(
            PROCESS_ENVIRONMENT,
            name="shutdown-cancellation",
            argv=[
                sys.executable,
                "-c",
                "import pathlib, signal, sys, threading; "
                "signal.signal(signal.SIGTERM, lambda _sig, _frame: sys.exit(0)); "
                f"pathlib.Path({str(ready_path)!r}).write_text('ready'); "
                "threading.Event().wait()",
            ],
            queues=(),
            log_path=tmp_path / "shutdown-cancellation.log",
            extra_env={},
        ) as worker:
            workers.append(worker)
            await wait_until(
                "the shutdown child to install its signal handler",
                child_ready,
                budget_seconds=5.0,
                worker=worker,
            )

    task = asyncio.create_task(run_worker())
    try:
        await stop_started.wait()
        task.cancel()
        finish_stop.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stop_finished.is_set()
        assert workers[0].proc.returncode == 0
    finally:
        finish_stop.set()
        if workers:
            proc = workers[0].proc
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


class _Connection:
    async def execute(self, *args: object, **kwargs: object) -> None:
        return None

    async def close(self) -> None:
        return None


class _Pool:
    def __init__(self, *, hang_on_close: bool = False) -> None:
        self.hang_on_close = hang_on_close
        self.closed = False
        self.terminated = False

    async def close(self) -> None:
        if self.hang_on_close:
            await asyncio.Event().wait()
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True


def _patch_adoption_database_boundaries(
    monkeypatch: pytest.MonkeyPatch, pool: _Pool, dropped_schemas: list[str]
) -> None:
    async def fake_connect(*args: object, **kwargs: object) -> _Connection:
        return _Connection()

    async def fake_create_pool(*args: object, **kwargs: object) -> _Pool:
        return pool

    async def fake_migrate(*args: object, **kwargs: object) -> None:
        return None

    async def fake_drop(dsn: str, schema: str) -> None:
        dropped_schemas.append(schema)

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    monkeypatch.setattr(asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr("tests.test_adoption_examples.apply_pending_locked", fake_migrate)
    monkeypatch.setattr("tests.test_adoption_examples.drop_schema_bounded", fake_drop)
    monkeypatch.setattr("tests.test_adoption_examples.POOL_CLOSE_TIMEOUT_SECONDS", 0.01)


async def test_adoption_database_terminates_a_hung_pool_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stuck observation pool cannot prevent bounded schema teardown."""
    pool = _Pool(hang_on_close=True)
    dropped_schemas: list[str] = []
    _patch_adoption_database_boundaries(monkeypatch, pool, dropped_schemas)
    fixture = adoption_database.__wrapped__(  # type: ignore[reportFunctionMemberAccess]  # Why: pytest's runtime fixture wrapper preserves __wrapped__, but its stub exposes only FunctionType.
        "postgresql://example.invalid/taskq"
    )
    database = await anext(fixture)

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.2):
            await anext(fixture)

    assert pool.terminated
    assert dropped_schemas == [database.schema]


async def test_adoption_database_finishes_schema_drop_when_teardown_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation during teardown cannot interrupt the schema drop."""
    pool = _Pool()
    dropped_schemas: list[str] = []
    _patch_adoption_database_boundaries(monkeypatch, pool, dropped_schemas)
    drop_started = asyncio.Event()
    finish_drop = asyncio.Event()
    drop_finished = False

    async def gated_drop(dsn: str, schema: str) -> None:
        nonlocal drop_finished
        drop_started.set()
        await finish_drop.wait()
        dropped_schemas.append(schema)
        drop_finished = True

    monkeypatch.setattr("tests.test_adoption_examples.drop_schema_bounded", gated_drop)
    fixture = adoption_database.__wrapped__(  # type: ignore[reportFunctionMemberAccess]  # Why: pytest's runtime fixture wrapper preserves __wrapped__, but its stub exposes only FunctionType.
        "postgresql://example.invalid/taskq"
    )
    database = await anext(fixture)
    teardown = asyncio.create_task(anext(fixture))
    try:
        await drop_started.wait()
        teardown.cancel()
        finish_drop.set()
        with pytest.raises(asyncio.CancelledError):
            await teardown

        assert drop_finished
        assert pool.closed
        assert dropped_schemas == [database.schema]
    finally:
        finish_drop.set()
        if not teardown.done():
            teardown.cancel()
            with suppress(asyncio.CancelledError):
                await teardown


async def await_flow_terminal(
    database: AdoptionDatabase,
    flow_id: str,
    *,
    description: str,
    worker: WorkerProcess,
    budget_seconds: float = 120.0,
) -> str:
    async def terminal() -> str | None:
        status = await database.pool.fetchval(
            f'SELECT status::text FROM "{database.schema}".jobs WHERE id = $1',
            UUID(flow_id),
        )
        if status in TERMINAL_STATUSES:
            return str(status)
        return None

    return await wait_until(
        description,
        terminal,
        budget_seconds=budget_seconds,
        worker=worker,
    )


async def test_docshelf_clean_batch_end_to_end(
    adoption_database: AdoptionDatabase,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clean DocShelf batch covers routes, chunk extraction, and child flows."""
    for key, value in DOCSHELF_ENV.items():
        monkeypatch.setenv(key, value)

    from examples.docshelf import store
    from examples.docshelf.app import SHELF_APP, deliver_batch
    from examples.docshelf.config import DOCSHELF_QUEUES
    from examples.docshelf.models import DeliveryBatch, DocPayload, ShelfDigest

    database = adoption_database
    schema = database.schema
    await store.ensure_tables(database.pool, schema)
    docs = [
        DocPayload(doc_id=doc_id, content=f"adoption smoke document {doc_id} " * 6)
        for doc_id in DOCSHELF_DOC_CHUNKS
    ]
    delivery_id = "adopt-docshelf"
    runner = FlowRunner(SHELF_APP.get("docshelf_batch"), database.pool, database.schema)

    async with running_worker(
        DemoEnvironment(dsn=database.dsn, schema=database.schema),
        name="docshelf",
        argv=[
            sys.executable,
            "-m",
            "taskq",
            "worker",
            "--actors",
            "examples.docshelf.worker_entry:ACTORS",
        ],
        queues=DOCSHELF_QUEUES,
        log_path=tmp_path / "docshelf-worker.log",
        extra_env=DOCSHELF_ENV,
    ) as worker:
        flow_ids = await deliver_batch(
            database.pool,
            schema,
            DeliveryBatch(delivery_id=delivery_id, docs=docs),
        )
        assert len(flow_ids) == 1
        flow_id = flow_ids[0]
        status = await await_flow_terminal(
            database,
            flow_id,
            description="the clean DocShelf batch terminal",
            worker=worker,
        )
        assert status == "succeeded"

        links = [
            link
            for link in await store.child_links(database.pool, schema)
            if link["parent_run_id"] == flow_id
        ]
        assert sorted(link["doc_id"] for link in links) == ["adopt-02", "adopt-07"]
        for link in links:
            child_status = await await_flow_terminal(
                database,
                link["child_run_id"],
                description=f"the DocShelf child flow for {link['doc_id']} terminal",
                worker=worker,
            )
            assert child_status == "succeeded"

    remaining_workers = await database.pool.fetchval(
        f'SELECT count(*) FROM "{schema}".workers',
    )
    assert int(remaining_workers) == 0

    digest = ShelfDigest.model_validate(await runner.result(flow_id))
    expected = ShelfDigest(
        delivery_id=delivery_id,
        contracts_published=["adopt-02"],
        ledger_entries=["adopt-07"],
        quarantined=["adopt-12"],
        failed_children=[],
        expired_children=[],
        total_docs=3,
        total_chunks=sum(DOCSHELF_DOC_CHUNKS.values()),
        child_flows_spawned=2,
    )
    assert digest == expected

    document_rows = await database.pool.fetch(
        f'SELECT doc_id FROM "{schema}".docshelf_documents ORDER BY doc_id',
    )
    assert [str(row["doc_id"]) for row in document_rows] == ["adopt-02", "adopt-07", "adopt-12"]

    digest_row = await database.pool.fetchrow(
        f'SELECT digest FROM "{schema}".docshelf_digests WHERE delivery_id = $1',
        delivery_id,
    )
    assert digest_row is not None
    assert decode_json_object(digest_row["digest"]) == digest.model_dump()

    call_summary = await store.api_call_summary(database.pool, schema)
    expected_chunk_keys = {
        f"{doc_id}:{index}"
        for doc_id, chunk_count in DOCSHELF_DOC_CHUNKS.items()
        for index in range(chunk_count)
    }
    assert set(call_summary) == expected_chunk_keys
    assert all(outcomes == {"start": 1, "success": 1} for outcomes in call_summary.values())

    sub_rows = await database.pool.fetch(
        f'SELECT doc_id, payload FROM "{schema}".docshelf_sub_results'
        " WHERE parent_run_id = $1 ORDER BY doc_id",
        flow_id,
    )
    assert [str(row["doc_id"]) for row in sub_rows] == ["adopt-02", "adopt-07"]
    assert all(decode_json_object(row["payload"])["kind"] == "sub_done" for row in sub_rows)


def test_ledgerwatch_clean_profile_disables_injected_dynamics() -> None:
    """The recorded clean profile injects no flakes, hangs, or latency."""
    from examples.ledgerwatch.config import CLEAN_PROFILE

    profile = CLEAN_PROFILE.labeled()
    assert {
        key: profile[key]
        for key in ("flake_rate", "timeout_rate", "latency_min_s", "latency_max_s")
    } == {
        "flake_rate": 0.0,
        "timeout_rate": 0.0,
        "latency_min_s": 0.0,
        "latency_max_s": 0.0,
    }


async def test_ledgerwatch_clean_batch_end_to_end(
    adoption_database: AdoptionDatabase,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clean LedgerWatch batch covers approval, routing, and the typed report."""
    for key, value in LEDGERWATCH_ENV.items():
        monkeypatch.setenv(key, value)

    from examples.ledgerwatch.app import app
    from examples.ledgerwatch.client import submit_batch
    from examples.ledgerwatch.config import ALL_QUEUES
    from examples.ledgerwatch.feed import BatchSpec, build_batch
    from examples.ledgerwatch.models import ApprovedTxn, CompletionReport
    from examples.ledgerwatch.store import bootstrap

    database = adoption_database
    schema = database.schema
    await bootstrap(database.pool, schema)
    batch = build_batch(BatchSpec(batch_id="adopt-smoke", count=4, high_every=2))
    runner = FlowRunner(app.get("ledger_watch"), database.pool, schema)

    async with running_worker(
        DemoEnvironment(dsn=database.dsn, schema=database.schema),
        name="ledgerwatch",
        argv=[sys.executable, "-m", "examples.ledgerwatch.worker"],
        queues=ALL_QUEUES,
        log_path=tmp_path / "ledgerwatch-worker.log",
        extra_env=LEDGERWATCH_ENV,
    ) as worker:
        claim = await submit_batch(database.pool, schema, batch)
        assert claim.kind == "created"
        flow_id = str(claim.flow_id)
        status = await await_flow_terminal(
            database,
            flow_id,
            description="the clean LedgerWatch batch terminal",
            worker=worker,
        )
        assert status == "succeeded"

        report = CompletionReport.model_validate(await runner.result(flow_id))
        expected = CompletionReport(
            batch_id="adopt-smoke",
            total=4,
            cleared=["adopt-smoke-T00001", "adopt-smoke-T00003"],
            pending_review=["adopt-smoke-T00000", "adopt-smoke-T00002"],
            failed=[],
        )
        assert report == expected

        batch_row = await database.pool.fetchrow(
            f'SELECT txn_count FROM "{schema}".lw_batches WHERE batch_id = $1',
            batch.batch_id,
        )
        assert batch_row is not None
        assert int(batch_row["txn_count"]) == 4

        stored_report_raw = await database.pool.fetchval(
            f'SELECT report FROM "{schema}".lw_reports WHERE batch_id = $1',
            batch.batch_id,
        )
        stored_report = decode_json_object(stored_report_raw)
        assert CompletionReport.model_validate(stored_report) == expected

        enrichment_rows = await database.pool.fetch(
            f'SELECT txn_id, call_index, outcome FROM "{schema}".lw_enrich_calls'
            " WHERE txn_id LIKE $1 ORDER BY txn_id",
            f"{batch.batch_id}-%",
        )
        assert [str(row["txn_id"]) for row in enrichment_rows] == [
            "adopt-smoke-T00000",
            "adopt-smoke-T00001",
            "adopt-smoke-T00002",
            "adopt-smoke-T00003",
        ]
        assert all(int(row["call_index"]) == 0 for row in enrichment_rows)
        assert all(row["outcome"] == "ok" for row in enrichment_rows)

        review_rows = await database.pool.fetch(
            "SELECT id, payload->'wf_input'->>'txn_id' AS txn_id"
            f' FROM "{schema}".jobs'
            " WHERE step_key = '__flow__' AND metadata->>'workflow' = 'txn_review'"
            " AND payload->'wf_input'->>'batch_id' = $1"
            " ORDER BY txn_id",
            batch.batch_id,
        )
        assert [str(row["txn_id"]) for row in review_rows] == expected.pending_review

        hitl = HitlClient(database.pool, schema=schema)

        async def ready_holds() -> list[tuple[str, str, str]] | None:
            if len(review_rows) != 2:
                return None
            found: list[tuple[str, str, str]] = []
            for row in review_rows:
                holds = await hitl.list(str(row["id"]))
                if len(holds) != 1:
                    return None
                found.append((str(row["id"]), str(row["txn_id"]), holds[0].hold_id))
            return found

        holds = await wait_until(
            "the LedgerWatch review holds",
            ready_holds,
            budget_seconds=120.0,
            worker=worker,
        )
        review_runner = FlowRunner(app.get("txn_review"), database.pool, schema)
        for review_id, txn_id, hold_id in holds:
            delivery = await hitl.resolve(
                hold_id,
                {"approved": True, "reviewer": "adoption-reviewer"},
            )
            assert delivery.status == "delivered"
            review_status = await await_flow_terminal(
                database,
                review_id,
                description=f"the LedgerWatch review run for {txn_id} terminal",
                worker=worker,
            )
            assert review_status == "succeeded"
            verdict = ApprovedTxn.model_validate(await review_runner.result(review_id))
            assert verdict == ApprovedTxn(
                kind="approved",
                txn_id=txn_id,
                reviewer="adoption-reviewer",
            )

        escalated = await database.pool.fetchval(
            f'SELECT count(*) FROM "{schema}".lw_compliance_queue WHERE batch_id = $1',
            batch.batch_id,
        )
        assert int(escalated) == 0

    remaining_workers = await database.pool.fetchval(
        f'SELECT count(*) FROM "{schema}".workers',
    )
    assert int(remaining_workers) == 0

"""Behavioral integration proofs for the flows demo.

The static DAG, streaming chain, review/fork/diff flow, and web sidecar run
against a shared migrated PostgreSQL schema through their real CLIs and real
worker subprocesses. The workflow scenario tests inspect durable rows and
public review APIs independently of the example's own evidence line.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import pytest_asyncio
from examples._demo_runtime import DemoEnvironment, build_tool_env, run_command, wait_until

from taskq import JobInspector
from taskq.workflows import FlowRunner, RunReviewer, StepTarget

pytestmark = [pytest.mark.examples, pytest.mark.integration]

REPO_ROOT = Path(__file__).resolve().parents[1]
_STAGE_TABLE = "flows_demo_stream_stage"


async def _sweep_leftover_workers(conn: asyncpg.Connection, schema: str) -> None:
    """Kill leftover worker process groups registered in *schema* after a test."""
    from taskq.constants import require_schema

    require_schema(schema)
    async with asyncio.timeout(10.0):
        worker_rows = await conn.fetch(
            f'SELECT pid FROM "{schema}".workers'  # noqa: S608  # Why: require_schema validated the identifier.
        )
    for row in worker_rows:
        pid = int(row["pid"])
        if pid == os.getpid():
            continue
        with contextlib.suppress(ProcessLookupError, PermissionError):
            if hasattr(os, "killpg"):
                os.killpg(pid, signal.SIGKILL)
            else:
                os.kill(pid, signal.SIGKILL)


@pytest_asyncio.fixture
async def demo_environment(
    module_pg_schema: Any,
    wf_conn: asyncpg.Connection,
) -> AsyncIterator[DemoEnvironment]:
    """The demo target bound to the test module's migrated schema."""
    environment = DemoEnvironment(
        dsn=module_pg_schema.pg_dsn,
        schema=module_pg_schema.schema_name,
    )
    try:
        yield environment
    finally:
        await _sweep_leftover_workers(wf_conn, environment.schema)


@pytest_asyncio.fixture
async def clean_application_table(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> AsyncIterator[None]:
    """Reset taskq tables through ``wf_conn`` and drop the demo's app table."""
    await wf_conn.execute(f'DROP TABLE IF EXISTS "{wf_schema}".{_STAGE_TABLE}')
    yield
    await wf_conn.execute(f'DROP TABLE IF EXISTS "{wf_schema}".{_STAGE_TABLE}')


async def _invoke_cli(
    environment: DemoEnvironment,
    module: str,
    *args: str,
    budget_seconds: float = 120.0,
) -> list[dict[str, Any]]:
    returncode, stdout, stderr = await run_command(
        [sys.executable, "-m", module, *args],
        env=build_tool_env(environment),
        budget_seconds=budget_seconds,
    )
    assert returncode == 0, (
        f"{module} {' '.join(args)} exited {returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}"
    )
    records: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        if not line.startswith("EVIDENCE "):
            continue
        payload = json.loads(line[len("EVIDENCE ") :])
        assert isinstance(payload, dict), payload
        records.append(payload)
    assert records, f"{module} printed no EVIDENCE line\nstdout:\n{stdout}\nstderr:\n{stderr}"
    return records


def _evidence(records: list[dict[str, Any]], scenario: str) -> dict[str, Any]:
    matches = [record for record in records if record.get("scenario") == scenario]
    assert len(matches) == 1, records
    return matches[0]


def _decoded(value: object) -> dict[str, Any]:
    decoded = json.loads(value) if isinstance(value, str) else value
    assert isinstance(decoded, dict), decoded
    return decoded


async def test_static_workflow_runs_on_real_worker(
    demo_environment: DemoEnvironment,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """One static run: collect, typed route, review loop, child flow, timer,
    unique_for, run reservation, terminal hook, and durable decisions."""
    from examples.flows_demo.app import (
        DEMO_ITEMS,
        DOOMED_ITEM,
        RUN_LOCK,
        SUMMARY_WORKFLOW_NAME,
        WORKFLOW_NAME,
        Digest,
        flows_app,
    )

    records = await _invoke_cli(
        demo_environment, "examples.flows_demo.run_demo", "--scenario", "static"
    )
    evidence = _evidence(records, "static")
    run_id = str(evidence["run_id"])

    assert evidence["status"] == "succeeded"
    assert evidence["identity_key"].startswith("flows-demo-")
    assert evidence["dedup_reason"] == "unique_for"
    assert evidence["dedup_flow_id"] == run_id
    assert evidence["published"] == sorted(DEMO_ITEMS)
    assert evidence["routed_channels"] == ["media", "text"]
    assert evidence["review_note"] == "approve: ship it"
    assert "fired_by=timer" in str(evidence["cooldown"])
    assert "4 items across media, text" in str(evidence["child_summary"])
    assert evidence["terminal_outcome"] == "succeeded"
    assert len(evidence["child_flow_ids"]) == 1

    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=flows_app)
    run = await reviewer.get_run(run_id)
    assert run is not None
    assert run.workflow == WORKFLOW_NAME
    assert run.root_status == "succeeded"
    assert run.derived_status == "complete"
    assert len(run.child_flow_ids) == 1
    assert any(hold.signal_name == "Approval" and hold.status == "delivered" for hold in run.holds)

    child = await reviewer.get_run(run.child_flow_ids[0])
    assert child is not None
    assert child.workflow == SUMMARY_WORKFLOW_NAME
    assert child.root_status == "succeeded"

    steps = (await reviewer.list_steps(run_id, limit=200)).items
    map_children = [step for step in steps if step.step_key == "source.item"]
    assert len(map_children) == 5
    failed_children = [step for step in map_children if step.status == "failed"]
    assert len(failed_children) == 1
    assert failed_children[0].attempt == 1
    assert DOOMED_ITEM in (failed_children[0].error_message or "")
    assert all(
        step.status == "succeeded" for step in map_children if step is not failed_children[0]
    )

    join_row = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'source.join'",
        run_id,
    )
    assert join_row is not None
    join_meta = _decoded(join_row["metadata"])
    failures = join_meta["failures"]
    assert len(failures) == 1
    assert failures[0]["node_key"] == "source.item"
    assert failures[0]["policy"] == "collect"

    decisions = (await reviewer.list_decisions(run_id)).items
    decision_names = {decision.name for decision in decisions}
    assert {
        "batch.received",
        "route.text",
        "route.media",
        "summary.requested",
        "report.built",
        "run.terminal",
    } <= decision_names
    terminal = next(decision for decision in decisions if decision.name == "run.terminal")
    assert terminal.outcome == "succeeded"
    child_decisions = (await reviewer.list_decisions(run.child_flow_ids[0])).items
    assert any(decision.name == "summary.produced" for decision in child_decisions)

    runner = FlowRunner(flows_app.get(WORKFLOW_NAME), wf_pool, wf_schema)
    digest = Digest.model_validate(await runner.result(run_id))
    assert digest.published == sorted(DEMO_ITEMS)
    assert digest.routed_channels == ["media", "text"]

    root_row = await wf_conn.fetchrow(
        f'SELECT metadata, required_worker_schema FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        run_id,
    )
    assert root_row is not None
    root_meta = _decoded(root_row["metadata"])
    assert root_meta["run_reservations"] == [RUN_LOCK.name]
    assert int(root_row["required_worker_schema"]) >= 4
    slots = await wf_conn.fetch(
        f'SELECT job_id FROM "{wf_schema}".reservation_slots '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        "WHERE bucket_name = $1 ORDER BY slot_index",
        RUN_LOCK.name,
    )
    assert len(slots) == RUN_LOCK.slots
    assert all(slot["job_id"] is None for slot in slots)
    trace = await reviewer.get_trace(run_id, limit=200)
    assert trace.items


async def test_static_review_rejections_stop_at_iteration_bound(
    demo_environment: DemoEnvironment,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    tmp_path: Path,
) -> None:
    """Three rejected reviews exhaust the example's bounded loop and fail the run."""
    from examples._demo_runtime import wait_until
    from examples.flows_demo.runtime import (
        TERMINAL_STATUSES,
        create_static_run,
        running_flows_worker,
    )

    from taskq.workflows import HitlClient, RunReview

    async with running_flows_worker(
        demo_environment,
        scenario="static",
        max_concurrency=4,
        log_path=tmp_path / "worker.log",
    ) as worker:
        claim = await create_static_run(wf_pool, wf_schema)
        flow_id = str(claim.flow_id)
        reviewer = RunReviewer(wf_pool, wf_schema)
        hitl = HitlClient(wf_pool, wf_schema)
        resolved: set[str] = set()

        async def reject_review_holds() -> RunReview | None:
            run = await reviewer.get_run(flow_id)
            if run is None:
                return None
            if run.root_status in TERMINAL_STATUSES:
                return run
            for hold in await hitl.list(run=flow_id):
                if hold.signal_name != "Approval" or hold.hold_id in resolved:
                    continue
                assert len(resolved) < 3, "the review loop requested a fourth rejection"
                delivery = await hitl.resolve(
                    hold.hold_id,
                    {"verdict": "reject", "note": "revise"},
                    principal="flows-demo:test",
                )
                assert delivery.status == "delivered"
                resolved.add(hold.hold_id)
            return None

        run = await wait_until(
            "the bounded review loop to exhaust",
            reject_review_holds,
            budget_seconds=120.0,
            worker=worker,
        )

    assert run.root_status == "failed"
    assert len(resolved) == 3
    steps = (await reviewer.list_steps(flow_id, limit=200)).items
    review = next(step for step in steps if step.step_key == "review")
    assert review.status == "failed"
    assert review.error_class == "IterationLimitExhausted"


def test_streaming_spec_rejects_pages_wider_than_capacity() -> None:
    """Reject an impossible page at the input boundary instead of failing its run."""
    from examples.flows_demo.streaming import MAX_IN_FLIGHT, StreamingSpec
    from pydantic import ValidationError

    assert StreamingSpec(page_size=MAX_IN_FLIGHT).page_size == MAX_IN_FLIGHT
    with pytest.raises(ValidationError, match="page_size"):
        StreamingSpec(page_size=MAX_IN_FLIGHT + 1)


async def test_flows_teardown_backstop_kills_leftover_worker_process_group() -> None:
    """The teardown backstop terminates leftover worker process groups and skips this process."""
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import threading; threading.Event().wait()",
        start_new_session=(os.name == "posix"),
    )

    class _FakeWorkerRowsConn:
        async def fetch(self, query: str) -> list[dict[str, int]]:
            assert '"flows_demo_test".workers' in query
            return [{"pid": proc.pid}, {"pid": os.getpid()}]

    try:
        await _sweep_leftover_workers(
            _FakeWorkerRowsConn(),  # type: ignore[arg-type]  # Why: minimal fetch double for teardown sweep.
            "flows_demo_test",
        )
        returncode = await asyncio.wait_for(proc.wait(), timeout=5.0)
        assert returncode is not None
    finally:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_streaming_chain_runs_on_real_worker(
    demo_environment: DemoEnvironment,
    clean_application_table: None,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """One streaming run: caller-owned page transactions, backpressure park
    and resume, cursor checkpoint, and barrier conservation."""
    from examples.flows_demo.streaming import (
        DEFAULT_PAGE_SIZE,
        DEFAULT_PAGES,
        MAX_IN_FLIGHT,
        STAGE_TABLE,
        STREAMING_WORKFLOW_NAME,
        StreamingReport,
        streaming_app,
    )

    records = await _invoke_cli(
        demo_environment, "examples.flows_demo.run_demo", "--scenario", "streaming"
    )
    evidence = _evidence(records, "streaming")
    run_id = str(evidence["run_id"])
    total_records = DEFAULT_PAGES * DEFAULT_PAGE_SIZE

    assert evidence["status"] == "succeeded"
    assert evidence["source_key"] == "stream_source"
    assert evidence["emitted_records"] == total_records
    assert evidence["succeeded_records"] == total_records
    assert evidence["failed_records"] == 0
    assert evidence["cancelled_records"] == 0
    assert evidence["cursor"] == {"page": DEFAULT_PAGES - 1}
    assert evidence["processed_records"] == total_records
    assert evidence["stage_records"] == total_records

    stage_rows = await wf_conn.fetch(
        f'SELECT record_id, page, flagged, processed FROM "{wf_schema}".{STAGE_TABLE} '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        "WHERE run_id = $1 ORDER BY record_id",
        run_id,
    )
    assert len(stage_rows) == total_records
    assert [int(row["record_id"]) for row in stage_rows] == list(range(total_records))
    assert sorted({int(row["page"]) for row in stage_rows}) == list(range(DEFAULT_PAGES))
    assert all(bool(row["processed"]) for row in stage_rows)
    flagged = [int(row["record_id"]) for row in stage_rows if bool(row["flagged"])]
    assert flagged == [index for index in range(total_records) if index % 4 == 2]

    compiled = streaming_app.get(STREAMING_WORKFLOW_NAME)
    assert compiled.max_in_flight == MAX_IN_FLIGHT
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    report = StreamingReport.model_validate(await runner.result(run_id))
    assert report.emitted_records == total_records
    assert report.processed_records == total_records
    assert report.cursor == {"page": DEFAULT_PAGES - 1}

    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=streaming_app)
    steps = (await reviewer.list_steps(run_id, limit=200)).items
    screen_steps = [step for step in steps if step.step_key == "screen"]
    index_steps = [step for step in steps if step.step_key == "index"]
    quarantine_steps = [step for step in steps if step.step_key == "quarantine"]
    assert len(screen_steps) == total_records
    assert len(index_steps) == total_records - len(flagged)
    assert len(quarantine_steps) == len(flagged)
    assert all(step.status == "succeeded" for step in screen_steps)

    # The page width equals max_in_flight, so page one cannot fit until every
    # page zero branch has terminalized: the page one child row is created
    # after page zero's last terminal timestamp.
    first_page_rows = [step for step in steps if step.map_index in {0, 1, 2}]
    page_one_screen = next(step for step in screen_steps if step.map_index == DEFAULT_PAGE_SIZE)
    assert first_page_rows
    assert all(step.finished_at is not None for step in first_page_rows)
    assert max(step.finished_at for step in first_page_rows) <= page_one_screen.created_at
    assert any(step.step_key == "commit" and step.status == "succeeded" for step in steps)


async def test_streaming_backpressure_rolls_back_refused_page(
    demo_environment: DemoEnvironment,
    clean_application_table: None,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    tmp_path: Path,
) -> None:
    """A refused page leaves no stage rows, then resumes from its last commit."""
    from examples._demo_runtime import wait_until
    from examples.flows_demo.runtime import (
        prepare_environment,
        running_flows_worker,
        wait_for_terminal_run,
    )
    from examples.flows_demo.streaming import (
        DEFAULT_PAGE_SIZE,
        DEFAULT_PAGES,
        STAGE_TABLE,
        STREAMING_WORKFLOW_NAME,
        StreamingReport,
        StreamingSpec,
        streaming_app,
    )

    await prepare_environment(demo_environment, streaming=True)
    runner = FlowRunner(
        streaming_app.get(STREAMING_WORKFLOW_NAME),
        wf_pool,
        wf_schema,
    )
    reviewer = RunReviewer(wf_pool, wf_schema)
    async with running_flows_worker(
        demo_environment,
        scenario="streaming",
        max_concurrency=1,
        log_path=tmp_path / "worker.log",
    ) as worker:
        claim = await runner.create_flow(input=StreamingSpec())
        flow_id = str(claim.flow_id)

        async def refused_page_stage_rows() -> asyncpg.Record | None:
            steps = (await reviewer.list_steps(flow_id, limit=200)).items
            source = next((step for step in steps if step.step_key == "stream_source"), None)
            if source is None or source.blocking_reason != "backpressure":
                return None
            # Recheck the park and read the stage rows in one statement. A
            # promoted source clears the marker before its next page commits,
            # so a row returned here is a consistent refused-page snapshot.
            return await wf_pool.fetchrow(
                f"SELECT metadata->'emit_cursor'->>'page' AS cursor_page, "  # noqa: S608  # Why: validated schema and constant table identifiers; values are bound.
                f"ARRAY(SELECT DISTINCT page FROM "
                f'"{wf_schema}".{STAGE_TABLE} WHERE run_id = $1 ORDER BY page) AS pages '
                f'FROM "{wf_schema}".jobs '
                "WHERE id = $2 AND metadata->>'blocking_reason' = 'backpressure'",
                flow_id,
                source.job_id,
            )

        refused = await wait_until(
            "the streaming source to park a refused page",
            refused_page_stage_rows,
            budget_seconds=120.0,
            worker=worker,
        )
        assert refused["cursor_page"] is not None
        cursor_page = int(refused["cursor_page"])
        assert cursor_page >= 0
        assert list(refused["pages"]) == list(range(cursor_page + 1))

        review = await wait_for_terminal_run(wf_pool, wf_schema, flow_id, worker)
        assert review.root_status == "succeeded"
        report = StreamingReport.model_validate(await runner.result(claim.flow_id))
        assert report.emitted_records == DEFAULT_PAGE_SIZE * DEFAULT_PAGES
        assert report.processed_records == report.emitted_records
        assert report.stage_records == report.emitted_records


async def test_review_fork_and_diff_static_workflow(
    demo_environment: DemoEnvironment,
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """The review CLI inspects, forks, and diffs the static graph through the
    public reviewer and inspector surfaces."""
    from examples.flows_demo.app import flows_app

    records = await _invoke_cli(demo_environment, "examples.flows_demo.review_run")
    evidence = _evidence(records, "review")
    base_run_id = str(evidence["base_run_id"])
    fork_run_id = str(evidence["fork_run_id"])

    assert evidence["base_status"] == "succeeded"
    assert evidence["fork_status"] == "succeeded"
    assert fork_run_id != base_run_id
    assert "batch.received" in evidence["base_decision_names"]
    assert "batch.received" in evidence["inspector_decision_names"]
    assert evidence["fork_published"] == ["item-alpha", "item-beta"]
    assert "2 items across media, text" in str(evidence["fork_child_summary"])
    assert "classify" in evidence["overridden_steps"]
    assert evidence["pending_steps"]
    assert evidence["fork_links"] == [fork_run_id]
    assert evidence["diff_total_steps"] > 0
    assert any(
        step.startswith("classify:None:overridden:") for step in evidence["diff_changed_steps"]
    ), evidence["diff_changed_steps"]
    assert evidence["diff_step_ops"]

    reviewer = RunReviewer(wf_pool, wf_schema, workflow_app=flows_app)
    base_run = await reviewer.get_run(base_run_id)
    fork_run = await reviewer.get_run(fork_run_id)
    assert base_run is not None and base_run.root_status == "succeeded"
    assert fork_run is not None and fork_run.root_status == "succeeded"
    assert fork_run.forked_from_run_id is not None
    assert str(fork_run.forked_from_run_id) == base_run_id

    forks = await reviewer.list_forks(base_run_id, limit=50)
    assert [str(link.run_id) for link in forks.items] == [fork_run_id]
    assert "classify" in forks.items[0].overridden_steps

    diff = await reviewer.diff_runs(base_run_id, fork_run_id)
    classify_diff = next(
        step for step in diff.steps if step.step_key == "classify" and step.map_index is None
    )
    assert classify_diff.structural_status == "overridden"
    step_diff = await reviewer.diff_step(base_run_id, fork_run_id, "classify")
    assert step_diff.ops
    assert not step_diff.truncated

    steps = (await reviewer.list_steps(base_run_id, limit=200)).items
    source_step = next(step for step in steps if step.step_key == "source")
    inspector = JobInspector(wf_pool, wf_schema)
    inspector_decisions = (await inspector.list_decisions(source_step.job_id)).items
    assert any(decision.name == "batch.received" for decision in inspector_decisions)
    trace = await reviewer.get_trace(base_run_id, limit=200)
    assert any(
        event.decision is not None and event.decision.name == "batch.received"
        for event in trace.items
    )
    assert (await reviewer.list_decisions(base_run_id, target=StepTarget.parse("source"))).items

    fork_row = await wf_conn.fetchrow(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        fork_run_id,
    )
    assert fork_row is not None
    fork_meta = _decoded(fork_row["metadata"])
    assert fork_meta["wf_fork"]["forked_from_run_id"] == base_run_id


async def test_run_demo_completes_worker_cleanup_on_repeated_sigterm(
    demo_environment: DemoEnvironment,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """Repeated termination signals cannot strand the demo's worker subprocess."""
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "examples.flows_demo.run_demo",
        "--scenario",
        "static",
        cwd=str(REPO_ROOT),
        env=build_tool_env(demo_environment),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    worker_pid: int | None = None
    try:

        async def registered_worker_pid() -> int | None:
            return await wf_pool.fetchval(f'SELECT pid FROM "{wf_schema}".workers LIMIT 1')  # noqa: S608  # Why: the schema is the fixture-validated identifier.

        worker_pid = await wait_until(
            "the flows demo worker to register",
            registered_worker_pid,
            budget_seconds=30.0,
        )
        proc.send_signal(signal.SIGTERM)
        with contextlib.suppress(ProcessLookupError):
            proc.send_signal(signal.SIGTERM)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=40.0)

        remaining = await wf_pool.fetchval(f'SELECT count(*) FROM "{wf_schema}".workers')  # noqa: S608  # Why: the schema is the fixture-validated identifier.
        assert proc.returncode == 143, f"stdout:\n{stdout.decode()}\nstderr:\n{stderr.decode()}"
        assert remaining == 0
        with pytest.raises(ProcessLookupError):
            os.kill(worker_pid, 0)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()
        if worker_pid is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                if hasattr(os, "killpg"):
                    os.killpg(worker_pid, signal.SIGKILL)
                else:
                    os.kill(worker_pid, signal.SIGKILL)
            await wf_pool.execute(
                f'DELETE FROM "{wf_schema}".workers WHERE pid = $1',  # noqa: S608  # Why: the schema is the fixture-validated identifier; the pid is bound.
                worker_pid,
            )


async def test_run_demo_all_emits_both_scenarios(
    demo_environment: DemoEnvironment,
    clean_application_table: None,
) -> None:
    """The default ``--scenario all`` command prints both workflow evidence lines."""
    records = await _invoke_cli(
        demo_environment,
        "examples.flows_demo.run_demo",
        budget_seconds=180.0,
    )
    from examples.flows_demo.app import DEMO_ITEMS
    from examples.flows_demo.streaming import DEFAULT_PAGE_SIZE, DEFAULT_PAGES

    assert [record["scenario"] for record in records] == ["static", "streaming"]
    assert all(record["status"] == "succeeded" for record in records)
    assert records[0]["published"] == sorted(DEMO_ITEMS)
    assert records[1]["emitted_records"] == DEFAULT_PAGES * DEFAULT_PAGE_SIZE


async def test_streaming_crash_drill_resumes_from_cursor(
    demo_environment: DemoEnvironment,
    clean_application_table: None,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """The explicit crash drill kills the worker after page zero and resumes."""
    from examples.flows_demo.streaming import (
        CRASH_EXIT_CODE,
        DEFAULT_PAGE_SIZE,
        DEFAULT_PAGES,
        STAGE_TABLE,
    )

    records = await _invoke_cli(
        demo_environment,
        "examples.flows_demo.run_demo",
        "--scenario",
        "streaming",
        "--drill",
        "crash",
        budget_seconds=180.0,
    )
    evidence = _evidence(records, "streaming")
    run_id = str(evidence["run_id"])
    total_records = DEFAULT_PAGES * DEFAULT_PAGE_SIZE

    assert evidence["status"] == "succeeded"
    assert evidence["crash_exit_code"] == CRASH_EXIT_CODE
    assert evidence["committed_pages_before_resume"] == [0]
    assert evidence["emitted_records"] == total_records
    assert evidence["succeeded_records"] == total_records
    assert evidence["cursor"] == {"page": DEFAULT_PAGES - 1}
    assert evidence["processed_records"] == total_records
    assert evidence["stage_records"] == total_records

    rows = await wf_conn.fetch(
        f'SELECT record_id, page FROM "{wf_schema}".{STAGE_TABLE} '  # noqa: S608  # Why: schema is the fixture's validated identifier; values are bound.
        "WHERE run_id = $1 ORDER BY record_id",
        run_id,
    )
    assert [int(row["record_id"]) for row in rows] == list(range(total_records))
    assert sorted({int(row["page"]) for row in rows}) == list(range(DEFAULT_PAGES))


async def test_streaming_branch_failure_drill_fails_closed(
    demo_environment: DemoEnvironment,
    clean_application_table: None,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """The explicit branch-failure drill fails the branch and the run loudly."""
    records = await _invoke_cli(
        demo_environment,
        "examples.flows_demo.run_demo",
        "--scenario",
        "streaming",
        "--drill",
        "branch-failure",
    )
    evidence = _evidence(records, "streaming")
    assert evidence["status"] == "failed"
    assert any(step.startswith("index:0") for step in evidence["failed_steps"])
    assert "RuntimeError" in evidence["failed_error_classes"]

    reviewer = RunReviewer(wf_pool, wf_schema)
    steps = (await reviewer.list_steps(str(evidence["run_id"]), limit=200)).items
    failed_index = [step for step in steps if step.step_key == "index" and step.map_index == 0]
    assert len(failed_index) == 1
    assert failed_index[0].status == "failed"
    assert failed_index[0].attempt == 1


@pytest.mark.fastapi
async def test_webapp_mounts_admin_and_runs_router(
    demo_environment: DemoEnvironment,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The web sidecar serves the admin UI and the runs JSON router."""
    pytest.importorskip("fastapi")
    httpx = pytest.importorskip("httpx")
    from examples.flows_demo import webapp

    monkeypatch.setenv("TASKQ_PG_DSN", demo_environment.dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", demo_environment.schema)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_MIGRATE_ON_START", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")

    app = webapp.create_app()
    async with webapp.lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            runs = await client.get("/v1/runs")
            assert runs.status_code == 200, runs.text
            assert runs.json()["items"] == []
            assert runs.json()["next_cursor"] is None

            admin = await client.get("/admin/")
            assert admin.status_code == 200, admin.text
            assert "TaskQ" in admin.text or "Jobs" in admin.text

    assert not hasattr(app.state, "flows_demo_pool")

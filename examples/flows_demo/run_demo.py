"""Command-line entry point for the flows demo.

Runs the static DAG and streaming chain happy paths on real TaskQ worker
processes against a migrated PostgreSQL schema:

    TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \\
    TASKQ_ENVIRONMENT=dev \\
        uv run python -m examples.flows_demo.run_demo --scenario all

The static scenario creates a windowed ``unique_for`` run, resolves the
review hold through ``HitlClient``, waits for the child flow, durable timer,
and terminal hook, and prints the typed digest. The streaming scenario pages
records through the caller-owned transaction path with the declared
``max_in_flight`` bound and prints the barrier's conservation report.

Two explicit drill flags exercise failure paths without slowing ordinary
runs: ``--drill crash`` kills the worker after one committed page so a
replacement worker resumes from the cursor, and ``--drill branch-failure``
fails one chain branch so the barrier's fail-closed posture is visible. Both
drills apply to the streaming scenario only.
"""

from __future__ import annotations

import argparse
import asyncio
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import asyncpg

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    emit_evidence,
    run_with_termination,
    wait_for_worker_exit,
)
from examples.flows_demo.runtime import (
    create_static_run,
    describe_failed_steps,
    open_pool,
    prepare_environment,
    resolve_environment,
    running_flows_worker,
    wait_for_static_completion,
    wait_for_terminal_run,
)
from taskq import new_uuid
from taskq.workflows import FlowRunner, RunReviewer

SCENARIO_ORDER: tuple[str, ...] = ("static", "streaming")
CRASH_DRILL_ENV: dict[str, str] = {
    "TASKQ_LOCK_LEASE": "5.0",
    "TASKQ_LEADER_LEASE": "4.0",
    "TASKQ_HEARTBEAT_INTERVAL": "0.5",
    "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
    "TASKQ_SWEEP_INTERVAL": "1.0",
}


@dataclass(frozen=True, slots=True)
class StaticEvidence:
    """Observed static DAG completion and its public review facts."""

    run_id: str
    status: str
    identity_key: str
    dedup_reason: str | None
    dedup_flow_id: str
    published: list[str]
    routed_channels: list[str]
    review_note: str
    cooldown: str
    child_summary: str
    child_flow_ids: list[str]
    terminal_outcome: str
    decision_names: list[str]


@dataclass(frozen=True, slots=True)
class StreamingEvidence:
    """Observed streaming chain completion and its barrier report."""

    run_id: str
    status: str
    source_key: str
    emitted_records: int
    succeeded_records: int
    failed_records: int
    cancelled_records: int
    cursor: dict[str, object]
    processed_records: int
    stage_records: int


@dataclass(frozen=True, slots=True)
class CrashDrillEvidence:
    """Observed crash recovery: one committed page, then cursor resume."""

    run_id: str
    status: str
    crash_exit_code: int
    committed_pages_before_resume: list[int]
    emitted_records: int
    succeeded_records: int
    failed_records: int
    cancelled_records: int
    cursor: dict[str, object]
    processed_records: int
    stage_records: int


@dataclass(frozen=True, slots=True)
class BranchFailureEvidence:
    """Observed branch failure: the barrier refuses to report a partial run."""

    run_id: str
    status: str
    failed_steps: list[str]
    failed_error_classes: list[str]


async def _run_static(
    environment: DemoEnvironment,
    pool: asyncpg.Pool,
    worker: WorkerProcess,
) -> StaticEvidence:
    from examples.flows_demo.app import WORKFLOW_NAME, Digest, flows_app

    schema = environment.schema
    identity_key = f"flows-demo-{new_uuid().hex[:8]}"
    claim = await create_static_run(pool, schema, identity_key=identity_key)
    duplicate = await create_static_run(pool, schema, identity_key=identity_key)
    if (
        duplicate.created
        or duplicate.dedup_reason != "unique_for"
        or duplicate.flow_id != claim.flow_id
    ):
        raise RuntimeError(
            "the windowed unique_for identity did not deduplicate the second create: "
            f"created={duplicate.created}, reason={duplicate.dedup_reason!r}"
        )

    flow_id = str(claim.flow_id)
    review = await wait_for_static_completion(pool, schema, flow_id, worker)
    if review.root_status != "succeeded":
        details = await describe_failed_steps(pool, schema, flow_id)
        raise RuntimeError(
            f"the static workflow ended {review.root_status!r}, not succeeded: {details}"
        )

    runner = FlowRunner(flows_app.get(WORKFLOW_NAME), pool, schema)
    digest = Digest.model_validate(await runner.result(claim.flow_id))
    reviewer = RunReviewer(pool, schema, workflow_app=flows_app)
    decisions = (await reviewer.list_decisions(str(claim.flow_id))).items
    terminal = next((decision for decision in decisions if decision.name == "run.terminal"), None)
    if terminal is None:
        raise RuntimeError("the run's on_terminal hook recorded no run.terminal decision")
    return StaticEvidence(
        run_id=str(claim.flow_id),
        status=review.root_status,
        identity_key=identity_key,
        dedup_reason=duplicate.dedup_reason,
        dedup_flow_id=str(duplicate.flow_id),
        published=digest.published,
        routed_channels=digest.routed_channels,
        review_note=digest.review_note,
        cooldown=digest.cooldown,
        child_summary=digest.child_summary,
        child_flow_ids=[str(child_id) for child_id in review.child_flow_ids],
        terminal_outcome=terminal.outcome,
        decision_names=[decision.name for decision in decisions],
    )


async def run_static_scenario(environment: DemoEnvironment) -> StaticEvidence:
    """Run the static DAG happy path on a real worker."""
    await prepare_environment(environment, streaming=False)
    with tempfile.TemporaryDirectory(prefix="flows-static-") as tmp:
        async with (
            running_flows_worker(
                environment,
                scenario="static",
                max_concurrency=4,
                log_path=Path(tmp) / "worker.log",
            ) as worker,
            open_pool(environment) as pool,
        ):
            return await _run_static(environment, pool, worker)


async def _run_streaming_happy(
    environment: DemoEnvironment,
    pool: asyncpg.Pool,
    worker: WorkerProcess,
) -> StreamingEvidence:
    from examples.flows_demo.streaming import (
        STREAMING_WORKFLOW_NAME,
        StreamingReport,
        StreamingSpec,
        streaming_app,
    )

    schema = environment.schema
    runner = FlowRunner(streaming_app.get(STREAMING_WORKFLOW_NAME), pool, schema)
    claim = await runner.create_flow(input=StreamingSpec())
    flow_id = str(claim.flow_id)
    review = await wait_for_terminal_run(pool, schema, flow_id, worker)
    if review.root_status != "succeeded":
        details = await describe_failed_steps(pool, schema, flow_id)
        raise RuntimeError(
            f"the streaming workflow ended {review.root_status!r}, not succeeded: {details}"
        )
    report = StreamingReport.model_validate(await runner.result(claim.flow_id))
    return StreamingEvidence(
        run_id=str(claim.flow_id),
        status=review.root_status,
        source_key=report.source_key,
        emitted_records=report.emitted_records,
        succeeded_records=report.succeeded_records,
        failed_records=report.failed_records,
        cancelled_records=report.cancelled_records,
        cursor=report.cursor,
        processed_records=report.processed_records,
        stage_records=report.stage_records,
    )


async def run_streaming_scenario(environment: DemoEnvironment) -> StreamingEvidence:
    """Run the streaming chain happy path on a real worker."""
    await prepare_environment(environment, streaming=True)
    with tempfile.TemporaryDirectory(prefix="flows-streaming-") as tmp:
        async with (
            running_flows_worker(
                environment,
                scenario="streaming",
                max_concurrency=1,
                log_path=Path(tmp) / "worker.log",
            ) as worker,
            open_pool(environment) as pool,
        ):
            return await _run_streaming_happy(environment, pool, worker)


async def _committed_pages(pool: asyncpg.Pool, schema: str, flow_id: str) -> list[int]:
    from examples.flows_demo.streaming import STAGE_TABLE

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT DISTINCT page FROM "{schema}".{STAGE_TABLE} '  # noqa: S608  # Why: schema is settings-validated; values are bound.
            "WHERE run_id = $1 ORDER BY page",
            flow_id,
        )
    return [int(row["page"]) for row in rows]


async def run_crash_drill(environment: DemoEnvironment) -> CrashDrillEvidence:
    """Crash the worker after the first committed page, then resume."""
    from examples.flows_demo.streaming import (
        CRASH_EXIT_CODE,
        STAGE_TABLE,
        STREAMING_WORKFLOW_NAME,
        StreamingReport,
        StreamingSpec,
        streaming_app,
    )

    await prepare_environment(environment, streaming=True)
    schema = environment.schema
    with tempfile.TemporaryDirectory(prefix="flows-crash-") as tmp:
        log_path = Path(tmp) / "worker.log"
        async with open_pool(environment) as pool:
            runner = FlowRunner(streaming_app.get(STREAMING_WORKFLOW_NAME), pool, schema)
            claim = await runner.create_flow(input=StreamingSpec(crash_after_page=0))
            flow_id = str(claim.flow_id)
            async with running_flows_worker(
                environment,
                scenario="streaming",
                max_concurrency=1,
                log_path=log_path,
                extra_env=CRASH_DRILL_ENV,
                allow_nonzero_exit=True,
            ) as crashing_worker:
                exit_code = await wait_for_worker_exit(crashing_worker, timeout_seconds=60.0)
                if exit_code != CRASH_EXIT_CODE:
                    raise RuntimeError(
                        f"the crash worker exited {exit_code}, expected {CRASH_EXIT_CODE}; "
                        f"log tail:\n{crashing_worker.log_tail()}"
                    )
                committed = await _committed_pages(pool, schema, flow_id)
                if committed != [0]:
                    raise RuntimeError(
                        f"the crash drill expected page 0 committed, found {committed}"
                    )
            async with running_flows_worker(
                environment,
                scenario="streaming",
                max_concurrency=1,
                log_path=log_path,
                extra_env=CRASH_DRILL_ENV,
            ) as replacement_worker:
                review = await wait_for_terminal_run(pool, schema, flow_id, replacement_worker)
                if review.root_status != "succeeded":
                    raise RuntimeError(
                        f"the resumed streaming run ended {review.root_status!r}, not succeeded"
                    )
                report = StreamingReport.model_validate(await runner.result(claim.flow_id))
                async with pool.acquire() as conn:
                    stage_count = int(
                        await conn.fetchval(
                            f'SELECT count(*)::bigint FROM "{schema}".{STAGE_TABLE} '  # noqa: S608  # Why: schema is settings-validated; values are bound.
                            "WHERE run_id = $1",
                            flow_id,
                        )
                    )
                if stage_count != report.stage_records:
                    raise RuntimeError(
                        f"stage rows drifted across resume: {stage_count} vs {report.stage_records}"
                    )
                return CrashDrillEvidence(
                    run_id=flow_id,
                    status=review.root_status,
                    crash_exit_code=exit_code,
                    committed_pages_before_resume=committed,
                    emitted_records=report.emitted_records,
                    succeeded_records=report.succeeded_records,
                    failed_records=report.failed_records,
                    cancelled_records=report.cancelled_records,
                    cursor=report.cursor,
                    processed_records=report.processed_records,
                    stage_records=report.stage_records,
                )


async def run_branch_failure_drill(environment: DemoEnvironment) -> BranchFailureEvidence:
    """Fail one chain branch and observe the barrier's fail-closed verdict."""
    from examples.flows_demo.streaming import (
        STREAMING_WORKFLOW_NAME,
        StreamingSpec,
        streaming_app,
    )

    await prepare_environment(environment, streaming=True)
    schema = environment.schema
    with tempfile.TemporaryDirectory(prefix="flows-branch-failure-") as tmp:
        async with (
            running_flows_worker(
                environment,
                scenario="streaming",
                max_concurrency=1,
                log_path=Path(tmp) / "worker.log",
            ) as worker,
            open_pool(environment) as pool,
        ):
            runner = FlowRunner(streaming_app.get(STREAMING_WORKFLOW_NAME), pool, schema)
            claim = await runner.create_flow(input=StreamingSpec(fail_record_id=0))
            flow_id = str(claim.flow_id)
            review = await wait_for_terminal_run(pool, schema, flow_id, worker)
            if review.root_status != "failed":
                raise RuntimeError(
                    f"the branch-failure drill ended {review.root_status!r}, expected failed"
                )
            reviewer = RunReviewer(pool, schema)
            steps = (await reviewer.list_steps(flow_id, limit=200)).items
            failed = [step_summary for step_summary in steps if step_summary.status == "failed"]
            return BranchFailureEvidence(
                run_id=flow_id,
                status=review.root_status,
                failed_steps=[
                    f"{step_summary.step_key}:{step_summary.map_index}" for step_summary in failed
                ],
                failed_error_classes=[
                    step_summary.error_class or "unknown" for step_summary in failed
                ],
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.flows_demo.run_demo",
        description="Run the flows demo workflows against a real PostgreSQL instance.",
    )
    parser.add_argument(
        "--scenario",
        default="all",
        choices=("all", *SCENARIO_ORDER),
        help="Scenario to run, or 'all' to run both the static and streaming workflows.",
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="PostgreSQL DSN (defaults to TASKQ_PG_DSN or the local compose DSN).",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help="Schema to migrate and use (defaults to TASKQ_SCHEMA_NAME or flows_demo).",
    )
    parser.add_argument(
        "--drill",
        default="none",
        choices=("none", "crash", "branch-failure"),
        help="Optional streaming failure drill; the default happy path is unchanged.",
    )
    return parser


async def _run(namespace: argparse.Namespace) -> int:
    environment = resolve_environment(dsn=namespace.dsn, schema=namespace.schema)
    if namespace.scenario == "all":
        static_evidence = await run_static_scenario(environment)
        emit_evidence("static", static_evidence)
        streaming_evidence = await run_streaming_scenario(environment)
        emit_evidence("streaming", streaming_evidence)
        return 0
    if namespace.scenario == "static":
        emit_evidence("static", await run_static_scenario(environment))
        return 0
    if namespace.drill == "crash":
        emit_evidence("streaming", await run_crash_drill(environment))
    elif namespace.drill == "branch-failure":
        emit_evidence("streaming", await run_branch_failure_drill(environment))
    else:
        emit_evidence("streaming", await run_streaming_scenario(environment))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    namespace = parser.parse_args(list(argv) if argv is not None else None)
    if namespace.drill != "none" and namespace.scenario != "streaming":
        parser.error("--drill requires --scenario streaming")
    return asyncio.run(run_with_termination(lambda: _run(namespace)))


if __name__ == "__main__":
    raise SystemExit(main())

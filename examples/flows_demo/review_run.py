"""Inspect, fork, and diff a static-graph flows demo run.

Runs the static DAG on a real worker, inspects the completed run through
``RunReviewer`` and ``JobInspector``, creates a fork with a replacement
``classify`` batch through ``RunReviewer.fork_run``, runs the fork to
completion on the same worker, and compares both runs with
``RunReviewer.diff_runs`` and ``RunReviewer.diff_step``:

    TASKQ_PG_DSN=postgresql://taskq:taskq@localhost:5432/taskq \\
    TASKQ_ENVIRONMENT=dev \\
        uv run python -m examples.flows_demo.review_run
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
)
from examples.flows_demo.runtime import (
    create_static_run,
    open_pool,
    prepare_environment,
    resolve_environment,
    running_flows_worker,
    wait_for_static_completion,
)
from taskq import JobInspector, new_uuid
from taskq.workflows import FlowRunner, RunReviewer


@dataclass(frozen=True, slots=True)
class ReviewEvidence:
    """Observed review, fork, and diff facts for the static DAG."""

    base_run_id: str
    base_status: str
    base_step_count: int
    base_decision_names: list[str]
    inspector_decision_names: list[str]
    fork_run_id: str
    fork_status: str
    fork_published: list[str]
    fork_child_summary: str
    overridden_steps: list[str]
    pending_steps: list[str]
    fork_links: list[str]
    diff_total_steps: int
    diff_changed_steps: list[str]
    diff_step_ops: list[str]


async def _run_review(
    environment: DemoEnvironment,
    pool: asyncpg.Pool,
    worker: WorkerProcess,
) -> ReviewEvidence:
    from examples.flows_demo.app import (
        WORKFLOW_NAME,
        Digest,
        MediaAsset,
        TextDraft,
        flows_app,
    )

    schema = environment.schema
    base_claim = await create_static_run(
        pool,
        schema,
        identity_key=f"flows-demo-review-{new_uuid().hex[:8]}",
    )
    base_run_id = str(base_claim.flow_id)
    base_review = await wait_for_static_completion(pool, schema, base_run_id, worker)
    if base_review.root_status != "succeeded":
        raise RuntimeError(f"the base workflow ended {base_review.root_status!r}, not succeeded")

    reviewer = RunReviewer(pool, schema, workflow_app=flows_app)
    inspector = JobInspector(pool, schema)
    steps = (await reviewer.list_steps(base_run_id, limit=200)).items
    decisions = (await reviewer.list_decisions(base_run_id)).items
    source_step = next((step for step in steps if step.step_key == "source"), None)
    if source_step is None:
        raise RuntimeError("the base run has no source step row")
    inspector_decisions = (await inspector.list_decisions(source_step.job_id)).items

    fork = await reviewer.fork_run(
        base_run_id,
        overrides={
            "classify": [
                TextDraft(item="item-alpha", words=1),
                MediaAsset(item="item-beta", words=2),
            ]
        },
        principal="flows-demo:review_run",
        reason="replace the classified batch to demonstrate fork and diff",
    )
    if not fork.claim.created:
        raise RuntimeError("the review fork adopted an existing run instead of creating one")
    fork_run_id = str(fork.claim.flow_id)
    fork_review = await wait_for_static_completion(pool, schema, fork_run_id, worker)
    if fork_review.root_status != "succeeded":
        raise RuntimeError(f"the forked workflow ended {fork_review.root_status!r}, not succeeded")

    runner = FlowRunner(flows_app.get(WORKFLOW_NAME), pool, schema)
    fork_digest = Digest.model_validate(await runner.result(fork.claim.flow_id))

    forks_page = await reviewer.list_forks(base_run_id, limit=50)
    diff = await reviewer.diff_runs(base_run_id, fork_run_id)
    step_diff = await reviewer.diff_step(base_run_id, fork_run_id, "classify")
    changed_steps = [
        f"{step.step_key}:{step.map_index}:{step.structural_status}:{step.value_status}"
        for step in diff.steps
        if step.structural_status not in ("unchanged", "unchanged_seeded")
        or step.value_status not in ("equal", "seeded_identical")
    ]
    return ReviewEvidence(
        base_run_id=base_run_id,
        base_status=base_review.root_status,
        base_step_count=base_review.step_count,
        base_decision_names=[decision.name for decision in decisions],
        inspector_decision_names=[decision.name for decision in inspector_decisions],
        fork_run_id=fork_run_id,
        fork_status=fork_review.root_status,
        fork_published=fork_digest.published,
        fork_child_summary=fork_digest.child_summary,
        overridden_steps=list(fork.overridden_steps),
        pending_steps=list(fork.pending_steps),
        fork_links=[str(link.run_id) for link in forks_page.items],
        diff_total_steps=diff.total_steps,
        diff_changed_steps=changed_steps,
        diff_step_ops=[f"{op.kind}:{op.path}" for op in step_diff.ops],
    )


async def run_review_scenario(environment: DemoEnvironment) -> ReviewEvidence:
    """Run the static graph, inspect it, fork it, and diff both runs."""
    await prepare_environment(environment, streaming=False)
    with tempfile.TemporaryDirectory(prefix="flows-review-") as tmp:
        async with (
            running_flows_worker(
                environment,
                scenario="static",
                max_concurrency=4,
                log_path=Path(tmp) / "worker.log",
            ) as worker,
            open_pool(environment) as pool,
        ):
            return await _run_review(environment, pool, worker)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.flows_demo.review_run",
        description="Inspect, fork, and diff a static flows demo run on a real worker.",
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
    return parser


async def _run(namespace: argparse.Namespace) -> int:
    environment = resolve_environment(dsn=namespace.dsn, schema=namespace.schema)
    emit_evidence("review", await run_review_scenario(environment))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    namespace = parser.parse_args(list(argv) if argv is not None else None)
    return asyncio.run(run_with_termination(lambda: _run(namespace)))


if __name__ == "__main__":
    raise SystemExit(main())

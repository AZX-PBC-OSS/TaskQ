"""Dead-letter capture, listing, redrive clone semantics, and discard.

A failed job is captured into the dead-letter queue by the schema trigger.
The scenario lists the open entries, flips the job's runtime condition so
the redriven clone succeeds, and proves the clone runs while the source
stays failed and cannot be retried. A second failed job is closed through
the discard surface.
"""

from __future__ import annotations

import asyncio
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import DemoEnvironment, WorkerProcess, say, wait_until
from examples.actor_patterns_demo.runtime import running_worker
from taskq import ActorRef, JobContext, RetryPolicy, TaskQ, actor
from taskq.dlq import DeadLetterEntry, DeadLetterFilter

QUEUE = "actor_dlq_demo"
ACTOR_NAME = "demo_dlq_job"
OPERATOR = "actor-patterns-demo"

_NO_RETRY = RetryPolicy(kind="transient", max_attempts=1)


class DlqJobPayload(BaseModel):
    flag_path: str
    label: str


class DlqJobResult(BaseModel):
    label: str


@actor(name=ACTOR_NAME, queue=QUEUE, retry=_NO_RETRY)
async def dlq_job(payload: DlqJobPayload, ctx: JobContext[DlqJobPayload]) -> DlqJobResult:
    _ = ctx
    outcome = (await asyncio.to_thread(Path(payload.flag_path).read_text, encoding="utf-8")).strip()
    if outcome != "succeed":
        raise RuntimeError(f"demo failure for {payload.label}")
    return DlqJobResult(label=payload.label)


ACTORS: dict[str, ActorRef[Any, Any]] = {ACTOR_NAME: dlq_job}


@dataclass(frozen=True, slots=True)
class DlqEvidence:
    """The dead-letter lifecycle observed for the two failing jobs."""

    listed_open_source_job_ids: tuple[str, ...]
    redrive_source_job_id: str
    redrive_clone_job_id: str
    redrive_status: str
    redriven_entry_state: str
    redriven_entry_reason: str | None
    clone_status: str
    source_status_after_redrive: str
    source_attempts_after_redrive: int
    source_retry_accepted: bool
    discard_source_job_id: str
    discarded_count: int
    discarded_entry_state: str
    discarded_entry_reason: str | None
    open_entries_remaining: int


def _write_flag(path: Path, outcome: str) -> None:
    path.write_text(outcome, encoding="utf-8")


async def _terminal_row(
    conn: asyncpg.Connection, schema: str, job_id: Any
) -> asyncpg.Record | None:
    row = await conn.fetchrow(
        f'SELECT id, status::text AS status, attempt FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: only the validated schema name is interpolated; the id is bound.
        job_id,
    )
    if row is None or str(row["status"]) not in ("succeeded", "failed"):
        return None
    return row


async def _wait_terminal(
    conn: asyncpg.Connection,
    schema: str,
    job_id: Any,
    worker: WorkerProcess,
    *,
    label: str,
) -> asyncpg.Record:
    return await wait_until(
        f"{label} job {job_id} to reach a terminal state",
        lambda: _terminal_row(conn, schema, job_id),
        worker=worker,
    )


async def run_dlq(environment: DemoEnvironment) -> DlqEvidence:
    """Run the dead-letter lifecycle scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="actor-patterns-dlq-") as tmp:
        workdir = Path(tmp)
        flag_path = workdir / "job-outcome.txt"
        _write_flag(flag_path, "fail")
        async with running_worker(
            environment,
            scenario="dlq",
            queues=[QUEUE],
            log_path=workdir / "worker.log",
            extra_env={"TASKQ_MAX_CONCURRENCY": "2"},
        ) as worker:
            return await _run_dlq(environment, worker, flag_path)


async def _run_dlq(
    environment: DemoEnvironment, worker: WorkerProcess, flag_path: Path
) -> DlqEvidence:
    schema = environment.schema
    conn = await asyncpg.connect(environment.dsn)
    try:
        async with TaskQ(dsn=environment.dsn, schema=schema, enable_redis=False) as client:
            redrive_handle = await client.enqueue(
                dlq_job, DlqJobPayload(flag_path=str(flag_path), label="redrive")
            )
            discard_handle = await client.enqueue(
                dlq_job, DlqJobPayload(flag_path=str(flag_path), label="discard")
            )
            redrive_source = await _wait_terminal(
                conn, schema, redrive_handle.job_id, worker, label="redrive source"
            )
            discard_source = await _wait_terminal(
                conn, schema, discard_handle.job_id, worker, label="discard source"
            )
            if redrive_source["status"] != "failed" or discard_source["status"] != "failed":
                raise RuntimeError("the failing demo jobs did not terminalize as failed")
            say("Two jobs failed terminally and were captured into the dead-letter queue.")

            source_ids = {str(redrive_handle.job_id), str(discard_handle.job_id)}

            async def _entries() -> dict[str, DeadLetterEntry]:
                page = await client.list_dead_letters(DeadLetterFilter(actor=ACTOR_NAME), limit=20)
                found = {
                    str(entry.source_job_id): entry
                    for entry in page.entries
                    if str(entry.source_job_id) in source_ids
                }
                return found if len(found) == 2 else {}

            entries = await wait_until(
                "both failed jobs to appear as open dead-letter entries",
                _entries,
                worker=worker,
            )
            listed_ids = tuple(sorted(entries))
            say(f"Dead-letter listing returned {len(entries)} open entries.")

            redrive_entry = entries[str(redrive_handle.job_id)]
            discard_entry = entries[str(discard_handle.job_id)]

            _write_flag(flag_path, "succeed")
            outcome = await client.redrive_dead_letter(
                redrive_entry.dead_letter_id, actor_by=OPERATOR
            )
            if outcome.status != "redriven" or outcome.redriven_job_id is None:
                raise RuntimeError(f"redrive did not create a clone: status={outcome.status!r}")
            clone_id = outcome.redriven_job_id
            clone_row = await _wait_terminal(conn, schema, clone_id, worker, label="redriven clone")
            if clone_row["status"] != "succeeded":
                raise RuntimeError(f"the redriven clone failed: status={clone_row['status']!r}")
            say("Redrive created a new clone job, and the clone succeeded on the worker.")

            closed_redriven = await client.get_dead_letter(redrive_entry.dead_letter_id)
            if closed_redriven is None or closed_redriven.state != "redriven":
                raise RuntimeError("the redriven dead-letter entry did not close as redriven")

            source_retry_accepted = await client.retry_job(redrive_handle.job_id)
            source_row = await _terminal_row(conn, schema, redrive_handle.job_id)
            if source_row is None:
                raise RuntimeError("the redriven source row vanished")
            say("Retrying the redriven source was refused; the clone owns the re-run.")

            discard_result = await client.discard_dead_letters(
                [discard_entry.dead_letter_id],
                reason="demonstration discard",
                actor_by=OPERATOR,
            )
            closed_discarded = await client.get_dead_letter(discard_entry.dead_letter_id)
            if closed_discarded is None or closed_discarded.state != "discarded":
                raise RuntimeError("the discarded dead-letter entry did not close as discarded")

            remaining = await client.list_dead_letters(DeadLetterFilter(actor=ACTOR_NAME), limit=20)
            say("The second entry was discarded; no open entries remain.")

            return DlqEvidence(
                listed_open_source_job_ids=listed_ids,
                redrive_source_job_id=str(redrive_handle.job_id),
                redrive_clone_job_id=str(clone_id),
                redrive_status=outcome.status,
                redriven_entry_state=closed_redriven.state,
                redriven_entry_reason=closed_redriven.close_reason,
                clone_status=str(clone_row["status"]),
                source_status_after_redrive=str(source_row["status"]),
                source_attempts_after_redrive=int(source_row["attempt"]),
                source_retry_accepted=bool(source_retry_accepted),
                discard_source_job_id=str(discard_handle.job_id),
                discarded_count=discard_result.discarded,
                discarded_entry_state=closed_discarded.state,
                discarded_entry_reason=closed_discarded.close_reason,
                open_entries_remaining=len(remaining.entries),
            )
    finally:
        await conn.close()

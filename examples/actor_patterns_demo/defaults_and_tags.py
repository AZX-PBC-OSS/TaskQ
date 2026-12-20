"""Stored actor defaults, boot sync, and the ``taskq actor-config`` CLI.

The worker boot sync writes each actor's declared priority and tags into
``actor_config``. The scenario then stores operator-tuned defaults on the
row, enqueues through a client configured with
``TASKQ_ACTOR_DEFAULTS=stored``, and proves that stored defaults win for
top-level jobs and for a sub-job enqueued through ``SubJobEnqueuer``. A
parent's inherited tags sit between the child's stored defaults and the
per-call tags, and the ``taskq actor-config`` commands report the stored
rows and their diff against the declarations.
"""

from __future__ import annotations

import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    build_tool_env,
    run_command,
    say,
    wait_until,
)
from examples.actor_patterns_demo.runtime import running_worker
from taskq import ActorRef, JobContext, TaskQ, actor

QUEUE = "actor_defaults_demo"

PRODUCER_ACTOR = "demo_defaults_producer"
PARENT_ACTOR = "demo_defaults_parent"
CHILD_ACTOR = "demo_defaults_child"

DECLARED_PRODUCER_PRIORITY = 2
DECLARED_PRODUCER_TAGS = ("declared-producer",)
DECLARED_PARENT_PRIORITY = 1
DECLARED_PARENT_TAGS = ("declared-parent",)
DECLARED_CHILD_PRIORITY = 3
DECLARED_CHILD_TAGS = ("declared-child",)

STORED_PRODUCER_PRIORITY = 7
STORED_PRODUCER_TAGS = ("stored-producer", "shared")
STORED_PARENT_PRIORITY = 5
STORED_PARENT_TAGS = ("stored-parent", "shared")
STORED_CHILD_PRIORITY = 4
STORED_CHILD_TAGS = ("stored-child", "shared")


class ProducerPayload(BaseModel):
    marker: str = "producer"


class ParentPayload(BaseModel):
    child_tags: list[str]


class ChildPayload(BaseModel):
    marker: str = "child"


@actor(
    name=PRODUCER_ACTOR,
    queue=QUEUE,
    priority=DECLARED_PRODUCER_PRIORITY,
    tags=DECLARED_PRODUCER_TAGS,
)
async def defaults_producer(payload: ProducerPayload) -> dict[str, str]:
    return {"marker": payload.marker}


@actor(
    name=PARENT_ACTOR,
    queue=QUEUE,
    priority=DECLARED_PARENT_PRIORITY,
    tags=DECLARED_PARENT_TAGS,
)
async def defaults_parent(payload: ParentPayload, ctx: JobContext[ParentPayload]) -> dict[str, int]:
    await ctx.jobs.enqueue(defaults_child, ChildPayload(), tags=payload.child_tags)
    return {"child_tags": len(payload.child_tags)}


@actor(
    name=CHILD_ACTOR,
    queue=QUEUE,
    priority=DECLARED_CHILD_PRIORITY,
    tags=DECLARED_CHILD_TAGS,
)
async def defaults_child(payload: ChildPayload) -> dict[str, str]:
    return {"marker": payload.marker}


ACTORS: dict[str, ActorRef[Any, Any]] = {
    PRODUCER_ACTOR: defaults_producer,
    PARENT_ACTOR: defaults_parent,
    CHILD_ACTOR: defaults_child,
}


@dataclass(frozen=True, slots=True)
class DefaultsEvidence:
    """Observed priority and tag values for the scenario's three jobs."""

    producer_job_id: str
    producer_priority: int
    producer_tags: tuple[str, ...]
    parent_job_id: str
    parent_priority: int
    parent_tags: tuple[str, ...]
    child_job_id: str
    child_priority: int
    child_tags: tuple[str, ...]
    actor_config_diff_exit_code: int
    actor_config_diff_output: str
    actor_config_get_exit_code: int
    actor_config_get_output: str
    actor_config_list_exit_code: int
    actor_config_list_output: str


async def _declared_rows_present(conn: asyncpg.Connection, schema: str) -> bool:
    rows = await conn.fetch(
        f'SELECT actor, default_priority, actor_tags FROM "{schema}".actor_config '  # noqa: S608  # Why: only the validated schema name is interpolated; the actor names are bound.
        "WHERE actor = ANY($1::text[])",
        [PRODUCER_ACTOR, PARENT_ACTOR, CHILD_ACTOR],
    )
    stored = {str(row["actor"]): row for row in rows}
    if len(stored) != len(ACTORS):
        return False
    return all(
        int(stored[name]["default_priority"]) == ref.priority
        and tuple(stored[name]["actor_tags"]) == ref.tags
        for name, ref in ACTORS.items()
    )


async def _job_row(conn: asyncpg.Connection, schema: str, job_id: str) -> asyncpg.Record | None:
    return await conn.fetchrow(
        f"SELECT id, actor, parent_id, priority, tags, status::text AS status "  # noqa: S608  # Why: only the validated schema name is interpolated; the id is bound.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )


async def _succeeded_job_row(
    conn: asyncpg.Connection,
    schema: str,
    job_id: str,
    worker: WorkerProcess,
) -> asyncpg.Record:
    async def _probe() -> asyncpg.Record | None:
        row = await _job_row(conn, schema, job_id)
        if row is None:
            return None
        return row if row["status"] == "succeeded" else None

    return await wait_until(f"job {job_id} to succeed", _probe, worker=worker)


async def _child_row_for_parent(
    conn: asyncpg.Connection, schema: str, parent_id: str, worker: WorkerProcess
) -> asyncpg.Record:
    async def _probe() -> asyncpg.Record | None:
        row = await conn.fetchrow(
            f'SELECT id, priority, tags, status::text AS status FROM "{schema}".jobs '  # noqa: S608  # Why: only the validated schema name is interpolated; the parent id is bound.
            "WHERE parent_id = $1 AND actor = $2",
            parent_id,
            CHILD_ACTOR,
        )
        if row is None:
            return None
        return row if row["status"] == "succeeded" else None

    return await wait_until("the parent's sub-job to succeed", _probe, worker=worker)


async def run_defaults(environment: DemoEnvironment) -> DefaultsEvidence:
    """Run the stored-defaults scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="actor-patterns-defaults-") as tmp:
        log_path = Path(tmp) / "worker.log"
        async with running_worker(
            environment,
            scenario="defaults",
            queues=[QUEUE],
            log_path=log_path,
            extra_env={"TASKQ_ACTOR_DEFAULTS": "stored"},
        ) as worker:
            return await _run_defaults(environment, worker)


async def _run_defaults(environment: DemoEnvironment, worker: WorkerProcess) -> DefaultsEvidence:
    schema = environment.schema
    conn = await asyncpg.connect(environment.dsn)
    try:
        await wait_until(
            "the worker boot sync to write the declared actor defaults",
            lambda: _declared_rows_present(conn, schema),
            worker=worker,
        )
        say("Worker boot synced the declared priority and tags into actor_config.")

        stored_defaults = (
            (PRODUCER_ACTOR, STORED_PRODUCER_PRIORITY, STORED_PRODUCER_TAGS),
            (PARENT_ACTOR, STORED_PARENT_PRIORITY, STORED_PARENT_TAGS),
            (CHILD_ACTOR, STORED_CHILD_PRIORITY, STORED_CHILD_TAGS),
        )
        for actor_name, priority, tags in stored_defaults:
            await conn.execute(
                f'UPDATE "{schema}".actor_config '  # noqa: S608  # Why: only the validated schema name is interpolated; values are bound.
                "SET default_priority = $2, actor_tags = $3::text[] WHERE actor = $1",
                actor_name,
                priority,
                list(tags),
            )
        say("Stored operator-tuned defaults replaced the declared values on the rows.")

        settings = {"actor_defaults": "stored"}
        async with TaskQ(
            dsn=environment.dsn,
            schema=schema,
            enable_redis=False,
            settings=settings,
        ) as client:
            producer = await client.enqueue(
                defaults_producer,
                ProducerPayload(),
                tags=["call-producer", "shared"],
            )
            parent = await client.enqueue(
                defaults_parent,
                ParentPayload(child_tags=["call-child", "shared", "stored-child"]),
                tags=["call-parent"],
            )

            producer_row = await _succeeded_job_row(conn, schema, str(producer.job_id), worker)
            parent_row = await _succeeded_job_row(conn, schema, str(parent.job_id), worker)
            child_row = await _child_row_for_parent(conn, schema, str(parent.job_id), worker)

        say(
            "A TASKQ_ACTOR_DEFAULTS=stored producer applied the stored priority and merged "
            "stored tags, parent tags, and call tags in order."
        )
        say(
            "The parent's sub-job received the child's stored defaults first, then the "
            "inherited parent tags, then its per-call tags."
        )

        tool_env = build_tool_env(
            environment,
            extra_env={"TASKQ_ACTOR_DEFAULTS": "stored"},
        )
        diff_rc, diff_out, diff_err = await run_command(
            [
                sys.executable,
                "-m",
                "taskq",
                "actor-config",
                "diff",
                "--actors",
                "examples.actor_patterns_demo.defaults_and_tags:ACTORS",
            ],
            env=tool_env,
        )
        if diff_rc != 0:
            raise RuntimeError(f"taskq actor-config diff exited {diff_rc}: {diff_out}{diff_err}")
        get_rc, get_out, get_err = await run_command(
            [
                sys.executable,
                "-m",
                "taskq",
                "actor-config",
                "get",
                PRODUCER_ACTOR,
            ],
            env=tool_env,
        )
        if get_rc != 0:
            raise RuntimeError(f"taskq actor-config get exited {get_rc}: {get_out}{get_err}")
        list_rc, list_out, list_err = await run_command(
            [sys.executable, "-m", "taskq", "actor-config", "list"],
            env=tool_env,
        )
        if list_rc != 0:
            raise RuntimeError(f"taskq actor-config list exited {list_rc}: {list_out}{list_err}")
        say("taskq actor-config diff, get, and list read the stored rows back cleanly.")

        return DefaultsEvidence(
            producer_job_id=str(producer.job_id),
            producer_priority=int(producer_row["priority"]),
            producer_tags=tuple(str(tag) for tag in producer_row["tags"]),
            parent_job_id=str(parent.job_id),
            parent_priority=int(parent_row["priority"]),
            parent_tags=tuple(str(tag) for tag in parent_row["tags"]),
            child_job_id=str(child_row["id"]),
            child_priority=int(child_row["priority"]),
            child_tags=tuple(str(tag) for tag in child_row["tags"]),
            actor_config_diff_exit_code=diff_rc,
            actor_config_diff_output=diff_out,
            actor_config_get_exit_code=get_rc,
            actor_config_get_output=get_out,
            actor_config_list_exit_code=list_rc,
            actor_config_list_output=list_out,
        )
    finally:
        await conn.close()

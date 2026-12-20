"""Actor workload for the language-neutral enqueue contract scenario.

The actor body records which enqueue channel delivered the job in the tier's
effects ledger, so both HTTP enqueue and the packaged SQL contract prove real
worker-subprocess execution rather than only row insertion.
"""

# ruff: noqa: S608  # Why: the schema identifier comes from the fixture-validated schema name and every value is $-bound.

from __future__ import annotations

import os
from typing import Any

import asyncpg
from pydantic import BaseModel

from taskq import ActorRef, JobContext, actor

ENQUEUE_CONTRACT_QUEUE = "enqueue_contract"
ENQUEUE_CONTRACT_ACTOR = "enqueue_contract_job"


class EnqueueContractPayload(BaseModel):
    channel: str


@actor(name=ENQUEUE_CONTRACT_ACTOR, queue=ENQUEUE_CONTRACT_QUEUE)
async def enqueue_contract_job(
    payload: EnqueueContractPayload, ctx: JobContext[EnqueueContractPayload]
) -> dict[str, str]:
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".sys_effects (job_id, attempt, actor, kind) '
            "VALUES ($1, $2, $3, $4)",
            ctx.job_id,
            ctx.attempt,
            ENQUEUE_CONTRACT_ACTOR,
            payload.channel,
        )
    finally:
        await conn.close()
    return {"channel": payload.channel}


ACTORS: dict[str, ActorRef[Any, Any]] = {
    ENQUEUE_CONTRACT_ACTOR: enqueue_contract_job,
}

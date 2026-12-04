"""Behavioural tests for the ``tr_notify_job_insert`` wake trigger.

The trigger is the sole wake source for INSERTs, so these tests drive direct
SQL inserts - the path every enqueue path and every external SQL caller takes -
against a real PostgreSQL and observe what a schema-channel listener receives.
A row a worker can claim on arrival wakes its queue; a row the dispatch claim
would reject on sight wakes nobody.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.constants import wake_channel
from taskq.testing.fixtures import ModulePgSchema

_FLOW_ROOT_STEP_KEY = "__flow__"

pytestmark = pytest.mark.integration

#: The positive cases deliver in milliseconds; a spurious delivery lands in
#: the same window, so it is decisive for the negative cases too.
_SETTLE = 0.5
_WAKE_TIMEOUT = 5.0


class _WakeRecorder:
    """Records the payload of every wake-channel delivery."""

    def __init__(self) -> None:
        self.payloads: list[str] = []
        self._delivered = asyncio.Event()

    def on_notify(self, _conn: object, _pid: int, _channel: str, payload: str) -> None:
        self.payloads.append(payload)
        self._delivered.set()

    async def next_payload(self) -> str:
        async with asyncio.timeout(_WAKE_TIMEOUT):
            await self._delivered.wait()
        return self.payloads[-1]

    async def settled_payloads(self) -> list[str]:
        await asyncio.sleep(_SETTLE)
        return self.payloads


@asynccontextmanager
async def _wake_listener(dsn: str, schema: str) -> AsyncGenerator[_WakeRecorder]:
    recorder = _WakeRecorder()
    conn = await asyncpg.connect(dsn)
    try:
        await conn.add_listener(wake_channel(schema), recorder.on_notify)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback's connection type.
        yield recorder
    finally:
        await conn.close()


async def _insert_pending_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    deps_pending: int = 0,
    step_key: str | None = None,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is fixture-derived and migration-validated.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        "deps_pending, step_key) "
        "VALUES ($1, 'a', $2, '{}'::jsonb, 'pending', 3, 'transient', clock_timestamp(), $3, $4)",
        new_uuid(),
        queue,
        deps_pending,
        step_key,
    )


@pytest.mark.parametrize(
    ("queue", "step_key"),
    [
        pytest.param("vanilla", None, id="vanilla-job"),
        pytest.param("workflow", "step_a", id="workflow-step"),
    ],
)
async def test_a_claimable_insert_wakes_the_rows_queue(
    module_pg_schema: ModulePgSchema, queue: str, step_key: str | None
) -> None:
    """The rows a worker can claim on arrival wake their queue.

    A vanilla job carries ``step_key IS NULL`` and a ready workflow step
    carries its node key; both have ``deps_pending = 0``, so both are
    dispatchable now. The payload names the row's queue: the listener's queue
    filter reads it, and a payload that is not the queue would drop a
    legitimate wake.
    """
    async with _wake_listener(module_pg_schema.pg_dsn, module_pg_schema.schema_name) as wakes:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await _insert_pending_job(
                conn, module_pg_schema.schema_name, queue=queue, step_key=step_key
            )
        finally:
            await conn.close()
        assert await wakes.next_payload() == queue


@pytest.mark.parametrize(
    ("queue", "deps_pending", "step_key"),
    [
        pytest.param("default", 0, _FLOW_ROOT_STEP_KEY, id="workflow-root"),
        pytest.param("blocked", 2, None, id="blocked-vanilla-job"),
        pytest.param("blocked", 1, "step_b", id="blocked-workflow-step"),
    ],
)
async def test_an_insert_no_worker_can_claim_wakes_nobody(
    module_pg_schema: ModulePgSchema, queue: str, deps_pending: int, step_key: str | None
) -> None:
    """The dispatch claim rejects these rows on sight, so a wake for them buys
    a claim round that returns zero rows on every worker serving the queue.

    The workflow root sentinel (``step_key = '__flow__'``) is a state
    container, never work; a row with ``deps_pending > 0`` is join-waiting
    until its parents terminalise. Both land ``pending``, which the trigger's
    WHEN clause admits, so the function's own predicate is what keeps them
    silent.
    """
    async with _wake_listener(module_pg_schema.pg_dsn, module_pg_schema.schema_name) as wakes:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await _insert_pending_job(
                conn,
                module_pg_schema.schema_name,
                queue=queue,
                deps_pending=deps_pending,
                step_key=step_key,
            )
        finally:
            await conn.close()
        assert await wakes.settled_payloads() == [], (
            f"a {queue!r} insert with deps_pending={deps_pending} and "
            f"step_key={step_key!r} is not claimable on arrival"
        )


async def test_a_non_pending_insert_wakes_nobody(module_pg_schema: ModulePgSchema) -> None:
    """The trigger's WHEN clause keeps a future-dated row silent: it is not
    dispatchable yet, and waking every worker in the fleet for it is the
    thundering herd the gate exists to prevent."""
    schema = module_pg_schema.schema_name
    async with _wake_listener(module_pg_schema.pg_dsn, schema) as wakes:
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is fixture-derived and migration-validated.
                "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at) "
                "VALUES ($1, 'a', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
                "clock_timestamp() + interval '1 hour')",
                new_uuid(),
            )
        finally:
            await conn.close()
        assert await wakes.settled_payloads() == [], "only pending inserts may wake the fleet"

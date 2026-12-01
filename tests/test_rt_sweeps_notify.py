"""Adversarial review attacks on the sweeps' pg_notify channel semantics.

Sweep 1's single-notify-per-call contract is pinned
(``test_postgres_sweeps.py``'s ``test_single_pg_notify_per_sweep_with_rows``).
Sweep 3 runs every second on the leader, so a per-row notify regression
there is a wake storm on the hottest cadence in the system. This file pins:

* sweep 3 fires one notification per distinct promoted queue (therefore
  one per single-queue call), NONE on an empty call, on the schema-qualified
  ``wake_channel`` - the channel ``subscribe_wake`` consumers listen on;
* sweep 3's payloads are the promoted rows' distinct queues, so the
  listener's queue filter wakes only the workers that serve them - a
  broadcast payload would wake the whole fleet for work it cannot claim,
  and a per-queue statement loop would multiply round trips inside the
  promotion's bounded transaction;
* sweep 2 fires no notification at all: it is not a wake-channel writer
  today, and the channel's meaning ("new dispatchable work or something
  changed on job_events") is a documented semantic - bolting a notify
  onto the deadline sweep would wake every dispatch worker in the fleet
  for jobs that will never dispatch again.
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sql import WAKE_NOTIFY_QUEUES_SQL
from taskq.backend.postgres import PostgresBackend
from taskq.constants import wake_channel
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker.notify import _make_callback

pytestmark = pytest.mark.integration

# Long enough for asyncpg's listener delivery to land (notifications are
# delivered on the listener connection's socket traffic); short enough
# to keep the file quick.
_DELIVERY_BEAT = 0.3

# The bound for waits on a wake EVENT rather than on the raw delivery: the
# event is set by the production listener callback, so this only has to
# outlast one notify round trip.
_WAKE_DELIVERY_TIMEOUT_SECS = 5.0


async def _listen(dsn: str, channel: str) -> tuple[asyncpg.Connection, list[str]]:
    """Open a listener connection recording every notification channel."""
    conn = await asyncpg.connect(dsn)
    seen: list[str] = []

    def _on_notify(c: object, pid: int, ch: str, payload: str) -> None:
        seen.append(ch)

    await conn.add_listener(
        channel,
        _on_notify,  # type: ignore[arg-type]  # Why: asyncpg stubs over-narrow the callback type - same suppression as the notify tests under attack.
    )
    return conn, seen


class _NotifyRecordingConn:
    """Delegates to a real connection, recording every wake-notify statement
    it executes with its bound parameters (the ``_CountingConn`` proxy shape:
    COUNT, DON'T ANSWER)."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.notify_calls: list[tuple[str, tuple[object, ...]]] = []
        self.transaction_timeout_bindings: list[tuple[object, ...]] = []

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        if "current_setting('transaction_timeout')" in sql:
            self.transaction_timeout_bindings.append(args)
        return await self._conn.fetch(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        if "pg_notify" in sql:
            self.notify_calls.append((sql, args))
        result: str = await self._conn.execute(sql, *args)
        return result

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


async def _seed_due_scheduled(
    conn: asyncpg.Connection,
    schema: str,
    count: int,
    *,
    queue: str = "default",
    assignment_routed: bool = False,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() upstream.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        " assignment_routed) "
        "SELECT id, 'test_actor', $2::text, '{}'::jsonb, 'scheduled', 3, 'transient', "
        "clock_timestamp() - interval '10 seconds', $3::boolean "
        "FROM unnest($1::uuid[]) AS t(id)",
        [new_uuid() for _ in range(count)],
        queue,
        assignment_routed,
    )


async def _seed_overdue_deadline(conn: asyncpg.Connection, schema: str, count: int) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() upstream.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        " schedule_to_close) "
        "SELECT id, 'test_actor', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "clock_timestamp() - interval '60 seconds', clock_timestamp() - interval '30 seconds' "
        "FROM unnest($1::uuid[]) AS t(id)",
        [new_uuid() for _ in range(count)],
    )


async def test_sweep3_fires_one_schema_qualified_wake_for_a_single_queue_call(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Sweep 3: one notify per single-queue promoting call, none on an
    empty call, on the schema-qualified wake channel."""
    schema = module_pg_schema.schema_name
    channel = wake_channel(schema)
    listener, seen = await _listen(module_pg_schema.pg_dsn, channel)
    try:
        await _seed_due_scheduled(clean_pg_conn, schema, 5)

        count = await PostgresBackend.sweep_scheduled_to_pending(
            clean_pg_conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
            schema=schema,
        )
        assert count == 5
        await asyncio.sleep(_DELIVERY_BEAT)
        assert seen == [channel], (
            f"a 5-row promotion must fire exactly one wake notification on "
            f"{channel!r}, saw {seen} - a per-row notify is a wake storm on the "
            "leader's every-second cadence"
        )

        seen.clear()
        empty = await PostgresBackend.sweep_scheduled_to_pending(
            clean_pg_conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
            schema=schema,
        )
        assert empty == 0
        await asyncio.sleep(_DELIVERY_BEAT)
        assert seen == [], "an empty sweep call must not fire any notification"
    finally:
        await listener.close()


async def test_sweep3_wakes_only_listeners_serving_a_promoted_queue(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Promoting a queue's scheduled rows wakes that queue's subscribers and
    the unscoped ones, never a worker subscribed solely elsewhere; a batch
    spanning two queues wakes both from the one promotion call.

    End to end over the real wire: the sweep's ``pg_notify`` travels a real
    LISTEN connection whose callback is the production
    ``worker.notify._make_callback``, and the subscribers are registered
    through the real ``subscribe_wake``.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await listener.add_listener(
            wake_channel(schema),
            _make_callback(backend),  # type: ignore[arg-type]  # Why: asyncpg stubs over-narrow the callback type; the production callback is sync, as asyncpg accepts.
        )
        async with AsyncExitStack() as wakes:
            alpha = await wakes.enter_async_context(backend.subscribe_wake(queues={"alpha"}))
            beta = await wakes.enter_async_context(backend.subscribe_wake(queues={"beta"}))
            unscoped = await wakes.enter_async_context(backend.subscribe_wake())

            async with clean_jobs_app.deps.worker_pool.acquire() as conn:
                await _seed_due_scheduled(conn, schema, 2, queue="alpha")
                assert await PostgresBackend.sweep_scheduled_to_pending(conn, schema=schema) == 2

            await wait_for_condition(
                lambda: alpha.is_set() and unscoped.is_set(),
                description="the alpha promotion reached the alpha and unscoped subscribers",
                timeout=_WAKE_DELIVERY_TIMEOUT_SECS,
            )
            # Same synchronous callback pass that set ``alpha`` decided
            # ``beta``: nothing else can wake it.
            assert not beta.is_set(), (
                "a promotion on queue 'alpha' woke a subscriber serving only "
                "'beta' - that worker runs a claim round for work it cannot claim"
            )

            # One promotion call spanning both queues wakes both listeners.
            alpha.clear()
            beta.clear()
            unscoped.clear()
            async with clean_jobs_app.deps.worker_pool.acquire() as conn:
                await _seed_due_scheduled(conn, schema, 1, queue="alpha")
                await _seed_due_scheduled(conn, schema, 1, queue="beta")
                assert await PostgresBackend.sweep_scheduled_to_pending(conn, schema=schema) == 2

            await wait_for_condition(
                lambda: alpha.is_set() and beta.is_set() and unscoped.is_set(),
                description="a batch spanning alpha and beta reached both subscribers",
                timeout=_WAKE_DELIVERY_TIMEOUT_SECS,
            )
    finally:
        await listener.close()


async def test_sweep3_multi_queue_promotion_costs_one_notify_statement(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A batch spanning several queues wakes each of them through ONE
    ``pg_notify`` statement carrying every distinct promoted queue.

    The promotion's bounded transaction budgets exactly two statements (the
    fetching UPDATE and the wake): a per-queue notify loop is both a round
    trip per queue and a ``statement_count`` lie.
    """
    schema = module_pg_schema.schema_name
    for queue in ("alpha", "beta", "gamma"):
        await _seed_due_scheduled(clean_pg_conn, schema, 2, queue=queue)

    recording = _NotifyRecordingConn(clean_pg_conn)
    count = await PostgresBackend.sweep_scheduled_to_pending(
        recording,  # type: ignore[arg-type]  # Why: duck-typed connection; only execute/fetch/transaction are used.
        schema=schema,
        statement_timeout_ms=1_000,
    )

    assert count == 6, "every due row across the three queues must be promoted"
    # The existing derivation is timeout * (statement_count + 1) + 5s;
    # 8s therefore proves the required two-statement budget on the real wire.
    assert recording.transaction_timeout_bindings == [(1_000, "8000")]
    assert len(recording.notify_calls) == 1, (
        f"a 3-queue promotion issued {len(recording.notify_calls)} wake "
        "statements - the queue set belongs in one unnest statement, not a "
        "round trip per queue inside the bounded transaction"
    )
    sql, (channel_arg, queues_arg) = recording.notify_calls[0]
    assert sql == WAKE_NOTIFY_QUEUES_SQL, (
        "the promotion must wake through the queue-scoping statement; the "
        f"broadcast spelling wakes every worker in the fleet (issued {sql!r})"
    )
    assert channel_arg == wake_channel(schema), "the wake must ride the wake channel"
    assert isinstance(queues_arg, list)
    assert sorted(queues_arg) == ["alpha", "beta", "gamma"], (
        f"the notify payloads must name exactly the promoted queues, got {queues_arg!r}"
    )


async def test_sweep3_wakes_current_assignment_for_repended_rows(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A re-pended row's label is historical; its actor's assignment routes it.

    Actor moves deliberately leave a running row's old queue label in place;
    failure retry then persists this scheduled, ``assignment_routed`` shape.
    Only the target queue can claim it. The promotion wake must name that
    target, not wake the retired source and leave the target asleep.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    async with clean_jobs_app.deps.worker_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) '  # noqa: S608  # Why: schema is the validated test-fixture identifier.
            "VALUES ('test_actor', 'beta') "
            "ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue",
        )
        await _seed_due_scheduled(
            conn,
            schema,
            1,
            queue="alpha",
            assignment_routed=True,
        )

    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await listener.add_listener(
            wake_channel(schema),
            _make_callback(backend),  # type: ignore[arg-type]  # Why: asyncpg stubs over-narrow the callback type; the production callback is sync, as asyncpg accepts.
        )
        async with AsyncExitStack() as wakes:
            source = await wakes.enter_async_context(backend.subscribe_wake(queues={"alpha"}))
            target = await wakes.enter_async_context(backend.subscribe_wake(queues={"beta"}))
            unscoped = await wakes.enter_async_context(backend.subscribe_wake())

            async with clean_jobs_app.deps.worker_pool.acquire() as conn:
                assert await PostgresBackend.sweep_scheduled_to_pending(conn, schema=schema) == 1

            # Whichever scoped callback ran has synchronously decided both
            # scoped events; the unscoped event shares that same callback.
            await wait_for_condition(
                lambda: source.is_set() or target.is_set(),
                description="the re-pended row's promotion reached a wake subscriber",
                timeout=_WAKE_DELIVERY_TIMEOUT_SECS,
            )
            assert target.is_set(), (
                "the actor's current assignment is 'beta', the only queue whose "
                "dispatch arm can claim this assignment-routed row"
            )
            assert unscoped.is_set()
            assert not source.is_set(), (
                "the retained 'alpha' label is audit history, not a dispatchable "
                "assignment; waking it cannot claim the promoted row"
            )
    finally:
        await listener.close()


async def test_sweep2_fires_no_notifications(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Sweep 2 is not a wake-channel writer and must stay one.

    The deadline sweep's victims are terminal ('failed') - waking
    dispatch workers for them is pure cost, and the wake channel's
    meaning is a documented contract (see sweep 1's channel-semantics
    note).  This pin makes any addition of a notify to sweep 2 a
    deliberate, test-visible decision.

    Observation hygiene: seeding the corpus inserts 'pending' jobs rows
    directly, and the schema's ``tr_notify_job_insert`` trigger (the wake
    source for every insert, TaskQ's own or direct SQL) fires the same
    wake channel for them - deduplicated by PostgreSQL to
    one delivery per transaction, since duplicate (channel, payload)
    notifications inside one transaction coalesce.  The seed's delivery
    is drained and discarded before the sweep runs, so ``seen`` below
    observes only the sweep's own statements.
    """
    schema = module_pg_schema.schema_name
    channel = wake_channel(schema)
    listener, seen = await _listen(module_pg_schema.pg_dsn, channel)
    try:
        await _seed_overdue_deadline(clean_pg_conn, schema, 3)
        await asyncio.sleep(_DELIVERY_BEAT)
        seen.clear()

        count = await PostgresBackend.sweep_deadline_exceeded(
            clean_pg_conn,  # type: ignore[arg-type]  # Why: asyncpg.Connection satisfies ConnLike.
            schema=schema,
        )
        assert count == 3, "the seeded backlog must be swept"
        await asyncio.sleep(_DELIVERY_BEAT)
        assert seen == [], (
            f"the deadline sweep fired {len(seen)} notification(s) on {channel!r} "
            "- it is not a wake-channel writer today"
        )
    finally:
        await listener.close()

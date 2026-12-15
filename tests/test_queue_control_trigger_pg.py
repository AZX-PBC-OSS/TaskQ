"""Behavioural pins for the queue-control notification trigger (01.00.49).

The trigger is what makes a pause or resume reach an already-running fleet
without a poll: every ``queues`` row change broadcasts the queue's name on the
schema's queue-control channel. Two properties are load-bearing and neither is
visible from the Python side:

* the channel name the SQL derives matches ``constants.queue_control_channel``
  (a mismatch is a listener that silently hears nothing), and
* the trigger resolves every operator and built-in through ``pg_catalog``, so
  an invoker's ``search_path`` cannot hijack or break the broadcast.

Both are proven here against a real server, plus the writer inventory: the
operator seam, raw SQL, and a DELETE all notify with the queue name as payload.

The notification is an accelerator, never the authority - ``dispatch_batch``
reads ``queues.paused_at`` itself (pinned in
``tests/test_in_memory_dispatch_parity.py`` and
``tests/test_dispatch_paused_backlog_bound.py``) - so a dropped notification is
a latency cost, not a correctness hole.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.constants import queue_control_channel
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker.queue_ops import (
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_paused,
)

pytestmark = pytest.mark.integration

_LISTEN_TIMEOUT_SECS = 5.0
_RESUME_LATENCY_TIMEOUT_SECS = 0.25


@asynccontextmanager
async def _listening(pg_dsn: str, channel: str) -> AsyncGenerator[tuple[list[str], asyncio.Event]]:
    """A listener on *channel* plus the payloads it received.

    ``asyncpg`` delivers notifications from the connection's own reader task,
    so the assertion waits on an event rather than sleeping.
    """
    received: list[str] = []
    arrived = asyncio.Event()

    def _on_notify(_conn: object, _pid: int, _channel: str, payload: str) -> None:
        received.append(payload)
        arrived.set()

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.add_listener(channel, _on_notify)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type; runtime accepts sync callbacks (same pattern as worker/notify.py).
        yield received, arrived
    finally:
        await conn.close()


async def _wait_for(arrived: asyncio.Event, received: list[str], *, expect: int = 1) -> None:
    async with asyncio.timeout(_LISTEN_TIMEOUT_SECS):
        while len(received) < expect:
            arrived.clear()
            await arrived.wait()


async def test_pause_seam_notifies_the_queue_control_channel(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """``set_queue_paused`` - the admin UI's and CLI's write path - broadcasts
    the queue name on the schema's queue-control channel, on pause and on
    resume, and re-asserting a pause notifies again (a controller that keeps
    asserting must keep every listener's cache honest)."""
    schema = module_pg_schema.schema_name
    channel = queue_control_channel(schema)
    queue = f"qctrl_{new_uuid().hex[:8]}"

    async with _listening(module_pg_schema.pg_dsn, channel) as (received, arrived):
        await set_queue_paused(clean_pg_conn, queue, True, schema=schema)
        await _wait_for(arrived, received)
        await set_queue_paused(clean_pg_conn, queue, True, schema=schema)
        await _wait_for(arrived, received, expect=2)
        await set_queue_paused(clean_pg_conn, queue, False, schema=schema)
        await _wait_for(arrived, received, expect=3)

    assert received == [queue, queue, queue], (
        "the queue-control payload is the queue name (the wake channel's own "
        f"convention), so a listener can wake exactly that queue's "
        f"subscribers; got {received!r}"
    )


async def test_partition_cap_seam_notifies_the_queue_control_channel(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Clearing a per-partition cap broadcasts like every other queue write.

    The notification is how a running worker learns its stored admission
    configuration changed without a restart, so the cap seam must ride the
    same trigger the pause seam does: the row update is what wakes the fleet,
    and a cleared cap must reach it exactly as a set one does.
    """
    schema = module_pg_schema.schema_name
    queue = f"qctrl_partition_{new_uuid().hex[:8]}"
    await set_queue_mode(clean_pg_conn, queue, "round_robin", schema=schema)

    async with _listening(module_pg_schema.pg_dsn, queue_control_channel(schema)) as (
        received,
        arrived,
    ):
        await set_queue_max_concurrent_per_key(clean_pg_conn, queue, 3, schema=schema)
        await _wait_for(arrived, received)
        await set_queue_max_concurrent_per_key(clean_pg_conn, queue, None, schema=schema)
        await _wait_for(arrived, received, expect=2)

    assert received == [queue, queue]


async def test_raw_sql_pause_notifies(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """An operator's emergency ``UPDATE queues SET paused_at = now()`` - the
    writer that bypasses every TaskQ seam - still broadcasts."""
    schema = module_pg_schema.schema_name
    queue = f"qctrl_raw_{new_uuid().hex[:8]}"

    async with _listening(module_pg_schema.pg_dsn, queue_control_channel(schema)) as (
        received,
        arrived,
    ):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".queues (name) VALUES ($1)',  # noqa: S608  # Why: schema is the fixture-owned identifier; the name is bound.
            queue,
        )
        await _wait_for(arrived, received)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET paused_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: same, values bound.
            queue,
        )
        await _wait_for(arrived, received, expect=2)

    assert received == [queue, queue]


async def test_queue_row_delete_notifies_with_the_removed_name(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """Deregistration can purge an orphaned ``queues`` row; that deletion must
    broadcast too, or a worker would keep a stale paused/mode view for the
    purged queue's name."""
    schema = module_pg_schema.schema_name
    queue = f"qctrl_del_{new_uuid().hex[:8]}"

    async with _listening(module_pg_schema.pg_dsn, queue_control_channel(schema)) as (
        received,
        arrived,
    ):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".queues (name) VALUES ($1)',  # noqa: S608  # Why: schema is the fixture-owned identifier; the name is bound.
            queue,
        )
        await _wait_for(arrived, received)
        await clean_pg_conn.execute(
            f'DELETE FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: same.
            queue,
        )
        await _wait_for(arrived, received, expect=2)

    assert received[-1] == queue, "a DELETE must broadcast the removed row's name"


async def test_trigger_resolves_catalog_operators_under_a_decoy_search_path(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """The trigger function runs with invoker rights, so a caller's
    ``search_path`` can shadow the concatenation and comparison operators it
    uses. Every one is ``OPERATOR(pg_catalog.<op>)``-qualified, so a decoy
    schema that raises from those operators must never be reached.

    The control assertion proves the decoy really is reachable from an
    unqualified comparison under the same ``search_path`` - without it this
    test would pass vacuously.
    """
    schema = module_pg_schema.schema_name
    queue = f"qctrl_decoy_{new_uuid().hex[:8]}"
    decoy = f"qctrldecoy_{new_uuid().hex[:8]}"
    channel = queue_control_channel(schema)

    await clean_pg_conn.execute(
        f'CREATE SCHEMA "{decoy}"; '  # Why: decoy name is a generated test identifier.
        f'CREATE FUNCTION "{decoy}".boom_text(text, text) RETURNS boolean '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy operator resolved'; END $$; "
        f'CREATE OPERATOR "{decoy}".= (LEFTARG = text, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom_text); '
        f'CREATE OPERATOR "{decoy}".|| (LEFTARG = text, RIGHTARG = text, '
        f'FUNCTION = "{decoy}".boom_text); '
        f'CREATE FUNCTION "{decoy}".boom_left(text, int) RETURNS text '
        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'decoy left() resolved'; END $$; "
        f'CREATE FUNCTION "{decoy}".left(text, int) RETURNS text '
        f'LANGUAGE sql AS $$ SELECT "{decoy}".boom_left($1, $2) $$'
    )
    try:
        # Control: the decoy shadows unqualified operator and built-in use.
        with pytest.raises(asyncpg.RaiseError, match="decoy"):
            async with clean_pg_conn.transaction():
                await clean_pg_conn.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                await clean_pg_conn.execute("SELECT 'a' = 'b'")

        async with _listening(module_pg_schema.pg_dsn, channel) as (received, arrived):
            async with clean_pg_conn.transaction():
                await clean_pg_conn.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                await set_queue_paused(clean_pg_conn, queue, True, schema=schema)
            await _wait_for(arrived, received)

        assert received == [queue], (
            "the trigger did not resolve its operators through pg_catalog under "
            f"a hostile search_path: {received!r}"
        )
    finally:
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')


async def test_trigger_resolves_catalog_types_under_a_decoy_search_path(
    module_pg_schema: ModulePgSchema, clean_pg_conn: asyncpg.Connection
) -> None:
    """An invoker's ``search_path`` carrying a decoy ``text`` domain must not
    hijack the trigger's local variable declaration either — every type name in
    ``notify_queue_control()`` must be ``pg_catalog``-qualified."""
    schema = module_pg_schema.schema_name
    queue = f"qctrl_decoytype_{new_uuid().hex[:8]}"
    decoy = f"qctrldecoytype_{new_uuid().hex[:8]}"
    channel = queue_control_channel(schema)

    await clean_pg_conn.execute(
        f'CREATE SCHEMA "{decoy}"; '  # Why: decoy name is a generated test identifier.
        f'CREATE DOMAIN "{decoy}".text AS pg_catalog.text CHECK (false)'
    )
    try:
        # Control: the decoy domain really shadows unqualified `text` under
        # this search_path, so a pass below cannot be vacuous.
        with pytest.raises(asyncpg.CheckViolationError, match="text_check"):
            async with clean_pg_conn.transaction():
                await clean_pg_conn.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                await clean_pg_conn.execute("SELECT 'x'::text")

        async with _listening(module_pg_schema.pg_dsn, channel) as (received, arrived):
            async with clean_pg_conn.transaction():
                await clean_pg_conn.execute(f'SET LOCAL search_path = "{decoy}", pg_catalog')
                await set_queue_paused(clean_pg_conn, queue, True, schema=schema)
            await _wait_for(arrived, received)

        assert received == [queue], (
            "the trigger did not resolve its variable type through pg_catalog "
            f"under a hostile search_path: {received!r}"
        )
    finally:
        await clean_pg_conn.execute(f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')


async def test_queue_control_notification_invalidates_and_wakes_the_resumed_queue(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The production listener callback is what turns the trigger's broadcast
    into a sub-second resume: it empties the process's queue-state caches and
    sets exactly the wake subscribers polling that queue (the wake channel's
    own filter), so draining starts without waiting out the poll interval.

    The pair is driven end to end - the seam writes, the trigger notifies, the
    real callback runs - over two queues so the "exactly that queue" half is
    observable rather than vacuous.
    """
    schema = module_pg_schema.schema_name
    backend = clean_jobs_app.backend
    resumed_queue = "wake_resumed_q"
    other_queue = "wake_other_q"

    from taskq.backend._dispatch import QueueState, QueueStateCache
    from taskq.worker.notify import (  # pyright: ignore[reportPrivateUsage]  # Why: the production callback constructor is the unit under test.
        _make_queue_control_callback,
    )

    # A stale cached view: the notification's job is to make this wrong entry
    # unreadable, so a resolve must happen before the next round can act on it.
    cache = QueueStateCache()
    cache.store({resumed_queue: QueueState(mode="strict_fifo", paused=True)})
    backend._queue_state_cache = cache  # pyright: ignore[reportPrivateUsage]  # Why: the cache is per-backend private state; the test reaches it the same way the worker owns it.

    callback = _make_queue_control_callback(backend)
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with (
            backend.subscribe_wake(queues=[resumed_queue]) as resumed_wake,
            backend.subscribe_wake(queues=[other_queue]) as other_wake,
        ):
            await conn.add_listener(queue_control_channel(schema), callback)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type; runtime accepts sync callbacks.
            writer = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                async with writer.transaction():
                    # Raw SQL, deliberately: set_queue_paused invalidates this
                    # process's queue-state caches itself, which would let the
                    # cache assertion below pass even if the listener callback
                    # never ran. Only the trigger -> LISTEN -> callback path can
                    # clear the cache from here. UPSERT because the fixture
                    # seeds no queues row here (a bare UPDATE would match zero
                    # rows and fire no trigger at all).
                    await writer.execute(
                        f'INSERT INTO "{schema}".queues (name, paused_at) VALUES ($1, NULL) '  # noqa: S608  # Why: schema is the fixture-derived test identifier; the name is bound.
                        "ON CONFLICT (name) DO UPDATE SET paused_at = NULL",
                        resumed_queue,
                    )
            finally:
                await writer.close()

            await asyncio.wait_for(resumed_wake.wait(), _RESUME_LATENCY_TIMEOUT_SECS)
    finally:
        await conn.close()

    assert not other_wake.is_set(), (
        "the resume woke a subscriber that does not poll the resumed queue; "
        "the control payload must filter through the wake channel's own queue set"
    )
    assert cache.resolved_states([resumed_queue]) is None, (
        "the notification left the local queue-state cache populated: the next "
        "dispatch round would act on the pre-resume state for a whole TTL"
    )

"""`queues` rows must be reachable without hand-written SQL.

The defect: round-robin fairness engages only when a `{schema}.queues` row says
`mode = 'round_robin'`, but nothing in TaskQ ever inserted such a row -- no
migration seed, no bootstrap step, no CLI. So a job's `fairness_key` was
accepted, persisted, carried through the dispatch CTE, and discarded. Worse, the
remedy both guides gave was `UPDATE ... WHERE name = 'x'`, which affects **zero
rows** when the row does not exist, so configuring fairness appeared to succeed
and silently did nothing.

These run against real Postgres because the UPSERT-vs-UPDATE distinction is the
whole point and cannot be shown against a mock.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import asyncpg
import pytest
import structlog

from taskq._ids import new_job_id, new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import (
    ActorQueueMoveResult,
    DeregisterResult,
    deregister_actor,
    move_actor_queue,
)
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._dlq import (
    _one_redrive_batch,  # pyright: ignore[reportPrivateUsage]  # Why: drives one production batch attempt without the retry wrapper masking a deadlock.
)
from taskq.backend._protocol import EnqueueArgs, JobId
from taskq.backend._sql_templates import render
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.connections import (
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the production batch's own retry guard, with a single-connection checkout.
)
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT, wake_channel
from taskq.dlq import DeadLetterFilter, RedriveOutcome
from taskq.exceptions import QueueRetirementBlockedError, QueueRetiringError
from taskq.queue_retirement import (
    OverrideRetargetResult,
    QueueRetirementStatus,
    _render_retirement_status_sql,  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must inspect the production read, not a copied query.
)
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import prune_terminal_jobs
from taskq.worker.queue_ops import (
    _RETARGET_BATCH_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the shipped batch statement is the subject of this real-engine plan check.
    DEFAULT_QUEUE_MODE,
    QueueRow,
    get_queue,
    list_queues,
    queue_retirement_status,
    queue_retirement_statuses,
    retarget_queue_overrides,
    retire_queue,
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_paused,
    set_queue_retiring,
    unretire_queue,
)
from taskq.worker.startup import sync_actor_config
from tests._pg_locks import wait_for_lock_waiter

from ._dlq_fixtures import enqueue_and_claim, ensure_worker, fail_running_job, fresh_worker_id
from ._read_bounds import assert_selective_jobs_access, plan_index_usage, seed_terminal_jobs
from .test_rt_cron_harness import cron_settings, make_backend, pool_backend

pytestmark = pytest.mark.integration


@contextlib.asynccontextmanager
async def _direct_connection(dsn: str) -> AsyncGenerator[asyncpg.Connection, None]:
    """Open a dedicated direct connection for an out-of-transaction move."""
    conn = await asyncpg.connect(dsn)
    try:
        yield conn
    finally:
        if not conn.is_closed():
            await conn.close()


async def test_plain_update_is_a_silent_noop_on_a_fresh_deployment(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The exact trap the old docs walked operators into.

    This is the behaviour that made the bug so hard to see: the documented
    command succeeds, reports no error, and changes nothing.
    """
    status = await clean_pg_conn.execute(
        f'UPDATE "{module_pg_schema.schema_name}".queues '  # noqa: S608  # Why: reproducing the exact raw SQL the old docs told operators to run; schema is a test-fixture identifier.
        "SET mode = 'round_robin' WHERE name = 'fresh'"
    )
    assert status == "UPDATE 0"
    assert await get_queue(clean_pg_conn, "fresh", schema=module_pg_schema.schema_name) is None


async def test_set_queue_mode_upserts_so_it_works_on_a_fresh_deployment(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    row = await set_queue_mode(
        clean_pg_conn, "tenants", "round_robin", schema=module_pg_schema.schema_name
    )
    assert (row.name, row.mode) == ("tenants", "round_robin")

    stored = await get_queue(clean_pg_conn, "tenants", schema=module_pg_schema.schema_name)
    assert stored is not None
    assert stored.mode == "round_robin"


async def test_set_queue_mode_is_idempotent_and_updates_an_existing_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    await set_queue_mode(clean_pg_conn, "q", "round_robin", schema=module_pg_schema.schema_name)
    again = await set_queue_mode(
        clean_pg_conn, "q", "round_robin", schema=module_pg_schema.schema_name
    )
    assert again.mode == "round_robin"

    back = await set_queue_mode(
        clean_pg_conn, "q", "strict_fifo", schema=module_pg_schema.schema_name
    )
    assert back.mode == "strict_fifo"

    rows = [
        r
        for r in await list_queues(clean_pg_conn, schema=module_pg_schema.schema_name)
        if r.name == "q"
    ]
    assert len(rows) == 1, "upsert must not duplicate the row"


async def test_absent_row_means_defaults_not_missing_queue(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """`None` means "runs on defaults", and the default is the one that
    makes fairness_key inert."""
    assert (
        await get_queue(clean_pg_conn, "never-configured", schema=module_pg_schema.schema_name)
        is None
    )
    assert DEFAULT_QUEUE_MODE == "strict_fifo"


async def test_set_max_concurrent_upserts_and_clears(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    row = await set_queue_max_concurrent(
        clean_pg_conn, "capped", 4, schema=module_pg_schema.schema_name
    )
    assert row.max_concurrent == 4
    # Creating via the max_concurrent path must not disturb the mode default.
    assert row.mode == "strict_fifo"

    cleared = await set_queue_max_concurrent(
        clean_pg_conn, "capped", None, schema=module_pg_schema.schema_name
    )
    assert cleared.max_concurrent is None


async def test_setting_mode_preserves_max_concurrent_and_vice_versa(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The two upserts touch one column each; neither may clobber the other."""
    await set_queue_max_concurrent(clean_pg_conn, "both", 7, schema=module_pg_schema.schema_name)
    after_mode = await set_queue_mode(
        clean_pg_conn, "both", "round_robin", schema=module_pg_schema.schema_name
    )
    assert after_mode.max_concurrent == 7

    after_cap = await set_queue_max_concurrent(
        clean_pg_conn, "both", 9, schema=module_pg_schema.schema_name
    )
    assert after_cap.mode == "round_robin"


async def test_invalid_mode_is_rejected_before_reaching_the_check_constraint(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    with pytest.raises(ValueError, match="invalid queue mode"):
        await set_queue_mode(clean_pg_conn, "q", "fifo", schema=module_pg_schema.schema_name)


async def test_zero_max_concurrent_is_rejected_before_any_db_write(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """0 is not a queue cap: NULL is the uncapped state, and the table's
    CHECK (``max_concurrent IS NULL or max_concurrent >= 1``) rejects 0
    only after the round trip - as a raw asyncpg CheckViolationError
    traceback. The ops layer must reject it first, with nothing written."""
    with pytest.raises(ValueError, match="max_concurrent"):
        await set_queue_max_concurrent(clean_pg_conn, "q", 0, schema=module_pg_schema.schema_name)
    assert await get_queue(clean_pg_conn, "q", schema=module_pg_schema.schema_name) is None


async def test_invalid_schema_is_rejected(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    with pytest.raises(ValueError, match="invalid schema name"):
        await list_queues(clean_pg_conn, schema='evil"; DROP SCHEMA public CASCADE; --')


async def test_invalid_queue_name_writes_no_row(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The UPSERT is the only write path that could create a queue name the
    rest of TaskQ rejects.

    A ":" name is inert today -- the cap bootstrap matches
    ``WHERE name = any($1)`` against the validated ``settings.queues`` --
    so the row would never match anything: a trap for whoever
    finds it later, not an exploit. It must never be written.
    """
    before = await list_queues(clean_pg_conn, schema=module_pg_schema.schema_name)

    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_mode(
            clean_pg_conn, "foo:eu", "round_robin", schema=module_pg_schema.schema_name
        )
    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_max_concurrent(
            clean_pg_conn, "foo:eu", 4, schema=module_pg_schema.schema_name
        )

    assert await list_queues(clean_pg_conn, schema=module_pg_schema.schema_name) == before
    assert await get_queue(clean_pg_conn, "foo:eu", schema=module_pg_schema.schema_name) is None


async def test_relaxed_queue_name_charset_is_still_writable(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The charset allows a leading digit, dots and hyphens; the guard must
    not re-tighten what was deliberately relaxed."""
    row = await set_queue_mode(
        clean_pg_conn, "2024-backfill.eu", "round_robin", schema=module_pg_schema.schema_name
    )
    assert row.name == "2024-backfill.eu"


# ── pause / resume ───────────────────────────────────────────────────────
#
# The pause state is a timestamp, not a flag, and the two properties an
# operator depends on are that it UPSERTs (a queue has no row by default) and
# that a repeated pause keeps the original instant (the age is the alarm).


async def test_set_queue_paused_upserts_so_it_works_on_a_fresh_deployment(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    assert await get_queue(clean_pg_conn, "email", schema=schema) is None

    row = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)

    assert row.name == "email" and row.paused_at is not None
    stored = await get_queue(clean_pg_conn, "email", schema=schema)
    assert stored is not None and stored.paused_at is not None
    assert stored.mode == DEFAULT_QUEUE_MODE, "pausing a fresh queue keeps the mode default"


async def test_repeated_pause_keeps_the_original_instant(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The pause age is the operator's forgotten-pause alarm; a controller
    that re-asserts the state every minute must not reset it."""
    schema = module_pg_schema.schema_name
    first = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)
    assert first.paused_at is not None

    second = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)

    assert second.paused_at == first.paused_at


async def test_resume_clears_the_pause_and_a_later_pause_stamps_fresh(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    paused = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)
    assert paused.paused_at is not None

    resumed = await set_queue_paused(clean_pg_conn, "email", False, schema=schema)
    assert resumed.paused_at is None
    assert await get_queue(clean_pg_conn, "email", schema=schema) is not None

    repaused = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)
    assert repaused.paused_at is not None
    assert repaused.paused_at > paused.paused_at, (
        "a pause after a resume is a NEW pause; preserving the old instant "
        "would report an age the hold never had"
    )


async def test_resume_on_a_queue_with_no_row_is_harmless(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A controller replaying "ensure running" must not fail on a queue it
    never paused."""
    schema = module_pg_schema.schema_name
    row = await set_queue_paused(clean_pg_conn, "never-seen", False, schema=schema)
    assert row.paused_at is None


async def test_set_queue_retiring_upserts_and_preserves_the_first_instant(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    assert await get_queue(clean_pg_conn, "retire_me", schema=schema) is None

    first = await set_queue_retiring(clean_pg_conn, "retire_me", True, schema=schema)
    assert first.retiring_at is not None
    stored = await get_queue(clean_pg_conn, "retire_me", schema=schema)
    assert stored is not None and stored.retiring_at == first.retiring_at

    again = await set_queue_retiring(clean_pg_conn, "retire_me", True, schema=schema)
    assert again.retiring_at == first.retiring_at

    listed = [r for r in await list_queues(clean_pg_conn, schema=schema) if r.name == "retire_me"]
    assert len(listed) == 1 and listed[0].retiring_at == first.retiring_at

    cleared = await set_queue_retiring(clean_pg_conn, "retire_me", False, schema=schema)
    assert cleared.retiring_at is None
    assert await get_queue(clean_pg_conn, "retire_me", schema=schema) is not None


async def test_set_queue_retiring_rejects_an_invalid_queue_name_without_writing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    with pytest.raises(ValueError, match="invalid queue name"):
        await set_queue_retiring(clean_pg_conn, "foo:eu", True, schema=schema)
    assert await get_queue(clean_pg_conn, "foo:eu", schema=schema) is None


async def test_pause_validation_rejects_a_reserved_queue_name(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    with pytest.raises(ValueError):
        await set_queue_paused(clean_pg_conn, "taskq:queue:x", True, schema=schema)


async def test_pause_preserves_a_non_default_mode_and_cap(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Pausing is a UPSERT on an existing row, so its DO UPDATE arm must touch
    only the pause columns: an operator who configured round-robin fairness and
    a concurrency cap must find both intact after a pause and after a resume."""
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "email", "round_robin", schema=schema)
    await set_queue_max_concurrent(clean_pg_conn, "email", 7, schema=schema)

    paused = await set_queue_paused(clean_pg_conn, "email", True, schema=schema)
    assert paused.mode == "round_robin", "a pause reset the queue's ordering mode"
    assert paused.max_concurrent == 7, "a pause reset the queue's concurrency cap"
    assert paused.paused_at is not None

    resumed = await set_queue_paused(clean_pg_conn, "email", False, schema=schema)
    assert resumed.mode == "round_robin" and resumed.max_concurrent == 7
    assert resumed.paused_at is None

    stored = await get_queue(clean_pg_conn, "email", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent, stored.paused_at) == ("round_robin", 7, None)
    assert await get_queue(clean_pg_conn, "taskq:queue:x", schema=schema) is None


# ── per-partition concurrency cap ────────────────────────────────────────
#
# ``max_concurrent_per_key`` bounds one fairness-key partition (tenant) of a
# round-robin queue. Two rules make it safe to store at all, and both live at
# the storage boundary as well as in the write seam: a cap must be positive,
# and a cap may only exist on a round-robin queue (under strict FIFO a
# partition is not a unit of admission, so the setting could never bind).


async def test_partition_cap_column_and_checks_are_migrated(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """Migration 01.00.55 adds the column and validates both checks.

    ``convalidated`` is the point: a ``NOT VALID`` constraint left
    unvalidated applies to new writes but was never checked against the rows
    already stored, so a migration that added it and skipped VALIDATE would
    look applied while a pre-existing row could already violate it.
    """
    schema = module_pg_schema.schema_name
    column = await clean_pg_conn.fetchrow(
        "SELECT data_type, is_nullable FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'queues' "
        "AND column_name = 'max_concurrent_per_key'",
        schema,
    )
    assert column is not None, "01.00.55_01 did not add queues.max_concurrent_per_key"
    assert (column["data_type"], column["is_nullable"]) == ("integer", "YES")

    checks = {
        row["conname"]: (row["definition"], row["validated"])
        for row in await clean_pg_conn.fetch(
            "SELECT c.conname, pg_get_constraintdef(c.oid) AS definition, "
            "c.convalidated AS validated "
            "FROM pg_constraint c WHERE c.conrelid = $1::regclass "
            "AND c.conname IN ("
            "'queues_partition_cap_positive', "
            "'queues_partition_cap_requires_round_robin')",
            f'"{schema}".queues',
        )
    }
    assert set(checks) == {
        "queues_partition_cap_positive",
        "queues_partition_cap_requires_round_robin",
    }, checks
    assert all(validated for _, validated in checks.values()), (
        "an unvalidated CHECK never verified the rows already stored"
    )
    assert "(max_concurrent_per_key >= 1)" in checks["queues_partition_cap_positive"][0]
    assert "mode = 'round_robin'" in checks["queues_partition_cap_requires_round_robin"][0]


async def test_partition_cap_checks_reject_direct_sql_writes(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """The checks are the backstop for every writer that bypasses the seam.

    A raw ``UPDATE`` is how the docs used to configure queues, so the
    invariants have to hold there too: the seam's ``ValueError`` is a courtesy,
    the constraint is the rule.
    """
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "direct", "round_robin", schema=schema)

    with pytest.raises(asyncpg.CheckViolationError):
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent_per_key = 0 WHERE name = $1',  # noqa: S608  # Why: schema is the fixture-owned identifier; the value is $1-bound.
            "direct",
        )

    await set_queue_mode(clean_pg_conn, "strict", "strict_fifo", schema=schema)
    with pytest.raises(asyncpg.CheckViolationError):
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".queues SET max_concurrent_per_key = 2 WHERE name = $1',  # noqa: S608  # Why: as above.
            "strict",
        )


async def test_setting_a_partition_cap_requires_a_round_robin_queue(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """An absent queue defaults to strict FIFO, where a partition cap is inert.

    Both refusals happen inside the write, so nothing is stored: no row is
    created for the absent queue, the mode of the existing one does not move,
    and the seam never flips a queue to round-robin on the caller's behalf.
    """
    schema = module_pg_schema.schema_name

    with pytest.raises(ValueError, match="round_robin"):
        await set_queue_max_concurrent_per_key(clean_pg_conn, "absent", 4, schema=schema)
    assert await get_queue(clean_pg_conn, "absent", schema=schema) is None

    await set_queue_mode(clean_pg_conn, "fifo", "strict_fifo", schema=schema)
    with pytest.raises(ValueError, match="round_robin"):
        await set_queue_max_concurrent_per_key(clean_pg_conn, "fifo", 4, schema=schema)

    stored = await get_queue(clean_pg_conn, "fifo", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent_per_key) == ("strict_fifo", None)


@pytest.mark.parametrize(
    "cap", [0, -1, MAX_QUEUE_MAX_CONCURRENT + 1], ids=["zero", "negative", "above-ceiling"]
)
async def test_partition_cap_domain_is_rejected_without_touching_the_row(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema, cap: int
) -> None:
    """The domain guard fires before the write, so a rejected value stores nothing."""
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "capped", "round_robin", schema=schema)

    with pytest.raises(ValueError, match="max_concurrent_per_key"):
        await set_queue_max_concurrent_per_key(clean_pg_conn, "capped", cap, schema=schema)

    stored = await get_queue(clean_pg_conn, "capped", schema=schema)
    assert stored is not None
    assert stored.max_concurrent_per_key is None


async def test_partition_cap_sets_updates_and_clears_while_other_columns_stand(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """One column per upsert: the mode, the queue cap, and the pause survive.

    Clearing keeps the row (the queue stays round-robin and stays paused); only
    the per-partition budget is removed.
    """
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "tenants", "round_robin", schema=schema)
    await set_queue_max_concurrent(clean_pg_conn, "tenants", 12, schema=schema)
    paused = await set_queue_paused(clean_pg_conn, "tenants", True, schema=schema)

    first = await set_queue_max_concurrent_per_key(clean_pg_conn, "tenants", 4, schema=schema)
    assert first.max_concurrent_per_key == 4
    assert (first.mode, first.max_concurrent, first.paused_at) == (
        "round_robin",
        12,
        paused.paused_at,
    )

    shrunk = await set_queue_max_concurrent_per_key(clean_pg_conn, "tenants", 2, schema=schema)
    assert shrunk.max_concurrent_per_key == 2

    cleared = await set_queue_max_concurrent_per_key(clean_pg_conn, "tenants", None, schema=schema)
    assert cleared.max_concurrent_per_key is None
    stored = await get_queue(clean_pg_conn, "tenants", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent, stored.paused_at) == (
        "round_robin",
        12,
        paused.paused_at,
    )


async def test_clearing_a_partition_cap_on_an_unconfigured_queue_stores_nothing(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A queue with no row already has no cap, so clearing it is a no-op.

    The returned row is the default view rather than an error, because a
    controller replaying "ensure uncapped" must succeed on a queue it never
    configured, and it must not leave a stored row behind reporting a
    configuration nobody made.
    """
    schema = module_pg_schema.schema_name
    before = await list_queues(clean_pg_conn, schema=schema)

    row = await set_queue_max_concurrent_per_key(clean_pg_conn, "never-seen", None, schema=schema)

    assert row.name == "never-seen"
    assert (row.mode, row.max_concurrent, row.paused_at, row.max_concurrent_per_key) == (
        DEFAULT_QUEUE_MODE,
        None,
        None,
        None,
    )
    assert await get_queue(clean_pg_conn, "never-seen", schema=schema) is None
    assert await list_queues(clean_pg_conn, schema=schema) == before


async def test_strict_fifo_is_refused_while_a_partition_cap_stands(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """The mode switch fails closed and never wipes the cap.

    A raw CHECK violation here would be correct but useless to an operator: it
    names a constraint, not the setting to clear. The seam refuses the flip,
    leaves both columns exactly as they were, and accepts the flip once the cap
    is gone.
    """
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "tenants", "round_robin", schema=schema)
    await set_queue_max_concurrent_per_key(clean_pg_conn, "tenants", 3, schema=schema)

    with pytest.raises(ValueError, match="max_concurrent_per_key"):
        await set_queue_mode(clean_pg_conn, "tenants", "strict_fifo", schema=schema)

    stored = await get_queue(clean_pg_conn, "tenants", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent_per_key) == ("round_robin", 3)

    await set_queue_max_concurrent_per_key(clean_pg_conn, "tenants", None, schema=schema)
    flipped = await set_queue_mode(clean_pg_conn, "tenants", "strict_fifo", schema=schema)
    assert flipped.mode == "strict_fifo"


async def test_a_cap_committed_while_a_mode_flip_waits_is_respected(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The flip decides against the row it actually locks, not an earlier read.

    Two operators acting at once is the ordinary case this guard has to
    survive: one sets a per-partition cap, the other switches the queue to
    strict FIFO. The flip's single statement waits on the cap write's row lock
    and then re-evaluates against the committed row, so the cap is honoured (a
    clear ValueError, the cap intact) instead of being overwritten from a stale
    decision or surfacing as a raw CHECK violation.
    """
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "contended", "round_robin", schema=schema)

    async with module_pg_pool.acquire() as flip_conn:
        flip: asyncio.Task[object] | None = None
        try:
            async with clean_pg_conn.transaction():
                capped = await set_queue_max_concurrent_per_key(
                    clean_pg_conn, "contended", 3, schema=schema
                )
                assert capped.max_concurrent_per_key == 3
                flip = asyncio.create_task(
                    set_queue_mode(flip_conn, "contended", "strict_fifo", schema=schema)
                )
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment=("INSERT INTO", "queues", "ON CONFLICT"),
                    schema=schema,
                )
            with pytest.raises(ValueError, match="max_concurrent_per_key"):
                await flip
        finally:
            if flip is not None and not flip.done():
                flip.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await flip

    stored = await get_queue(clean_pg_conn, "contended", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent_per_key) == ("round_robin", 3)


async def test_a_mode_flip_committed_while_a_cap_write_waits_is_respected(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A cap update re-checks the mode after waiting for its row lock.

    The reverse operator interleaving must fail closed too: strict FIFO commits
    first, then the waiting cap update must refuse rather than restoring a
    round-robin-only setting on the strict-FIFO row.
    """
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "contended", "round_robin", schema=schema)

    async with module_pg_pool.acquire() as cap_conn:
        cap_write: asyncio.Task[object] | None = None
        try:
            async with clean_pg_conn.transaction():
                flipped = await set_queue_mode(
                    clean_pg_conn, "contended", "strict_fifo", schema=schema
                )
                assert flipped.mode == "strict_fifo"
                cap_write = asyncio.create_task(
                    set_queue_max_concurrent_per_key(cap_conn, "contended", 3, schema=schema)
                )
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment=("UPDATE", "queues", "max_concurrent_per_key"),
                    schema=schema,
                )
            with pytest.raises(ValueError, match="round_robin"):
                await cap_write
        finally:
            if cap_write is not None and not cap_write.done():
                cap_write.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await cap_write

    stored = await get_queue(clean_pg_conn, "contended", schema=schema)
    assert stored is not None
    assert (stored.mode, stored.max_concurrent_per_key) == ("strict_fifo", None)


# ── retirement lifecycle, status proof, retargeting, and purge guard ───

_DUE = datetime(2020, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=30)
_RETIRE_ACTOR = "retire_actor"
_RETIRE_QUEUE = "retire_queue"
_NEW_QUEUE = "new_queue"


class _WakeTap:
    """Deterministic recorder for wake-channel NOTIFY payloads."""

    def __init__(self) -> None:
        self.payloads: list[str] = []
        self._queue: asyncio.Queue[str] = asyncio.Queue()

    def on_notify(
        self,
        _conn: asyncpg.Connection | asyncpg.pool.PoolConnectionProxy,
        _pid: int,
        _channel: str,
        payload: str,
    ) -> None:
        self.payloads.append(payload)
        self._queue.put_nowait(payload)

    async def wait_for(self, expected: str) -> None:
        async with asyncio.timeout(5.0):
            while True:
                item = await self._queue.get()
                if item == expected:
                    return


async def _enqueue_one(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    queue_override: str | None = None,
    scheduled_at: datetime | None = None,
) -> JobId:
    job_id = new_job_id()
    backend = make_backend(cron_settings(schema))
    await backend.enqueue_batch(
        [
            EnqueueArgs(
                id=job_id,
                actor=actor,
                queue=queue,
                queue_override=queue_override,
                payload={"probe": actor},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=scheduled_at or _DUE,
            )
        ],
        connection=conn,
    )
    return job_id


async def _dispatch(
    conn: asyncpg.Connection, schema: str, queues: list[str], limit_n: int
) -> list[asyncpg.Record]:
    return await dispatch_batch_sql(
        conn,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=queues,
        limit_n=limit_n,
        worker_id=new_uuid(),
        lock_lease=_LEASE,
    )


async def _make_running_terminal_override(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    label: str | None = None,
) -> JobId:
    """Create one terminal override row through the real claim + terminal path."""
    job_id = await _enqueue_one(
        conn, schema, actor=actor, queue=label or queue, queue_override=queue
    )
    claimed = await _dispatch(conn, schema, [queue], 1)
    assert [r["id"] for r in claimed] == [job_id]
    row = claimed[0]
    backend = make_backend(cron_settings(schema))
    succeeded = await backend.mark_succeeded_with_conn(
        conn,
        job_id,
        row["locked_by_worker"],
        None,
        attempt=int(row["attempt"]),
        claim_epoch=int(row["claim_epoch"]),
    )
    assert succeeded
    return job_id


async def _make_assignment_routed(conn: asyncpg.Connection, schema: str, *, job_id: JobId) -> None:
    """Re-pend a pending row via the operator retry path (assignment_routed=true)."""
    sql = render(schema)
    cancelled = await conn.fetchrow(sql.cancel_pending_scheduled, job_id)
    assert cancelled is not None
    retried = await conn.fetchrow(sql.retry_job, job_id)
    assert retried is not None


async def _count_override(
    conn: asyncpg.Connection, schema: str, *, queue_override: str
) -> dict[str, int]:
    rows = await conn.fetch(
        f'SELECT status::text AS status, count(*)::int AS cnt FROM "{schema}".jobs '  # noqa: S608  # Why: schema from module fixture; values are $1-bound.
        "WHERE queue_override = $1 GROUP BY status",
        queue_override,
    )
    return {str(row["status"]): int(row["cnt"]) for row in rows}


async def test_retire_queue_refuses_actor_assignments_preserves_instant_and_unretires(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_RETIRE_QUEUE)],
        schema=schema,
    )

    with pytest.raises(QueueRetirementBlockedError) as excinfo:
        await retire_queue(conn, _RETIRE_QUEUE, schema=schema)
    assert excinfo.value.queue == _RETIRE_QUEUE
    assert excinfo.value.actor_assignments == 1
    assert await get_queue(conn, _RETIRE_QUEUE, schema=schema) is None

    await move_actor_queue(conn, _RETIRE_ACTOR, _NEW_QUEUE, schema=schema)
    first = await retire_queue(conn, _RETIRE_QUEUE, schema=schema)
    assert first.retiring_at is not None
    again = await retire_queue(conn, _RETIRE_QUEUE, schema=schema)
    assert again.retiring_at == first.retiring_at
    cleared = await unretire_queue(conn, _RETIRE_QUEUE, schema=schema)
    assert cleared.retiring_at is None


async def test_retire_queue_sees_an_assignment_committed_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The assignment proof must not trust a repeatable-read snapshot.

    Operator callers can already own a transaction. If another connection
    commits a move onto the queue after that snapshot begins, the advisory
    lock serializes the writes but cannot make the new assignment visible
    to the second COUNT; retirement must still refuse rather than leave an
    actor assigned to a queue it just closed.
    """
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_NEW_QUEUE)],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as retiring_conn,
        _direct_connection(module_pg_schema.pg_dsn) as moving_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        await move_actor_queue(moving_conn, _RETIRE_ACTOR, _RETIRE_QUEUE, schema=schema)

        with pytest.raises(QueueRetirementBlockedError) as excinfo:
            await retire_queue(retiring_conn, _RETIRE_QUEUE, schema=schema)
        assert excinfo.value.actor_assignments == 1

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.actor_assignments == 1
    assert status.retiring_at is None


async def test_snapshot_isolated_retire_allows_an_assignment_that_moved_away_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A stale visible assignment must not veto a committed move-away."""
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_RETIRE_QUEUE)],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as retiring_conn,
        _direct_connection(module_pg_schema.pg_dsn) as moving_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        await move_actor_queue(moving_conn, _RETIRE_ACTOR, _NEW_QUEUE, schema=schema)

        row = await retire_queue(retiring_conn, _RETIRE_QUEUE, schema=schema)
        assert row.retiring_at is not None

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.actor_assignments == 0
    assert status.retiring_at is not None


async def test_snapshot_isolated_retire_succeeds_once_the_last_assignment_moves_away(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The assignment marker follows removals, not just additions.

    The committed probe that refuses a snapshot-isolated retirement reads
    the marker table, so a marker the move-away arm failed to delete would
    fail-close every REPEATABLE READ retire of the queue forever while
    READ COMMITTED callers retire fine - an invisible divergence. The move
    off the queue commits before this caller's snapshot begins, so the
    count and the committed probe must agree the queue is free.
    """
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_RETIRE_QUEUE)],
        schema=schema,
    )
    await move_actor_queue(clean_pg_conn, _RETIRE_ACTOR, _NEW_QUEUE, schema=schema)

    async with (
        module_pg_pool.acquire() as retiring_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        row = await retire_queue(retiring_conn, _RETIRE_QUEUE, schema=schema)
        assert row.retiring_at is not None

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.retiring_at is not None


async def test_snapshot_isolated_retire_succeeds_once_the_last_assignment_is_deregistered(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The deregistration path removes the assignment marker the same way.

    The trigger's DELETE arm is a separate code path from the move arm but
    owns the same contract: the queue's marker dies with its last
    ``actor_config`` row, so a snapshot-isolated retirement is not left
    refusing a queue no actor is assigned to.
    """
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_RETIRE_QUEUE)],
        schema=schema,
    )
    await deregister_actor(clean_pg_conn, _RETIRE_ACTOR, schema=schema)

    async with (
        module_pg_pool.acquire() as retiring_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        row = await retire_queue(retiring_conn, _RETIRE_QUEUE, schema=schema)
        assert row.retiring_at is not None

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.retiring_at is not None


async def test_sync_actor_config_refuses_a_retiring_assignment(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A worker boot must not assign an actor after retirement completed."""
    schema = module_pg_schema.schema_name
    await retire_queue(clean_pg_conn, _RETIRE_QUEUE, schema=schema)

    with pytest.raises(QueueRetiringError) as excinfo:
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor="late_actor", max_concurrent=None, queue=_RETIRE_QUEUE)],
            schema=schema,
        )
    assert excinfo.value.queue == _RETIRE_QUEUE
    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.actor_assignments == 0


async def test_move_actor_queue_sees_retirement_committed_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The final move flip must not trust its caller's old queue snapshot."""
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_NEW_QUEUE)],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as move_conn,
        move_conn.transaction(isolation="repeatable_read"),
    ):
        assert await move_conn.fetchval("SELECT 1") == 1
        await retire_queue(clean_pg_conn, _RETIRE_QUEUE, schema=schema)

        with pytest.raises(QueueRetiringError) as excinfo:
            await move_actor_queue(move_conn, _RETIRE_ACTOR, _RETIRE_QUEUE, schema=schema)
        assert excinfo.value.queue == _RETIRE_QUEUE

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.actor_assignments == 0


async def test_snapshot_isolated_move_allows_a_target_reopened_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A stale visible retirement must not veto a committed unretire."""
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_RETIRE_ACTOR, max_concurrent=None, queue=_NEW_QUEUE)],
        schema=schema,
    )
    await retire_queue(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    async with (
        module_pg_pool.acquire() as move_conn,
        move_conn.transaction(isolation="repeatable_read"),
    ):
        assert await move_conn.fetchval("SELECT 1") == 1
        await unretire_queue(clean_pg_conn, _RETIRE_QUEUE, schema=schema)

        result = await move_actor_queue(move_conn, _RETIRE_ACTOR, _RETIRE_QUEUE, schema=schema)
        assert result.to_queue == _RETIRE_QUEUE

    stored_queue = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
        _RETIRE_ACTOR,
    )
    assert stored_queue == _RETIRE_QUEUE


async def test_sync_actor_config_sees_retirement_committed_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker boot's old snapshot must not hide a committed retirement.

    This uses only guarded operator calls: retirement legitimately succeeds
    while no actor is assigned, then the boot must refuse to create the first
    assignment rather than trusting the queue row visible to its old snapshot.
    """
    schema = module_pg_schema.schema_name
    async with (
        module_pg_pool.acquire() as sync_conn,
        sync_conn.transaction(isolation="repeatable_read"),
    ):
        # Establish the snapshot before retirement commits; its queue row is
        # therefore invisible to every later read in this transaction.
        assert await sync_conn.fetchval("SELECT 1") == 1
        await retire_queue(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
        with pytest.raises(QueueRetiringError) as excinfo:
            await sync_actor_config(
                sync_conn,
                [ActorConfig(actor="late_actor", max_concurrent=None, queue=_RETIRE_QUEUE)],
                schema=schema,
            )
        assert excinfo.value.queue == _RETIRE_QUEUE

    status = await queue_retirement_status(clean_pg_conn, _RETIRE_QUEUE, schema=schema)
    assert status.actor_assignments == 0


async def test_retire_queue_and_raw_writer_use_the_same_lock_order(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A raw queue transaction and the operator verb must not lock inversely."""
    schema = module_pg_schema.schema_name
    await set_queue_mode(clean_pg_conn, "Q", "strict_fifo", schema=schema)
    retirement: asyncio.Task[object] | None = None
    async with module_pg_pool.acquire() as raw_conn, module_pg_pool.acquire() as operator_conn:
        try:
            async with raw_conn.transaction():
                await raw_conn.execute(
                    f'UPDATE "{schema}".queues SET paused_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: schema from module fixture; queue is $1-bound.
                    "Q",
                )
                retirement = asyncio.create_task(retire_queue(operator_conn, "Q", schema=schema))
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment=f'INSERT INTO "{schema}".queues (name, retiring_at)',
                    schema=schema,
                    timeout_s=5.0,
                )
                await raw_conn.execute(
                    f'UPDATE "{schema}".queues SET retiring_at = clock_timestamp() WHERE name = $1',  # noqa: S608  # Why: schema from module fixture; queue is $1-bound.
                    "Q",
                )
            await retirement
        finally:
            if retirement is not None and not retirement.done():
                retirement.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await retirement

    row = await get_queue(clean_pg_conn, "Q", schema=schema)
    assert row is not None and row.retiring_at is not None


async def test_retirement_waits_for_an_inflight_placement_before_marking_the_queue(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A placement must not commit behind a completed retirement and zero proof.

    Transactional enqueue makes the interleaving ordinary: its trigger has
    accepted the placement, but the row is still invisible while the caller's
    transaction is open. Retirement must serialize with that trigger rather
    than announcing the queue closed and reporting zero blockers before the
    placement commits.
    """
    schema = module_pg_schema.schema_name
    retirement: asyncio.Task[object] | None = None
    async with module_pg_pool.acquire() as producer, module_pg_pool.acquire() as retiring_conn:
        try:
            async with producer.transaction():
                await _enqueue_one(
                    producer,
                    schema,
                    actor="home_actor",
                    queue="Q",
                    queue_override="Q",
                )
                retirement = asyncio.create_task(
                    set_queue_retiring(retiring_conn, "Q", True, schema=schema)
                )
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment=f'INSERT INTO "{schema}".queues (name, retiring_at)',
                    schema=schema,
                    timeout_s=5.0,
                )
            await retirement
        finally:
            if retirement is not None and not retirement.done():
                retirement.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await retirement

    status = await queue_retirement_status(clean_pg_conn, "Q", schema=schema)
    assert status.retiring_at is not None
    assert status.override_pending_scheduled == 1
    assert status.blocking == 1


@pytest.mark.parametrize("isolation", ["repeatable_read", "serializable"])
@pytest.mark.parametrize(
    "queue_row_exists", [False, True], ids=["upsert-created-row", "preexisting-row"]
)
async def test_retirement_fences_a_placement_from_a_snapshot_isolated_transaction(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    queue_row_exists: bool,
    isolation: str,
) -> None:
    """A caller transaction's old snapshot must not hide a committed retirement."""
    schema = module_pg_schema.schema_name
    if queue_row_exists:
        await set_queue_mode(clean_pg_conn, "Q", "strict_fifo", schema=schema)
    async with (
        module_pg_pool.acquire() as producer,
        module_pg_pool.acquire() as retiring_conn,
        producer.transaction(isolation=isolation),
    ):
        # Establish the transaction snapshot before retirement commits. Cover
        # both an existing queue row and the UPSERT-created-row case, which a
        # locking read alone cannot repair.
        assert await producer.fetchval("SELECT 1") == 1
        await set_queue_retiring(retiring_conn, "Q", True, schema=schema)

        with pytest.raises(QueueRetiringError):
            await _enqueue_one(
                producer,
                schema,
                actor="home_actor",
                queue="Q",
                queue_override="Q",
            )


async def test_raw_sql_queue_retirement_fences_an_old_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A raw SQL retirement writer goes through the same queue sync trigger."""
    schema = module_pg_schema.schema_name
    async with (
        module_pg_pool.acquire() as producer,
        module_pg_pool.acquire() as retiring_conn,
        producer.transaction(isolation="repeatable_read"),
    ):
        assert await producer.fetchval("SELECT 1") == 1
        await retiring_conn.execute(
            f'INSERT INTO "{schema}".queues (name, retiring_at) '  # noqa: S608  # Why: schema from module fixture; values are $1-bound.
            "VALUES ($1, clock_timestamp()) "
            "ON CONFLICT (name) DO UPDATE SET retiring_at = EXCLUDED.retiring_at",
            "Q",
        )

        with pytest.raises(QueueRetiringError):
            await _enqueue_one(
                producer,
                schema,
                actor="home_actor",
                queue="Q",
                queue_override="Q",
            )


async def test_unretire_clears_the_snapshot_safe_fence_for_an_old_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Retire then unretire must leave a snapshot-isolated producer unblocked."""
    schema = module_pg_schema.schema_name
    async with (
        module_pg_pool.acquire() as producer,
        module_pg_pool.acquire() as retiring_conn,
        producer.transaction(isolation="repeatable_read"),
    ):
        assert await producer.fetchval("SELECT 1") == 1
        await set_queue_retiring(retiring_conn, "Q", True, schema=schema)
        await set_queue_retiring(retiring_conn, "Q", False, schema=schema)

        await _enqueue_one(
            producer,
            schema,
            actor="home_actor",
            queue="Q",
            queue_override="Q",
        )

    status = await queue_retirement_status(clean_pg_conn, "Q", schema=schema)
    assert status.retiring_at is None
    assert status.override_pending_scheduled == 1


@pytest.mark.parametrize("isolation", ["repeatable_read", "serializable"])
async def test_unretire_allows_a_snapshot_that_observed_the_retirement(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    isolation: str,
) -> None:
    """A stale retirement observation must not override a committed reopen."""
    schema = module_pg_schema.schema_name
    await set_queue_retiring(clean_pg_conn, "Q", True, schema=schema)
    async with (
        module_pg_pool.acquire() as producer,
        module_pg_pool.acquire() as retiring_conn,
        producer.transaction(isolation=isolation),
    ):
        assert (
            await producer.fetchval(
                f'SELECT retiring_at FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: schema from module fixture; queue is $1-bound.
                "Q",
            )
            is not None
        )
        await set_queue_retiring(retiring_conn, "Q", False, schema=schema)

        await _enqueue_one(
            producer,
            schema,
            actor="home_actor",
            queue="Q",
            queue_override="Q",
        )

    status = await queue_retirement_status(clean_pg_conn, "Q", schema=schema)
    assert status.retiring_at is None
    assert status.override_pending_scheduled == 1


async def test_retirement_status_reports_every_blocker_class_pg(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [
            ActorConfig(actor="home_actor", max_concurrent=None, queue="home"),
            ActorConfig(actor="retiring_actor", max_concurrent=None, queue="Q"),
        ],
        schema=schema,
    )

    running_override = await _enqueue_one(
        conn, schema, actor="home_actor", queue="Q", queue_override="Q"
    )
    await _dispatch(conn, schema, ["Q"], 1)
    assert running_override is not None
    await _make_running_terminal_override(conn, schema, actor="home_actor", queue="Q")

    assignment_running = await _enqueue_one(conn, schema, actor="retiring_actor", queue="Q")
    await _make_assignment_routed(conn, schema, job_id=assignment_running)
    await _dispatch(conn, schema, ["Q"], 1)

    await _enqueue_one(conn, schema, actor="home_actor", queue="Q", queue_override="Q")
    await _enqueue_one(
        conn,
        schema,
        actor="home_actor",
        queue="Q",
        queue_override="Q",
        scheduled_at=datetime.now(UTC) + timedelta(hours=1),
    )
    await _enqueue_one(conn, schema, actor="home_actor", queue="Q")
    assignment_pending = await _enqueue_one(conn, schema, actor="retiring_actor", queue="Q")
    await _make_assignment_routed(conn, schema, job_id=assignment_pending)

    await set_queue_retiring(conn, "Q", True, schema=schema)
    status = await queue_retirement_status(conn, "Q", schema=schema)
    assert isinstance(status, QueueRetirementStatus)
    assert status.retiring_at is not None
    assert status.actor_assignments == 1
    assert status.override_pending_scheduled == 2
    assert status.override_running == 1
    assert status.override_terminal_retryable == 1
    assert status.producer_pending_scheduled == 1
    assert status.assignment_pending_scheduled == 1
    assert status.assignment_running == 1
    assert status.active_routed_rows == 6
    assert status.blocking == 7
    assert status.safe_to_stop_consumers is False

    grouped = await queue_retirement_statuses(conn, ["Q"], schema=schema)
    assert grouped == {"Q": status}
    retire_rows = await queue_retirement_statuses(conn, schema=schema)
    assert "Q" in retire_rows


async def test_retirement_status_uses_selective_effective_routing_access(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """An empty retiring queue must not walk every other queue's backlog."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    backend = make_backend(cron_settings(schema))
    await backend.enqueue_batch_fast(
        [
            EnqueueArgs(
                id=new_job_id(),
                actor="other_actor",
                queue="other",
                payload={},
                max_attempts=3,
                retry_kind="transient",
                scheduled_at=_DUE,
            )
            for _ in range(20_000)
        ],
        connection=conn,
    )
    await set_queue_retiring(conn, "Q", True, schema=schema)
    await set_queue_retiring(conn, "other", True, schema=schema)
    await seed_terminal_jobs(conn, schema, 50_000)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    raw = await conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _render_retirement_status_sql(schema=schema),
        ["Q", "other"],
        1001,
        list(TERMINAL_STATUSES),
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    plan = parsed[0]["Plan"]
    usage = plan_index_usage(plan)
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"retirement status sequential-scans jobs: {usage}"
    )
    assert_selective_jobs_access(plan, allow_running_only=True)
    stack = [plan]
    filtered: list[dict[str, object]] = []
    while stack:
        node = stack.pop()
        if (
            node.get("Relation Name") == "jobs"
            and int(node.get("Rows Removed by Filter", 0)) > 1001
        ):
            filtered.append(node)
        stack.extend(node.get("Plans") or [])
    assert not filtered, f"one target's read filters another target's backlog: {filtered}"


def _jobs_filters_past_cap(plan: Any, cap: int) -> list[tuple[object, object, object]]:
    """EXPLAIN jobs nodes whose scan filter discarded more than ``cap`` rows."""
    offending: list[tuple[object, object, object]] = []
    stack = [plan]
    while stack:
        node = stack.pop()
        if node.get("Relation Name") == "jobs" and int(node.get("Rows Removed by Filter", 0)) > cap:
            offending.append(
                (
                    node.get("Node Type"),
                    node.get("Index Name"),
                    node.get("Rows Removed by Filter"),
                )
            )
        stack.extend(node.get("Plans") or [])
    return offending


async def test_retirement_status_override_history_stays_within_cap(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A retiring queue with deep terminal override history must not filter
    past cap+1 rows when probing pending/running/active override counts."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
        "retry_kind, status, scheduled_at, finished_at) "
        "SELECT uuidv7(), 'a', 'Q', 'Q', false, '{}'::jsonb, 3, 'transient', "
        f"'succeeded'::\"{schema}\".job_status, "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, 20000) AS g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at) "
        "SELECT uuidv7(), 'other_actor', 'other', '{}'::jsonb, 3, 'transient', "
        f"'pending'::\"{schema}\".job_status, clock_timestamp() - interval '1 hour' "
        "FROM generate_series(1, 20000) AS g"
    )
    await set_queue_retiring(conn, "Q", True, schema=schema)
    await set_queue_retiring(conn, "other", True, schema=schema)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    raw = await conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _render_retirement_status_sql(schema=schema),
        ["Q", "other"],
        1001,
        list(TERMINAL_STATUSES),
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    offending = _jobs_filters_past_cap(parsed[0]["Plan"], 1001)
    assert not offending, f"capped status read scanned past the cap: {offending}"


async def test_retirement_status_override_terminal_scan_stays_bounded_on_pending_backlog(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A retiring queue with a deep pending override backlog and terminal
    history on another queue must not scan past cap+1 rows to prove zero
    terminal override rows."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
        "retry_kind, status, scheduled_at) "
        "SELECT uuidv7(), 'a', 'Q', 'Q', false, '{}'::jsonb, 3, 'transient', "
        f"'pending'::\"{schema}\".job_status, clock_timestamp() "
        "FROM generate_series(1, 20000) AS g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
        "retry_kind, status, scheduled_at, finished_at) "
        "SELECT uuidv7(), 'a', 'other', 'other', false, '{}'::jsonb, 3, 'transient', "
        f"'succeeded'::\"{schema}\".job_status, clock_timestamp(), clock_timestamp() "
        "FROM generate_series(1, 20000) AS g"
    )
    await set_queue_retiring(conn, "Q", True, schema=schema)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    raw = await conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _render_retirement_status_sql(schema=schema),
        ["Q"],
        1001,
        list(TERMINAL_STATUSES),
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    offending = _jobs_filters_past_cap(parsed[0]["Plan"], 1001)
    assert not offending, f"capped status read scanned past the cap: {offending}"


async def test_retirement_status_routed_pending_backlog_stays_within_cap(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A retiring queue with terminal override history must not filter past
    cap+1 rows while another queue holds a deep routed pending backlog with a
    live actor (the normal worker-system shape)."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
        "retry_kind, status, scheduled_at, finished_at) "
        "SELECT uuidv7(), 'a', 'Q', 'Q', false, '{}'::jsonb, 3, 'transient', "
        f"'succeeded'::\"{schema}\".job_status, "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, 20000) AS g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, assignment_routed, payload, max_attempts, retry_kind, "
        "status, scheduled_at) "
        "SELECT uuidv7(), 'worker-1', 'other', true, '{}'::jsonb, 3, 'transient', "
        f"'pending'::\"{schema}\".job_status, clock_timestamp() - interval '1 hour' "
        "FROM generate_series(1, 20000) AS g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES '  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "('worker-1', 'other')"
    )
    await set_queue_retiring(conn, "Q", True, schema=schema)
    await set_queue_retiring(conn, "other", True, schema=schema)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    raw = await conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _render_retirement_status_sql(schema=schema),
        ["Q", "other"],
        1001,
        list(TERMINAL_STATUSES),
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    offending = _jobs_filters_past_cap(parsed[0]["Plan"], 1001)
    assert not offending, f"capped status read scanned past the cap: {offending}"


async def test_retirement_status_running_backlog_stays_within_cap_at_fleet_cardinality(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A retiring queue with terminal override history must not filter past
    cap+1 rows while other queues hold deep routed running backlogs at a
    realistic queue cardinality (the parameter-averaged selectivity the
    planner sees shrinks with the queue count)."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, queue_override, assignment_routed, payload, max_attempts, "
        "retry_kind, status, scheduled_at, finished_at) "
        "SELECT uuidv7(), 'a', 'Q', 'Q', false, '{}'::jsonb, 3, 'transient', "
        f"'succeeded'::\"{schema}\".job_status, "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, 20000) AS g"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "id, actor, queue, assignment_routed, payload, max_attempts, retry_kind, "
        "status, scheduled_at) "
        "SELECT uuidv7(), 'worker-1', 'other', true, '{}'::jsonb, 3, 'transient', "
        f"'running'::\"{schema}\".job_status, clock_timestamp() - interval '1 hour' "
        "FROM generate_series(1, 20000) AS g"
    )
    for i in range(18):
        await conn.execute(
            f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: schema is a module fixture identifier; the queue name is a parameter.
            "id, actor, queue, assignment_routed, payload, max_attempts, retry_kind, "
            "status, scheduled_at) "
            "SELECT uuidv7(), 'worker-1', $1, true, '{}'::jsonb, 3, 'transient', "
            f"'running'::\"{schema}\".job_status, clock_timestamp() - interval '1 hour' "
            "FROM generate_series(1, 500) AS g",
            f"fleet-{i:02d}",
        )
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES '  # noqa: S608  # Why: schema is a module fixture identifier; values are literals.
        "('worker-1', 'other')"
    )
    await set_queue_retiring(conn, "Q", True, schema=schema)
    await set_queue_retiring(conn, "other", True, schema=schema)
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    raw = await conn.fetchval(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _render_retirement_status_sql(schema=schema),
        ["Q", "other"],
        1001,
        list(TERMINAL_STATUSES),
    )
    parsed = json.loads(raw) if isinstance(raw, str) else raw
    offending = _jobs_filters_past_cap(parsed[0]["Plan"], 1001)
    assert not offending, f"capped status read scanned past the cap: {offending}"


async def test_retirement_status_caps_and_excludes_archived_rows_pg(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    terminal = await _make_running_terminal_override(conn, schema, actor="home_actor", queue="Q")
    assert terminal is not None
    for _ in range(3):
        await _enqueue_one(conn, schema, actor="home_actor", queue="Q", queue_override="Q")

    await prune_terminal_jobs(conn, schema, workflows_enabled=False)
    await set_queue_retiring(conn, "Q", True, schema=schema)
    status = await queue_retirement_status(conn, "Q", schema=schema)
    assert status.override_terminal_retryable == 0
    assert status.override_pending_scheduled == 3
    assert status.blocking == 3

    capped = await queue_retirement_status(conn, "Q", schema=schema, cap=2)
    assert capped.capped is True
    assert capped.override_pending_scheduled == 2
    assert capped.blocking == 2
    assert capped.safe_to_stop_consumers is False

    empty = await queue_retirement_status(conn, "empty_q", schema=schema)
    assert empty.retiring_at is None
    assert empty.blocking == 0
    assert empty.safe_to_stop_consumers is False, (
        "an open queue with zero blockers still accepts new placements"
    )
    assert empty.capped is False


async def test_retarget_updates_only_override_across_statuses_and_wakes_target(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    running = await _enqueue_one(
        conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _dispatch(conn, schema, ["old"], 1)
    assert running is not None
    terminal = await _make_running_terminal_override(
        conn, schema, actor="home_actor", queue="old", label="origin"
    )
    pending = await _enqueue_one(
        conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    scheduled = await _enqueue_one(
        conn,
        schema,
        actor="home_actor",
        queue="origin",
        queue_override="old",
        scheduled_at=datetime.now(UTC) + timedelta(hours=1),
    )
    untouched = await _enqueue_one(conn, schema, actor="home_actor", queue="origin")

    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    observer = await asyncpg.connect(module_pg_schema.pg_dsn)
    tap = _WakeTap()
    try:
        await listener.add_listener(wake_channel(schema), tap.on_notify)
        result = await retarget_queue_overrides(
            conn, "old", to_queue="new", schema=schema, batch_size=2
        )
        assert result == OverrideRetargetResult(
            from_queue="old",
            to_queue="new",
            cleared=False,
            taken=4,
            retargeted=4,
            remaining=0,
            batches=2,
        )
        await tap.wait_for("new")
    finally:
        await listener.close()
        await observer.close()

    rows = await conn.fetch(
        f'SELECT id, queue, queue_override FROM "{schema}".jobs'  # noqa: S608  # Why: schema from module fixture; values are fixture-created ids.
    )
    by_id = {row["id"]: row for row in rows}
    for job_id in (running, terminal, pending, scheduled):
        assert by_id[job_id]["queue"] == "origin"
        assert by_id[job_id]["queue_override"] == "new"
    assert by_id[untouched]["queue"] == "origin"
    assert by_id[untouched]["queue_override"] is None

    sql = render(schema)
    assert await conn.fetchrow(sql.retry_job, terminal) is not None
    claimed = await _dispatch(conn, schema, ["new"], 10)
    assert terminal in {row["id"] for row in claimed}


async def test_retarget_clear_returns_rows_to_ordinary_routing_and_broadcasts_wake(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _make_assignment_routed(conn, schema, job_id=job_id)

    listener = await asyncpg.connect(module_pg_schema.pg_dsn)
    tap = _WakeTap()
    try:
        await listener.add_listener(wake_channel(schema), tap.on_notify)
        result = await retarget_queue_overrides(
            conn, "old", clear=True, schema=schema, batch_size=10
        )
        assert result.cleared is True and result.to_queue is None
        assert result.retargeted == 1
        await tap.wait_for("")
    finally:
        await listener.close()

    row = await conn.fetchrow(
        f'SELECT queue, queue_override, assignment_routed FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema from module fixture; id is $1-bound.
        job_id,
    )
    assert row is not None
    assert row["queue"] == "origin"
    assert row["queue_override"] is None
    assert row["assignment_routed"] is True
    status = await queue_retirement_status(conn, "old", schema=schema)
    assert status.blocking == 0


async def test_retarget_clear_refuses_a_retiring_ordinary_routing_target(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await set_queue_retiring(conn, "origin", True, schema=schema)

    with pytest.raises(QueueRetiringError) as excinfo:
        await retarget_queue_overrides(conn, "old", clear=True, schema=schema)

    # A clear can span several ordinary targets, so the operator error
    # deliberately leaves the optional queue attribution unset.
    assert excinfo.value.queue is None
    assert "origin" in str(excinfo.value)
    row = await conn.fetchrow(
        f'SELECT queue, queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema from module fixture; id is $1-bound.
        job_id,
    )
    assert row is not None
    assert row["queue"] == "origin"
    assert row["queue_override"] == "old"


async def test_snapshot_isolated_retarget_clear_follows_an_assignment_moved_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Clearing a pin must fence the committed assignment, not a stale read."""
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="old_assignment")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        clean_pg_conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _make_assignment_routed(clean_pg_conn, schema, job_id=job_id)

    async with (
        module_pg_pool.acquire() as retarget_conn,
        _direct_connection(module_pg_schema.pg_dsn) as moving_conn,
        retarget_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retarget_conn.fetchval("SELECT 1") == 1
        await move_actor_queue(moving_conn, "home_actor", "retiring_assignment", schema=schema)
        await set_queue_retiring(moving_conn, "retiring_assignment", True, schema=schema)

        with pytest.raises(QueueRetiringError) as exc_info:
            await retarget_queue_overrides(retarget_conn, "old", clear=True, schema=schema)
        assert "retiring_assignment" in str(exc_info.value)

    stored_override = await clean_pg_conn.fetchval(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
        job_id,
    )
    assert stored_override == "old"


async def test_snapshot_isolated_retarget_clear_follows_an_assignment_created_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An actor absent from the snapshot still needs a current-target proof."""
    schema = module_pg_schema.schema_name
    job_id = await _enqueue_one(
        clean_pg_conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _make_assignment_routed(clean_pg_conn, schema, job_id=job_id)

    async with (
        module_pg_pool.acquire() as retarget_conn,
        module_pg_pool.acquire() as assigning_conn,
        retarget_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retarget_conn.fetchval("SELECT 1") == 1
        await sync_actor_config(
            assigning_conn,
            [ActorConfig(actor="home_actor", max_concurrent=None, queue="retiring_assignment")],
            schema=schema,
        )
        await set_queue_retiring(assigning_conn, "retiring_assignment", True, schema=schema)

        with pytest.raises(QueueRetiringError) as exc_info:
            await retarget_queue_overrides(retarget_conn, "old", clear=True, schema=schema)
        assert "retiring_assignment" in str(exc_info.value)

    stored_override = await clean_pg_conn.fetchval(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
        job_id,
    )
    assert stored_override == "old"


async def test_snapshot_isolated_retarget_clear_follows_an_assignment_moved_to_an_open_queue(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A committed move to a live queue must not make the clear refuse.

    The cleared pin returns the row to assignment routing, so the fence
    resolves the actor's committed queue. A stale-visible resolution names
    the old queue, and the old queue's post-snapshot retirement then
    refuses a clear whose effective target - the open queue the actor
    actually moved to - is perfectly safe. The committed resolution must
    follow the move and let the clear through.
    """
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="old_assignment")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        clean_pg_conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _make_assignment_routed(clean_pg_conn, schema, job_id=job_id)

    async with (
        module_pg_pool.acquire() as retarget_conn,
        _direct_connection(module_pg_schema.pg_dsn) as moving_conn,
        retarget_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retarget_conn.fetchval("SELECT 1") == 1
        await move_actor_queue(moving_conn, "home_actor", "q", schema=schema)
        await retire_queue(moving_conn, "old_assignment", schema=schema)

        result = await retarget_queue_overrides(retarget_conn, "old", clear=True, schema=schema)
        assert result.retargeted == 1

    effective = await clean_pg_conn.fetchval(
        f"SELECT COALESCE(ac.queue, j.queue) "  # noqa: S608  # Why: schema is a module fixture; id is bound.
        f'FROM "{schema}".jobs AS j '
        f'LEFT JOIN "{schema}".actor_config AS ac ON ac.actor = j.actor '
        "WHERE j.id = $1",
        job_id,
    )
    assert effective == "q"

    stored_override = await clean_pg_conn.fetchval(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
        job_id,
    )
    assert stored_override is None


async def test_retarget_clear_holds_the_assignment_fence_through_its_write(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The clear's no-assignment proof must be held through the write.

    The cleared row returns to assignment routing, so the jobs fence
    proves the actor's committed current assignment under the
    actor-scoped shared lock and holds that lock through the clearing
    transaction's commit. A registration for the same actor that starts
    after the proof must therefore wait for the commit: without a held
    fence, the clear could commit beside a later assignment that
    re-routes the row it just published to a queue nobody proved.
    """
    schema = module_pg_schema.schema_name
    job_id = await _enqueue_one(
        clean_pg_conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await _make_assignment_routed(clean_pg_conn, schema, job_id=job_id)

    async with (
        module_pg_pool.acquire() as retarget_conn,
        module_pg_pool.acquire() as assigning_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        registering: asyncio.Task[object] | None = None
        try:
            async with retarget_conn.transaction():
                result = await retarget_queue_overrides(
                    retarget_conn, "old", clear=True, schema=schema
                )
                assert result.retargeted == 1

                registering = asyncio.create_task(
                    sync_actor_config(
                        assigning_conn,
                        [ActorConfig(actor="home_actor", max_concurrent=None, queue="q")],
                        schema=schema,
                    )
                )
                # Deterministic proof the registration is blocked on the
                # actor-scoped assignment fence the clear holds (the UPSERT's
                # statement trigger needs the EXCLUSIVE twin), never a
                # wall-clock guess at it: the barrier resolves when the
                # blocked statement is observed waiting, and the clear's
                # commit below releases it.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
            await registering
        finally:
            if registering is not None and not registering.done():
                registering.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await registering

    stored_override = await clean_pg_conn.fetchval(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
        job_id,
    )
    assert stored_override is None
    assigned = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
        "home_actor",
    )
    assert assigned == "q"


async def test_retarget_batch_update_uses_an_index_for_the_selected_window(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """The window must not turn each committed batch into a full jobs scan."""
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    # Background autovacuum can set the visibility map between batches; the
    # planner then prices an index-only walk of the retarget index against an
    # index scan of jobs_pkey and may switch paths mid-run. Both paths seek
    # from the cursor, but the switch moves buffer counts past the ratio
    # below, so hold autovacuum off and pin the custom plan the retarget
    # batch itself pins.
    try:
        await conn.execute(
            f'ALTER TABLE "{schema}".jobs SET (autovacuum_enabled = false)'  # Why: schema is the module fixture identifier; the option is literal.
        )
        await conn.execute("SET plan_cache_mode = force_custom_plan")
        backend = make_backend(cron_settings(schema))
        await backend.enqueue_batch(
            [
                EnqueueArgs(
                    id=new_job_id(),
                    actor="retarget_actor",
                    queue="origin",
                    queue_override="old",
                    payload={},
                    max_attempts=3,
                    retry_kind="transient",
                    scheduled_at=_DUE,
                )
                for _ in range(20_000)
            ],
            connection=conn,
        )
        await conn.execute(f'ANALYZE "{schema}".jobs')

        matching_buffers: list[int] = []
        cursor: JobId | None = None
        for batch_index in range(20):
            plan_rows = await conn.fetch(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
                + _RETARGET_BATCH_SQL.format(schema=schema),
                "old",
                "new",
                1000,
                cursor,
            )
            plan = json.loads(plan_rows[0][0])[0]["Plan"]
            nodes = [plan]
            scans: list[dict[str, object]] = []
            matching: dict[str, Any] | None = None
            while nodes:
                node = nodes.pop()
                if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs":
                    scans.append(node)
                if node.get("Subplan Name") == "CTE matching":
                    matching = node
                nodes.extend(node.get("Plans", []))

            assert not scans, (
                "retargeting must probe the selected ids rather than rescan jobs for every batch; "
                f"plan={plan!r}"
            )
            assert matching is not None
            matching_nodes: list[dict[str, Any]] = [matching]
            index_conditions: list[str] = []
            discarded_rows = 0
            while matching_nodes:
                matching_node = matching_nodes.pop()
                index_cond = matching_node.get("Index Cond")
                if index_cond is not None:
                    index_conditions.append(str(index_cond))
                discarded_rows += int(matching_node.get("Rows Removed by Filter", 0) or 0) * int(
                    matching_node.get("Actual Loops", 1) or 1
                )
                matching_nodes.extend(matching_node.get("Plans", []))
            if batch_index > 0:
                assert any("id >" in cond for cond in index_conditions), (
                    "later retarget windows must seek from the cursor rather than "
                    f"filtering rows already visited; index conditions={index_conditions!r} "
                    f"plan={plan!r}"
                )
            # Every seeded row starts as old and batches retarget in id order,
            # so the remaining old rows all lie beyond the cursor and a valid
            # cursor-seeking plan discards none of the rows it scans.
            assert discarded_rows == 0, (
                "retarget windows must not scan and discard rows; "
                f"discarded={discarded_rows} plan={plan!r}"
            )
            matching_buffers.append(
                int(matching.get("Shared Hit Blocks", 0))
                + int(matching.get("Shared Read Blocks", 0))
            )
            cursor = await conn.fetchval(
                f'SELECT id FROM "{schema}".jobs WHERE queue_override = $1 '  # noqa: S608  # Why: schema from module fixture; values are $1-bound.
                "ORDER BY id DESC LIMIT 1",
                "new",
            )
            assert cursor is not None

        assert matching_buffers[-1] <= matching_buffers[0] * 3, (
            "later windows are re-walking rows that earlier batches already retargeted; "
            f"matching buffers per batch={matching_buffers!r}"
        )
    finally:
        # Guard each restore so a failure in one cannot skip the other.
        with contextlib.suppress(Exception):
            await conn.execute(
                f'ALTER TABLE "{schema}".jobs RESET (autovacuum_enabled)'  # Why: schema is the module fixture identifier; the option is literal.
            )
        with contextlib.suppress(Exception):
            await conn.execute("RESET plan_cache_mode")


async def test_retarget_midrun_timeout_commits_progress_logs_and_reruns(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    ids = [
        await _enqueue_one(conn, schema, actor="home_actor", queue="origin", queue_override="old")
        for _ in range(5)
    ]
    ordered = sorted(ids)
    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await blocker.execute("BEGIN")
        await blocker.execute(
            f'SELECT 1 FROM "{schema}".jobs WHERE id = $1 FOR UPDATE',  # noqa: S608  # Why: schema from module fixture; id is $1-bound.
            ordered[2],
        )
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncpg.exceptions.QueryCanceledError),
        ):
            await retarget_queue_overrides(
                conn,
                "old",
                to_queue="new",
                schema=schema,
                batch_size=2,
                # Long enough for the unblocked first batch to commit on a busy
                # host; the second batch waits on the row lock until it expires.
                statement_timeout_ms=1000,
            )
        aborts = [e for e in logs if e["event"] == "queue-overrides-retarget-aborted"]
        assert aborts, logs
        assert aborts[0]["retargeted"] == 2
        assert aborts[0]["from_queue"] == "old"
        assert aborts[0]["to_queue"] == "new"
        assert aborts[0]["error_class"] == "QueryCanceledError"
    finally:
        await blocker.execute("ROLLBACK")
        await blocker.close()

    counts = await _count_override(conn, schema, queue_override="new")
    assert counts == {"pending": 2}
    counts_old = await _count_override(conn, schema, queue_override="old")
    assert counts_old == {"pending": 3}

    rerun = await retarget_queue_overrides(conn, "old", to_queue="new", schema=schema, batch_size=2)
    assert rerun.retargeted == 3
    assert rerun.remaining == 0
    assert await _count_override(conn, schema, queue_override="old") == {}
    assert await _count_override(conn, schema, queue_override="new") == {"pending": 5}


async def test_retarget_refuses_a_retiring_target_without_writing(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    await sync_actor_config(
        conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await set_queue_retiring(conn, "new", True, schema=schema)
    with pytest.raises(QueueRetiringError) as excinfo:
        await retarget_queue_overrides(conn, "old", to_queue="new", schema=schema)
    assert excinfo.value.queue == "new"
    row = await conn.fetchrow(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema from module fixture; id is $1-bound.
        job_id,
    )
    assert row is not None and row["queue_override"] == "old"


async def test_snapshot_isolated_retarget_allows_a_target_reopened_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Retarget preflight must not refuse on a stale retirement row."""
    schema = module_pg_schema.schema_name
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor="home_actor", max_concurrent=None, queue="home")],
        schema=schema,
    )
    job_id = await _enqueue_one(
        clean_pg_conn, schema, actor="home_actor", queue="origin", queue_override="old"
    )
    await set_queue_retiring(clean_pg_conn, "new", True, schema=schema)

    async with (
        module_pg_pool.acquire() as retarget_conn,
        retarget_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retarget_conn.fetchval("SELECT 1") == 1
        await unretire_queue(clean_pg_conn, "new", schema=schema)

        result = await retarget_queue_overrides(retarget_conn, "old", to_queue="new", schema=schema)
        assert result.retargeted == 1

    stored_override = await clean_pg_conn.fetchval(
        f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
        job_id,
    )
    assert stored_override == "new"


async def test_deregister_purge_queue_refuses_pinned_and_effectively_routed_hot_jobs(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn

    await sync_actor_config(
        conn,
        [ActorConfig(actor="purge_actor", max_concurrent=None, queue="Q")],
        schema=schema,
    )
    await set_queue_mode(conn, "Q", "round_robin", schema=schema)
    await _enqueue_one(conn, schema, actor="purge_actor", queue="origin", queue_override="Q")
    result = await deregister_actor(
        conn, "purge_actor", force=True, purge_queue=True, schema=schema
    )
    assert result.queue_purged is False
    assert await get_queue(conn, "Q", schema=schema) is not None

    await sync_actor_config(
        conn,
        [ActorConfig(actor="purge_actor_2", max_concurrent=None, queue="Q")],
        schema=schema,
    )
    await _enqueue_one(conn, schema, actor="ghost_actor", queue="Q", queue_override=None)
    result2 = await deregister_actor(
        conn, "purge_actor_2", force=True, purge_queue=True, schema=schema
    )
    assert result2.queue_purged is False
    assert await get_queue(conn, "Q", schema=schema) is not None

    await sync_actor_config(
        conn,
        [ActorConfig(actor="purge_actor_3", max_concurrent=None, queue="clean_queue")],
        schema=schema,
    )
    await set_queue_mode(conn, "clean_queue", "round_robin", schema=schema)
    clean = await deregister_actor(
        conn, "purge_actor_3", force=True, purge_queue=True, schema=schema
    )
    assert clean.queue_purged is True
    assert await get_queue(conn, "clean_queue", schema=schema) is None


async def test_snapshot_isolated_assignment_move_keeps_queue_marker_when_another_actor_remains(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A REPEATABLE READ UPDATE moving one actor off a queue must not delete
    the queue assignment marker when another actor committed onto that queue
    after the mover's snapshot started."""
    schema = module_pg_schema.schema_name
    actor_a = f"actor_a_{new_uuid().hex[:8]}"
    actor_b = f"actor_b_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor_a, max_concurrent=None, queue="retiring_q")],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as moving_conn,
        moving_conn.transaction(isolation="repeatable_read"),
    ):
        assert await moving_conn.fetchval("SELECT 1") == 1
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=actor_b, max_concurrent=None, queue="retiring_q")],
            schema=schema,
        )
        await moving_conn.execute(
            f'UPDATE "{schema}".actor_config SET queue = $1 WHERE actor = $2',  # noqa: S608  # Why: schema is a module fixture; values are bound.
            "other_q",
            actor_a,
        )

    stored_b = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
        actor_b,
    )
    assert stored_b == "retiring_q"

    async with (
        module_pg_pool.acquire() as retiring_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        with pytest.raises(QueueRetirementBlockedError):
            await retire_queue(retiring_conn, "retiring_q", schema=schema)


async def test_snapshot_isolated_assignment_delete_keeps_queue_marker_when_another_actor_remains(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A REPEATABLE READ DELETE removing one actor from a queue must not delete
    the queue assignment marker when another actor committed onto that queue
    after the deleter's snapshot started."""
    schema = module_pg_schema.schema_name
    actor_a = f"actor_a_{new_uuid().hex[:8]}"
    actor_b = f"actor_b_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor_a, max_concurrent=None, queue="retiring_del_q")],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as deleting_conn,
        deleting_conn.transaction(isolation="repeatable_read"),
    ):
        assert await deleting_conn.fetchval("SELECT 1") == 1
        await sync_actor_config(
            clean_pg_conn,
            [ActorConfig(actor=actor_b, max_concurrent=None, queue="retiring_del_q")],
            schema=schema,
        )
        await deleting_conn.execute(
            f'DELETE FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
            actor_a,
        )

    stored_b = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
        actor_b,
    )
    assert stored_b == "retiring_del_q"

    async with (
        module_pg_pool.acquire() as retiring_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        with pytest.raises(QueueRetirementBlockedError):
            await retire_queue(retiring_conn, "retiring_del_q", schema=schema)


async def test_boot_sync_and_deregister_actor_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Concurrent boot sync and deregister_actor on the same actor must follow
    one lock order across actor_config rows and queue advisory locks rather
    than deadlocking."""
    schema = module_pg_schema.schema_name
    actor = f"deadlock_actor_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor, max_concurrent=None, queue="lock_q1")],
        schema=schema,
    )
    async with (
        module_pg_pool.acquire() as dereg_conn,
        module_pg_pool.acquire() as boot_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        boot_pid = int(await boot_conn.fetchval("SELECT pg_backend_pid()"))
        dereg_task: asyncio.Task[object] | None = None
        boot_task: asyncio.Task[object] | None = None
        try:
            async with clean_pg_conn.transaction():
                await clean_pg_conn.fetchval(
                    f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1 FOR UPDATE',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
                    actor,
                )
                dereg_task = asyncio.create_task(deregister_actor(dereg_conn, actor, schema=schema))
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="DELETE FROM",
                    schema=schema,
                    timeout_s=5.0,
                )
                boot_task = asyncio.create_task(
                    sync_actor_config(
                        boot_conn,
                        [ActorConfig(actor=actor, max_concurrent=None, queue="lock_q1")],
                        schema=schema,
                    )
                )
                # Wait for boot_conn's session to block on a lock regardless of
                # which statement (SELECT FOR UPDATE, advisory lock, or INSERT)
                # acquires the first contended lock under the unified protocol.
                deadline = asyncio.get_running_loop().time() + 5.0
                while asyncio.get_running_loop().time() < deadline:
                    await monitor_conn.execute("SELECT pg_stat_clear_snapshot()")
                    blocked = await monitor_conn.fetchval(
                        "SELECT EXISTS ("
                        "  SELECT 1 FROM pg_stat_activity "
                        "  WHERE pid = $1 AND wait_event_type = 'Lock' AND state = 'active'"
                        ")",
                        boot_pid,
                    )
                    if blocked:
                        break
                    await asyncio.sleep(0.01)
                else:
                    raise TimeoutError(
                        f"timed out waiting for boot_conn (pid={boot_pid}) to wait on a lock"
                    )
            done, pending = await asyncio.wait(
                {dereg_task, boot_task}, timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "both writer transactions should complete"
            errors = [
                type(task.exception()).__name__ for task in done if task.exception() is not None
            ]
            assert errors == [], f"concurrent actor_config writers deadlocked/aborted: {errors}"
        finally:
            for task in (dereg_task, boot_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_mixed_owner_boot_sync_and_deregister_actor_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A mixed-owner boot sync (code-owned plus operator-owned actors on the
    same queue) and a concurrent deregister_actor on the later-sorting actor
    must serialize in one lock order rather than deadlocking across
    multi-statement upsert boundaries."""
    schema = module_pg_schema.schema_name
    suffix = new_uuid().hex[:8]
    code_actor = f"a_code_{suffix}"
    op_actor = f"b_op_{suffix}"
    queue = f"shared_q_{suffix}"

    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=op_actor, max_concurrent=None, queue=queue)],
        schema=schema,
    )

    async with (
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as dereg_conn,
        module_pg_pool.acquire() as boot_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        dereg_task: asyncio.Task[object] | None = None
        boot_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock_shared("
                    "pg_catalog.hashtextextended($1, 0))",
                    f"taskq:actor_assignment:{schema}:{op_actor}",
                )
                dereg_task = asyncio.create_task(
                    deregister_actor(dereg_conn, op_actor, schema=schema)
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["DELETE FROM", schema, "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
                boot_task = asyncio.create_task(
                    sync_actor_config(
                        boot_conn,
                        [
                            ActorConfig(
                                actor=code_actor,
                                max_concurrent=5,
                                queue=queue,
                                capacity_owner="code",
                            ),
                            ActorConfig(actor=op_actor, max_concurrent=None, queue=queue),
                        ],
                        schema=schema,
                    )
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", schema, "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {dereg_task, boot_task}, timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "both writer transactions should complete"
            errors = [
                type(task.exception()).__name__ for task in done if task.exception() is not None
            ]
            assert errors == [], f"mixed-owner boot sync vs deregister deadlocked/aborted: {errors}"
        finally:
            for task in (dereg_task, boot_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_single_statement_boot_sync_and_deregister_actor_control(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Control for the mixed-owner deadlock regression: when both actors share
    one upsert statement, no queue advisory lock is held before the second
    actor's row lock is acquired, so boot sync and deregister serialize cleanly."""
    schema = module_pg_schema.schema_name
    suffix = new_uuid().hex[:8]
    new_actor = f"a_new_{suffix}"
    op_actor = f"b_op_{suffix}"
    queue = f"shared_ctl_{suffix}"

    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=op_actor, max_concurrent=None, queue=queue)],
        schema=schema,
    )

    async with (
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as dereg_conn,
        module_pg_pool.acquire() as boot_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        dereg_task: asyncio.Task[object] | None = None
        boot_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock_shared("
                    "pg_catalog.hashtextextended($1, 0))",
                    f"taskq:actor_assignment:{schema}:{op_actor}",
                )
                dereg_task = asyncio.create_task(
                    deregister_actor(dereg_conn, op_actor, schema=schema)
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["DELETE FROM", schema, "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
                boot_task = asyncio.create_task(
                    sync_actor_config(
                        boot_conn,
                        [
                            ActorConfig(actor=new_actor, max_concurrent=None, queue=queue),
                            ActorConfig(actor=op_actor, max_concurrent=None, queue=queue),
                        ],
                        schema=schema,
                    )
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", schema, "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {dereg_task, boot_task}, timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "both writer transactions should complete"
            errors = [
                type(task.exception()).__name__ for task in done if task.exception() is not None
            ]
            assert errors == [], f"single-statement boot sync control deadlocked/aborted: {errors}"
        finally:
            for task in (dereg_task, boot_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_read_committed_retirement_self_heals_a_stale_assignment_marker(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A READ COMMITTED retirement clears the marker a snapshot-isolated
    removal left behind, once its exclusive lifecycle lock proves the queue
    truly unassigned - so the fail-closed skip never wedges a queue's
    retirement forever."""
    schema = module_pg_schema.schema_name
    actor = f"heal_actor_{new_uuid().hex[:8]}"
    queue = f"heal_q_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor, max_concurrent=None, queue=queue)],
        schema=schema,
    )

    # The snapshot-isolated removal: its fixed snapshot cannot prove the
    # queue vacated, so its trigger run SKIPS the queue-keyed marker DELETE
    # and the stale marker survives the commit (fail closed for
    # retirement, waiting for this self-heal).
    async with (
        module_pg_pool.acquire() as removing_conn,
        removing_conn.transaction(isolation="repeatable_read"),
    ):
        assert await removing_conn.fetchval("SELECT 1") == 1
        await removing_conn.execute(
            f'DELETE FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
            actor,
        )
    marker = await clean_pg_conn.fetchval(
        f'SELECT queue FROM "{schema}".queue_assignment_fences WHERE queue = $1',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
        queue,
    )
    assert marker == queue, "the snapshot-isolated removal must leave the stale marker"

    # The READ COMMITTED self-heal: the count proves zero assignments
    # under the exclusive lifecycle lock, the marker DELETE runs, and the
    # retirement commits cleanly.
    row = await retire_queue(clean_pg_conn, queue, schema=schema)
    assert row.retiring_at is not None
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".queue_assignment_fences WHERE queue = $1',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
            queue,
        )
        is None
    )

    # The healed state serves the guard the marker exists for: after the
    # unretire, a snapshot-isolated retirement (whose visible count cannot
    # see past its own snapshot) now succeeds on the committed probe.
    await unretire_queue(clean_pg_conn, queue, schema=schema)
    async with (
        module_pg_pool.acquire() as retiring_conn,
        retiring_conn.transaction(isolation="repeatable_read"),
    ):
        assert await retiring_conn.fetchval("SELECT 1") == 1
        healed = await retire_queue(retiring_conn, queue, schema=schema)
    assert healed.retiring_at is not None


async def test_read_committed_retirement_requires_delete_on_the_assignment_marker(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """Least privilege for the self-heal: a retirement role needs DELETE on
    queue_assignment_fences (PostgreSQL privilege-checks the statement even
    when no stale row exists), and a role without it fails loudly instead
    of the retirement silently skipping its own cleanup."""
    schema = module_pg_schema.schema_name
    queue = f"grant_q_{new_uuid().hex[:8]}"
    role_with_delete = f"tq_retire_ok_{new_uuid().hex[:8]}"
    role_without_delete = f"tq_retire_denied_{new_uuid().hex[:8]}"
    for role in (role_with_delete, role_without_delete):
        await clean_pg_conn.execute(f'CREATE ROLE "{role}" LOGIN')
    base_grants = (
        f'GRANT USAGE ON SCHEMA "{schema}" TO "{role_with_delete}", "{role_without_delete}"',
        f'GRANT SELECT ON "{schema}".actor_config TO "{role_with_delete}", "{role_without_delete}"',
        f'GRANT SELECT, INSERT, UPDATE ON "{schema}".queues TO "{role_with_delete}", "{role_without_delete}"',
        f'GRANT SELECT, INSERT ON "{schema}".queue_retirement_fences TO "{role_with_delete}", "{role_without_delete}"',
        f'GRANT SELECT, INSERT, DELETE ON "{schema}".queue_assignment_fences TO "{role_with_delete}"',
        f'GRANT SELECT, INSERT ON "{schema}".queue_assignment_fences TO "{role_without_delete}"',
    )
    for grant in base_grants:
        await clean_pg_conn.execute(grant)
    try:
        await clean_pg_conn.execute("SET ROLE " + f'"{role_with_delete}"')
        row = await retire_queue(clean_pg_conn, queue, schema=schema)
        assert row.retiring_at is not None
        await clean_pg_conn.execute("RESET ROLE")
        await unretire_queue(clean_pg_conn, queue, schema=schema)

        await clean_pg_conn.execute("SET ROLE " + f'"{role_without_delete}"')
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await retire_queue(clean_pg_conn, queue, schema=schema)
        await clean_pg_conn.execute("RESET ROLE")
        # The refused retirement wrote nothing: the queue is still open
        # (get_queue answers the defaults view for a never-configured
        # queue, which is what an unretired-or-absent row means here).
        state = await get_queue(clean_pg_conn, queue, schema=schema)
        assert state is None or state.retiring_at is None
    finally:
        await clean_pg_conn.execute("RESET ROLE")
        for role in (role_with_delete, role_without_delete):
            await clean_pg_conn.execute(f'DROP OWNED BY "{role}" CASCADE')
            await clean_pg_conn.execute(f'DROP ROLE IF EXISTS "{role}"')


async def test_retirement_holding_the_lifecycle_lock_blocks_then_refuses_a_new_assignment(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """retire_queue holds the queue's EXCLUSIVE lifecycle lock through its
    proof, so a boot sync creating an assignment on that queue waits on the
    SHARED twin and then reads the committed retirement - it refuses
    instead of racing a retirement in flight."""
    schema = module_pg_schema.schema_name
    actor = f"lock_excl_actor_{new_uuid().hex[:8]}"
    queue = f"lock_excl_q_{new_uuid().hex[:8]}"
    # A stale marker row whose pre-locked heap row parks the retirement
    # mid-transaction, AFTER its upsert took the exclusive lifecycle lock.
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queue_assignment_fences (queue) VALUES ($1)',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
        queue,
    )

    async with (
        module_pg_pool.acquire() as retiring_conn,
        module_pg_pool.acquire() as boot_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        retire_task: asyncio.Task[object] | None = None
        boot_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.fetchval(
                    f'SELECT queue FROM "{schema}".queue_assignment_fences WHERE queue = $1 FOR UPDATE',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
                    queue,
                )
                retire_task = asyncio.create_task(retire_queue(retiring_conn, queue, schema=schema))
                # The retirement is parked inside its self-heal DELETE on
                # the pre-locked marker row, holding the exclusive
                # lifecycle lock it already took through the queues upsert.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["DELETE FROM", "queue_assignment_fences"],
                    schema=schema,
                    timeout_s=5.0,
                )
                boot_task = asyncio.create_task(
                    sync_actor_config(
                        boot_conn,
                        [ActorConfig(actor=actor, max_concurrent=None, queue=queue)],
                        schema=schema,
                    )
                )
                # The boot's INSERT statement trigger waits on the SHARED
                # lifecycle lock the retirement holds.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {retire_task, boot_task}, timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "both transactions should complete"
            retired = next(t for t in done if t is retire_task)
            booted = next(t for t in done if t is boot_task)
            assert retired.exception() is None, "the retirement should complete"
            assert isinstance(booted.exception(), QueueRetiringError), (
                "the boot must refuse on the committed retirement, not race it"
            )
        finally:
            for task in (retire_task, boot_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_boot_sync_holding_the_lifecycle_lock_blocks_a_concurrent_retirement(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The other direction: a boot sync's created assignment holds the
    queue's SHARED lifecycle lock through its commit, so a concurrent
    retirement waits for it and then refuses on the now-committed
    assignment."""
    schema = module_pg_schema.schema_name
    actor = f"lock_shr_actor_{new_uuid().hex[:8]}"
    queue = f"lock_shr_q_{new_uuid().hex[:8]}"

    async with (
        module_pg_pool.acquire() as boot_conn,
        module_pg_pool.acquire() as retiring_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        boot_task: asyncio.Task[object] | None = None
        retire_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                # Pre-insert the actor mirror row uncommitted: the boot's
                # INSERT statement mirror insert waits on it, AFTER the
                # trigger already took the actor lock and the queue's
                # SHARED lifecycle lock.
                await holder_conn.execute(
                    f'INSERT INTO "{schema}".actor_assignment_fences (actor, queue) '  # noqa: S608  # Why: schema is a module fixture; values are $N-bound below.
                    "VALUES ($1, $2)",
                    actor,
                    queue,
                )
                boot_task = asyncio.create_task(
                    sync_actor_config(
                        boot_conn,
                        [ActorConfig(actor=actor, max_concurrent=None, queue=queue)],
                        schema=schema,
                    )
                )
                # The boot's upsert is parked inside its INSERT statement
                # trigger on the holder's uncommitted mirror row - after the
                # trigger already took the actor lock and the queue's SHARED
                # lifecycle lock. The blocked session displays its outer
                # statement (the actor_config upsert), so the barrier
                # matches that.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", "actor_config"],
                    schema=schema,
                    timeout_s=5.0,
                )
                retire_task = asyncio.create_task(retire_queue(retiring_conn, queue, schema=schema))
                # The retirement's queues upsert waits on the EXCLUSIVE
                # lifecycle lock the boot's placement holds.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["INSERT INTO", '"' + schema + '".queues'],
                    schema=schema,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {boot_task, retire_task}, timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "both transactions should complete"
            booted = next(t for t in done if t is boot_task)
            retired = next(t for t in done if t is retire_task)
            assert booted.exception() is None, "the boot should complete"
            assert isinstance(retired.exception(), QueueRetirementBlockedError), (
                "the retirement must refuse on the committed assignment, not race it"
            )
        finally:
            for task in (boot_task, retire_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_concurrent_retire_and_move_flip_serialize_on_the_lifecycle_lock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """retire_queue holding the target queue's EXCLUSIVE lifecycle lock parks
    move_actor_queue's final flip on its SHARED twin; released, the pair
    serializes instead of deadlocking: the retirement commits and the flip
    refuses the now-retiring target with the assignment left un-flipped.

    The barrier relies on this setup's precondition that the source queue
    has no committed ``queues`` row: the move's Step 1 carry then inserts
    nothing, so the flip reaches its lifecycle-lock statement rather than
    blocking earlier on the retirement's uncommitted ``queues`` row.
    """
    schema = module_pg_schema.schema_name
    actor = f"retire_move_actor_{new_uuid().hex[:8]}"
    from_queue = f"retire_move_a_{new_uuid().hex[:8]}"
    to_queue = f"retire_move_b_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor, max_concurrent=None, queue=from_queue)],
        schema=schema,
    )
    # A stale marker row whose pre-locked heap row parks the retirement
    # mid-transaction, AFTER its upsert took the target's EXCLUSIVE
    # lifecycle lock.
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queue_assignment_fences (queue) VALUES ($1)',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
        to_queue,
    )

    async with (
        module_pg_pool.acquire() as retire_conn,
        _direct_connection(module_pg_schema.pg_dsn) as move_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        retire_task: asyncio.Task[object] | None = None
        move_task: asyncio.Task[object] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.fetchval(
                    f'SELECT queue FROM "{schema}".queue_assignment_fences WHERE queue = $1 FOR UPDATE',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
                    to_queue,
                )
                retire_task = asyncio.create_task(
                    retire_queue(retire_conn, to_queue, schema=schema)
                )
                # The retirement is parked inside its self-heal DELETE on
                # the pre-locked marker row, holding the target's EXCLUSIVE
                # lifecycle lock it already took through the queues upsert.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment=["DELETE FROM", "queue_assignment_fences"],
                    schema=schema,
                    timeout_s=5.0,
                )
                # The flip's lifecycle-lock statement binds the schema as a
                # parameter, so its SQL text cannot name the schema for the
                # xdist-safe text filter: the barrier pins the move
                # session's own backend pid (read before the task starts
                # using the connection) and waits for it to block on the
                # retirement's EXCLUSIVE advisory lock (the SHARED twin the
                # flip requests).
                move_pid = int(await move_conn.fetchval("SELECT pg_backend_pid()"))
                move_task = asyncio.create_task(
                    move_actor_queue(move_conn, actor, to_queue, schema=schema)
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock_shared",
                    pid=move_pid,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {retire_task, move_task}, timeout=15.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "neither transaction should stall"
            retired = next(t for t in done if t is retire_task)
            moved = next(t for t in done if t is move_task)
            assert retired.exception() is None, "the retirement should complete"
            assert isinstance(moved.exception(), QueueRetiringError), (
                "the serialized move must refuse the retired target, not race it"
            )
        finally:
            for task in (retire_task, move_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; the actor is bound.
            actor,
        )
        == from_queue
    ), "the refused flip must leave the stored assignment on the source queue"


async def test_concurrent_purge_deregister_and_retire_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """deregister_actor(purge_queue=True) and retire_queue both reach the
    queue's lifecycle lock. The deregistration is parked while holding its
    actor and lifecycle locks, the snapshot-isolated retirement queues
    behind that lock, and the pair serializes instead of deadlocking."""
    schema = module_pg_schema.schema_name
    actor = f"purge_retire_actor_{new_uuid().hex[:8]}"
    queue = f"purge_retire_q_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=actor, max_concurrent=None, queue=queue)],
        schema=schema,
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT actor FROM "{schema}".actor_assignment_fences WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
            actor,
        )
        == actor
    )

    async with (
        module_pg_pool.acquire() as dereg_conn,
        module_pg_pool.acquire() as retire_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        dereg_task: asyncio.Task[DeregisterResult] | None = None
        retire_task: asyncio.Task[QueueRow] | None = None
        try:
            async with retire_conn.transaction(isolation="repeatable_read"):
                assert await retire_conn.fetchval("SELECT 1") == 1
                async with holder_conn.transaction():
                    await holder_conn.fetchval(
                        f'SELECT actor FROM "{schema}".actor_assignment_fences '  # noqa: S608  # Why: schema is a module fixture; actor is bound.
                        "WHERE actor = $1 FOR UPDATE",
                        actor,
                    )
                    dereg_task = asyncio.create_task(
                        deregister_actor(dereg_conn, actor, purge_queue=True, schema=schema)
                    )
                    # The delete's actor mirror cleanup waits on the held
                    # marker row, after its L_a and L_q locks are taken.
                    await wait_for_lock_waiter(
                        monitor_conn,
                        query_fragment=["DELETE FROM", schema, "actor_config"],
                        schema=schema,
                        timeout_s=5.0,
                    )
                    retire_task = asyncio.create_task(
                        retire_queue(retire_conn, queue, schema=schema)
                    )
                    # The retirement's queue upsert waits on the
                    # deregistration's EXCLUSIVE lifecycle lock.
                    await wait_for_lock_waiter(
                        monitor_conn,
                        query_fragment=["INSERT INTO", '"' + schema + '".queues'],
                        schema=schema,
                        timeout_s=5.0,
                    )
                _, pending = await asyncio.wait(
                    {dereg_task, retire_task}, timeout=15.0, return_when=asyncio.ALL_COMPLETED
                )
                assert not pending, "neither transaction should stall"
                assert dereg_task.exception() is None, "the deregistration should complete"
                assert retire_task.exception() is None, "the retirement should complete"
                deregued = await dereg_task
                retired = await retire_task
                assert deregued.actor_config_deleted is True
                assert retired.retiring_at is not None
        finally:
            for task in (dereg_task, retire_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task


async def test_opposite_moves_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Two actors moving in opposite directions between the same two queues
    contend on both endpoint lifecycle locks at once. The hashtextextended
    order both flips use keeps the pair from closing a cycle."""
    schema = module_pg_schema.schema_name
    left = f"opp_q_a_{new_uuid().hex[:8]}"
    right = f"opp_q_b_{new_uuid().hex[:8]}"
    actor_a = f"opp_actor_a_{new_uuid().hex[:8]}"
    actor_b = f"opp_actor_b_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [
            ActorConfig(actor=actor_a, max_concurrent=None, queue=left),
            ActorConfig(actor=actor_b, max_concurrent=None, queue=right),
        ],
        schema=schema,
    )

    async with (
        _direct_connection(module_pg_schema.pg_dsn) as first_conn,
        _direct_connection(module_pg_schema.pg_dsn) as second_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        first_pid = int(await first_conn.fetchval("SELECT pg_backend_pid()"))
        second_pid = int(await second_conn.fetchval("SELECT pg_backend_pid()"))
        first: asyncio.Task[ActorQueueMoveResult] | None = None
        second: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))",
                    f"taskq:queue_retirement:{schema}:{left}",
                )
                first = asyncio.create_task(
                    move_actor_queue(first_conn, actor_a, right, schema=schema)
                )
                second = asyncio.create_task(
                    move_actor_queue(second_conn, actor_b, left, schema=schema)
                )
                # Both flips reach the endpoint lifecycle-lock batch and
                # wait before the gate is released.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock",
                    pid=first_pid,
                    timeout_s=5.0,
                )
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock",
                    pid=second_pid,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {first, second}, timeout=15.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "neither move should stall"
            errors = [type(t.exception()).__name__ for t in done if t.exception() is not None]
            assert errors == [], f"opposite moves deadlocked/aborted: {errors}"
        finally:
            for task in (first, second):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task

    stored = await clean_pg_conn.fetch(
        f'SELECT actor, queue FROM "{schema}".actor_config WHERE actor = ANY($1::text[])',  # noqa: S608  # Why: schema is a module fixture; actors are bound.
        [actor_a, actor_b],
    )
    assert {str(row["actor"]): str(row["queue"]) for row in stored} == {
        actor_a: right,
        actor_b: left,
    }


async def test_multi_actor_retarget_clear_vs_a_concurrent_move_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A --clear batch spanning two actors pre-acquires its actor-scoped
    and queue lifecycle locks in the one global order, so a concurrent
    move of one of those actors serializes against it instead of
    interleaving into a cycle."""
    schema = module_pg_schema.schema_name
    actor_a = f"clear_move_a_{new_uuid().hex[:8]}"
    actor_b = f"clear_move_b_{new_uuid().hex[:8]}"
    origin = f"clear_origin_{new_uuid().hex[:8]}"
    other = f"clear_other_{new_uuid().hex[:8]}"
    target = f"clear_target_{new_uuid().hex[:8]}"
    await sync_actor_config(
        clean_pg_conn,
        [
            ActorConfig(actor=actor_a, max_concurrent=None, queue=origin),
            ActorConfig(actor=actor_b, max_concurrent=None, queue=other),
        ],
        schema=schema,
    )
    for actor in (actor_a, actor_b):
        await _enqueue_one(clean_pg_conn, schema, actor=actor, queue=origin, queue_override=origin)

    async with (
        module_pg_pool.acquire() as clear_conn,
        _direct_connection(module_pg_schema.pg_dsn) as move_conn,
        module_pg_pool.acquire() as holder_conn,
        module_pg_pool.acquire() as monitor_conn,
    ):
        clear_pid = int(await clear_conn.fetchval("SELECT pg_backend_pid()"))
        move_pid = int(await move_conn.fetchval("SELECT pg_backend_pid()"))
        clear_task: asyncio.Task[OverrideRetargetResult] | None = None
        move_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            async with holder_conn.transaction():
                await holder_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))",
                    f"taskq:queue_retirement:{schema}:{origin}",
                )
                clear_task = asyncio.create_task(
                    retarget_queue_overrides(clear_conn, origin, clear=True, schema=schema)
                )
                # The clear holds both actor-scoped SHARED locks and waits
                # on the origin queue lifecycle lock the gate holds.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock_shared",
                    pid=clear_pid,
                    timeout_s=5.0,
                )
                move_task = asyncio.create_task(
                    move_actor_queue(move_conn, actor_a, target, schema=schema)
                )
                # The flip waits for the actor's EXCLUSIVE assignment lock
                # the clear already holds SHARED.
                await wait_for_lock_waiter(
                    monitor_conn,
                    query_fragment="pg_advisory_xact_lock",
                    pid=move_pid,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {clear_task, move_task}, timeout=15.0, return_when=asyncio.ALL_COMPLETED
            )
            assert not pending, "neither transaction should stall"
            errors = [type(t.exception()).__name__ for t in done if t.exception() is not None]
            assert errors == [], f"concurrent clear/move deadlocked or aborted: {errors}"
            clear_result = await clear_task
            move_result = await move_task
            assert clear_result.cleared is True
            assert clear_result.retargeted == 2
            assert move_result.to_queue == target
        finally:
            for task in (clear_task, move_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task

    remaining = await clean_pg_conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".jobs WHERE queue_override = $1',  # noqa: S608  # Why: schema is a module fixture; queue is bound.
        origin,
    )
    assert remaining == 0
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
            actor_a,
        )
        == target
    )


class _SingleConnectionPool:
    """Pool stand-in that hands one already-open connection to a batch op."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    @contextlib.asynccontextmanager
    async def acquire(
        self, **kwargs: object
    ) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy, None]:
        del kwargs
        yield cast("asyncpg.pool.PoolConnectionProxy", self._conn)


async def _retirement_lock_key_hash(conn: asyncpg.Connection, schema: str, queue: str) -> int:
    return int(
        await conn.fetchval(
            "SELECT pg_catalog.hashtextextended($1, 0)",
            f"taskq:queue_retirement:{schema}:{queue}",
        )
    )


async def test_override_clear_redrive_and_move_do_not_deadlock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The override clear and the bulk DLQ redrive lock the same jobs row
    and the same queue lifecycle lock. Both take the jobs row lock before
    any advisory lock, so a concurrent actor move serializes instead of
    closing a three-party waits-for cycle."""
    schema = module_pg_schema.schema_name
    suffix = new_uuid().hex[:8]
    contested = f"override_contested_{suffix}"
    gate_queue = f"override_gate_{suffix}"
    clear_actor = f"override_clear_actor_{suffix}"
    move_actor = f"override_move_actor_{suffix}"
    clear_actor_queue = f"override_clear_queue_{suffix}"
    move_target = f"override_move_target_{suffix}"

    contested_hash = await _retirement_lock_key_hash(clean_pg_conn, schema, contested)
    attempt = 0
    while await _retirement_lock_key_hash(clean_pg_conn, schema, gate_queue) >= contested_hash:
        attempt += 1
        gate_queue = f"override_gate_{suffix}_{attempt}"

    await sync_actor_config(
        clean_pg_conn,
        [
            ActorConfig(actor=clear_actor, max_concurrent=None, queue=clear_actor_queue),
            ActorConfig(actor=move_actor, max_concurrent=None, queue=contested),
        ],
        schema=schema,
    )
    backend = pool_backend(cron_settings(schema), module_pg_pool)
    worker_id = fresh_worker_id()
    await ensure_worker(backend, worker_id)
    contested_source = await enqueue_and_claim(
        backend,
        worker_id,
        actor=clear_actor,
        queue=contested,
        queue_override=contested,
    )
    await fail_running_job(backend, contested_source, worker_id)
    gate_source = await enqueue_and_claim(
        backend,
        worker_id,
        actor=clear_actor,
        queue=gate_queue,
    )
    await fail_running_job(backend, gate_source, worker_id)
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".dead_letter_entries '  # noqa: S608  # Why: schema is a module fixture; no values are interpolated.
            "WHERE state = 'open'"
        )
        == 2
    )

    async with (
        module_pg_pool.acquire() as gate_conn,
        module_pg_pool.acquire() as dlq_conn,
        module_pg_pool.acquire() as clear_conn,
        _direct_connection(module_pg_schema.pg_dsn) as move_conn,
    ):
        dlq_pid = int(await dlq_conn.fetchval("SELECT pg_backend_pid()"))
        clear_pid = int(await clear_conn.fetchval("SELECT pg_backend_pid()"))
        move_pid = int(await move_conn.fetchval("SELECT pg_backend_pid()"))
        guard = _RetryGuard(_SingleConnectionPool(dlq_conn), "redrive_dead_letters")
        dlq_task: (
            asyncio.Task[tuple[list[RedriveOutcome], tuple[object, ...] | None, bool]] | None
        ) = None
        clear_task: asyncio.Task[OverrideRetargetResult] | None = None
        move_task: asyncio.Task[ActorQueueMoveResult] | None = None
        try:
            async with gate_conn.transaction():
                await gate_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))",
                    f"taskq:queue_retirement:{schema}:{gate_queue}",
                )
                await gate_conn.execute(
                    "SELECT pg_catalog.pg_advisory_xact_lock_shared("
                    "pg_catalog.hashtextextended($1, 0))",
                    f"taskq:queue_retirement:{schema}:{contested}",
                )
                dlq_task = asyncio.create_task(
                    _one_redrive_batch(
                        guard,
                        pool_schema=schema,
                        filters=DeadLetterFilter(actor=clear_actor),
                        take=2,
                        cursor=None,
                        request_id=None,
                        actor_by=None,
                        max_attempts=None,
                        time_budget=None,
                        dry_run=False,
                        statement_timeout_ms=5000,
                    )
                )
                # The batch has locked the contested source row and now
                # waits on the lower-hashed gate queue's lifecycle lock.
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment="pg_advisory_xact_lock_shared",
                    pid=dlq_pid,
                    timeout_s=5.0,
                )
                clear_task = asyncio.create_task(
                    retarget_queue_overrides(clear_conn, contested, clear=True, schema=schema)
                )
                # The clear locks the contested jobs row FOR UPDATE and
                # waits behind the batch's hot-source lock.
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment="queue_override",
                    schema=schema,
                    pid=clear_pid,
                    timeout_s=5.0,
                )
                # The clear must reach the jobs row lock with no advisory
                # lock held yet; holding the queue lifecycle lock here is
                # the inverted order that forms the three-party cycle.
                clear_advisory_locks = await clean_pg_conn.fetchval(
                    "SELECT count(*)::int FROM pg_locks "
                    "WHERE pid = $1 AND locktype = 'advisory' AND granted",
                    clear_pid,
                )
                assert clear_advisory_locks == 0, (
                    "the clear must lock its window rows before taking advisory locks"
                )
                move_task = asyncio.create_task(
                    move_actor_queue(move_conn, move_actor, move_target, schema=schema)
                )
                # The move's lifecycle-lock batch waits on the gate's SHARED
                # lock on the contested queue, or on the clear's SHARED lock
                # when the clear still takes its queue locks before the row.
                await wait_for_lock_waiter(
                    clean_pg_conn,
                    query_fragment="pg_advisory_xact_lock",
                    pid=move_pid,
                    timeout_s=5.0,
                )
            done, pending = await asyncio.wait(
                {dlq_task, clear_task, move_task},
                timeout=15.0,
                return_when=asyncio.ALL_COMPLETED,
            )
            assert not pending, "none of the three transactions should stall"
            errors = [
                (type(t.exception()).__name__, str(t.exception()))
                for t in done
                if t.exception() is not None
            ]
            assert errors == [], f"clear/redrive/move deadlocked or aborted: {errors}"
            outcomes, _, _ = await dlq_task
            assert len(outcomes) == 2
            assert all(outcome.status == "redriven" for outcome in outcomes)
            clear_result = await clear_task
            assert clear_result.cleared is True
            assert clear_result.retargeted == 1
            move_result = await move_task
            assert move_result.to_queue == move_target
        finally:
            for task in (dlq_task, clear_task, move_task):
                if task is not None and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task

    assert (
        await clean_pg_conn.fetchval(
            f'SELECT queue_override FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a module fixture; id is bound.
            contested_source,
        )
        is None
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT queue FROM "{schema}".actor_config WHERE actor = $1',  # noqa: S608  # Why: schema is a module fixture; actor is bound.
            move_actor,
        )
        == move_target
    )

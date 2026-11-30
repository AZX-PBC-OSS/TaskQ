"""The dispatch claim statements are cached *and* planned against their values.

Even after render-time comment stripping, a ~20 KB claim statement is longer
than asyncpg's default ``max_cacheable_statement_size`` (15 KiB), so before
the cap was raised it was executed as an unnamed statement on every round:
parsed, planned and discarded, no matter what ``TASKQ_STATEMENT_CACHE_SIZE``
said. Raising the
cap (``TASKQ_MAX_CACHEABLE_STATEMENT_SIZE``) is what turns the hottest write
statement in the system into a prepared statement the server keeps.

Caching it raises the second question these pins answer: once a statement is
prepared, PostgreSQL's plancache may switch it to a *generic* plan after five
executions, and a generic plan cannot see the bound values' selectivity
(``backend/_dispatch_sql.py`` documents the under-dispatch shape that caused).
The pins here run the production statement hard - a deep backlog, then an
idle queue, 22 executions on one warm connection - and read
``pg_prepared_statements`` back from that same session, so both halves of the
contract are observed on real PostgreSQL rather than assumed:

* the claim statement really is a prepared statement (and is *not* one with
  asyncpg's default cap, which is what makes the raised cap load-bearing);
* PostgreSQL keeps it on custom plans across the whole run.

If a future statement shape ever makes the planner prefer a generic plan here,
``generic_plans`` moves off zero and this module fails - which is the signal
to revisit the plan-mode question with evidence, not to relax the assertion.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier (built from new_base62, validated by the migration runner's _IDENT_RE); all values are $n-bound.

from __future__ import annotations

import inspect
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._sql_templates import render as render_sql
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.connections import statement_cache_kwargs
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
)
from taskq.settings import WorkerSettings
from taskq.testing.settings import make_integration_settings
from taskq.worker.deps import open_worker_deps

pytestmark = pytest.mark.integration

_ACTOR = "cache_probe_actor"
_QUEUE = "cache_probe_queue"
_LIMIT_N = 50
_LOCK_LEASE = timedelta(seconds=30)
#: Backlog rounds enough for the plancache's five-execution heuristic to have
#: made its choice several times over, followed by idle rounds: a producer
#: spends most of its life alternating between bursts and empty polls, and an
#: empty table is where a generic plan prices most favourably.
_BACKLOG_ROUNDS = 12
_IDLE_ROUNDS = 10

#: The claim statement's own first line. Comments are stripped at render time
#: (they never reach the wire), so the marker is the first real SQL text.
#: The pins below use it to find the claim among the session's prepared
#: statements (the migrations and the schema queries prepare statements too).
_CLAIM_MARKER = "WITH RECURSIVE params AS ("

#: asyncpg's own ``max_cacheable_statement_size`` default, read from the
#: driver's signature rather than restated here: it is the cap the raised
#: TaskQ setting has to beat, and the pin below must fail if the driver ever
#: changes it.
_ASYNC_PG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE = int(
    inspect.signature(asyncpg.connect).parameters["max_cacheable_statement_size"].default
)


@pytest.fixture(scope="module")
async def claim_schema(pg_dsn: str) -> Any:
    """A throwaway migrated schema with one registered actor and its queue."""
    schema = f"claim_cache_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.execute(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            _ACTOR,
            _QUEUE,
        )
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_backlog(pg_dsn: str, schema: str, rows: int) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, priority, scheduled_at, "
            "max_attempts, retry_kind) "
            "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
            "0::smallint, clock_timestamp() - interval '1 minute', 3, 'transient' "
            "FROM generate_series(1, $3::int)",
            _ACTOR,
            _QUEUE,
            rows,
        )
    finally:
        await conn.close()


def _claim_cache_settings(**overrides: str) -> WorkerSettings:
    """Worker settings for a direct-DSN deployment (the default topology)."""
    data = {
        "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
        "TASKQ_HEALTH_ENABLED": "false",
    }
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


async def _run_rounds(
    conn: asyncpg.Connection,
    schema: str,
    rounds: int,
    claim_variant: str = "dispatch_round_robin",
) -> int:
    claim_sql = getattr(render_sql(schema), claim_variant)
    claimed = 0
    for _ in range(rounds):
        records = await dispatch_batch_sql(
            conn,
            sql=claim_sql,
            queues=[_QUEUE],
            limit_n=_LIMIT_N,
            worker_id=new_uuid(),
            lock_lease=_LOCK_LEASE,
            oversample=2,
            claim_cursor=None,
        )
        claimed += len(records)
    return claimed


async def _prepared_claim(conn: asyncpg.Connection) -> asyncpg.Record | None:
    """The session's prepared claim statement, as ``pg_prepared_statements``
    reports it (``generic_plans`` / ``custom_plans`` are per-statement
    execution counters PostgreSQL maintains for exactly this question)."""
    rows = await conn.fetch(
        "SELECT statement, generic_plans, custom_plans, length(statement) AS text_len "
        "FROM pg_prepared_statements"
    )
    for row in rows:
        if _CLAIM_MARKER in str(row["statement"]):
            return row
    return None


@pytest.mark.parametrize("claim_variant", ["dispatch_round_robin", "dispatch_strict_fifo"])
async def test_the_claim_statement_is_prepared_and_planned_custom(
    pg_dsn: str, claim_schema: str, claim_variant: str
) -> None:
    """Both claim shapes stay cached and custom-planned across burst and idle."""
    settings = _claim_cache_settings()
    stmt_kwargs = statement_cache_kwargs(settings, direct_role=True)
    claimed_expected = _BACKLOG_ROUNDS * _LIMIT_N
    await _seed_backlog(pg_dsn, claim_schema, claimed_expected)

    conn = await asyncpg.connect(
        pg_dsn,
        statement_cache_size=stmt_kwargs["statement_cache_size"],
        max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
        max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
    )
    try:
        claimed = await _run_rounds(conn, claim_schema, _BACKLOG_ROUNDS, claim_variant)
        claimed += await _run_rounds(conn, claim_schema, _IDLE_ROUNDS, claim_variant)
        row = await _prepared_claim(conn)
    finally:
        await conn.close()

    assert claimed == claimed_expected, (
        "the claim pointer must return its full limit every backlog round: "
        f"claimed {claimed} of {claimed_expected}"
    )
    assert row is not None, (
        "the dispatch claim statement was never prepared: its text is larger than "
        "the pool's max_cacheable_statement_size, so raising "
        "TASKQ_MAX_CACHEABLE_STATEMENT_SIZE (and forwarding it to the pool) is what "
        "keeps it cached"
    )
    assert int(row["text_len"]) > _ASYNC_PG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE, (
        "the cached claim statement must really be one asyncpg's default cap would "
        f"have excluded (len={row['text_len']})"
    )
    executions = _BACKLOG_ROUNDS + _IDLE_ROUNDS
    assert int(row["custom_plans"]) >= executions - 1, (
        "every claim execution must be planned against its own bound values: "
        f"custom_plans={row['custom_plans']} of ~{executions}"
    )
    assert int(row["generic_plans"]) == 0, (
        "PostgreSQL switched the cached claim statement to a generic plan "
        f"(generic_plans={row['generic_plans']}): a generic plan cannot see the "
        "bound values' selectivity, which is the under-dispatch shape "
        "backend/_dispatch_sql.py documents. Re-measure the claim statement's "
        "plan economics before relaxing this."
    )


async def test_without_the_raised_cap_the_claim_statement_is_never_prepared(
    pg_dsn: str, claim_schema: str
) -> None:
    """asyncpg's own cacheable cap leaves the same statement unprepared.

    This is the defect the knob exists for: the pool carries a statement
    cache, yet the statement is longer than the driver's cap, so every round
    pays a fresh Parse/Describe and the cache holds none of it.
    """
    await _seed_backlog(pg_dsn, claim_schema, _LIMIT_N)

    conn = await asyncpg.connect(
        pg_dsn,
        statement_cache_size=512,
        max_cacheable_statement_size=_ASYNC_PG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    )
    try:
        await _run_rounds(conn, claim_schema, 3)
        row = await _prepared_claim(conn)
    finally:
        await conn.close()

    assert row is None, (
        "with asyncpg's 15 KiB cacheable cap the claim statement must not be "
        f"prepared, yet pg_prepared_statements holds it (len={row['text_len']})"
    )


# ── The integrated production wiring ─────────────────────────────────────

_SKEW = (("skew_actor_a", "skew_q_a"), ("skew_actor_b", "skew_q_b"), ("skew_actor_c", "skew_q_c"))
_SKEW_BACKLOG = {_SKEW[0][1]: 400, _SKEW[1][1]: 150, _SKEW[2][1]: 100}
_INTEGRATED_ROUNDS = 12


@pytest.fixture(scope="module")
async def skewed_schema(pg_dsn: str) -> Any:
    """A migrated schema with three actors on three queues (a skewed backlog)."""
    schema = f"claim_skew_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await migrate_mod.apply_pending(conn, schema=schema)
        await conn.executemany(
            f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',
            list(_SKEW),
        )
        yield schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_skewed_backlog(pg_dsn: str, schema: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        for actor, queue in _SKEW:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, status, priority, scheduled_at, "
                "max_attempts, retry_kind) "
                "SELECT gen_random_uuid(), $1, $2, '{\"v\": 1}'::jsonb, 'pending', "
                "0::smallint, clock_timestamp() - interval '1 minute', 3, 'transient' "
                "FROM generate_series(1, $3::int)",
                actor,
                queue,
                _SKEW_BACKLOG[queue],
            )
    finally:
        await conn.close()


async def test_open_worker_deps_dispatch_keeps_the_claim_cached_and_custom_planned(
    pg_dsn: str, skewed_schema: str
) -> None:
    """The production dispatcher wiring: cached claim, custom plans, full claims.

    The other pins open a bare connection with the same cache kwargs; this one
    runs the shipped path - ``open_worker_deps`` builds the dispatcher pool
    (``dispatcher_pool_size=1``, so every round rides one physical
    connection), installs ``DispatchConnection``, and hands the backend the
    pool a producer actually dispatches from. A skewed three-actor/three-queue
    backlog exercises the round-robin ring rather than a single cohort.

    What must hold on the ``pg_prepared_statements`` row of that connection:
    the claim is prepared (the raised cacheable cap reached the pool), every
    execution used a custom plan (no generic-plan under-dispatch), and each
    round returned its full ``limit_n``. The session GUC is read on a checkout
    so the reset batch's re-pin is part of the proof, not just the init hook.
    """
    await _seed_skewed_backlog(pg_dsn, skewed_schema)
    settings = make_integration_settings(
        pg_dsn,
        TASKQ_SCHEMA_NAME=skewed_schema,
        TASKQ_DISPATCHER_POOL_SIZE="1",
        TASKQ_LOCK_LEASE="30",
    )
    claimed = 0
    async with open_worker_deps(settings) as deps:
        backend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=settings.cancellation_grace_period),
            cleanup_grace_period=timedelta(seconds=settings.cleanup_grace_period),
        )
        worker_id = new_uuid()
        for _ in range(_INTEGRATED_ROUNDS):
            rows = await backend.dispatch_batch(
                worker_id,
                [queue for _actor, queue in _SKEW],
                _LIMIT_N,
                timedelta(seconds=settings.lock_lease),
            )
            assert len(rows) == _LIMIT_N, (
                "a dispatcher round must claim its full limit while the skewed "
                f"backlog has rows: claimed {len(rows)} of {_LIMIT_N}"
            )
            claimed += len(rows)

        async with deps.dispatcher_pool.acquire() as conn:
            assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan", (
                "the dispatcher checkout lost the custom-plan pin"
            )
            row = await _prepared_claim(conn)

    assert claimed == _INTEGRATED_ROUNDS * _LIMIT_N
    assert row is not None, (
        "the production dispatcher pool never prepared the claim statement: "
        "max_cacheable_statement_size did not reach create_pool"
    )
    assert int(row["custom_plans"]) >= _INTEGRATED_ROUNDS, (
        f"custom_plans={row['custom_plans']} over {_INTEGRATED_ROUNDS} rounds"
    )
    assert int(row["generic_plans"]) == 0, f"a generic claim plan slipped through: {dict(row)!r}"

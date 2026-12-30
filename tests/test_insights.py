# ruff: noqa: S608  # Why: schema is a fixture-derived test identifier, not user input; every value is $-bound.
"""The operational-insights SQL layer against REAL containers, both modes.

Every metric's statement runs against a seeded scenario on a plain
Postgres 18 container and a TimescaleDB 2.32.1 (PG18) container with the
retention tables converted to hypertables — the same test bodies
parameterized over both, so a statement that drifts on either surface
fails twice with the same name.  The scenarios are the operator shapes
the docs guide reads: a balanced fleet, a starved queue, an
overprovisioned queue, a runaway schedule, a deferred job's excluded
wait, and an archived job's UNION inclusion.

The EXPLAIN legs pin the hot paths' index eligibility on both modes:
no Seq Scan touches ``jobs``, ``job_attempts``, or the plain-mode
archive tables for any windowed statement (the hypertable archive is
excluded there — its chunk-level access is a Seq-Scan-per-chunk shape
by design, bounded by chunk pruning, and the live-side pins carry the
eligibility evidence).
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
import sys
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

# The module under test, for the EXPLAIN pin's template access (the
# named imports above cover the public surface; the pin renders the
# production SQL text, so it needs the module object).
import taskq.insights as insights_mod  # pyright: ignore[reportPrivateUsage]
from taskq._ids import new_job_id, new_uuid
from taskq.backend._dispatch import (
    set_queue_max_concurrent,
    set_queue_max_concurrent_per_key,
    set_queue_mode,
    set_queue_paused,
)
from taskq.constants import (
    normalize_fairness_key,
    queue_partition_bucket_name,
)
from taskq.insights import (
    INSIGHTS_TREND_BUCKETS,
    INSIGHTS_WINDOWS,
    QUEUE_PARTITIONS_LIMIT_CEILING,
    QUEUE_STATUS_COUNTS_LIMIT_CEILING,
    _build_cron_ledger_sql,
    _build_drain_sql,
    _build_failure_summary_sql,
    _build_failure_trend_sql,
    _build_queue_imbalance_sql,
    _build_queue_status_counts_sql,
    _build_wait_sql,
    fetch_actor_backlog,
    fetch_cron_ledger,
    fetch_drain_estimates,
    fetch_failure_summary,
    fetch_failure_trend,
    fetch_open_dead_letter_summary,
    fetch_overprovisioning,
    fetch_queue_imbalance,
    fetch_queue_partitions,
    fetch_queue_status_counts,
    fetch_stranded_jobs,
    fetch_wait_distribution,
    fetch_worker_busy_ratio,
)
from taskq.migrate import apply_pending
from taskq.ratelimit.registry import queue_concurrency_reservation_name
from taskq.settings import WorkerSettings
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.timescale import enable_hypertables
from tests._dispatch_explain import plan_nodes

pytestmark = [pytest.mark.integration, pytest.mark.timescale]

_PG_IMAGE = os.environ.get("TASKQ_TEST_PG_IMAGE") or "postgres:18-alpine"
_TIMESCALE_IMAGE_DEFAULT = "timescale/timescaledb:2.32.1-pg18"
_TIMESCALE_IMAGE = os.environ.get("TASKQ_TEST_TIMESCALEDB_IMAGE") or _TIMESCALE_IMAGE_DEFAULT

_NOW = datetime.now(UTC)


# ── Container + migrated-schema fixtures, one per mode ──────────────────


@pytest.fixture(scope="module")
def plain_container() -> Iterator[Any]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_PG_IMAGE, username="taskq", password="taskq", dbname="taskq"
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE, username="taskq", password="taskq", dbname="taskq"
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def plain_dsn(plain_container: Any) -> str:
    return plain_container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    return timescale_container.get_connection_url().replace(
        "postgresql+psycopg2://", "postgresql://"
    )


async def _migrate(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)


@pytest.fixture(scope="module")
async def plain_env(plain_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    """Plain-PG mode: a migrated schema with the EXPLAIN bulk corpus seeded."""
    conn = await asyncpg.connect(plain_dsn)
    schema = "insights_plain"
    try:
        await _migrate(conn, schema)
        await _seed_bulk_corpus(conn, schema)
        yield conn, schema
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.fixture(scope="module")
async def timescale_env(timescale_dsn: str) -> AsyncIterator[tuple[asyncpg.Connection, str]]:
    """Hypertable mode: same schema, converted, policies deferred to the far
    future (a ~now retention run would drop the bulk corpus's aged chunks
    mid-module; the retention-floor semantics are the existing sweeps
    suites' subject, not this file's)."""
    conn = await asyncpg.connect(timescale_dsn)
    schema = "insights_ts"
    try:
        await _migrate(conn, schema)
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": timescale_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
                # Short retentions so the conversion clamps its chunk
                # interval to the 1-day floor (matching the existing
                # timescaledb suites); the policies are deferred below.
                "TASKQ_ARCHIVE_RETENTION_PERIOD": "172800s",
                "TASKQ_EVENT_RETENTION_PERIOD": "86400s",
            }
        )
        report = await enable_hypertables(conn, schema=schema, settings=settings)
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        rows = await conn.fetch(
            "SELECT job_id FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name LIKE 'policy%'",
            schema,
        )
        for r in rows:
            await conn.execute(
                "SELECT alter_job($1, next_start => $2::timestamptz)",
                r["job_id"],
                datetime.now(UTC) + timedelta(days=3650),
            )
        await _seed_bulk_corpus(conn, schema)
        yield conn, schema
    finally:
        await conn.close()


@pytest.fixture(params=["plain", "timescale"], ids=["plain-pg", "hypertable"])
async def matrix(
    request: pytest.FixtureRequest,
    plain_env: tuple[asyncpg.Connection, str],
    timescale_env: tuple[asyncpg.Connection, str],
) -> tuple[asyncpg.Connection, str]:
    """The same test body against both containers: the both-modes matrix."""
    return plain_env if request.param == "plain" else timescale_env


# ── Seeding helpers ─────────────────────────────────────────────────────


async def _seed_terminal_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    actor: str,
    wait_s: float,
    finished_age_s: float,
    snooze_count: int = 0,
    rate_limit_blocked_count: int = 0,
    status: str = "succeeded",
    archived: bool = False,
    worker_id: uuid.UUID | None = None,
    duration_ms: int | None = None,
    metadata: dict[str, Any] | None = None,
    schedule_id: uuid.UUID | None = None,
    queue_override: str | None = None,
) -> uuid.UUID:
    """One terminal job whose wait (started_at - scheduled_at) is
    exactly *wait_s* and which finished *finished_age_s* ago."""
    jid = new_job_id()
    now = datetime.now(UTC)
    started = now - timedelta(seconds=finished_age_s + 1.0)
    scheduled = started - timedelta(seconds=wait_s)
    created = scheduled
    table = "jobs_archive" if archived else "jobs"
    meta = dict(metadata or {})
    if schedule_id is not None:
        meta["cron_schedule_id"] = str(schedule_id)
    expire_clause = ", expire_at" if archived else ""
    expire_value = ", statement_timestamp() + interval '365 days'" if archived else ""
    await conn.execute(
        f"""INSERT INTO {schema}.{table} (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, created_at, scheduled_at, started_at, finished_at,
                snooze_count, rate_limit_blocked_count, metadata, queue_override{expire_clause}
            ) VALUES (
                $1, $2, $3, '{{"v": 1}}'::jsonb, 3, 'transient',
                $4::{schema}.job_status, $5, $6, $7, $8, $9, $10, $11::jsonb, $12{expire_value}
            )""",
        jid,
        actor,
        queue,
        status,
        created,
        scheduled,
        started,
        now - timedelta(seconds=finished_age_s),
        snooze_count,
        rate_limit_blocked_count,
        json.dumps(meta),
        queue_override,
    )
    if duration_ms is not None:
        attempt_table = "job_attempts_archive" if archived else "job_attempts"
        await conn.execute(
            f"""INSERT INTO {schema}.{attempt_table}
                    (job_id, attempt, started_at, finished_at, outcome, duration_ms, worker_id)
                VALUES ($1, 1, $2, $3, 'succeeded', $4, $5)""",
            jid,
            started,
            now - timedelta(seconds=finished_age_s),
            duration_ms,
            worker_id,
        )
    return jid


async def _seed_active_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    actor: str,
    status: str,
    scheduled_age_s: float | None,
    queue_override: str | None = None,
    assignment_routed: bool = False,
) -> uuid.UUID:
    """One pending (when *scheduled_age_s* is set, due in the past) or
    scheduled (None / future) row for the depth and imbalance reads."""
    jid = new_job_id()
    now = datetime.now(UTC)
    scheduled_at = (
        now - timedelta(seconds=scheduled_age_s)
        if scheduled_age_s is not None
        else now + timedelta(hours=1)
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, queue_override, assignment_routed,
                payload, max_attempts, retry_kind, status, scheduled_at
            ) VALUES (
                $1, $2, $3, $4, $5, '{{"v": 1}}'::jsonb, 3, 'transient',
                $6::{schema}.job_status, $7
            )""",
        jid,
        actor,
        queue,
        queue_override,
        assignment_routed,
        status,
        scheduled_at,
    )
    return jid


async def _seed_worker(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queues: list[str],
    started_age_s: float = 3600.0,
    seen_age_s: float = 5.0,
) -> uuid.UUID:
    wid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {schema}.workers (id, hostname, pid, queues, started_at, last_seen_at)
            VALUES ($1, 'insights-host', 4242, $2, $3, $4)""",
        wid,
        queues,
        now - timedelta(seconds=started_age_s),
        now - timedelta(seconds=seen_age_s),
    )
    return wid


async def _seed_attempt(
    conn: asyncpg.Connection,
    schema: str,
    *,
    job_id: uuid.UUID,
    worker_id: uuid.UUID | None,
    started_age_s: float,
    duration_ms: int,
    archived: bool = False,
) -> None:
    now = datetime.now(UTC)
    table = "job_attempts_archive" if archived else "job_attempts"
    await conn.execute(
        f"""INSERT INTO {schema}.{table}
                (job_id, attempt, started_at, finished_at, outcome, duration_ms, worker_id)
            VALUES ($1, 1, $2, $3, 'succeeded', $4, $5)""",
        job_id,
        now - timedelta(seconds=started_age_s),
        now - timedelta(seconds=started_age_s) + timedelta(milliseconds=duration_ms),
        duration_ms,
        worker_id,
    )


async def _seed_schedule(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
) -> uuid.UUID:
    sid = new_uuid()
    await conn.execute(
        f"""INSERT INTO {schema}.cron_schedules
                (id, actor, cron_expr, timezone, dst_strategy, next_fire_at)
            VALUES ($1, $2, '*/5 * * * *', 'UTC', 'skip', statement_timestamp())""",
        sid,
        actor,
    )
    return sid


async def _seed_config(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    max_concurrent: int | None,
) -> None:
    await conn.execute(
        f"""INSERT INTO {schema}.actor_config (actor, max_concurrent, max_pending, queue)
            VALUES ($1, $2, NULL, $3)
            ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue,
                                              max_concurrent = EXCLUDED.max_concurrent""",
        actor,
        max_concurrent,
        queue,
    )


async def _seed_bulk_corpus(conn: asyncpg.Connection, schema: str) -> None:
    """The EXPLAIN corpus: ~3k terminal jobs and ~3k attempts spread over
    30 days in both tiers plus live pending/scheduled populations, so the
    planner's statistics are representative and the windowed statements
    face the real selectivity shape (a 24h window over a month of
    history).  Without it every index pin would be vacuous: the planner
    seq-scans an empty table and the pin would pass for the wrong
    reason."""
    # Terminal live rows over 30 days, one attempt each.
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                created_at, scheduled_at, started_at, finished_at, metadata
            )
            SELECT gen_random_uuid(), 'bulk', 'bulk_q', '{{}}'::jsonb, 3, 'transient',
                   'succeeded'::{schema}.job_status,
                   ts, ts, ts + interval '5 seconds', ts + interval '6 seconds',
                   '{{}}'::jsonb
            FROM generate_series(
                statement_timestamp() - interval '30 days',
                statement_timestamp() - interval '2 hours',
                interval '15 minutes'
            ) AS ts"""
    )
    # A small failure class over the same month, in both tiers: the failure
    # reads' plans are otherwise priced from statistics that contain no failed
    # row at all, and a planner that never sees the selective shape cannot
    # prove the failure indexes are the cheaper path (the density mirrors a
    # healthy deployment: a couple of failures a day against thousands of
    # successes).
    for table, expire in (("jobs", ""), ("jobs_archive", ", expire_at")):
        expire_values = ", statement_timestamp() + interval '300 days'" if expire else ""
        await conn.execute(
            f"""INSERT INTO {schema}.{table} (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    created_at, scheduled_at, started_at, finished_at, metadata{expire}
                )
                SELECT gen_random_uuid(), 'bulk_failure', 'bulk_failure_q', '{{}}'::jsonb, 3,
                       'transient',
                       (CASE WHEN g % 2 = 0 THEN 'failed' ELSE 'crashed' END)::{schema}.job_status,
                       ts, ts, ts + interval '5 seconds', ts + interval '6 seconds',
                       '{{}}'::jsonb{expire_values}
                FROM generate_series(1, 60) AS g,
                     LATERAL (SELECT statement_timestamp() - g * interval '6 hours' AS ts) t"""
        )

    await conn.execute(
        f"""INSERT INTO {schema}.job_attempts (job_id, attempt, started_at, finished_at, outcome, duration_ms)
            SELECT id, 1, started_at, finished_at, 'succeeded', 400
            FROM {schema}.jobs WHERE actor = 'bulk'"""
    )
    # The same shape in the archive tier.
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                created_at, scheduled_at, started_at, finished_at, metadata, expire_at
            )
            SELECT gen_random_uuid(), 'bulk', 'bulk_q', '{{}}'::jsonb, 3, 'transient',
                   'succeeded'::{schema}.job_status,
                   ts, ts, ts + interval '5 seconds', ts + interval '6 seconds',
                   '{{}}'::jsonb, statement_timestamp() + interval '300 days'
            FROM generate_series(
                statement_timestamp() - interval '30 days',
                statement_timestamp() - interval '2 hours',
                interval '15 minutes'
            ) AS ts"""
    )
    await conn.execute(
        f"""INSERT INTO {schema}.job_attempts_archive (job_id, attempt, started_at, finished_at, outcome, duration_ms)
            SELECT id, 1, started_at, finished_at, 'succeeded', 400
            FROM {schema}.jobs_archive WHERE actor = 'bulk'"""
    )
    # Live dispatch populations for the depth arms.
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at
            )
            SELECT gen_random_uuid(), 'bulk', 'bulk_q', '{{}}'::jsonb, 3, 'transient',
                   'pending'::{schema}.job_status, statement_timestamp() - interval '10 seconds'
            FROM generate_series(1, 300)"""
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at
            )
            SELECT gen_random_uuid(), 'bulk', 'bulk_q', '{{}}'::jsonb, 3, 'transient',
                   'scheduled'::{schema}.job_status, statement_timestamp() + interval '1 hour'
            FROM generate_series(1, 300)"""
    )
    await conn.execute(
        f"ANALYZE {schema}.jobs, {schema}.jobs_archive, "
        f"{schema}.job_attempts, {schema}.job_attempts_archive, "
        f"{schema}.workers, {schema}.actor_config, {schema}.cron_schedules"
    )


# ── EXPLAIN machinery ───────────────────────────────────────────────────


async def _explain(
    conn: asyncpg.Connection, sql: str, *args: object, analyze: bool = False
) -> dict[str, Any]:
    """The ROOT plan node of ``EXPLAIN (FORMAT JSON)`` for *sql* (the
    statement yields a one-element JSON array whose object carries the
    tree under ``Plan``)."""
    prefix = "EXPLAIN (ANALYZE, FORMAT JSON) " if analyze else "EXPLAIN (FORMAT JSON) "
    rows = await conn.fetch(prefix + sql, *args)
    payload = rows[0][0]
    arr = payload if isinstance(payload, list) else json.loads(payload)
    return arr[0]["Plan"]


def _seq_scan_relations(root: dict[str, Any]) -> set[str]:
    """The relations the plan's Seq Scan nodes touch (chunk-scoped scans
    report the parent relation's name)."""
    stack, found = [root], set()
    while stack:
        node = stack.pop()
        if node.get("Node Type") == "Seq Scan" and "Relation Name" in node:
            found.add(node["Relation Name"])
        stack.extend(node.get("Plans", []))
    return found


# The relations no windowed statement may seq-scan, per mode.  The
# hypertable archive tables are excluded on the ts side: their
# chunk-level access is a Seq-Scan-per-chunk shape by design (bounded
# by chunk pruning on the window column — the repo's TimescaleDB suites
# own that evidence); the live-side pins carry the eligibility evidence
# on both modes.  Two narrower exclusions are documented where the
# schema offers no serving index and the population is retention-bounded:
# the cron ledger's archive arm (the archive carries a tags gin, not a
# metadata gin — its implied finished_at bound is the anchor, pinned via
# the wait/drain plans) and the busy-ratio statement's
# job_attempts_archive arm (no started_at index on vanilla PG; on
# hypertables chunk pruning bounds it).
_PLAIN_PROTECTED = {"jobs", "jobs_archive", "job_attempts", "job_attempts_archive"}
_TS_PROTECTED = {"jobs", "job_attempts"}


# ── Wait distributions ──────────────────────────────────────────────────


async def test_wait_distribution_segments_clean_from_deferred(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A snoozed job's short final-leg wait lands in the ``deferred``
    segment, never in the clean subset the SLO reads; the clean job's
    wait is its own row."""
    conn, schema = matrix
    q = "wait_seg_q"
    await _seed_terminal_job(
        conn, schema, queue=q, actor="wait_seg_a", wait_s=2.0, finished_age_s=60.0
    )
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="wait_seg_a",
        wait_s=5.0,
        finished_age_s=60.0,
        snooze_count=2,
    )
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=1))
    by_segment = {r["segment"]: r for r in rows if r["queue"] == q}
    assert set(by_segment) == {"clean", "deferred"}
    clean, deferred = by_segment["clean"], by_segment["deferred"]
    assert clean["count"] == 1 and clean["p50_wait_s"] == pytest.approx(2.0)
    assert deferred["count"] == 1 and deferred["p50_wait_s"] == pytest.approx(5.0)
    # The shape pin: every column the docs guide documents, exactly.
    assert set(clean) == {
        "queue",
        "segment",
        "count",
        "p50_wait_s",
        "p95_wait_s",
        "max_wait_s",
    }


async def test_wait_distribution_per_actor_groups_by_pair(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    conn, schema = matrix
    q = "wait_actor_q"
    await _seed_terminal_job(conn, schema, queue=q, actor="wa_one", wait_s=3.0, finished_age_s=60.0)
    await _seed_terminal_job(conn, schema, queue=q, actor="wa_two", wait_s=7.0, finished_age_s=60.0)
    rows = await fetch_wait_distribution(
        conn, schema=schema, window=timedelta(hours=1), per_actor=True
    )
    got = {(r["queue"], r["actor"]): r for r in rows if r["queue"] == q}
    assert set(got) == {(q, "wa_one"), (q, "wa_two")}
    assert got[(q, "wa_one")]["p50_wait_s"] == pytest.approx(3.0)
    assert got[(q, "wa_two")]["p50_wait_s"] == pytest.approx(7.0)


async def test_wait_distribution_includes_archived_job(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The UNION contract: a terminal row ALREADY pruned into the
    archive contributes its wait to the same distribution the live tier
    answers — no blind spot at the prune boundary."""
    conn, schema = matrix
    q = "wait_archive_q"
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="wait_arch_a",
        wait_s=100.0,
        finished_age_s=1800.0,
        archived=True,
    )
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=1))
    mine = [r for r in rows if r["queue"] == q]
    assert len(mine) == 1
    assert mine[0]["segment"] == "clean"
    assert mine[0]["count"] == 1
    assert mine[0]["p50_wait_s"] == pytest.approx(100.0)
    assert mine[0]["max_wait_s"] == pytest.approx(100.0)


# ── Imbalance ratios ────────────────────────────────────────────────────


async def test_queue_imbalance_balanced_fleet(matrix: tuple[asyncpg.Connection, str]) -> None:
    """The balanced shape: depth, armed wave, live workers, capacity and
    utilization all agree with the seeds."""
    conn, schema = matrix
    q = "bal_q"
    await _seed_config(conn, schema, actor="bal_actor", queue=q, max_concurrent=4)
    await _seed_worker(conn, schema, queues=[q])
    await _seed_worker(conn, schema, queues=[q])
    for _ in range(5):
        await _seed_active_job(
            conn, schema, queue=q, actor="bal_actor", status="pending", scheduled_age_s=30.0
        )
    await _seed_active_job(
        conn, schema, queue=q, actor="bal_actor", status="pending", scheduled_age_s=120.0
    )
    await _seed_active_job(
        conn, schema, queue=q, actor="bal_actor", status="scheduled", scheduled_age_s=None
    )
    rows = await fetch_queue_imbalance(conn, schema=schema)
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 6
    assert mine["live_workers"] == 2
    assert mine["effective_capacity"] == 8  # sum(max_concurrent=4) x 2 workers
    assert mine["utilization"] == pytest.approx(6 / 8)
    assert 110.0 < mine["oldest_due_age_s"] < 600.0  # the oldest due row
    assert mine["scheduled_depth"] == 1
    assert mine["wave_min_scheduled_at"] is not None
    assert mine["wave_max_scheduled_at"] == mine["wave_min_scheduled_at"]
    assert set(mine) == {
        "queue",
        "depth",
        "oldest_due_at",
        "oldest_due_age_s",
        "scheduled_depth",
        "wave_min_scheduled_at",
        "wave_max_scheduled_at",
        "live_workers",
        "actor_capacity",
        "effective_capacity",
        "utilization",
        "routed_actor_count",
        "uncapped_actor_count",
        "paused_at",
        "due_scheduled_count",
        "oldest_due_scheduled_age_s",
    }


async def test_queue_imbalance_starved_queue_has_null_utilization(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The starvation shape: due work, no live worker — utilization is
    NULL (nothing can serve the queue), never a division by zero."""
    conn, schema = matrix
    q = "starve_q"
    await _seed_config(conn, schema, actor="starve_actor", queue=q, max_concurrent=4)
    for _ in range(50):
        await _seed_active_job(
            conn, schema, queue=q, actor="starve_actor", status="pending", scheduled_age_s=60.0
        )
    rows = await fetch_queue_imbalance(conn, schema=schema)
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 50
    assert mine["live_workers"] == 0
    assert mine["effective_capacity"] == 0
    assert mine["utilization"] is None


async def test_actor_backlog_vs_running_vs_capacity(matrix: tuple[asyncpg.Connection, str]) -> None:
    conn, schema = matrix
    q = "backlog_q"
    await _seed_config(conn, schema, actor="backlog_actor", queue=q, max_concurrent=4)
    for _ in range(7):
        await _seed_active_job(
            conn, schema, queue=q, actor="backlog_actor", status="pending", scheduled_age_s=30.0
        )
    for _ in range(2):
        await _seed_active_job(
            conn, schema, queue=q, actor="backlog_actor", status="running", scheduled_age_s=None
        )
    rows = await fetch_actor_backlog(conn, schema=schema)
    mine = {r["actor"]: r for r in rows}["backlog_actor"]
    assert mine["queue"] == q
    assert mine["backlog"] == 7
    assert mine["running"] == 2
    assert mine["max_concurrent"] == 4
    assert mine["saturation"] == pytest.approx(0.5)
    assert mine["unservable_backlog"] == 7 - (4 - 2)  # one claim wave absorbs 2
    assert set(mine) == {
        "actor",
        "queue",
        "backlog",
        "running",
        "max_concurrent",
        "saturation",
        "unservable_backlog",
    }


# ── Overprovisioning ────────────────────────────────────────────────────


async def test_overprovisioning_idle_queue_flagged(matrix: tuple[asyncpg.Connection, str]) -> None:
    """Live workers, zero due depth, zero terminalisations in the
    window: the flagged shape."""
    conn, schema = matrix
    q = "idle_q"
    await _seed_worker(conn, schema, queues=[q])
    await _seed_worker(conn, schema, queues=[q])
    rows = await fetch_overprovisioning(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["live_workers"] == 2
    assert mine["depth"] == 0
    assert mine["terminalisations"] == 0
    assert mine["overprovisioned"] is True


async def test_overprovisioning_productive_queue_not_flagged(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Zero due depth but REAL throughput above the worker count: not
    overprovisioned — the verdict keys on the work done, not the queue
    emptiness alone."""
    conn, schema = matrix
    q = "busy_idle_q"
    await _seed_worker(conn, schema, queues=[q])
    await _seed_worker(conn, schema, queues=[q])
    for _ in range(5):
        await _seed_terminal_job(
            conn, schema, queue=q, actor="busy_idle_a", wait_s=1.0, finished_age_s=120.0
        )
    rows = await fetch_overprovisioning(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 0
    assert mine["terminalisations"] == 5
    assert mine["overprovisioned"] is False  # 5 completions ≥ 2 workers


async def test_worker_busy_ratio_and_drilldown(matrix: tuple[asyncpg.Connection, str]) -> None:
    """The per-worker idle query: keyed busy sums over the window, the
    archive twin included, with the one-worker drill-down."""
    conn, schema = matrix
    q = "busy_ratio_q"
    busy_worker = await _seed_worker(conn, schema, queues=[q], started_age_s=1800.0)
    idle_worker = await _seed_worker(conn, schema, queues=[q], started_age_s=1800.0)
    for i in range(3):
        jid = await _seed_terminal_job(
            conn,
            schema,
            queue=q,
            actor="busy_ratio_a",
            wait_s=1.0,
            finished_age_s=600.0 + i,
            worker_id=busy_worker,
        )
        await _seed_attempt(
            conn,
            schema,
            job_id=jid,
            worker_id=busy_worker,
            started_age_s=600.0 + i,
            duration_ms=1000,
        )
    rows = await fetch_worker_busy_ratio(conn, schema=schema, window=timedelta(hours=1))
    by_id = {r["worker_id"]: r for r in rows}
    assert by_id[busy_worker]["busy_ms"] == 3000
    assert by_id[idle_worker]["busy_ms"] == 0
    assert 0.0 < by_id[busy_worker]["busy_ratio"] < 0.01
    assert by_id[idle_worker]["busy_ratio"] == 0.0
    # The drill-down: one worker's row only, same numbers.
    scenario = await fetch_worker_busy_ratio(
        conn, schema=schema, window=timedelta(hours=1), worker_id=busy_worker
    )
    assert len(scenario) == 1
    assert scenario[0]["worker_id"] == busy_worker
    assert scenario[0]["busy_ms"] == 3000
    assert set(scenario[0]) == {
        "worker_id",
        "hostname",
        "pid",
        "queues",
        "started_at",
        "last_seen_at",
        "busy_ms",
        "observed_ms",
        "busy_ratio",
    }


# ── Drain estimation ────────────────────────────────────────────────────


async def test_drain_estimate_from_throughput(matrix: tuple[asyncpg.Connection, str]) -> None:
    """depth ÷ (terminalisations/window) — the honest arithmetic, with
    the armed wave's span beside it."""
    conn, schema = matrix
    q = "drain_q"
    for _ in range(10):
        await _seed_active_job(
            conn, schema, queue=q, actor="drain_a", status="pending", scheduled_age_s=30.0
        )
    for _ in range(5):
        await _seed_terminal_job(
            conn, schema, queue=q, actor="drain_a", wait_s=1.0, finished_age_s=120.0
        )
    await _seed_active_job(
        conn, schema, queue=q, actor="drain_a", status="scheduled", scheduled_age_s=None
    )
    rows = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 10
    assert mine["terminalisations"] == 5
    assert mine["has_traffic"] is True
    assert mine["completions_per_second"] == pytest.approx(5 / 3600.0)
    assert mine["eta_seconds"] == pytest.approx(10 / (5 / 3600.0))  # 7200 s
    assert mine["scheduled_depth"] == 1
    assert set(mine) == {
        "queue",
        "depth",
        "terminalisations",
        "completions_per_second",
        "has_traffic",
        "eta_seconds",
        "scheduled_depth",
        "wave_min_scheduled_at",
        "wave_max_scheduled_at",
    }


async def test_drain_estimate_without_traffic_is_null_not_zero(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The confidence caveat, pinned: a window with no traffic yields
    has_traffic=false and eta NULL — never zero, which would read as
    'already drained'."""
    conn, schema = matrix
    q = "drain_quiet_q"
    for _ in range(4):
        await _seed_active_job(
            conn, schema, queue=q, actor="drain_quiet_a", status="pending", scheduled_age_s=30.0
        )
    rows = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 4
    assert mine["has_traffic"] is False
    assert mine["eta_seconds"] is None
    assert mine["completions_per_second"] == 0.0


# ── Cron fan-out ledger ─────────────────────────────────────────────────


async def test_cron_ledger_runaway_and_healthy(matrix: tuple[asyncpg.Connection, str]) -> None:
    """The verdict's two-window shape: a schedule whose fires outrun
    clearance in both windows trends runaway; one that clears its fires
    does not; a budget-deferred schedule (which enqueues NOTHING) reads
    an honest zero row."""
    conn, schema = matrix
    now = datetime.now(UTC)
    runaway = await _seed_schedule(conn, schema, actor="ledger_runaway_a")
    healthy = await _seed_schedule(conn, schema, actor="ledger_healthy_a")
    deferred = await _seed_schedule(conn, schema, actor="ledger_deferred_a")

    # Runaway: 6 fires this window (1 cleared), 3 fires the prior
    # window (0 cleared) — the current window is a burst and the prior
    # was one: the trend shape.
    for i in range(6):
        await _seed_terminal_job(
            conn,
            schema,
            queue="ledger_q",
            actor="ledger_runaway_a",
            wait_s=1.0,
            finished_age_s=60.0,
            status="succeeded" if i == 0 else "pending",
            schedule_id=runaway,
        )
    for _ in range(3):
        await _seed_terminal_job(
            conn,
            schema,
            queue="ledger_q",
            actor="ledger_runaway_a",
            wait_s=1.0,
            finished_age_s=5400.0,  # created ~90 min ago: the prior window
            status="pending",
            schedule_id=runaway,
        )
    # Healthy: fires == clearance in both windows.
    for _ in range(2):
        await _seed_terminal_job(
            conn,
            schema,
            queue="ledger_q",
            actor="ledger_healthy_a",
            wait_s=1.0,
            finished_age_s=60.0,
            schedule_id=healthy,
        )
    _ = now, deferred
    rows = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    by_id = {r["schedule_id"]: r for r in rows}
    run = by_id[runaway]
    assert run["fires_window"] == 6
    assert run["cleared_window"] == 1
    assert run["fires_prior"] == 3
    assert run["cleared_prior"] == 0
    assert run["outstanding"] == 8  # every non-terminal fire
    assert run["runaway_trending"] is True
    healthy_row = by_id[healthy]
    assert healthy_row["fires_window"] == 2
    assert healthy_row["cleared_window"] == 2
    assert healthy_row["runaway_trending"] is False
    # The budget-deferred schedule enqueued nothing: a zero row, not an
    # absence — the ledger always answers one row per schedule.
    assert by_id[deferred]["fires_window"] == 0
    assert by_id[deferred]["outstanding"] == 0
    assert by_id[deferred]["runaway_trending"] is False
    assert set(run) == {
        "schedule_id",
        "actor",
        "cron_expr",
        "timezone",
        "dst_strategy",
        "enabled",
        "fires_window",
        "cleared_window",
        "fires_prior",
        "cleared_prior",
        "outstanding",
        "runaway_trending",
    }


async def test_cron_ledger_includes_archived_fires(matrix: tuple[asyncpg.Connection, str]) -> None:
    """A schedule fire already pruned into the archive counts in the
    ledger's windows — the UNION contract again, per schedule."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="ledger_arch_a")
    await _seed_terminal_job(
        conn,
        schema,
        queue="ledger_arch_q",
        actor="ledger_arch_a",
        wait_s=1.0,
        finished_age_s=600.0,
        archived=True,
        schedule_id=sid,
    )
    rows = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in rows}[sid]
    assert mine["fires_window"] == 1
    assert mine["cleared_window"] == 1  # archived rows are terminal by definition
    assert mine["outstanding"] == 0


# ── Round-robin partition occupancy ────────────────────────────────
#
# One question, one queue: which fairness-key partitions are holding its
# per-partition budget right now, and how much of it. The population is the
# buckets that hold LIVE leases. Total holds include draining surplus;
# occupied_in_cap is the count the claim-time damper charges. The page boundary
# is a partition boundary - a page of N partitions carries N complete counts,
# never a bucket sliced mid-way.


async def _seed_partition_bucket(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    fairness_key: str | None,
    held: int,
    free: int = 0,
    expired: int = 0,
) -> str:
    """One partition bucket as admission materialises it.

    *held* rows carry a live worker lease, *expired* rows carry a lease that
    has run out (a crashed worker's slots, awaiting reclaim), and *free* rows
    are the unleased surplus of the bucket's materialised budget. Returns the
    bucket name, which is the partition's key in ``reservation_slots``.
    """
    bucket = queue_partition_bucket_name(queue, normalize_fairness_key(fairness_key))
    now = datetime.now(UTC)
    live_lease = now + timedelta(seconds=60)
    stale_lease = now - timedelta(seconds=60)
    slots: list[tuple[int, uuid.UUID | None, uuid.UUID | None, datetime | None]] = []
    index = 0
    for _ in range(held):
        slots.append((index, new_uuid(), new_uuid(), live_lease))
        index += 1
    for _ in range(expired):
        slots.append((index, new_uuid(), new_uuid(), stale_lease))
        index += 1
    for _ in range(free):
        slots.append((index, None, None, None))
        index += 1
    if slots:
        await conn.executemany(
            f'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, keyed) "
            "VALUES ($1, $2, $3, $4, clock_timestamp(), $5, true)",
            [
                (bucket, index, job_id, worker_id, lease)
                for index, job_id, worker_id, lease in slots
            ],
        )
    return bucket


async def _seed_partition_policy(
    conn: asyncpg.Connection, schema: str, *, queue: str, cap: int | None
) -> None:
    """A round-robin queue carrying *cap* as its per-partition budget."""
    await set_queue_mode(conn, queue, "round_robin", schema=schema)
    await set_queue_max_concurrent_per_key(conn, queue, cap, schema=schema)


async def test_queue_partitions_lists_the_partitions_holding_work(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """One row per partition holding LIVE leases on this queue only: the
    digest is the hash of the fairness key (never the key), the held count is
    the live leases, and the budget is the queue's stored cap.

    The exclusions are the population's definition, so they are asserted
    together: an expired lease is free capacity (the damper's own rule); a
    bucket holding nothing is not occupying the queue; and another queue's
    partitions are another queue's question.
    """
    conn, schema = plain_env
    await _seed_partition_policy(conn, schema, queue="tenants", cap=4)
    live_bucket = await _seed_partition_bucket(
        conn, schema, queue="tenants", fairness_key="acme", held=3, free=1
    )
    saturated_bucket = await _seed_partition_bucket(
        conn, schema, queue="tenants", fairness_key="globex", held=4
    )
    await _seed_partition_bucket(
        conn, schema, queue="tenants", fairness_key="initech", held=0, expired=2, free=2
    )
    await _seed_partition_bucket(conn, schema, queue="tenants", fairness_key=None, held=0, free=4)
    await _seed_partition_bucket(conn, schema, queue="other", fairness_key="acme", held=2)

    page = await fetch_queue_partitions(conn, schema=schema, queue="tenants")

    by_digest = {p.partition_digest: p for p in page.partitions}
    acme_digest = hashlib.sha256(b"acme").hexdigest()
    globex_digest = hashlib.sha256(b"globex").hexdigest()
    assert set(by_digest) == {acme_digest, globex_digest}, (
        "the population must be this queue's partitions holding live leases: "
        f"got {sorted(by_digest)}"
    )
    assert by_digest[acme_digest].held_slots == 3, "free slots are not capacity in use"
    assert by_digest[globex_digest].held_slots == 4
    assert {p.max_concurrent_per_key for p in page.partitions} == {4}
    assert page.next_after is None, "a page under the limit must not offer another"
    assert all("acme" not in bucket for bucket in (live_bucket, saturated_bucket)), (
        "the raw fairness key must never reach a bucket name"
    )


async def test_queue_partitions_paginates_whole_partitions(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """A keyset walk over five partitions, two at a time: every page carries
    complete counts (a slot count is never sliced by the page boundary), no
    partition repeats, and the walk ends with no cursor."""
    conn, schema = plain_env
    await _seed_partition_policy(conn, schema, queue="paged", cap=5)
    seeded: dict[str, int] = {}
    for tenant in range(5):
        # Distinct held counts so a split bucket is a wrong number, not just a
        # duplicate row: this is the assertion the whole-bucket boundary needs.
        bucket = await _seed_partition_bucket(
            conn, schema, queue="paged", fairness_key=f"tenant-{tenant}", held=tenant + 1
        )
        seeded[bucket] = tenant + 1

    seen: dict[str, int] = {}
    after: str | None = None
    pages = 0
    while True:
        page = await fetch_queue_partitions(
            conn, schema=schema, queue="paged", limit=2, after=after
        )
        pages += 1
        for partition in page.partitions:
            digest = partition.partition_digest
            assert digest not in seen, "a partition repeated across pages"
            seen[digest] = partition.held_slots
        after = page.next_after
        if after is None:
            break
        assert pages < 10, "the keyset walk never terminated"

    assert pages == 3, f"five partitions at two per page is three pages, got {pages}"
    assert seen == {bucket.rsplit(":", 1)[-1]: held for bucket, held in seeded.items()}, (
        "every partition must appear exactly once, with its whole held count"
    )


async def test_queue_partitions_reports_cleared_and_never_set_budgets(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """A partition whose bucket outlives its budget reads ``NULL``, not a
    stale number: the cap can be cleared while the bucket's holders finish,
    and a row showing the old budget would describe a limit nothing enforces.

    A queue with no stored row at all reads ``NULL`` for the same reason: it
    carries no per-partition budget.
    """
    conn, schema = plain_env
    await _seed_partition_policy(conn, schema, queue="retired", cap=3)
    await _seed_partition_bucket(conn, schema, queue="retired", fairness_key="old", held=2)
    await _seed_partition_policy(conn, schema, queue="retired", cap=None)
    await _seed_partition_bucket(conn, schema, queue="unbudgeted", fairness_key="x", held=1)

    retired = await fetch_queue_partitions(conn, schema=schema, queue="retired")
    unbudgeted = await fetch_queue_partitions(conn, schema=schema, queue="unbudgeted")

    assert [p.max_concurrent_per_key for p in retired.partitions] == [None]
    assert [p.held_slots for p in retired.partitions] == [2]
    assert [p.max_concurrent_per_key for p in unbudgeted.partitions] == [None]


async def test_queue_partitions_distinguishes_held_surplus_from_in_cap_occupancy(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """A live row above a shrunken cap still holds work, but it is not the
    occupancy that suppresses another claim."""
    conn, schema = plain_env
    await _seed_partition_policy(conn, schema, queue="shrinking", cap=3)
    bucket = await _seed_partition_bucket(
        conn, schema, queue="shrinking", fairness_key="acme", held=3
    )
    await conn.execute(
        f'UPDATE "{schema}".reservation_slots '
        "SET lease_expires_at = clock_timestamp() - interval '1 second' "
        "WHERE bucket_name = $1 AND slot_index = 0",
        bucket,
    )
    await conn.execute(
        f'UPDATE "{schema}".reservation_slots SET draining = true '
        "WHERE bucket_name = $1 AND slot_index >= 1",
        bucket,
    )
    await _seed_partition_policy(conn, schema, queue="shrinking", cap=1)

    page = await fetch_queue_partitions(conn, schema=schema, queue="shrinking")

    assert len(page.partitions) == 1
    partition = page.partitions[0]
    assert partition.held_slots == 2, "the live surplus still counts as held work"
    assert partition.occupied_in_cap == 0, "the expired in-cap row and live surplus are not load"


class _NoStatementConn:
    """A connection whose only job is to prove validation ran first."""

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        raise AssertionError(f"validation must refuse before any statement: {query!r}")


@pytest.mark.parametrize("limit", [0, -1, QUEUE_PARTITIONS_LIMIT_CEILING + 1])
async def test_queue_partitions_rejects_a_limit_outside_its_bound(limit: int) -> None:
    """The page bound is a hard ceiling, and an over-limit request is
    refused rather than clamped: a caller that asked for 500 partitions must
    never render 200 as if that were the whole population."""
    with pytest.raises(ValueError, match="limit must be between"):
        await fetch_queue_partitions(  # pyright: ignore[reportArgumentType]  # Why: the validation must precede the statement, so a connection that cannot run one is the seam.
            _NoStatementConn(), schema="taskq", queue="q", limit=limit
        )


async def test_queue_partitions_refuses_a_foreign_cursor() -> None:
    """A cursor from another queue (or any other bucket) restarts nothing:
    answering it with an empty page would read as "no partitions" and hide
    the caller's bug."""
    foreign = queue_partition_bucket_name("other", "tenant")
    for after in (foreign, "not-a-bucket", queue_concurrency_reservation_name("q")):
        with pytest.raises(ValueError, match="partition cursor"):
            await fetch_queue_partitions(  # pyright: ignore[reportArgumentType]  # Why: the refusal must precede the statement, so a connection that cannot run one is the seam.
                _NoStatementConn(), schema="taskq", queue="q", after=after
            )


@pytest.mark.parametrize(
    "suffix",
    ["", ":", ":not-a-digest", f":{'a' * 64}:extra"],
    ids=["missing-separator", "missing-digest", "malformed-digest", "extra-segment"],
)
async def test_queue_partitions_refuses_a_malformed_cursor_for_the_same_queue(
    suffix: str,
) -> None:
    """A same-queue prefix alone does not make a cursor one this fetcher
    could have returned. Refuse malformed shapes before their keyset filter
    can produce a plausible but empty page."""
    after = f"taskq:global:partition:q{suffix}"

    with pytest.raises(ValueError, match="partition cursor"):
        await fetch_queue_partitions(  # pyright: ignore[reportArgumentType]  # Why: the refusal must precede the statement, so a connection that cannot run one is the seam.
            _NoStatementConn(), schema="taskq", queue="q", after=after
        )


async def test_queue_partitions_read_is_served_by_the_partition_held_index(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """The read walks ``reservation_slots_partition_held_idx``: its predicate
    is repeated verbatim (a partial index serves a query only when the planner
    can prove the query implies it) and its leading queue-segment expression is
    the equality seek.

    ``enable_seqscan`` is off so the assertion is about the access path the
    index makes possible, not about this table being small enough for the
    planner to prefer a heap scan; the setting is restored whatever the plan
    says.
    """
    conn, schema = plain_env
    for tenant in range(40):
        await _seed_partition_bucket(
            conn, schema, queue="explain-q", fairness_key=f"tenant-{tenant}", held=3, free=2
        )
    await conn.execute("SET enable_seqscan = off")
    try:
        root = await _explain(
            conn,
            insights_mod._build_partition_occupancy_sql(schema),
            "explain-q",
            None,
            21,
            analyze=True,
        )
    finally:
        await conn.execute("RESET enable_seqscan")

    nodes = [root]
    index_names: set[str] = set()
    while nodes:
        node = nodes.pop()
        if "Index Name" in node:
            index_names.add(node["Index Name"])
        nodes.extend(node.get("Plans", []))
    assert "reservation_slots" not in _seq_scan_relations(root), (
        f"the partition read fell back to a heap scan:\n{json.dumps(root)[:4000]}"
    )
    assert "reservation_slots_partition_held_idx" in index_names, (
        "the read must be served by the partition-held index, not another path: "
        f"got {sorted(index_names)}\n{json.dumps(root)[:4000]}"
    )
    slot_nodes = [node for node in plan_nodes(root) if node.relation == "reservation_slots"]
    examined = sum((node.rows + node.rows_removed) * node.loops for node in slot_nodes)
    # Sorted aggregation needs one row beyond the last group to detect its end.
    assert examined <= 21 * 3 + 1, (
        "the grouped read must stop after the 20 requested partitions plus its "
        f"overfetch bucket and one group-boundary lookahead, not aggregate all 40 "
        f"first; examined {examined:.0f} "
        f"slot rows:\n{json.dumps(root)[:4000]}"
    )


# ── Fleet status census ─────────────────────────────────────────────────
#
# The bounded per-queue read the fleet view stacks over the uncapped
# imbalance rows: live status counts off each status's own partial index,
# the queue's stored configuration, and the queue-cap bucket's occupancy.
# The queue-cap bucket is the queue's OWN reserved reservation bucket, so a
# per-partition tenant bucket (which shares the reservation_slots table and
# starts with a different reserved prefix) can never leak into these counts.


async def _seed_queue_config(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    mode: str = "strict_fifo",
    max_concurrent: int | None = None,
    max_concurrent_per_key: int | None = None,
    paused: bool = False,
) -> None:
    """One queue's stored configuration, written through the operator seams."""
    await set_queue_mode(conn, queue, mode, schema=schema)
    if max_concurrent is not None:
        await set_queue_max_concurrent(conn, queue, max_concurrent, schema=schema)
    if max_concurrent_per_key is not None:
        await set_queue_max_concurrent_per_key(conn, queue, max_concurrent_per_key, schema=schema)
    if paused:
        await set_queue_paused(conn, queue, True, schema=schema)


async def _mark_queue_cap_slots(
    conn: asyncpg.Connection,
    schema: str,
    *,
    queue: str,
    held: int,
    draining: int,
) -> str:
    """Occupy *held* of *queue*'s cap slots and retire *draining* more.

    The cap's bucket has to exist first (``set_queue_max_concurrent``
    materialises one free row per slot), so this marks the rows the
    reservation machinery actually wrote rather than inventing a shape.  The
    retired rows carry the exact state a shrunken or cleared cap leaves: they
    still hold work, but the cap no longer grants them.  Returns the bucket
    name.
    """
    bucket = queue_concurrency_reservation_name(queue)
    now = datetime.now(UTC)
    await conn.executemany(
        f'UPDATE "{schema}".reservation_slots '
        "SET job_id = $2, held_by_worker_id = $3, acquired_at = $4, lease_expires_at = $5 "
        "WHERE bucket_name = $1 AND slot_index = $6",
        [
            (bucket, new_uuid(), new_uuid(), now, now + timedelta(seconds=60), index)
            for index in range(held + draining)
        ],
    )
    await conn.execute(
        f'UPDATE "{schema}".reservation_slots SET draining = true '
        "WHERE bucket_name = $1 AND slot_index >= $2 AND slot_index < $3",
        bucket,
        held,
        held + draining,
    )
    return bucket


async def test_queue_status_counts_reports_the_live_census_and_stored_config(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Census, configuration and cap occupancy for one queue, each read off the
    population it describes: pending rows (due subset and oldest due age off
    scheduled_at), armed rows (the already-due subset the sweep has not
    promoted), running rows, the stored config, and the queue-cap bucket.

    The partition bucket seeded alongside proves the exact queue-cap prefix
    equality: a tenant partition of the SAME queue holds live slots that are
    that partition's budget, never the queue cap's occupancy.
    """
    conn, schema = matrix
    q = "status_census_q"
    await _seed_queue_config(
        conn,
        schema,
        queue=q,
        mode="round_robin",
        max_concurrent=5,
        max_concurrent_per_key=2,
        paused=True,
    )
    await _mark_queue_cap_slots(conn, schema, queue=q, held=2, draining=1)
    await _seed_partition_bucket(conn, schema, queue=q, fairness_key="tenant", held=2)

    for age in (30.0, 120.0):
        await _seed_active_job(
            conn, schema, queue=q, actor="census_a", status="pending", scheduled_age_s=age
        )
    await _seed_active_job(
        conn, schema, queue=q, actor="census_a", status="pending", scheduled_age_s=-3600.0
    )
    await _seed_active_job(
        conn, schema, queue=q, actor="census_a", status="running", scheduled_age_s=None
    )
    for age in (60.0, 300.0):
        await _seed_active_job(
            conn, schema, queue=q, actor="census_a", status="scheduled", scheduled_age_s=age
        )
    await _seed_active_job(
        conn, schema, queue=q, actor="census_a", status="scheduled", scheduled_age_s=None
    )

    rows = await fetch_queue_status_counts(conn, schema=schema)
    mine = {r["queue"]: r for r in rows}[q]

    assert mine["pending_count"] == 3
    assert mine["due_pending_count"] == 2
    assert 110.0 < mine["oldest_due_pending_age_s"] < 600.0
    assert mine["scheduled_count"] == 3
    assert mine["due_scheduled_count"] == 2
    assert 290.0 < mine["oldest_due_scheduled_age_s"] < 600.0
    assert mine["running_count"] == 1
    assert mine["mode"] == "round_robin"
    assert mine["paused_at"] is not None
    assert 0.0 <= mine["paused_age_s"] < 600.0
    assert mine["max_concurrent"] == 5
    assert mine["max_concurrent_per_key"] == 2
    assert mine["held_slots"] == 3, (
        "two held slots plus the one the cap retired; the partition bucket's "
        "two live slots belong to the tenant budget, not the queue cap"
    )
    assert mine["draining_slots"] == 1
    assert set(mine) == {
        "queue",
        "pending_count",
        "due_pending_count",
        "oldest_due_pending_age_s",
        "scheduled_count",
        "due_scheduled_count",
        "oldest_due_scheduled_age_s",
        "running_count",
        "mode",
        "paused_at",
        "paused_age_s",
        "max_concurrent",
        "max_concurrent_per_key",
        "held_slots",
        "draining_slots",
    }


async def test_queue_status_counts_reports_null_oldest_age_for_future_only_pending(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A queue holding only future-dated pending rows (for example after lease
    reclaim backoff) has no due work yet, so oldest_due_pending_age_s must be
    NULL rather than a negative age.
    """
    conn, schema = matrix
    q = "future_pending_only_q"
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status, scheduled_at
            ) VALUES (
                $1, 'future_pending_a', $2, '{{"v": 1}}'::jsonb, 3, 'transient',
                'pending'::{schema}.job_status, now() + interval '60 seconds'
            )""",
        new_job_id(),
        q,
    )

    rows = await fetch_queue_status_counts(conn, schema=schema)
    mine = {r["queue"]: r for r in rows}[q]

    assert mine["pending_count"] == 1
    assert mine["due_pending_count"] == 0
    assert mine["oldest_due_pending_age_s"] is None


async def test_queue_status_counts_ranks_paused_then_active_before_idle(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The bounded page's ordering: every paused queue precedes every
    unpaused one, and among unpaused queues every queue carrying work
    precedes every idle one. A page cap must never drop the states an
    operator has to act on first (the admin queues page's own rule).

    ``limit=1`` answers TWO rows: the statement reads one row past the page so
    a caller can tell truncation from an exactly-at-limit population.
    """
    conn, schema = matrix
    paused_q = "ranking_paused_q"
    active_q = "ranking_active_q"
    idle_q = "ranking_idle_q"
    await _seed_queue_config(conn, schema, queue=paused_q, paused=True)
    await _seed_queue_config(conn, schema, queue=idle_q)
    await _seed_active_job(
        conn, schema, queue=active_q, actor="ranking_a", status="pending", scheduled_age_s=5.0
    )

    rows = await fetch_queue_status_counts(conn, schema=schema)
    by_queue = {r["queue"]: r for r in rows}
    assert by_queue[idle_q]["paused_at"] is None
    assert by_queue[idle_q]["mode"] == "strict_fifo", (
        "a configured queue with no work still merges its stored config"
    )
    assert by_queue[active_q]["pending_count"] == 1
    assert by_queue[active_q]["mode"] is None, (
        "a queue with work but no queues row runs on the schema defaults"
    )

    seen_unpaused = False
    seen_idle = False
    for row in rows:
        if row["paused_at"] is not None:
            assert not seen_unpaused, f"paused queue ordered after an unpaused one: {row}"
        else:
            seen_unpaused = True
            carrying = row["pending_count"] + row["scheduled_count"] + row["running_count"] > 0
            if carrying:
                assert not seen_idle, f"active queue ordered after an idle one: {row}"
            else:
                seen_idle = True

    limited = await fetch_queue_status_counts(conn, schema=schema, limit=1)
    assert len(limited) == 2, "the page must overfetch by exactly one row"
    assert limited[0]["paused_at"] is not None


@pytest.mark.parametrize("limit", [0, -1, QUEUE_STATUS_COUNTS_LIMIT_CEILING + 1])
async def test_queue_status_counts_rejects_a_limit_outside_its_bound(limit: int) -> None:
    """The page ceiling is hard, and an over-limit request is refused rather
    than clamped: a caller that asked for 500 queues must never render 200 as
    if that were the whole fleet."""
    with pytest.raises(ValueError, match="queue status limit must be between"):
        await fetch_queue_status_counts(  # pyright: ignore[reportArgumentType]  # Why: the validation must precede the statement, so a connection that cannot run one is the seam.
            _NoStatementConn(), schema="taskq", limit=limit
        )


async def test_queue_imbalance_carries_the_trailing_verdict_facts(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The five additive trailing columns: routed and uncapped actor counts,
    the pause instant, and the already-due armed subset with its age.

    An uncapped actor contributes NO capacity term (the schema's own
    convention), so a queue served only by uncapped actors reports
    ``actor_capacity`` NULL and ``utilization`` NULL while work runs through
    it: undefined capacity, not the starvation shape. Making that visible is
    the point of the uncapped count, and it does not enlarge the row
    population: a queue with no work and no CAPPED actor still gets no row
    (there is no capacity question to answer for it), which is asserted here
    so a future keys-union change has to be deliberate.
    """
    conn, schema = matrix
    q = "imbalance_facts_q"
    await _seed_config(conn, schema, actor="facts_capped", queue=q, max_concurrent=2)
    await _seed_config(conn, schema, actor="facts_uncapped_a", queue=q, max_concurrent=None)
    await _seed_config(conn, schema, actor="facts_uncapped_b", queue=q, max_concurrent=None)
    await _seed_worker(conn, schema, queues=[q])
    await _seed_active_job(
        conn, schema, queue=q, actor="facts_capped", status="scheduled", scheduled_age_s=60.0
    )
    await _seed_active_job(
        conn, schema, queue=q, actor="facts_capped", status="scheduled", scheduled_age_s=300.0
    )
    await _seed_active_job(
        conn, schema, queue=q, actor="facts_capped", status="scheduled", scheduled_age_s=None
    )
    await set_queue_paused(conn, q, True, schema=schema)

    # A queue routed only by uncapped actors, holding due work: it earns a row
    # through its own queue-shaped arm.
    uncapped_q = "imbalance_uncapped_q"
    await _seed_config(
        conn, schema, actor="facts_uncapped_only", queue=uncapped_q, max_concurrent=None
    )
    await _seed_active_job(
        conn,
        schema,
        queue=uncapped_q,
        actor="facts_uncapped_only",
        status="pending",
        scheduled_age_s=10.0,
    )
    # ... and one with neither work nor a capped actor, which earns none.
    idle_uncapped_q = "imbalance_uncapped_idle_q"
    await _seed_config(
        conn, schema, actor="facts_idle_uncapped", queue=idle_uncapped_q, max_concurrent=None
    )

    rows = await fetch_queue_imbalance(conn, schema=schema)
    by_queue = {r["queue"]: r for r in rows}
    mine = by_queue[q]
    assert mine["routed_actor_count"] == 3
    assert mine["uncapped_actor_count"] == 2
    assert mine["actor_capacity"] == 2
    assert mine["paused_at"] is not None
    assert mine["scheduled_depth"] == 3
    assert mine["due_scheduled_count"] == 2, (
        "a future-armed row is on time by design and must not read as due"
    )
    assert 290.0 < mine["oldest_due_scheduled_age_s"] < 600.0

    uncapped = by_queue[uncapped_q]
    assert uncapped["depth"] == 1
    assert uncapped["routed_actor_count"] == 1
    assert uncapped["uncapped_actor_count"] == 1
    assert uncapped["actor_capacity"] is None
    assert uncapped["effective_capacity"] == 0
    assert uncapped["utilization"] is None
    assert idle_uncapped_q not in by_queue


async def test_live_queue_arms_route_live_statuses_by_effective_queue(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Every live queue arm attributes pending/scheduled/running override and
    assignment-routed rows to their effective routing target, never to the
    recorded placement label."""
    conn, schema = matrix
    actor = "effective_actor"
    await _seed_config(conn, schema, actor=actor, queue="home_q", max_concurrent=1)
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="pending",
        scheduled_age_s=30.0,
        queue_override="override_q",
    )
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="pending",
        scheduled_age_s=40.0,
        assignment_routed=True,
    )
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="scheduled",
        scheduled_age_s=None,
        queue_override="override_q",
    )
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="scheduled",
        scheduled_age_s=None,
        assignment_routed=True,
    )
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="running",
        scheduled_age_s=30.0,
        queue_override="override_q",
    )
    await _seed_active_job(
        conn,
        schema,
        queue="placed_q",
        actor=actor,
        status="running",
        scheduled_age_s=40.0,
        assignment_routed=True,
    )

    imbalance = {r["queue"]: r for r in await fetch_queue_imbalance(conn, schema=schema)}
    assert imbalance["override_q"]["depth"] == 1
    assert imbalance["override_q"]["scheduled_depth"] == 1
    assert imbalance["home_q"]["depth"] == 1
    assert imbalance["home_q"]["scheduled_depth"] == 1
    assert "placed_q" not in imbalance

    status_rows = {r["queue"]: r for r in await fetch_queue_status_counts(conn, schema=schema)}
    assert (
        status_rows["override_q"]["pending_count"],
        status_rows["override_q"]["scheduled_count"],
        status_rows["override_q"]["running_count"],
    ) == (1, 1, 1)
    assert (
        status_rows["home_q"]["pending_count"],
        status_rows["home_q"]["scheduled_count"],
        status_rows["home_q"]["running_count"],
    ) == (1, 1, 1)
    assert "placed_q" not in status_rows

    drain = {
        r["queue"]: r
        for r in await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=24))
    }
    assert drain["override_q"]["depth"] == 1
    assert drain["override_q"]["scheduled_depth"] == 1
    assert drain["home_q"]["depth"] == 1
    assert drain["home_q"]["scheduled_depth"] == 1
    assert "placed_q" not in drain

    stranded = await fetch_stranded_jobs(
        conn, schema=schema, worker_liveness_seconds=30, workflows_enabled=False
    )
    (entry,) = [e for e in stranded if e.actor == actor]
    assert entry.unserved_queue == 4
    assert set(entry.unserved_queues) == {"home_q", "override_q"}


async def test_terminal_wait_history_stays_on_placement_label(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Terminal/wait analytics stay keyed on the recorded ``jobs.queue``
    placement label even when the row carries a durable override."""
    conn, schema = matrix
    await _seed_terminal_job(
        conn,
        schema,
        queue="placed_history",
        actor="hist_actor",
        wait_s=12.0,
        finished_age_s=30.0,
        queue_override="override_history",
    )

    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=1))
    by_queue = {r["queue"]: r for r in rows}

    assert by_queue["placed_history"]["count"] == 1
    assert "override_history" not in by_queue


# ── Failure windows ─────────────────────────────────────────────────────


async def test_failure_summary_splits_current_against_prior_window(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The current window and the prior equal window, split failed/crashed,
    live rows UNION the archive, on one database clock.

    Read as deltas against the population already present, because these two
    counters have no queue dimension to scope a test by.
    """
    conn, schema = matrix
    q = "failure_window_q"
    window = timedelta(hours=1)
    before = await fetch_failure_summary(conn, schema=schema, window=window)

    await _seed_terminal_job(
        conn, schema, queue=q, actor="failure_a", wait_s=1.0, finished_age_s=600.0, status="failed"
    )
    await _seed_terminal_job(
        conn, schema, queue=q, actor="failure_a", wait_s=1.0, finished_age_s=900.0, status="crashed"
    )
    await _seed_terminal_job(
        conn, schema, queue=q, actor="failure_a", wait_s=1.0, finished_age_s=5400.0, status="failed"
    )
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="failure_a",
        wait_s=1.0,
        finished_age_s=5700.0,
        status="failed",
        archived=True,
    )
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="failure_a",
        wait_s=1.0,
        finished_age_s=6000.0,
        status="crashed",
        archived=True,
    )
    # Outside the 2 x window population, and a success inside it: neither may
    # move a failure count.
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="failure_a",
        wait_s=1.0,
        finished_age_s=3 * 3600.0,
        status="failed",
        archived=True,
    )
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="failure_a",
        wait_s=1.0,
        finished_age_s=300.0,
        status="succeeded",
    )

    after = await fetch_failure_summary(conn, schema=schema, window=window)
    assert set(after) == {
        "as_of",
        "current_failed",
        "current_crashed",
        "prior_failed",
        "prior_crashed",
    }
    assert after["current_failed"] - before["current_failed"] == 1
    assert after["current_crashed"] - before["current_crashed"] == 1
    assert after["prior_failed"] - before["prior_failed"] == 2, (
        "the live prior-window failure AND its archived twin both count"
    )
    assert after["prior_crashed"] - before["prior_crashed"] == 1
    assert abs((after["as_of"] - datetime.now(UTC)).total_seconds()) < 60.0, (
        "as_of is the database clock the windows were measured against"
    )


async def test_failure_trend_is_dense_and_zero_filled(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """One row per bucket over 2 x window, ascending and evenly spaced, with
    empty buckets present at zero rather than missing: a gap would read as
    absent data instead of a quiet period.

    Fresh failures land in the newest bucket and an ARCHIVED failure from the
    prior half lands in its own, so the union and the two halves are exercised
    through the trend the way an operator reads them.  The whole series is
    compared against its own pre-seeding reading, which is what keeps the
    counts exact on a schema several tests share.
    """
    conn, schema = matrix
    q = "failure_trend_q"
    window = INSIGHTS_WINDOWS["1h"]
    bucket = INSIGHTS_TREND_BUCKETS["1h"]
    before = await fetch_failure_trend(conn, schema=schema, window=window, bucket=bucket)

    for _ in range(2):
        await _seed_terminal_job(
            conn,
            schema,
            queue=q,
            actor="trend_a",
            wait_s=1.0,
            finished_age_s=30.0,
            status="failed",
        )
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="trend_a",
        wait_s=1.0,
        finished_age_s=95 * 60.0,
        status="crashed",
        archived=True,
    )

    after = await fetch_failure_trend(conn, schema=schema, window=window, bucket=bucket)
    assert len(after) == 24  # 2 x 1h in 5m buckets
    assert set(after[0]) == {"bucket_start", "failed_count", "crashed_count"}
    starts = [row["bucket_start"] for row in after]
    assert starts == sorted(starts)
    assert {later - earlier for earlier, later in itertools.pairwise(starts)} == {bucket}

    assert (
        sum(row["failed_count"] for row in after) - sum(row["failed_count"] for row in before) == 2
    )
    assert (
        sum(row["crashed_count"] for row in after) - sum(row["crashed_count"] for row in before)
        == 1
    ), "the archived crash is inside the population"

    newest = after[-1]
    assert newest["failed_count"] >= 2, "both fresh failures are in the newest bucket"
    prior_half = [
        row
        for row, start in zip(after, starts, strict=True)
        if 5400.0 <= (starts[-1] + bucket - start).total_seconds() < 6600.0
    ]
    assert prior_half, "the trend must cover the prior half of the window"
    assert sum(row["crashed_count"] for row in prior_half) >= 1, (
        "the archived crash 95 minutes back lands in the prior half"
    )


async def test_failure_trend_counts_a_failure_at_the_read_instant(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """The newest bucket closes on ``as_of``, so a failure at that exact
    instant belongs to it rather than to an unreturned bin starting at
    ``as_of``. A synthetic one-row population makes the database clock edge
    deterministic while the production binning and series join run unchanged.
    """
    conn, _ = plain_env
    sql = insights_mod._FAILURE_TREND_SQL.format(  # pyright: ignore[reportPrivateUsage]
        failure_arms=(
            "SELECT 'failed' AS status, statement_timestamp() AS finished_at "
            "WHERE $1::interval > interval '0'"
        )
    )

    rows = await conn.fetch(sql, timedelta(hours=1), timedelta(minutes=5), 24)

    assert len(rows) == 24
    assert rows[-1]["failed_count"] == 1
    assert sum(row["failed_count"] for row in rows) == 1


async def test_failure_trend_includes_a_partial_oldest_bucket(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """When the window does not divide into whole buckets, the rounded-up
    oldest bucket still contributes its partial-window failures to the trend.
    """
    conn, schema = matrix
    window = timedelta(minutes=65)
    bucket = timedelta(hours=1)
    before = await fetch_failure_trend(conn, schema=schema, window=window, bucket=bucket)
    await _seed_terminal_job(
        conn,
        schema,
        queue="failure_trend_partial_q",
        actor="trend_partial_a",
        wait_s=1.0,
        finished_age_s=125 * 60.0,
        status="failed",
        archived=True,
    )

    after = await fetch_failure_trend(conn, schema=schema, window=window, bucket=bucket)

    assert len(after) == 3
    assert after[-1]["bucket_start"] - after[0]["bucket_start"] == 2 * bucket
    assert (
        sum(row["failed_count"] for row in after) - sum(row["failed_count"] for row in before) == 1
    )


async def test_failure_windows_reject_invalid_bounds() -> None:
    """Refusals before any statement: a non-positive window has no honest
    answer, and a series past the point ceiling is a caller building an
    unbounded read."""
    with pytest.raises(ValueError, match="failure window must be positive"):
        await fetch_failure_summary(  # pyright: ignore[reportArgumentType]  # Why: the refusal must precede the statement, so a connection that cannot run one is the seam.
            _NoStatementConn(), schema="taskq", window=timedelta(0)
        )
    with pytest.raises(ValueError, match="failure trend window must be positive"):
        await fetch_failure_trend(  # pyright: ignore[reportArgumentType]
            _NoStatementConn(),
            schema="taskq",
            window=timedelta(minutes=-1),
            bucket=timedelta(minutes=1),
        )
    with pytest.raises(ValueError, match="failure trend bucket must be positive"):
        await fetch_failure_trend(  # pyright: ignore[reportArgumentType]
            _NoStatementConn(),
            schema="taskq",
            window=timedelta(hours=1),
            bucket=timedelta(0),
        )
    with pytest.raises(ValueError, match="over the 200-point ceiling"):
        await fetch_failure_trend(  # pyright: ignore[reportArgumentType]
            _NoStatementConn(),
            schema="taskq",
            window=timedelta(days=7),
            bucket=timedelta(minutes=1),
        )


# ── Open dead-letter summary ───────────────────────────────────────────


async def _seed_dead_letter_episode(
    conn: asyncpg.Connection,
    schema: str,
    *,
    entered_age_s: float,
    state: str = "open",
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".dead_letter_entries '  # Why: fixture-owned schema identifier; every value is $n-bound.
        "(source_job_id, source_attempt, actor, queue, original_status, dlq_reason, "
        "state, entered_at) "
        "VALUES (pg_catalog.uuidv7(), 1, 'fleet_dlq_actor', 'fleet_dlq_q', 'failed', "
        "'failed', $1, statement_timestamp() - make_interval(secs => $2))",
        state,
        entered_age_s,
    )


async def test_open_dead_letter_summary_reports_the_open_queue(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Open episodes counted and aged; closed episodes excluded from both.

    The oldest instant is checked against the table's own minimum and the age
    against that instant, so the read's two arms are pinned to the same
    moment rather than to the test's clock.
    """
    conn, schema = matrix
    before = (await fetch_open_dead_letter_summary(conn, schema=schema, sample_cap=10_000))[
        "open_count"
    ]
    for age_s in (600.0, 3600.0, 7200.0):
        await _seed_dead_letter_episode(conn, schema, entered_age_s=age_s)
    await _seed_dead_letter_episode(conn, schema, entered_age_s=900.0, state="discarded")

    summary = await fetch_open_dead_letter_summary(conn, schema=schema, sample_cap=10_000)
    assert set(summary) == {"open_count", "depth_capped", "oldest_open_at", "oldest_open_age_s"}
    assert summary["open_count"] == before + 3
    assert summary["depth_capped"] is False
    expected_oldest = await conn.fetchval(
        f'SELECT min(entered_at) FROM "{schema}".dead_letter_entries WHERE state = $1',  # Why: fixture-owned schema identifier; the value is $1-bound.
        "open",
    )
    assert summary["oldest_open_at"] == expected_oldest
    assert summary["oldest_open_age_s"] is not None
    assert 7000.0 < summary["oldest_open_age_s"] < 8000.0

    at_cap = await fetch_open_dead_letter_summary(
        conn, schema=schema, sample_cap=summary["open_count"]
    )
    assert at_cap["open_count"] == summary["open_count"]
    assert at_cap["depth_capped"] is False, (
        "the look-ahead distinguishes an exactly-at-cap population from a truncated one"
    )


async def test_open_dead_letter_summary_caps_the_depth_but_keeps_the_age(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Past the cap the depth reports the sampled FLOOR and says so; the age
    stays exact because it is its own index read, so an operator never has to
    choose between a truncated count and a usable age."""
    conn, schema = matrix
    baseline = await fetch_open_dead_letter_summary(conn, schema=schema, sample_cap=10_000)
    sample_cap = baseline["open_count"] + 2
    for age_s in (4000.0, 4100.0, 4200.0):
        await _seed_dead_letter_episode(conn, schema, entered_age_s=age_s)

    summary = await fetch_open_dead_letter_summary(conn, schema=schema, sample_cap=sample_cap)
    assert summary["depth_capped"] is True
    assert summary["open_count"] == sample_cap
    assert summary["oldest_open_at"] is not None
    assert summary["oldest_open_age_s"] is not None
    assert summary["oldest_open_age_s"] >= 4000.0


async def test_open_dead_letter_summary_rejects_a_non_positive_cap() -> None:
    """A zero or negative sample cap cannot answer whether the queue is empty,
    so it is refused before any statement, the same bound the backend's
    ``dead_letter_summary`` validates."""
    for sample_cap in (0, -1):
        with pytest.raises(ValueError, match="sample_cap must be >= 1"):
            await fetch_open_dead_letter_summary(  # pyright: ignore[reportArgumentType]  # Why: the refusal must precede the statement, so a connection that cannot run one is the seam.
                _NoStatementConn(), schema="taskq", sample_cap=sample_cap
            )


async def test_open_dead_letter_summary_accepts_sys_maxsize_as_the_cap(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """The internal look-ahead cannot overflow when a caller asks for no
    practical cap, matching the backend summary's established boundary."""
    conn, schema = plain_env
    await _seed_dead_letter_episode(conn, schema, entered_age_s=60.0)

    summary = await fetch_open_dead_letter_summary(conn, schema=schema, sample_cap=sys.maxsize)

    assert summary["open_count"] >= 1
    assert summary["depth_capped"] is False


# ── EXPLAIN pins ────────────────────────────────────────────────────────


async def test_explain_no_seq_scan_on_hot_paths(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Every windowed statement's plan, on the seeded corpus: no Seq
    Scan touches the protected relations (see _PLAIN_PROTECTED /
    _TS_PROTECTED and the exclusions note above them).  The statements
    are rendered through the module's own builders — the production
    text, never a restated copy."""
    conn, schema = matrix
    ts_mode = schema == "insights_ts"
    windowed = _TS_PROTECTED if ts_mode else _PLAIN_PROTECTED

    statements: list[tuple[str, tuple[object, ...], set[str]]] = [
        (_build_wait_sql(schema, per_actor=False), (timedelta(hours=24),), windowed),
        (_build_wait_sql(schema, per_actor=True), (timedelta(hours=24),), windowed),
        (
            _build_queue_imbalance_sql(schema),
            (30,),
            windowed,
        ),
        (
            _build_drain_sql(schema),
            (timedelta(hours=24),),
            windowed,
        ),
        # The ledger's archive arm is gin-less by schema shape (see the
        # exclusions note): only the live hot path is pinned for it.
        (
            _build_cron_ledger_sql(schema),
            (timedelta(hours=1), timedelta(hours=2)),
            {"jobs"},
        ),
        # The busy-ratio statement's archive-attempts arm is
        # retention-bounded on vanilla PG (see the exclusions note).
        (
            insights_mod._WORKER_BUSY_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]
            (timedelta(hours=24), None),
            {"job_attempts"},
        ),
        (_build_queue_status_counts_sql(schema), (201,), windowed),
        (_build_failure_summary_sql(schema), (timedelta(hours=24),), windowed),
        (
            _build_failure_trend_sql(schema),
            (timedelta(hours=24), timedelta(hours=2), 24),
            windowed,
        ),
    ]
    for sql, args, protected in statements:
        root = await _explain(conn, sql, *args)
        seq = _seq_scan_relations(root)
        bad = seq & protected
        assert not bad, (
            f"Seq Scan on protected relation(s) {sorted(bad)} in plan:\n{json.dumps(root)[:4000]}"
        )


async def test_actor_backlog_stays_index_served_after_redundant_index_drop(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The insights backlog arm must not become a whole-jobs walk when
    ``jobs_actor_pending_idx`` disappears.

    The surviving actor-leading partial indexes are equivalent for this
    aggregate, and PostgreSQL may also choose another live-population index
    (a skip scan at shallow history). Pin the observable cost contract — an
    index scan over ``jobs``, never a Seq Scan — rather than a cost-tied name.
    """
    conn, schema = matrix
    rows = await conn.fetch(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
        + insights_mod._ACTOR_BACKLOG_SQL.format(schema=schema)
    )
    payload = rows[0][0]
    plan = payload if isinstance(payload, list) else json.loads(payload)
    root = plan[0]["Plan"]

    assert "jobs" not in _seq_scan_relations(root), (
        f"actor backlog regressed to a sequential jobs scan:\n{json.dumps(root)[:4000]}"
    )
    stack = [root]
    index_served = False
    while stack:
        node = stack.pop()
        if node.get("Relation Name") == "jobs" and "Index" in node.get("Node Type", ""):
            index_served = True
            break
        stack.extend(node.get("Plans", []))
    assert index_served, f"actor backlog has no index scan over jobs:\n{json.dumps(root)[:4000]}"


# ── Attack wave: census seams, confound edges, drain honesty, hygiene ───
#
# An adversarial pass over the seven read functions.  Each test attacks
# one claim from the module's contract: the union's census at the
# live/archive seam, the deferral/retry segmentation's documented
# answers, the drain estimate's NULL verdict and arithmetic sanity, the
# cron ledger's prior-window bound, and the binding seams' hygiene.


async def _seed_fire(
    conn: asyncpg.Connection,
    schema: str,
    schedule_id: uuid.UUID | None,
    actor: str,
    *,
    created_age_s: float | None = None,
    status: str = "succeeded",
    scheduled_age_s: float | None = None,
    started_age_s: float | None = None,
    finished_age_s: float | None = None,
    wait_s: float = 1.0,
    snooze_count: int = 0,
    rate_limit_blocked_count: int = 0,
    attempt: int = 0,
    archived: bool = False,
    extra_metadata: dict[str, Any] | None = None,
    queue: str = "attack_q",
) -> uuid.UUID:
    """One cron-fire-shaped row with FULL timestamp control (the
    existing helpers fix created_at to the wait arithmetic; the ledger's
    created_at windows need their own hands).  Terminal rows derive
    started/finished from the given ages and scheduled_at from the wait;
    created_at defaults to scheduled_at (a fire's enqueue ≈ its due
    stamp).  Non-terminal rows leave started_at/finished_at NULL."""
    jid = new_job_id()
    now = datetime.now(UTC)
    if status in ("pending", "scheduled"):
        scheduled = now - timedelta(seconds=scheduled_age_s or 0.0)
        started = finished = None
    else:
        assert started_age_s is not None and finished_age_s is not None
        started = now - timedelta(seconds=started_age_s)
        finished = now - timedelta(seconds=finished_age_s)
        scheduled = started - timedelta(seconds=wait_s)
    created = now - timedelta(seconds=created_age_s) if created_age_s is not None else scheduled
    meta: dict[str, Any] = dict(extra_metadata or {})
    if schedule_id is not None:
        meta["cron_schedule_id"] = str(schedule_id)
    table = "jobs_archive" if archived else "jobs"
    expire_clause = ", expire_at" if archived else ""
    expire_value = ", statement_timestamp() + interval '365 days'" if archived else ""
    await conn.execute(
        f"""INSERT INTO {schema}.{table} (
                id, actor, queue, payload, max_attempts, retry_kind, status, attempt,
                created_at, scheduled_at, started_at, finished_at,
                snooze_count, rate_limit_blocked_count, metadata{expire_clause}
            ) VALUES (
                $1, $2, $3, '{{"v": 1}}'::jsonb, 3, 'transient',
                $4::{schema}.job_status, $5, $6, $7, $8, $9, $10, $11, $12::jsonb{expire_value}
            )""",
        jid,
        actor,
        queue,
        status,
        attempt,
        created,
        scheduled,
        started,
        finished,
        snooze_count,
        rate_limit_blocked_count,
        json.dumps(meta),
    )
    return jid


@pytest.mark.parametrize(
    "bad",
    [
        "taskq; DROP TABLE public.jobs",  # statement smuggling past the match
        "taskq\n",  # the trailing-newline $-anchor regression constants.py documents
        'taskq"',  # quote-escape of the interpolation seam
        "taskq'",  # dblink-style literal escape attempt
        'taskq"--x',  # comment tail
        "public.tasks",  # qualified identifier
        "taskq$; --",  # dollar-quote opener
        "",  # empty
    ],
)
async def test_attack_schema_guard_rejects_injection_and_newline(bad: str) -> None:
    """The schema identifier is the only interpolated value: every
    fetcher and builder must reject metacharacter, comment-tail,
    qualified and trailing-newline schemas before touching a
    connection — _IDENT_RE's \\A/\\Z anchors close the $-matches-before-
    newline hole (the exact regression constants.py's own comment
    records)."""
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_wait_distribution(None, schema=bad, window=timedelta(hours=1))  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_cron_ledger(None, schema=bad, window=timedelta(hours=1))  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_queue_status_counts(None, schema=bad)  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_failure_summary(None, schema=bad, window=timedelta(hours=1))  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_failure_trend(  # pyright: ignore[reportArgumentType]
            None, schema=bad, window=timedelta(hours=1), bucket=timedelta(minutes=5)
        )
    with pytest.raises(ValueError, match="invalid schema identifier"):
        await fetch_open_dead_letter_summary(None, schema=bad)  # pyright: ignore[reportArgumentType]
    with pytest.raises(ValueError, match="invalid schema identifier"):
        _build_wait_sql(bad, per_actor=False)
    with pytest.raises(ValueError, match="invalid schema identifier"):
        _build_cron_ledger_sql(bad)
    with pytest.raises(ValueError, match="invalid schema identifier"):
        _build_queue_status_counts_sql(bad)
    with pytest.raises(ValueError, match="invalid schema identifier"):
        _build_failure_summary_sql(bad)
    with pytest.raises(ValueError, match="invalid schema identifier"):
        _build_failure_trend_sql(bad)


async def test_attack_union_census_seam_and_duplicate_trust(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The census at the live/archive seam: a row the prune ALREADY
    moved counts once (archive arm), its pre-prune live twin counts once
    (live arm), a 40-day-old terminal row outside every named window
    counts zero on both tiers (the bound, not the tier, decides), and a
    same-id row physically present in both tiers double counts — pinned
    deliberately: UNION ALL trusts the prune's atomic
    insert-then-delete exclusivity, and the alternative (a UNION on the
    four-column projection) would silently DEDUPE two genuinely
    distinct jobs whose queue/actor/segment/wait all agree, corrupting
    every percentile.  The trust is the correct trade."""
    conn, schema = matrix
    q = "attack_seam_q"
    # Post-prune: the row lives only in the archive now.
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="attack_seam_a",
        wait_s=100.0,
        finished_age_s=600.0,
        archived=True,
    )
    # Pre-prune: a terminal row still inside the live retention.
    await _seed_terminal_job(
        conn, schema, queue=q, actor="attack_seam_a", wait_s=50.0, finished_age_s=600.0
    )
    # The seam's other side: terminalised 40 days ago, past the default
    # 30d prune retention (the sweep would have moved it) — outside
    # every named window on both tiers, so neither arm may count it.
    await _seed_terminal_job(
        conn,
        schema,
        queue=q,
        actor="attack_seam_a",
        wait_s=5.0,
        finished_age_s=40 * 24 * 3600.0,
        archived=True,
    )
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=1))
    mine = [r for r in rows if r["queue"] == q]
    assert len(mine) == 1 and mine[0]["segment"] == "clean"
    assert mine[0]["count"] == 2  # the archive row + the live row, once each
    assert mine[0]["p50_wait_s"] == pytest.approx(75.0)
    assert mine[0]["max_wait_s"] == pytest.approx(100.0)
    # The duplicate probe: physically the same id in both tiers (a
    # prune that violated its own exclusivity) is counted by both arms.
    dup = new_job_id()
    for table in ("jobs", "jobs_archive"):
        expire = ", expire_at" if table == "jobs_archive" else ""
        value = ", statement_timestamp() + interval '365 days'" if table == "jobs_archive" else ""
        await conn.execute(
            f"""INSERT INTO {schema}.{table} (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    created_at, scheduled_at, started_at, finished_at, metadata{expire}
                ) VALUES (
                    $1, 'attack_dup_a', 'attack_dup_q', '{{"v": 1}}'::jsonb, 3, 'transient',
                    'succeeded'::{schema}.job_status,
                    statement_timestamp() - interval '10 minutes',
                    statement_timestamp() - interval '10 minutes' - interval '7 seconds',
                    statement_timestamp() - interval '10 minutes' - interval '5 seconds',
                    statement_timestamp() - interval '10 minutes', '{{}}'::jsonb{value}
                )""",
            dup,
        )
    dup_rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=1))
    dup_mine = [r for r in dup_rows if r["queue"] == "attack_dup_q"]
    assert len(dup_mine) == 1 and dup_mine[0]["count"] == 2  # the honest double count


async def test_attack_ledger_anchor_admits_prior_and_current_archived_fires(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The archive arm's finished_at anchor ($2 = 2 x window) must admit
    every archived fire the created_at windows ask for: a fire created
    in the prior window finished strictly after creating, so its
    finished_at clears now - 2 x window — and a fire created in the
    CURRENT window a fortiori.  Neither fire may be dropped, and
    cleared_prior must count only prior-window fires (the documented
    'prior equal window') — a current-window fire finishing fast and
    pruning fast may not inflate it."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="attack_anchor_a")
    # Prior-window fire: created 90 min ago, terminalised 72 min ago,
    # pruned (short-retention deployment).  finished 72m ago clears the
    # 2h anchor; created 90m ago lands in the prior 1h window.
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_anchor_a",
        queue="attack_anchor_q",
        created_age_s=5400.0,
        started_age_s=4320.5,
        finished_age_s=4320.0,
        archived=True,
    )
    # Current-window fire: created 30 min ago, terminalised 25 min ago,
    # already pruned.
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_anchor_a",
        queue="attack_anchor_q",
        created_age_s=1800.0,
        started_age_s=1500.5,
        finished_age_s=1500.0,
        archived=True,
    )
    rows = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in rows}[sid]
    assert mine["fires_window"] == 1
    assert mine["cleared_window"] == 1
    assert mine["fires_prior"] == 1
    assert mine["cleared_prior"] == 1  # the prior fire only — not the current one too
    assert mine["outstanding"] == 0
    assert mine["runaway_trending"] is False


async def test_attack_runaway_not_suppressed_by_current_window_archived_fires(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The runaway-suppression attack.  A short-retention deployment
    (prune retention < 2 x window — explicitly supported, the module's
    own 'retention floor is the analytics floor' doctrine): a schedule
    whose fires are not clearing (one stuck pending fire per window,
    two windows running) PLUS one fast fire this window that already
    terminalised and pruned into the archive.  The documented verdict is
    TRUE — fires > cleared in both windows.  An archive-arm cleared_prior
    that lacks the prior window's upper created_at bound counts the
    fast fire's clearance as a PRIOR-window clearance, inflating
    cleared_prior to 1 and silently flipping the trend to FALSE."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="attack_runaway_a")
    # Prior window: one fire, created 90 min ago, still pending —
    # never claimed (fires_prior=1 live, cleared_prior=0 live).
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_runaway_a",
        queue="attack_runaway_q",
        created_age_s=5400.0,
        status="pending",
        scheduled_age_s=5400.0,
    )
    # Current window: one fire, created 10 min ago, still pending
    # (fires_window=1 live, cleared_window=0 live).
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_runaway_a",
        queue="attack_runaway_q",
        created_age_s=600.0,
        status="pending",
        scheduled_age_s=600.0,
    )
    # Current window: one fast fire, created 30 min ago, terminalised
    # 25 min ago, pruned into the archive by the short retention
    # (fires_window=1 archive, cleared_window=1 archive).
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_runaway_a",
        queue="attack_runaway_q",
        created_age_s=1800.0,
        started_age_s=1500.5,
        finished_age_s=1500.0,
        archived=True,
    )
    rows = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in rows}[sid]
    assert mine["fires_window"] == 2  # 1 live + 1 archived
    assert mine["cleared_window"] == 1  # only the archived fire terminalised
    assert mine["fires_prior"] == 1
    assert mine["cleared_prior"] == 0  # no prior-window fire ever cleared
    assert mine["outstanding"] == 2
    assert mine["runaway_trending"] is True  # two windows of fan-out outrunning clearance


async def test_attack_deferred_five_times_wait_is_final_leg_only(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A job deferred five times then succeeding: its wait appears only
    in the deferred segment, with the FINAL leg's value
    (started_at - final scheduled_at) — the four deferred legs fold into
    no bucket, and the rate-limit counter alone (snooze_count = 0)
    segments deferred too."""
    conn, schema = matrix
    q = "attack_defer5_q"
    await _seed_fire(
        conn,
        schema,
        None,
        "attack_defer5_a",
        queue=q,
        created_age_s=3600.0,
        started_age_s=120.5,
        finished_age_s=120.0,
        wait_s=3.0,
        snooze_count=5,
    )
    # The rate-limit-only twin: blocked 4x by the bucket, never snoozed.
    await _seed_fire(
        conn,
        schema,
        None,
        "attack_defer5_a",
        queue=q,
        created_age_s=3600.0,
        started_age_s=60.5,
        finished_age_s=60.0,
        wait_s=9.0,
        rate_limit_blocked_count=4,
    )
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=6))
    mine = {r["segment"]: r for r in rows if r["queue"] == q}
    assert set(mine) == {"deferred"}  # neither row reaches the clean subset
    assert mine["deferred"]["count"] == 2
    assert mine["deferred"]["p50_wait_s"] == pytest.approx(6.0)  # median of {3, 9}
    assert mine["deferred"]["max_wait_s"] == pytest.approx(9.0)


async def test_attack_retry_attempt_seven_lands_clean(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The documented answer, pinned: a job at attempt 7 from RETRIES
    (the retry arm re-stamps scheduled_at and touches no deferral
    counter) lands in the CLEAN segment — its wait is the final
    attempt's claim latency, because the earlier legs left no
    per-attempt due stamp.  The deferral counters, not the attempt
    number, decide the segment."""
    conn, schema = matrix
    q = "attack_retry7_q"
    await _seed_fire(
        conn,
        schema,
        None,
        "attack_retry7_a",
        queue=q,
        created_age_s=7200.0,
        started_age_s=45.5,
        finished_age_s=45.0,
        wait_s=2.0,
        attempt=7,
    )
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=6))
    mine = [r for r in rows if r["queue"] == q]
    assert len(mine) == 1
    assert mine[0]["segment"] == "clean"  # attempt 7, counters zero → clean
    assert mine[0]["count"] == 1
    assert mine[0]["p50_wait_s"] == pytest.approx(2.0)


async def test_attack_budget_deferred_fire_is_clean_when_finally_enqueued(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A budget-deferred cron fire enqueues no row at deferral time (its
    deferral is invisible to this layer — the taskq.cron.budget_deferrals
    counter's record); when the budget finally admits it, the tick
    enqueues a FRESH row whose created_at/scheduled_at are the actual
    enqueue instant with zero deferral counters — so its wait lands in
    the CLEAN bucket (the operator's deferral choice is not the queue's
    latency), and the ledger counts the fire in the window containing
    the ACTUAL enqueue, not the skipped one."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="attack_budget_a")
    # The eventually-enqueued fire: created/scheduled 20 min ago (the
    # budget's admittance instant), claimed and terminalised normally.
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_budget_a",
        queue="attack_budget_q",
        created_age_s=1200.0,
        started_age_s=1194.5,
        finished_age_s=1194.0,
        wait_s=4.0,
    )
    ledger = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in ledger}[sid]
    assert mine["fires_window"] == 1  # counted at the actual enqueue instant
    assert mine["cleared_window"] == 1
    assert mine["runaway_trending"] is False
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=6))
    seg = {r["segment"]: r for r in rows if r["queue"] == "attack_budget_q"}
    assert set(seg) == {"clean"}  # clean bucket, zero deferral counters
    assert seg["clean"]["p50_wait_s"] == pytest.approx(4.0)


async def test_attack_dst_allof_twins_double_the_ledger_honestly(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The DST allof twins: the overlap hour's double enqueue IS two
    fires, and the forward-stamped SECOND occurrence is a third —
    fires_window counts every enqueue honestly (the ledger keys on
    created_at, not status), cleared_window doubles in lockstep as the
    two terminalise, and the future-armed twin rides in outstanding and
    in fires (both by design).  Nothing corrupts: the verdict stays
    FALSE on an empty prior window.  In the wait distribution each
    terminal twin is its own clean observation (two rows, not one)."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="attack_allof_a")
    for _ in range(2):  # the twins: identical, both cleared
        await _seed_fire(
            conn,
            schema,
            sid,
            "attack_allof_a",
            queue="attack_allof_q",
            created_age_s=1200.0,
            started_age_s=1194.5,
            finished_age_s=1194.0,
            wait_s=2.0,
        )
    # The allof second occurrence: forward-stamped, still armed.
    await _seed_fire(
        conn,
        schema,
        sid,
        "attack_allof_a",
        queue="attack_allof_armed_q",
        created_age_s=60.0,
        status="scheduled",
        scheduled_age_s=None,
    )
    ledger = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in ledger}[sid]
    assert mine["fires_window"] == 3  # both twins and the forward-armed occurrence
    assert mine["cleared_window"] == 2  # doubling in lockstep
    assert mine["outstanding"] == 1  # the forward-armed twin
    assert mine["runaway_trending"] is False  # ratio uncorrupted
    rows = await fetch_wait_distribution(conn, schema=schema, window=timedelta(hours=6))
    seg = [r for r in rows if r["queue"] == "attack_allof_q"]
    assert len(seg) == 1 and seg[0]["segment"] == "clean" and seg[0]["count"] == 2
    assert seg[0]["p50_wait_s"] == pytest.approx(2.0)


async def test_attack_drain_burst_rate_overstatement_is_documented_extrapolation(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The burst-overhang attack: the trailing window's terminalisations
    all came from a burst that is now over — the realised rate
    overstates the present, so eta_seconds understates the drain.  The
    estimate does not pretend to detect the burst: has_traffic stays
    TRUE and the arithmetic is exactly depth ÷ (terminalisations/window),
    because the docstring's contract is 'a THROUGHPUT extrapolation that
    assumes the next window looks like the last one' — the raw inputs
    ride beside the verdict so a dashboard can trend the overhang."""
    conn, schema = matrix
    q = "attack_burst_q"
    for _ in range(50):
        await _seed_active_job(
            conn,
            schema,
            queue=q,
            actor="attack_burst_a",
            status="pending",
            scheduled_age_s=30.0,
        )
    for i in range(100):  # the burst: 100 terminalisations inside the hour
        await _seed_terminal_job(
            conn,
            schema,
            queue=q,
            actor="attack_burst_a",
            wait_s=1.0,
            finished_age_s=600.0 + i,
        )
    rows = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["has_traffic"] is True
    assert mine["terminalisations"] == 100
    assert mine["eta_seconds"] == pytest.approx(50 / (100 / 3600.0))  # 1800 s — understated
    assert mine["completions_per_second"] == pytest.approx(100 / 3600.0)


async def test_attack_drain_armed_only_queue_renders_null_verdict(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A queue whose only population is future-armed: the row must
    RENDER (the queues CTE admits the armed arm), with depth 0,
    has_traffic FALSE, eta NULL — no division by zero, no eta 0 — and
    the wave's span beside it."""
    conn, schema = matrix
    q = "attack_armed_q"
    for _ in range(3):
        await _seed_active_job(
            conn,
            schema,
            queue=q,
            actor="attack_armed_a",
            status="scheduled",
            scheduled_age_s=None,
        )
    rows = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 0
    assert mine["terminalisations"] == 0
    assert mine["has_traffic"] is False
    assert mine["eta_seconds"] is None
    assert mine["scheduled_depth"] == 3
    assert mine["wave_min_scheduled_at"] is not None


async def test_attack_drain_rate_half_per_minute_and_zero_depth_eta(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The arithmetic's edges: depth 1 against a realised rate of one
    completion per two minutes reads eta 120 s (sane, exact); depth 0
    WITH traffic reads eta 0.0 (legitimately 'already drained' —
    has_traffic TRUE distinguishes it from the undefined NULL verdict)."""
    conn, schema = matrix
    q = "attack_rate_q"
    await _seed_active_job(
        conn, schema, queue=q, actor="attack_rate_a", status="pending", scheduled_age_s=30.0
    )
    await _seed_terminal_job(
        conn, schema, queue=q, actor="attack_rate_a", wait_s=1.0, finished_age_s=60.0
    )
    rows = await fetch_drain_estimates(conn, schema=schema, window=timedelta(minutes=2))
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["depth"] == 1
    assert mine["terminalisations"] == 1
    assert mine["completions_per_second"] == pytest.approx(1 / 120.0)  # 0.5/min
    assert mine["eta_seconds"] == pytest.approx(120.0)
    # Depth 0 with traffic: eta 0.0, not NULL.
    q0 = "attack_zero_depth_q"
    await _seed_terminal_job(
        conn, schema, queue=q0, actor="attack_rate_a", wait_s=1.0, finished_age_s=60.0
    )
    rows0 = await fetch_drain_estimates(conn, schema=schema, window=timedelta(minutes=2))
    mine0 = {r["queue"]: r for r in rows0}[q0]
    assert mine0["has_traffic"] is True
    assert mine0["eta_seconds"] == 0.0


async def test_attack_metacharacter_names_round_trip_through_bindings(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """Actor/queue names carrying SQL metacharacters ride every binding
    seam ($N) — never the f-string (only the validated schema is
    interpolated): the reads answer the exact rows and the hot table is
    untouched afterwards."""
    conn, schema = matrix
    evil_actor = "act'; DROP TABLE x; --"
    evil_queue = 'q"$1) UNION SELECT 1 --'
    await _seed_terminal_job(
        conn, schema, queue=evil_queue, actor=evil_actor, wait_s=6.0, finished_age_s=60.0
    )
    sid = await _seed_schedule(conn, schema, actor=evil_actor)
    await _seed_fire(
        conn,
        schema,
        sid,
        evil_actor,
        queue=evil_queue,
        created_age_s=1200.0,
        started_age_s=1194.5,
        finished_age_s=1194.0,
    )
    rows = await fetch_wait_distribution(
        conn, schema=schema, window=timedelta(hours=1), per_actor=True
    )
    mine = [r for r in rows if r["queue"] == evil_queue]
    assert len(mine) == 1 and mine[0]["actor"] == evil_actor
    assert mine[0]["segment"] == "clean" and mine[0]["count"] == 2
    drain = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    dmine = [r for r in drain if r["queue"] == evil_queue]
    assert len(dmine) == 1 and dmine[0]["terminalisations"] == 2
    ledger = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    lmine = {r["schedule_id"]: r for r in ledger}[sid]
    assert lmine["fires_window"] == 1
    # The injection never executed: the seeded rows are all still there.
    n = await conn.fetchval(f"SELECT count(*) FROM {schema}.jobs WHERE queue = $1", evil_queue)
    assert n == 2


async def test_attack_gin_containment_type_and_key_strictness(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """The GIN containment lateral's key handling: the cron tick stamps
    metadata {'cron_schedule_id': str(id)} — TEXT.  The bound
    jsonb_build_object('cron_schedule_id', s.id::text) matches exactly
    that (extra keys are fine, @> is containment), a NUMBER-valued stamp
    matches NOTHING (jsonb containment is type-strict — a divergence
    from the ->> '123' text-coercion the naive reader would write), and
    a NULL-metadata job matches nothing."""
    conn, schema = matrix
    sid = await _seed_schedule(conn, schema, actor="attack_gin_a")
    await _seed_fire(  # the real stamp shape + an extra key: matches
        conn,
        schema,
        sid,
        "attack_gin_a",
        queue="attack_gin_q",
        created_age_s=1200.0,
        started_age_s=1194.5,
        finished_age_s=1194.0,
        extra_metadata={"lane": "a"},
    )
    await _seed_fire(  # numeric stamp: must not match
        conn,
        schema,
        sid,
        "attack_gin_a",
        queue="attack_gin_num_q",
        created_age_s=1200.0,
        started_age_s=1194.5,
        finished_age_s=1194.0,
        extra_metadata={},  # replaced below — the seeder always stamps text
    )
    # Overwrite the second row's stamp with the numeric form.
    await conn.execute(
        f"""UPDATE {schema}.jobs SET metadata = '{{"cron_schedule_id": 123}}'::jsonb
            WHERE queue = 'attack_gin_num_q'""",
    )
    await conn.execute(  # a no-cron-key terminal row: must not match
        f"""INSERT INTO {schema}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                created_at, scheduled_at, started_at, finished_at, metadata
            ) VALUES (
                gen_random_uuid(), 'attack_gin_a', 'attack_gin_null_q',
                '{{"v": 1}}'::jsonb, 3, 'transient', 'succeeded'::{schema}.job_status,
                statement_timestamp() - interval '20 minutes',
                statement_timestamp() - interval '20 minutes',
                statement_timestamp() - interval '20 minutes' - interval '1 seconds',
                statement_timestamp() - interval '20 minutes', '{{}}'::jsonb
            )""",
    )
    rows = await fetch_cron_ledger(conn, schema=schema, window=timedelta(hours=1))
    mine = {r["schedule_id"]: r for r in rows}[sid]
    assert mine["fires_window"] == 1  # only the text-stamped row
    assert mine["cleared_window"] == 1
    assert mine["outstanding"] == 0  # the numeric and NULL rows are not the schedule's


def _seq_scan_count(root: dict[str, Any], relation: str) -> int:
    """Count sequential scans of one relation anywhere in a plan tree."""
    stack, count = [root], 0
    while stack:
        node = stack.pop()
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == relation:
            count += 1
        stack.extend(node.get("Plans", []))
    return count


async def test_the_stranded_jobs_census_is_not_priced_into_llvm_jit(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """The leader's per-tick census must stay below the default JIT threshold."""
    conn, schema = plain_env
    plan = await _explain(
        conn,
        insights_mod._STRANDED_JOBS_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must see the production statement, not a restatement.
        30,
    )

    assert plan["Total Cost"] < 100_000, plan


async def test_the_census_does_not_scan_the_hold_ledger_per_evaluation_site(
    plain_env: tuple[asyncpg.Connection, str],
) -> None:
    """The shared hold lookup is evaluated once, not duplicated per FILTER/WHERE."""
    conn, schema = plain_env
    plan = await _explain(
        conn,
        insights_mod._STRANDED_JOBS_SQL.format(schema=schema),  # pyright: ignore[reportPrivateUsage]  # Why: EXPLAIN must see the production statement, not a restatement.
        30,
    )

    assert _seq_scan_count(plan, "wf_signals") <= 1, plan


async def test_attack_elapsed_scheduled_row_is_armed_transient(
    matrix: tuple[asyncpg.Connection, str],
) -> None:
    """A 'scheduled' row whose snooze delay ELAPSED but whose
    scheduled→pending promotion (sweep 3's own transition) has not run
    yet is a TRANSIENT state: the imbalance read counts it in
    scheduled_depth with a PAST wave_min — pinned as the point-in-time
    census contract (the read does not pre-empt the sweep's ownership of
    the flip; between the stamp elapsing and the sweep tick the row is
    neither pending-due nor future-armed, and this read shows it as
    armed) — and the drain read carries the same population."""
    conn, schema = matrix
    q = "attack_elapsed_q"
    await _seed_active_job(
        conn,
        schema,
        queue=q,
        actor="attack_elapsed_a",
        status="scheduled",
        scheduled_age_s=60.0,  # elapsed: scheduled_at is 60 s in the past
    )
    rows = await fetch_queue_imbalance(conn, schema=schema)
    mine = {r["queue"]: r for r in rows}[q]
    assert mine["scheduled_depth"] == 1
    assert mine["depth"] == 0  # not pending — the sweep owns the flip
    assert mine["wave_min_scheduled_at"] is not None
    assert mine["wave_min_scheduled_at"] < datetime.now(UTC)  # the past-armed confound
    drain = await fetch_drain_estimates(conn, schema=schema, window=timedelta(hours=1))
    dmine = {r["queue"]: r for r in drain}[q]
    assert dmine["scheduled_depth"] == 1

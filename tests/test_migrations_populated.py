"""Bundled migrations applied STEPWISE onto a POPULATED database.

Owner requirement: every bundled migration - present and future - must run
cleanly as an end user against a database that already holds data. The
stepwise test below applies migrations one at a time (``max_steps=1``) and
seeds a full slice of realistic rows after each step, so migration N+1
always applies onto the data volumes migration N left behind. A migration
that damages a populated database fails CI naming the offending migration
key in the assertion message.

Two tiers live here:

* Pure (no PG) contracts for the seeder: ``test_seed_data_is_deterministic``
  (identical output across calls, globally-unique idempotency keys, exact
  status distribution, and no singleton-metadata on active-status rows,
  which ``jobs_singleton_uniq`` would reject) and
  ``test_stepwise_seed_volume_stays_within_budget`` (the derived per-slice
  volumes keep the full chain's seeded population inside its runtime
  envelope, however many migrations accumulate).
* ``test_bundled_migrations_apply_stepwise_onto_populated_database`` - the
  integration harness: stepwise apply + per-step invariants + per-step
  seeding, then a final integrity pass and a functional smoke through the
  REAL backend API, ending with the end-user CLI contract (``migrate up``
  on a fully-migrated populated DB is a safe no-op).

Runtime budget: the module must stay under ~45s (CI runs ``pytest -n 2``).
Per-slice seed volumes are DERIVED from one cumulative jobs budget divided
by the discovered migration count (see the volume knobs below), so the
seeded population - and the runtime it drives - stays roughly constant as
bundled migrations accumulate. To spend less time, lower the cumulative
budget; the per-slice knobs follow from it.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from typer.testing import CliRunner

from taskq import migrate as migrate_mod
from taskq._ids import new_base62, new_uuid
from taskq._json import dumps, dumps_str, loads
from taskq.backend._sql_templates import COPY_FROM_COLUMNS
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.cli import app
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.testing.jobs import make_enqueue_args
from taskq.testing.pg import DEFAULT_ACTORS, seed_actors
from taskq.testing.settings import make_integration_settings_dict
from taskq.worker.deps import open_worker_deps

pytestmark = pytest.mark.integration

# ── Volume knobs ──────────────────────────────────────────────────────────
# DERIVED from one cumulative budget, not hand-tuned: the harness seeds a
# slice after every discovered migration, so fixed per-slice counts scale
# total seeded rows linearly with the migration count (and the per-step
# count(*) scans quadratically) - the growth that took this module from
# ~45s at 6 bundled migrations to a 300s CI timeout at 118. The budget
# below caps TOTAL jobs across one full stepwise run; dividing it by the
# discovered count holds population (and runtime) steady as migrations
# accumulate. SEED_JOBS stays a multiple of 100 with a floor of 100 (the
# status wheel then yields its declared distribution exactly, and the
# running-slot / spot-check wheel positions keep their rows), and
# test_stepwise_seed_volume_stays_within_budget fails loudly once growth
# outpaces what that floor can absorb. Across the full run ~12k
# active-status rows land in the hot partial indexes (dispatch /
# scheduled-wake / running-lock) - the volume that matters for
# index-building migrations.

_MIGRATION_COUNT = len(migrate_mod.discover())
_STEPWISE_RUN_JOBS_BUDGET = 48_000
SEED_JOBS = max(100, _STEPWISE_RUN_JOBS_BUDGET // _MIGRATION_COUNT // 100 * 100)
# Slice shape below the jobs knob: attempts cover each slice's first
# quarter of jobs; archive rows are an eighth of the slice.
SEED_ATTEMPTS = SEED_JOBS // 4
SEED_ARCHIVE_ROWS = SEED_JOBS // 8

# Declared status distribution (percent). The stepwise harness's job: prove
# migrations behave against terminal rows (result/error payloads), active
# rows (locks, future schedules), and everything between.
_STATUS_MIX: tuple[tuple[str, int], ...] = (
    ("succeeded", 55),
    ("failed", 10),
    ("cancelled", 5),
    ("crashed", 3),
    ("abandoned", 2),
    ("pending", 15),
    ("scheduled", 5),
    ("running", 5),
)
_TERMINAL_ORDER: tuple[str, ...] = ("succeeded", "failed", "cancelled", "crashed", "abandoned")
_TERMINAL_STATUSES = frozenset(_TERMINAL_ORDER)
_ACTIVE_STATUSES = frozenset({"pending", "scheduled", "running"})

# Flat 100-slot wheel: ``i % 100`` indexes into it, so per-slice counts are
# exact whenever SEED_JOBS is a multiple of 100.
_STATUS_WHEEL: tuple[str, ...] = tuple(
    status for status, weight in _STATUS_MIX for _ in range(weight)
)
assert len(_STATUS_WHEEL) == 100

# Fixed uuid5 namespace: seed ids are pure functions of (slice, counter), so
# two generator calls with the same ``now`` produce byte-identical rows and
# the final integrity pass can re-derive any row's id without the generator.
_SEED_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "taskq/tests/test_migrations_populated")
_SPREAD_DAYS = 90


def _uuid5(name: str) -> uuid.UUID:
    return uuid.uuid5(_SEED_NAMESPACE, name)


def _payload(i: int) -> dict[str, object]:
    if i % 10 == 0:
        # ~2KB payload every 10th row: COPY, gin jsonb indexing, and the
        # idempotency index build must handle more than toy documents.
        return {"job": i, "kind": "large", "blob": "x" * 2048}
    return {"job": i, "kind": "small"}


def _tags(slice_id: int, i: int) -> list[str]:
    return ["seed", f"slice-{slice_id}", f"bucket-{i % 7}"]


def _result(i: int) -> dict[str, object]:
    return {"ok": True, "value": i}


# Attempt outcome for a terminal job status; active jobs are given an
# earlier failed attempt (they were retried and are still in flight).
_ATTEMPT_OUTCOME = {
    "succeeded": "succeeded",
    "failed": "failed",
    "cancelled": "cancelled",
    "crashed": "crashed",
}


def _job_row(
    slice_id: int,
    i: int,
    *,
    status: str,
    row_id: uuid.UUID,
    idempotency_key: str | None,
    now: datetime,
    created_at: datetime,
    worker_id: uuid.UUID,
) -> dict[str, object]:
    """One canonical ``jobs`` row (every column any schema version knows).

    ``idempotency_scope`` is included unconditionally - the seeder's runtime
    column intersection drops it against pre-``01.00.03_01:pre`` schemas.
    """
    terminal = status in _TERMINAL_STATUSES
    started_at = (
        created_at + timedelta(minutes=1) if status not in ("pending", "scheduled") else None
    )
    finished_at = started_at + timedelta(minutes=5) if terminal and started_at else None
    result = _result(i) if status == "succeeded" else None

    error_class = error_message = error_traceback = None
    if status == "failed":
        error_class, error_message, error_traceback = (
            "SeedError",
            f"boom {i}",
            "simulated traceback",
        )
    elif status == "crashed":
        error_class, error_message = "WorkerCrashed", "worker died mid-flight"
    elif status == "abandoned":
        error_class, error_message = "MaxAttemptsExceeded", "attempts exhausted"

    metadata: dict[str, object] = {"seed": True}
    if terminal and i % 97 == 0:
        # Singleton metadata is legal only on terminal rows (the partial
        # unique index covers active statuses); the generator never puts it
        # on active rows - pinned by test_seed_data_is_deterministic.
        metadata["singleton"] = True

    # scheduled rows are genuinely future-due; pending rows are long since due
    scheduled_at = now + timedelta(hours=i % 72) if status == "scheduled" else created_at

    return {
        "id": row_id,
        "actor": ("actor_a", "actor_b", "actor_c", "test_actor")[i % 4],
        "queue": "default",
        # 01.00.24's workflow columns: the seeder's rows are vanilla rows
        # (no workflow graph) -- the columns' default/NULL shapes, stated
        # explicitly so the runtime column intersection never KeyErrors.
        # (parent_id's value is seeded below — the fan-out ledger's
        # deterministic pointer, the one column both rounds share.)
        "deps_pending": 0,
        "map_index": None,
        "step_key": None,
        "code_version": None,
        # 01.00.27's loop-budget columns (mirrored onto jobs_archive by
        # 01.00.31): the seeder's rows are vanilla rows -- the default/NULL
        # shapes, stated explicitly so the runtime intersection never
        # KeyErrors.
        "budget_deadline": None,
        "budget_paused": False,
        "budget_remaining_ms": None,
        # 01.00.38's vanilla populated shape: the new nullable field exists
        # in the canonical superset and survives COPY/archive as NULL.
        "required_worker_schema": None,
        "identity_key": f"ident-{i % 50}" if i % 4 == 0 else None,
        "fairness_key": f"fair-{i % 10}" if i % 7 == 0 else None,
        "payload": _payload(i),
        "payload_schema_ver": 1,
        "status": status,
        "priority": i % 3,
        "attempt": 0 if status in ("pending", "scheduled") else 1,
        "max_attempts": 3,
        "retry_kind": "transient",
        "schedule_to_close": now + timedelta(days=1) if status in _ACTIVE_STATUSES else None,
        "start_to_close": timedelta(minutes=5),
        "heartbeat_timeout": timedelta(seconds=30) if status == "running" else None,
        "created_at": created_at,
        "scheduled_at": scheduled_at,
        "started_at": started_at,
        "finished_at": finished_at,
        "last_heartbeat_at": now - timedelta(seconds=5) if status == "running" else None,
        "locked_by_worker": worker_id if status == "running" else None,
        "lock_expires_at": now + timedelta(hours=1) if status == "running" else None,
        "cancel_requested_at": created_at + timedelta(minutes=2) if status == "cancelled" else None,
        "cancel_phase": 2 if status == "cancelled" else 0,
        "error_class": error_class,
        "error_message": error_message,
        "error_traceback": error_traceback,
        "progress_state": {},
        "progress_seq": 0,
        "result": result,
        "result_size_bytes": len(dumps(result)) if result is not None else None,
        "result_expires_at": finished_at + timedelta(days=7) if finished_at and result else None,
        "idempotency_scope": "",
        "idempotency_key": idempotency_key,
        "trace_id": f"{i:032x}" if i % 6 == 0 else None,
        "span_id": f"{i:016x}" if i % 6 == 0 else None,
        "metadata": metadata,
        "tags": _tags(slice_id, i),
        # Counter columns (01.00.08_01, and the interruption counter added
        # beside them): deterministic non-zero values so the seeded rows
        # prove the columns round-trip through COPY, not just that the DDL
        # accepts them.
        "snooze_count": i % 5,
        "rate_limit_blocked_count": i % 3,
        "interrupt_count": i % 2,
        # The claim-epoch fence (01.00.18_02): deterministic non-zero
        # values, same round-trip rationale as the counters above.
        "claim_epoch": i % 7,
        # Retry-curve columns (01.00.12_03): deterministic non-default
        # values, same round-trip rationale as the counters above.
        "retry_base_seconds": 1.0 + (i % 10),
        "retry_cap_seconds": 3600.0 + (i % 10),
        "retry_backoff": ("exponential", "linear", "fixed")[i % 3],
        "retry_jitter": (i % 5) / 10.0,
        # Routing marker (01.00.12_05 adds the columns; 01.00.12_07
        # backfills them): both populations seeded so the column proves
        # it round-trips through COPY, not just that the DDL accepts it.
        "assignment_routed": i % 4 == 0,
        # The fan-out ledger (01.00.24_01): a deterministic parent
        # pointer on every 10th row - dangling by construction (the
        # ledger has no FK and never joins to the parent row), so the
        # COPY column proves it round-trips, not just that the DDL
        # accepts it.
        "parent_id": _uuid5(f"job-parent:{slice_id}:{i}") if i % 10 == 0 else None,
    }


@dataclass(frozen=True, slots=True)
class _SliceSeed:
    """All rows one slice contributes, keyed by table. Pure data - no PG."""

    workers: list[dict[str, object]]
    jobs: list[dict[str, object]]
    job_events: list[dict[str, object]]
    job_attempts: list[dict[str, object]]
    jobs_archive: list[dict[str, object]]
    job_attempts_archive: list[dict[str, object]]
    queues: list[dict[str, object]]
    cron_schedules: list[dict[str, object]]
    rate_limit_buckets: list[dict[str, object]]
    reservation_slots: list[dict[str, object]]


def _generate_slice(slice_id: int, *, now: datetime) -> _SliceSeed:
    """Deterministically generate one slice of seed rows.

    Pure: same ``(slice_id, now)`` in → identical rows out. No unseeded RNG
    anywhere - ids are uuid5 over a fixed namespace, keys are counter-based,
    timestamps spread over the trailing ``_SPREAD_DAYS`` days relative to
    ``now``.
    """
    worker_id = _uuid5(f"worker:{slice_id}")
    base = now - timedelta(days=_SPREAD_DAYS)

    jobs: list[dict[str, object]] = []
    events: list[dict[str, object]] = []
    attempts: list[dict[str, object]] = []
    job_step = timedelta(seconds=_SPREAD_DAYS * 86_400 / SEED_JOBS)
    for i in range(SEED_JOBS):
        status = _STATUS_WHEEL[i % 100]
        created_at = base + job_step * i
        # Counter-based keys are globally unique across slices: the legacy
        # single-column jobs_idempotency_key_uniq index enforces global
        # uniqueness until 01.00.03_01:post drops it.
        key = f"idem-{slice_id * SEED_JOBS + i:05d}" if i % 5 == 0 else None
        job = _job_row(
            slice_id,
            i,
            status=status,
            row_id=_uuid5(f"job:{slice_id}:{i}"),
            idempotency_key=key,
            now=now,
            created_at=created_at,
            worker_id=worker_id,
        )
        jobs.append(job)

        # Kinds per the job_events contract comment: state_change (a subset
        # with detail->>'reason'='lock_expired' so 01.00.02_01's partial
        # reclaim index has real rows to index when it builds), progress,
        # cancel_request, heartbeat_miss. Each job gets exactly two events:
        # this observed event and the state_change transition below.
        kind = ("state_change", "progress", "cancel_request", "heartbeat_miss")[i % 4]
        if kind == "state_change":
            detail: dict[str, object] = {
                "reason": "lock_expired",
                "from_state": "running",
                "to_state": "pending",
            }
        elif kind == "progress":
            detail = {"pct": i % 100}
        elif kind == "cancel_request":
            detail = {"requested_by": "seed"}
        else:
            detail = {"missed": 2}
        events.append(
            {
                "job_id": job["id"],
                "occurred_at": created_at + timedelta(minutes=1),
                "kind": kind,
                "detail": detail,
            }
        )
        events.append(
            {
                "job_id": job["id"],
                "occurred_at": created_at + timedelta(minutes=2),
                "kind": "state_change",
                "detail": {"from_state": "pending", "to_state": status},
            }
        )

        if i < SEED_ATTEMPTS:
            outcome = _ATTEMPT_OUTCOME.get(status, "failed")
            attempts.append(
                {
                    "job_id": job["id"],
                    "attempt": 1,
                    "started_at": created_at + timedelta(minutes=1),
                    "finished_at": created_at + timedelta(minutes=2),
                    "outcome": outcome,
                    "error_class": "SeedError" if outcome in ("failed", "crashed") else None,
                    "error_message": f"boom {i}" if outcome in ("failed", "crashed") else None,
                    "error_traceback": None,
                    "duration_ms": 60_000,
                    "worker_id": worker_id,
                    "metadata": {},
                }
            )

    archive: list[dict[str, object]] = []
    archive_attempts: list[dict[str, object]] = []
    archive_step = timedelta(seconds=_SPREAD_DAYS * 86_400 / SEED_ARCHIVE_ROWS)
    for i in range(SEED_ARCHIVE_ROWS):
        # jobs_archive mirrors jobs (and is ALTERed by 01.00.03_01:pre too),
        # so it is seeded through the same canonical row builder.
        status = _TERMINAL_ORDER[i % len(_TERMINAL_ORDER)]
        key = f"idem-arc-{slice_id * SEED_ARCHIVE_ROWS + i:05d}" if i % 5 == 0 else None
        created_at = base + archive_step * i
        row = _job_row(
            slice_id,
            i,
            status=status,
            row_id=_uuid5(f"arc:{slice_id}:{i}"),
            idempotency_key=key,
            now=now,
            created_at=created_at,
            worker_id=worker_id,
        )
        row["archived_at"] = now - timedelta(days=1)
        row["expire_at"] = now + timedelta(days=300)
        archive.append(row)
        archive_attempts.append(
            {
                "job_id": row["id"],
                "attempt": 1,
                "started_at": created_at + timedelta(minutes=1),
                "finished_at": created_at + timedelta(minutes=2),
                "outcome": _ATTEMPT_OUTCOME.get(status, "failed"),
                "error_class": None,
                "error_message": None,
                "error_traceback": None,
                "duration_ms": 60_000,
                "worker_id": worker_id,
                "metadata": {},
            }
        )

    workers = [
        {
            "id": worker_id,
            "hostname": f"seed-host-{slice_id}",
            "pid": 10_000 + slice_id,
            "queues": ["default"],
            "started_at": base,
            "last_seen_at": now - timedelta(minutes=1),
            "worker_label": f"seed-{slice_id}",
            "workgroup_instance": None,
            "metadata": {"seed": True},
        }
    ]
    queues = [
        {
            "name": "default" if slice_id == 0 and q == 0 else f"q_{slice_id}_{q}",
            "mode": ("strict_fifo", "round_robin")[q % 2],
            "created_at": base,
            "updated_at": now - timedelta(days=1),
            "max_concurrent": None if q == 0 else 10,
        }
        for q in range(2)
    ]
    cron = [
        {
            "id": _uuid5(f"cron:{slice_id}:{c}"),
            # DISTINCT actors: cron_schedules has UNIQUE(actor) until
            # 01.00.01_01 replaces it with UNIQUE(actor, name).
            "actor": f"cron_actor_{slice_id}_{c}",
            "cron_expr": "*/5 * * * *",
            "timezone": "UTC",
            "dst_strategy": "skip",
            "payload_factory": None,
            "enabled": True,
            "last_fired_at": None,
            "last_fire_error": None,
            "consecutive_failures": 0,
            "next_fire_at": now + timedelta(hours=1),
            "metadata": {},
            "name": f"sched_{slice_id}_{c}",
            "identity_key": None,
        }
        for c in range(2)
    ]
    buckets = [
        {
            "bucket_name": f"bucket_{slice_id}_{b}",
            "kind": "token_bucket",
            "state": {"tokens": 5.0, "capacity": 10.0},
            "updated_at": now - timedelta(minutes=5),
        }
        for b in range(2)
    ]
    # Two free + two held slots per bucket; held slots reference this
    # slice's running jobs (wheel positions 95/96).
    slots = [
        {
            "bucket_name": f"rsv_{slice_id}",
            "slot_index": s,
            "job_id": jobs[95 + s - 2]["id"] if s >= 2 else None,
            "held_by_worker_id": worker_id if s >= 2 else None,
            "acquired_at": now - timedelta(minutes=5) if s >= 2 else None,
            "lease_expires_at": now + timedelta(hours=1) if s >= 2 else None,
        }
        for s in range(4)
    ]

    return _SliceSeed(
        workers=workers,
        jobs=jobs,
        job_events=events,
        job_attempts=attempts,
        jobs_archive=archive,
        job_attempts_archive=archive_attempts,
        queues=queues,
        cron_schedules=cron,
        rate_limit_buckets=buckets,
        reservation_slots=slots,
    )


# ── Column supersets ─────────────────────────────────────────────────────
# Canonical ordered supersets of every column any schema version knows, in
# COPY order. For `jobs` that superset is the library's own COPY_FROM_COLUMNS
# (single source of truth for the COPY path; pinned to the live table by
# tests/test_migrations.py::test_copy_from_columns_match_jobs_table_exactly).

_WORKERS_COLUMNS: tuple[str, ...] = (
    "id",
    "hostname",
    "pid",
    "queues",
    "started_at",
    "last_seen_at",
    "worker_label",
    "workgroup_instance",
    "metadata",
)
_QUEUES_COLUMNS: tuple[str, ...] = ("name", "mode", "created_at", "updated_at", "max_concurrent")
_CRON_COLUMNS: tuple[str, ...] = (
    "id",
    "actor",
    "cron_expr",
    "timezone",
    "dst_strategy",
    "payload_factory",
    "enabled",
    "last_fired_at",
    "last_fire_error",
    "consecutive_failures",
    "next_fire_at",
    "metadata",
    "name",
    "identity_key",
)
# `id` omitted deliberately: bigserial assigns it.
_JOB_EVENTS_COLUMNS: tuple[str, ...] = ("job_id", "occurred_at", "kind", "detail")
_JOB_ATTEMPTS_COLUMNS: tuple[str, ...] = (
    "job_id",
    "attempt",
    "started_at",
    "finished_at",
    "outcome",
    "error_class",
    "error_message",
    "error_traceback",
    "duration_ms",
    "worker_id",
    "metadata",
)
_JOBS_ARCHIVE_COLUMNS: tuple[str, ...] = (*COPY_FROM_COLUMNS, "archived_at", "expire_at")
_RATE_LIMIT_COLUMNS: tuple[str, ...] = ("bucket_name", "kind", "state", "updated_at")
_RESERVATION_COLUMNS: tuple[str, ...] = (
    "bucket_name",
    "slot_index",
    "job_id",
    "held_by_worker_id",
    "acquired_at",
    "lease_expires_at",
)

# asyncpg's binary COPY encodes jsonb from str - dict values must be
# serialized (dumps_str) before they go into a record.
_JSONB_COLUMNS: dict[str, frozenset[str]] = {
    "workers": frozenset({"metadata"}),
    "jobs": frozenset({"payload", "progress_state", "result", "metadata"}),
    "job_events": frozenset({"detail"}),
    "job_attempts": frozenset({"metadata"}),
    "jobs_archive": frozenset({"payload", "progress_state", "result", "metadata"}),
    "job_attempts_archive": frozenset({"metadata"}),
    "queues": frozenset(),
    "cron_schedules": frozenset({"metadata"}),
    "rate_limit_buckets": frozenset({"state"}),
    "reservation_slots": frozenset(),
}


async def _live_columns(
    conn: asyncpg.Connection, schema: str, tables: list[str]
) -> dict[str, set[str]]:
    """Live columns for every seeded table, in one catalog round trip."""
    rows = await conn.fetch(
        """
        SELECT table_name, column_name FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = ANY($2::text[])
        """,
        schema,
        tables,
    )
    live: dict[str, set[str]] = {table: set() for table in tables}
    for r in rows:
        live[str(r["table_name"])].add(str(r["column_name"]))
    return live


async def _seed_slice(
    conn: asyncpg.Connection, schema: str, *, slice_id: int, counts: dict[str, int]
) -> None:
    """Bulk-load one generated slice into the CURRENT schema shape.

    The runtime column intersection (live ``information_schema.columns`` ∩
    canonical superset) is deliberate: when a future migration adds a
    column, the seeder adapts and keeps loading; when a future migration
    adds a not NULL-without-default column the seeder FAILS - and that
    failure is the CI alarm, because the harness's job is precisely to
    surface migrations that cannot run against a populated database.

    ``counts`` accumulates expected per-table row totals across slices so
    the caller can assert nothing was silently lost or duplicated.
    """
    seed = _generate_slice(slice_id, now=datetime.now(UTC))
    # actor_config goes through the library's own seeder (ON CONFLICT DO
    # NOTHING makes it idempotent across slices).
    await seed_actors(conn, schema)
    counts["actor_config"] = len(DEFAULT_ACTORS)

    plan: list[tuple[str, tuple[str, ...], list[dict[str, object]]]] = [
        ("workers", _WORKERS_COLUMNS, seed.workers),
        ("jobs", COPY_FROM_COLUMNS, seed.jobs),
        ("job_events", _JOB_EVENTS_COLUMNS, seed.job_events),
        ("job_attempts", _JOB_ATTEMPTS_COLUMNS, seed.job_attempts),
        ("jobs_archive", _JOBS_ARCHIVE_COLUMNS, seed.jobs_archive),
        ("job_attempts_archive", _JOB_ATTEMPTS_COLUMNS, seed.job_attempts_archive),
        ("queues", _QUEUES_COLUMNS, seed.queues),
        ("cron_schedules", _CRON_COLUMNS, seed.cron_schedules),
        ("rate_limit_buckets", _RATE_LIMIT_COLUMNS, seed.rate_limit_buckets),
        ("reservation_slots", _RESERVATION_COLUMNS, seed.reservation_slots),
    ]
    live_columns = await _live_columns(conn, schema, [table for table, _, _ in plan])
    for table, superset, rows in plan:
        columns = [c for c in superset if c in live_columns[table]]
        jsonb = _JSONB_COLUMNS[table]
        records = [
            tuple(
                dumps_str(row[c]) if c in jsonb and row.get(c) is not None else row.get(c)
                for c in columns
            )
            for row in rows
        ]
        # The tr_notify_job_insert trigger fires pg_notify per COPY'd
        # pending row; with no listener Postgres discards them - harmless.
        await conn.copy_records_to_table(
            table, records=records, columns=columns, schema_name=schema
        )
        counts[table] = counts.get(table, 0) + len(records)


# ── Catalog helpers (same shapes as tests/test_migrate_no_transaction.py) ──


async def _drop_schema(conn: asyncpg.Connection, schema: str) -> None:
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def _index_validity(conn: asyncpg.Connection, schema: str, index: str) -> bool | None:
    """``pg_index.indisvalid`` for ``index`` in ``schema``; None if absent."""
    return await conn.fetchval(
        """
        SELECT i.indisvalid
        FROM pg_class c
        JOIN pg_index i ON i.indexrelid = c.oid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
        """,
        schema,
        index,
    )


async def _ledger_transactions(conn: asyncpg.Connection, schema: str) -> dict[str, bool]:
    rows = await conn.fetch(f'SELECT version, use_transaction FROM "{schema}".schema_migrations')
    return {r["version"]: r["use_transaction"] for r in rows}


async def _assert_table_counts(
    conn: asyncpg.Connection, schema: str, counts: dict[str, int]
) -> None:
    for table, expected in sorted(counts.items()):
        actual = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
        assert actual == expected, (
            f"{table}: expected {expected} cumulative rows after seeding, found {actual}"
        )


# ── Migration-specific checks ─────────────────────────────────────────────
# Generic per-step invariants (runner order, no invalid indexes, ledger
# use_transaction) apply to every discovered key - unknown keys get only
# those, so future migrations (including future cic index rebuilds)
# automatically join this harness the day they land. Entries below are for
# migrations whose populated-DB effect deserves a sharper assertion.

_MigrationCheck = Callable[[asyncpg.Connection, str], Awaitable[None]]


async def _noop_check(conn: asyncpg.Connection, schema: str) -> None:
    pass


async def _check_idempotency_scope_post(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.03_01:post``: the legacy global-unique index is GONE
    and the composite scope-key index is VALID - with seeded idempotency
    keys present in the table while the swap happened."""
    assert await _index_validity(conn, schema, "jobs_idempotency_key_uniq") is None, (
        "01.00.03_01:post must drop the legacy single-column idempotency index"
    )
    assert await _index_validity(conn, schema, "jobs_idempotency_scope_key_uniq") is True, (
        "the composite (idempotency_scope, idempotency_key) index must be VALID"
    )


async def _check_keyed_row_fleet_reclaim_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.10_02:pre``: both keyed-row tables carry the
    fleet-reclaim marking columns and their window partial indexes are
    VALID, and every PRE-EXISTING row reads keyed=false - the migration
    must never mark a live fleet's rows fleet-reclaimable on arrival
    (a static bucket's rows deleted by the new leader sweep would leave
    a permanently denying limiter)."""
    for table in ("reservation_slots", "rate_limit_buckets"):
        marked = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}" WHERE keyed')
        assert marked == 0, (
            f"{table}: pre-existing rows must read keyed=false after "
            "01.00.10_02:pre - the migration adds the mark for FUTURE "
            "keyed materialisations only, never for rows already in the "
            "fleet (whose lifecycle origin the migration cannot know)"
        )
    assert await _index_validity(conn, schema, "reservation_slots_keyed_last_used_idx") is True, (
        "the reservation_slots keyed window index must be VALID"
    )
    assert await _index_validity(conn, schema, "rate_limit_buckets_keyed_last_used_idx") is True, (
        "the rate_limit_buckets keyed window index must be VALID"
    )


async def _check_reservation_slots_draining_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.50_01:pre``: every PRE-EXISTING reservation slot reads
    draining=false — the ADD COLUMN with a constant default must be
    metadata-only, marking nothing draining on arrival (a populated
    deployment's live slots are owned by their caps; marking them draining
    would strand every held slot's release on the delete-on-drain path).
    """
    total = await conn.fetchval(f'SELECT count(*) FROM "{schema}".reservation_slots')
    assert total > 0, "precondition: earlier slices must have seeded reservation slots"
    draining = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".reservation_slots WHERE draining'
    )
    assert draining == 0, (
        "reservation_slots: pre-existing rows must read draining=false after "
        "01.00.50_01:pre - the metadata-only ADD COLUMN marks no existing "
        f"slot; {draining}/{total} rows arrived marked"
    )


async def _check_actor_defaults_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.58_01:pre``: every PRE-EXISTING actor_config row reads
    NULL for both new columns, and the tag-shape constraint is present and
    validated.

    NULL is the unsynced state the readers distinguish from an authoritative
    ``0`` or empty tag list, so stamping a concrete default into rows whose
    actor declarations the migration never saw would make every one of them
    look authoritative.
    """
    total = await conn.fetchval(f'SELECT count(*) FROM "{schema}".actor_config')
    assert total > 0, "precondition: earlier slices must have seeded actor_config rows"
    unsynced = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config '
        "WHERE default_priority IS NULL AND actor_tags IS NULL"
    )
    assert unsynced == total, (
        "actor_config: pre-existing rows must read default_priority IS NULL and "
        "actor_tags IS NULL after 01.00.58_01:pre - NULL is the unsynced state, "
        f"distinct from an authoritative 0 or empty tag list; {total - unsynced}/"
        f"{total} rows arrived synced"
    )
    validated = await conn.fetchval(
        "SELECT c.convalidated FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = 'actor_config' "
        "AND c.conname = 'actor_config_actor_tags_1d_no_nulls'",
        schema,
    )
    assert validated is True, (
        "actor_config_actor_tags_1d_no_nulls must exist and be validated: an "
        "unvalidated constraint only guards new writes, leaving every existing "
        "row's shape unproven"
    )


_MIGRATION_SPECIFIC_CHECKS: dict[str, _MigrationCheck] = {
    "01.00.03_01:post": _check_idempotency_scope_post,
    "01.00.10_02:pre": _check_keyed_row_fleet_reclaim_pre,
    "01.00.50_01:pre": _check_reservation_slots_draining_pre,
    "01.00.58_01:pre": _check_actor_defaults_pre,
}


# ── Tier 1: generator contract (no PG) ────────────────────────────────────


def test_seed_data_is_deterministic() -> None:
    """Pure generator contract (no PG).

    The seeder must be fully deterministic (fixed ``now`` in, identical
    rows out) so failures reproduce byte-for-byte, and its output must
    respect the invariants of the EARLIEST schema version it seeds: the
    legacy single-column ``jobs_idempotency_key_uniq`` index enforces
    GLOBAL key uniqueness until ``01.00.03_01:post`` drops it, and
    ``jobs_singleton_uniq`` forbids singleton metadata on active rows.
    """
    fixed_now = datetime(2026, 3, 1, tzinfo=UTC)

    first = _generate_slice(0, now=fixed_now)
    second = _generate_slice(0, now=fixed_now)
    assert [r["id"] for r in first.jobs] == [r["id"] for r in second.jobs]
    assert [r["idempotency_key"] for r in first.jobs] == [r["idempotency_key"] for r in second.jobs]
    assert first == second

    # Idempotency keys must be globally unique across slices - the old
    # single-column unique index spans every seeded generation until the
    # :post migration drops it.
    keys = [
        row["idempotency_key"]
        for slice_id in range(8)
        for row in _generate_slice(slice_id, now=fixed_now).jobs
        if row["idempotency_key"] is not None
    ]
    assert len(keys) > 0
    assert len(keys) == len(set(keys)), "idempotency keys must be globally unique"

    # Status counts match the declared distribution exactly.
    counts = Counter(str(row["status"]) for row in first.jobs)
    assert counts == {status: SEED_JOBS * weight // 100 for status, weight in _STATUS_MIX}

    # jobs_singleton_uniq forbids active-status rows carrying singleton
    # metadata - the seeder must never produce one.
    for row in first.jobs:
        if str(row["status"]) in _ACTIVE_STATUSES:
            metadata = row["metadata"]
            assert isinstance(metadata, dict)
            assert not metadata.get("singleton"), (
                f"active-status job {row['id']} must not carry singleton metadata"
            )


def test_stepwise_seed_volume_stays_within_budget() -> None:
    """Cumulative volume seeded across every discovered migration stays within
    the stepwise harness's population envelope.

    The stepwise integration test seeds one slice after every migration in
    ``migrate_mod.discover()``. Fixed per-slice row counts scale total seeded
    rows linearly (and per-step ``SELECT count(*)`` scans quadratically) with
    the migration count, pushing the test past the 300s CI timeout as
    migrations accumulate. The harness must keep hot partial indexes genuinely
    populated while bounding cumulative volume across the full chain.
    """
    fixed_now = datetime(2026, 3, 1, tzinfo=UTC)
    migration_count = len(migrate_mod.discover())
    sample = _generate_slice(0, now=fixed_now)

    jobs_per_slice = len(sample.jobs)
    assert jobs_per_slice >= 100 and jobs_per_slice % 100 == 0, (
        f"each slice must cover at least one full 100-slot status wheel, got {jobs_per_slice}"
    )
    assert len(sample.job_events) >= jobs_per_slice, (
        "each slice must seed at least one job_events row per job"
    )
    assert len(sample.job_attempts) > 0, "each slice must seed job_attempts rows"
    assert len(sample.jobs_archive) > 0, "each slice must seed jobs_archive rows"

    active_per_slice = sum(1 for row in sample.jobs if str(row["status"]) in _ACTIVE_STATUSES)
    total_jobs = jobs_per_slice * migration_count
    total_active_jobs = active_per_slice * migration_count
    total_rows = (
        jobs_per_slice
        + len(sample.job_events)
        + len(sample.job_attempts)
        + len(sample.jobs_archive)
        + len(sample.job_attempts_archive)
    ) * migration_count

    assert 5_000 <= total_active_jobs <= 20_000, (
        f"stepwise run across {migration_count} migrations seeds {total_active_jobs:,} "
        f"active-status jobs ({total_jobs:,} total jobs); expected 5,000..20,000 active "
        "rows so hot partial indexes are exercised without blowing the runtime budget"
    )
    assert total_rows <= 300_000, (
        f"stepwise run across {migration_count} migrations seeds {total_rows:,} cumulative "
        "rows across jobs/events/attempts/archive; expected <= 300,000 rows to stay within "
        "the module runtime budget"
    )


# ── Tier 2: stepwise apply onto populated data ────────────────────────────


def test_bundled_migrations_apply_stepwise_onto_populated_database(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Apply every bundled migration one step at a time onto populated data.

    Each iteration: apply exactly one migration → generic invariants →
    migration-specific checks → seed the next slice → assert cumulative
    counts. After the loop: data round-trips, index spot-checks, a
    functional smoke through the real backend API, and the end-user CLI
    contract. CliRunner runs in-process, so the monkeypatched env vars
    apply to the real CLI; it is synchronous, so this test drives async
    phases through asyncio.run and must itself stay sync (asyncpg
    connections are bound to the loop that created them - one asyncio.run
    per phase, like conftest's _pg_admin and tests/test_migrate_no_transaction.py).
    """
    schema = f"mig_pop_{new_base62()}".lower()

    async def _stepwise() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
            counts: dict[str, int] = {}
            for slice_id, migration in enumerate(migrate_mod.discover()):
                applied = await migrate_mod.apply_pending(conn, schema=schema, max_steps=1)
                assert [m.key for m in applied] == [migration.key], (
                    f"step {slice_id}: expected exactly {migration.key!r} to apply, got "
                    f"{[m.key for m in applied]} - runner order drifted or the "
                    "migration failed against a populated database"
                )
                assert await migrate_mod.list_invalid_indexes(conn, schema) == [], (
                    f"{migration.key} left INVALID indexes behind on populated data"
                )
                ledger = await _ledger_transactions(conn, schema)
                assert ledger[migration.key] is migration.use_transaction, (
                    f"ledger use_transaction mismatch for {migration.key}"
                )
                await _MIGRATION_SPECIFIC_CHECKS.get(migration.key, _noop_check)(conn, schema)
                # A migration may ALTER COLUMN TYPE (01.00.20_03 widens
                # jobs.progress_seq to bigint). asyncpg caches type
                # introspection per connection, so without a reload the next
                # copy_records_to_table encodes against the stale type and the
                # server answers "insufficient data left in message".
                await conn.reload_schema_state()
                await _seed_slice(conn, schema, slice_id=slice_id, counts=counts)
                await _assert_table_counts(conn, schema, counts)
            # Bulk COPY across every migration slice leaves pg_statistic stale
            # (or empty) before the real-API smoke runs; refresh planner stats
            # on the dispatch-path tables just as operators do after bulk loads.
            for table in (
                "jobs",
                "queues",
                "actor_config",
                "reservation_slots",
                "rate_limit_buckets",
            ):
                await conn.execute(f'ANALYZE "{schema}"."{table}"')
        finally:
            await conn.close()

    async def _round_trips_and_index_spot_checks() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            # Payload/tags/result round-trip on deterministic sample ids:
            # i=1 (small payload, no key), i=10 (~2KB payload, keyed).
            small = await conn.fetchrow(
                f'SELECT payload, tags, result, status, idempotency_key FROM "{schema}".jobs WHERE id = $1',
                _uuid5("job:0:1"),
            )
            assert small is not None
            assert loads(small["payload"]) == _payload(1)
            assert list(small["tags"]) == _tags(0, 1)
            assert loads(small["result"]) == _result(1)
            assert small["status"] == "succeeded"
            assert small["idempotency_key"] is None

            large = await conn.fetchrow(
                f'SELECT payload, idempotency_key FROM "{schema}".jobs WHERE id = $1',
                _uuid5("job:0:10"),
            )
            assert large is not None
            assert loads(large["payload"]) == _payload(10), "the ~2KB payload must survive intact"
            assert large["idempotency_key"] == "idem-00010"

            running = await conn.fetchrow(
                f'SELECT status, locked_by_worker, lock_expires_at FROM "{schema}".jobs WHERE id = $1',
                _uuid5("job:0:95"),
            )
            assert running is not None
            assert running["status"] == "running"
            assert running["locked_by_worker"] == _uuid5("worker:0")
            assert running["lock_expires_at"] > datetime.now(UTC)

            archived = await conn.fetchrow(
                f'SELECT status, result FROM "{schema}".jobs_archive WHERE id = $1',
                _uuid5("arc:0:0"),
            )
            assert archived is not None
            assert archived["status"] == "succeeded"
            assert loads(archived["result"]) == _result(0)

            # Index spot-checks: the hot dispatch index is valid, and the
            # lock_expired reclaim partial index (built by 01.00.02_01 over
            # seeded events) exists.
            assert await _index_validity(conn, schema, "jobs_dispatch_idx") is True
            assert await _index_validity(conn, schema, "job_events_reclaim_idx") is True
        finally:
            await conn.close()

    async def _real_api_smoke() -> None:
        """End-state functional smoke through the REAL public API.

        The real API is used only here, against the final schema: the
        current enqueue SQL inserts ``idempotency_scope``, which raises
        UndefinedColumnError against pre-``01.00.03_01:pre`` schemas, and
        ``job_events`` has no public append API at all - intermediate
        schemas are therefore seeded raw (schema-shaped), never via enqueue.
        """
        settings = WorkerSettings.load_from_dict(
            make_integration_settings_dict(
                pg_dsn,
                dispatcher_command_timeout="15.0",
                watchdog_stale_floor="20.0",
            )
        )
        settings.schema_name = schema
        stack = AsyncExitStack()
        deps = await stack.enter_async_context(open_worker_deps(settings))
        try:
            backend = PostgresBackend(
                deps,
                clock=SystemClock(),
                cancellation_grace_period=timedelta(
                    seconds=deps.settings.cancellation_grace_period
                ),
                cleanup_grace_period=timedelta(seconds=deps.settings.cleanup_grace_period),
            )
            key = f"smoke-{schema}"
            row = await backend.enqueue(
                make_enqueue_args(actor="test_actor", idempotency_key=key, priority=10)
            )
            assert row.status == "pending"  # type: ignore[comparison-overlap] # Why: JobStatus is Literal[...]; pyright narrows too conservatively across frozen dataclass fields (same as tests/test_dispatch_pg.py).

            duplicate = await backend.enqueue(
                make_enqueue_args(
                    actor="test_actor", idempotency_key=key, payload={"v": 2}, priority=10
                )
            )
            assert duplicate.id == row.id, "same key + same scope must dedupe"

            scoped = await backend.enqueue(
                make_enqueue_args(
                    actor="test_actor", idempotency_key=key, idempotency_scope="smoke-b"
                )
            )
            assert scoped.id != row.id, (
                "the SAME key under a SECOND scope must insert a second row - only legal "
                "after 01.00.03_01:post dropped the legacy global-unique index; the "
                "sharpest end-to-end proof the deploy sequence landed on populated data"
            )

            # priority=10 outranks every seeded row (priorities 0..2), so
            # limit=1 leases exactly our row.
            worker_id = new_uuid()
            dispatched = await backend.dispatch_batch(
                worker_id=worker_id,
                queues=["default"],
                limit=1,
                lock_lease=timedelta(seconds=30),
            )
            assert len(dispatched) == 1
            assert dispatched[0].id == row.id
            assert dispatched[0].status == "running"  # type: ignore[comparison-overlap] # Why: see enqueue assertion above.
            assert dispatched[0].locked_by_worker == worker_id
        finally:
            await stack.aclose()

    async def _cleanup() -> None:
        conn = await asyncpg.connect(pg_dsn)
        try:
            await _drop_schema(conn, schema)
        finally:
            await conn.close()

    try:
        asyncio.run(_stepwise())
        asyncio.run(_round_trips_and_index_spot_checks())
        asyncio.run(_real_api_smoke())

        # End-user contract: re-running `migrate up` on a fully-migrated,
        # populated database is a safe no-op (same CliRunner/env pattern as
        # tests/test_migrate_no_transaction.py).
        monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
        monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
        result = CliRunner().invoke(app, ["migrate", "up"])
        assert result.exit_code == 0
        assert "no pending migrations" in plain_cli_output(result.output)
    finally:
        asyncio.run(_cleanup())


# ── Targeted backfill pins ──────────────────────────────────────────────────


async def test_assignment_routed_backfill_marks_exactly_the_repend_population(
    pg_dsn: str,
) -> None:
    """The marker round's backfill (its own migration since the lock-scope
    split, 01.00.12_07) paints exactly the rows the old started_at-proxy
    arm was serving: nothing more, nothing less.

    The proxy probed ``pending`` rows with ``started_at IS not NULL``, and a
    re-pended row still sleeping off a deferral (``scheduled`` with
    ``started_at`` set - a snooze, a retry-after, or a reclaim with budget
    left) joined that probe the moment the promotion sweep flipped it to
    pending. Both halves of that population must read
    ``assignment_routed = true`` after the upgrade or they route by their
    stale queue label and strand on a retired source queue; the promotion
    sweep itself writes no marker (it re-dates a row, it does not learn its
    origin), so the backfill is the only place the sleeping half can get
    the flag. Producer-placed rows - including future-dated scheduled
    enqueues - always have ``started_at IS NULL`` and must stay false, as
    must rows the arm can never visit (running, terminal).
    """
    schema = f"mig_bf_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    now = datetime.now(UTC)
    seeded: dict[str, tuple[str, bool]] = {
        # name: (status, expected assignment_routed after the upgrade)
        "pending_producer": ("pending", False),
        "pending_repended": ("pending", True),
        "scheduled_repended": ("scheduled", True),
        "scheduled_producer": ("scheduled", False),
        "running_inflight": ("running", False),
        "terminal_succeeded": ("succeeded", False),
    }
    ids = {name: new_uuid() for name in seeded}
    try:
        await _drop_schema(conn, schema)
        # The pre-upgrade world: every migration up to the last one before
        # the marker round: the release that still routed re-pends by the
        # started_at proxy (the marker column, its backfill, and the
        # probe indexes are 01.00.12_05/07/08/09, so 01.00.12_04 is the
        # last pre-marker schema).
        await migrate_mod.apply_pending(conn, schema=schema, target="01.00.12_04")
        for name, (status, _expected) in seeded.items():
            claimed = name in (
                "pending_repended",
                "scheduled_repended",
                "running_inflight",
                "terminal_succeeded",
            )
            await conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, max_attempts, retry_kind, status, "
                " scheduled_at, started_at, finished_at, locked_by_worker, lock_expires_at) "
                "VALUES ($1, 'backfill_actor', 'default', '{}'::jsonb, 3, 'transient', "
                f'        $2::"{schema}".job_status, $3, $4, $5, $6, $7)',
                ids[name],
                status,
                now + timedelta(hours=1) if status == "scheduled" else now - timedelta(hours=1),
                (now - timedelta(minutes=30)) if claimed else None,
                now - timedelta(minutes=20) if status == "succeeded" else None,
                new_uuid() if status == "running" else None,
                now + timedelta(hours=1) if status == "running" else None,
            )

        applied = await migrate_mod.apply_pending(conn, schema=schema)

        assert "01.00.12_05:pre" in [m.key for m in applied], (
            f"the marker-columns migration must apply over the pre-upgrade data; applied {[m.key for m in applied]}"
        )
        assert "01.00.12_07:pre" in [m.key for m in applied], (
            f"the marker-backfill migration must apply over the pre-upgrade data; applied {[m.key for m in applied]}"
        )
        for name, (status, expected) in seeded.items():
            actual = await conn.fetchval(
                f'SELECT assignment_routed FROM "{schema}".jobs WHERE id = $1', ids[name]
            )
            assert actual is expected, (
                f"{name} (status={status}): assignment_routed must be {expected} after the "
                f"backfill, found {actual} - the backfill's population is exactly "
                "dispatchable-or-promotable rows claimed at least once"
            )
    finally:
        await _drop_schema(conn, schema)
        await conn.close()

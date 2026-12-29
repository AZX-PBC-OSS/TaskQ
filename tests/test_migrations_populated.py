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
  which ``jobs_singleton_uniq`` would reject),
  ``test_stepwise_seed_volume_stays_within_budget`` (pins full event,
  attempt, and archive slice coverage plus the live cumulative inserted-row
  and count-scan work envelope), and
  ``test_stepwise_envelope_and_population_across_future_migration_counts``
  (verifies slice coverage down to the 100-job floor, pre-floor and
  post-floor work scaling, and standing-alarm thresholds).
* ``test_bundled_migrations_apply_stepwise_onto_populated_database`` - the
  integration harness: stepwise apply + per-step invariants + per-step
  seeding, then a final integrity pass and a functional smoke through the
  REAL backend API, ending with the end-user CLI contract (``migrate up``
  on a fully-migrated populated DB is a safe no-op).

Runtime budget: the module must stay under ~45s (CI runs ``pytest -n 2``).
Per-slice seed volumes are derived from one cumulative jobs budget divided
by the discovered migration count (floored at 100, in 100-job wheel steps;
see the volume knobs below). That bounds total inserted rows until the
100-job floor binds, while repeated per-step work (especially
``SELECT count(*)`` across all accumulated rows after each slice, plus DDL
applies and schema reloads) still grows linearly with migration count before
the floor and quadratically once the floor binds. To spend less time, lower
``_STEPWISE_RUN_JOBS_BUDGET`` down to the smallest budget that keeps total
active jobs at or above ``_MIN_ACTIVE_JOBS``; once migration growth outpaces
what the 100-job floor can absorb, the cumulative count-scan guard fails
well before runtime approaches the 300s CI timeout.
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
# Derived from one cumulative jobs budget rather than fixed per-slice counts:
# the harness seeds one slice after every discovered migration, so fixed
# per-slice sizes scale total inserted rows linearly and per-step count(*)
# scans quadratically with migration count N (the growth that pushed this
# module from ~45s at 6 migrations to a 300s CI timeout at 118).
#
# Actual scaling law with N discovered migrations:
# - Before the 100-job floor binds (N <= 240 at budget 48,000), dividing the
#   budget by N and rounding down to 100-job wheel multiples holds total
#   inserted rows roughly bounded (between ~half and full budget across
#   100-job rounding steps), while cumulative per-step count(*) scan visits
#   still grow linearly (~0.5 * total_inserted_rows * (N + 1)), alongside
#   per-step DDL applies, schema reloads, and query round trips.
# - Once the 100-job floor binds (N >= 241), total inserted rows grow
#   linearly with N and cumulative count(*) scan visits grow quadratically
#   (per_slice_rows * N * (N + 1) / 2 + constant_rows * N).
#
# SEED_JOBS stays a multiple of 100 with a floor of 100 so the 100-slot
# status wheel yields its declared distribution exactly and running-slot /
# spot-check wheel positions keep their rows. Across the full chain at the
# current migration count, ~12k active-status rows accumulate across the
# disjoint hot partial indexes (pending dispatch, scheduled wake, running
# lock) by the final step.
#
# Envelope bounds enforced by test_stepwise_seed_volume_stays_within_budget:
# - _MIN_ACTIVE_JOBS = 5_000: keeps >= 20,000 total jobs (25% active), about
#   half the original ~10k active-row target, so hot partial indexes stay
#   populated even right after a 100-job rounding cliff (6,025 active rows
#   at N=241). Lowering _STEPWISE_RUN_JOBS_BUDGET is valid down to the
#   smallest budget that clears this floor (at N=118, SEED_JOBS >= 200,
#   budget >= 23,600).
# - _MAX_TOTAL_INSERTED_ROWS = 200_000: ~1.2x the ~168k rows produced by a
#   48,000-job budget (3.5 rows/job across jobs/events/attempts/archive plus
#   small-table rows), catching accidental budget or per-job fan-out jumps.
# - _MAX_CUMULATIVE_COUNT_SCAN_ROWS = 25_000_000: ~2.5x the ~9.9M count(*)
#   row visits at N=118 (~14% of the ~175.6M scan load that hit the 300s CI
#   timeout). Allows the full pre-floor range through N=240 (~20.6M visits)
#   and trips at N=373 once post-floor quadratic growth accumulates, firing
#   well before runtime can approach the 300s CI timeout.

_MIGRATION_COUNT = len(migrate_mod.discover())
_STEPWISE_RUN_JOBS_BUDGET = 48_000
_MIN_ACTIVE_JOBS = 5_000
_MAX_TOTAL_INSERTED_ROWS = 200_000
_MAX_CUMULATIVE_COUNT_SCAN_ROWS = 25_000_000


def _derive_slice_jobs(
    migration_count: int, *, jobs_budget: int = _STEPWISE_RUN_JOBS_BUDGET
) -> int:
    """Derive per-slice job count: multiple of 100, floored at one full wheel."""
    if migration_count <= 0:
        raise ValueError(f"migration_count must be positive, got {migration_count}")
    return max(100, jobs_budget // migration_count // 100 * 100)


SEED_JOBS = _derive_slice_jobs(_MIGRATION_COUNT)
# Slice shape below the jobs knob: attempts sample every fourth job across the
# full 100-slot wheel (stride 4, offset 2) so all eight job statuses and all
# three active-retry statuses receive attempts even at the 100-job floor;
# archive rows are one eighth of the slice.
_ATTEMPT_STRIDE = 4
_ATTEMPT_OFFSET = 2
_ARCHIVE_DIVISOR = 8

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


def _generate_slice(slice_id: int, *, now: datetime, seed_jobs: int = SEED_JOBS) -> _SliceSeed:
    """Deterministically generate one slice of seed rows.

    Pure: same ``(slice_id, now, seed_jobs)`` in, identical rows out. No
    unseeded RNG anywhere - ids are uuid5 over a fixed namespace, keys are
    counter-based, timestamps spread over the trailing ``_SPREAD_DAYS`` days
    relative to ``now``.
    """
    if seed_jobs < 100 or seed_jobs % 100 != 0:
        raise ValueError(f"seed_jobs must be a positive multiple of 100, got {seed_jobs}")
    archive_rows = seed_jobs // _ARCHIVE_DIVISOR
    worker_id = _uuid5(f"worker:{slice_id}")
    base = now - timedelta(days=_SPREAD_DAYS)

    jobs: list[dict[str, object]] = []
    events: list[dict[str, object]] = []
    attempts: list[dict[str, object]] = []
    job_step = timedelta(seconds=_SPREAD_DAYS * 86_400 / seed_jobs)
    for i in range(seed_jobs):
        status = _STATUS_WHEEL[i % 100]
        created_at = base + job_step * i
        # Counter-based keys are globally unique across slices: the legacy
        # single-column jobs_idempotency_key_uniq index enforces global
        # uniqueness until 01.00.03_01:post drops it.
        key = f"idem-{slice_id * seed_jobs + i:05d}" if i % 5 == 0 else None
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

        # Stride across the full 100-slot wheel instead of taking a prefix so
        # every slice (down to the 100-job floor) gives retried active jobs an
        # earlier failed attempt and covers all four outcomes plus error fields.
        if i % _ATTEMPT_STRIDE == _ATTEMPT_OFFSET:
            outcome = _ATTEMPT_OUTCOME.get(status, "failed")
            if outcome == "failed":
                attempt_error_class: str | None = "SeedError"
                attempt_error_message: str | None = f"boom {i}"
            elif outcome == "crashed":
                attempt_error_class = "WorkerCrashed"
                attempt_error_message = "worker died mid-flight"
            else:
                attempt_error_class = None
                attempt_error_message = None
            attempts.append(
                {
                    "job_id": job["id"],
                    "attempt": 1,
                    "started_at": created_at + timedelta(minutes=1),
                    "finished_at": created_at + timedelta(minutes=2),
                    "outcome": outcome,
                    "error_class": attempt_error_class,
                    "error_message": attempt_error_message,
                    "error_traceback": None,
                    "duration_ms": 60_000,
                    "worker_id": worker_id,
                    "metadata": {},
                }
            )

    archive: list[dict[str, object]] = []
    archive_attempts: list[dict[str, object]] = []
    archive_step = timedelta(seconds=_SPREAD_DAYS * 86_400 / archive_rows)
    for i in range(archive_rows):
        # jobs_archive mirrors jobs (and is ALTERed by 01.00.03_01:pre too),
        # so it is seeded through the same canonical row builder.
        status = _TERMINAL_ORDER[i % len(_TERMINAL_ORDER)]
        key = f"idem-arc-{slice_id * archive_rows + i:05d}" if i % 5 == 0 else None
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
    # overlap_policy (01.00.59_01) is deliberately omitted so every seeded
    # slice after the migration models an old writer omitting the column and
    # exercises the catalog default ('allow').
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


async def _check_cron_overlap_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.59_01:pre``: every PRE-EXISTING cron_schedules row reads
    ``overlap_policy='allow'`` and the allow/skip CHECK is validated."""
    total = await conn.fetchval(f'SELECT count(*) FROM "{schema}".cron_schedules')
    assert total > 0, "precondition: earlier slices must have seeded cron_schedules rows"
    non_default = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".cron_schedules '
        "WHERE overlap_policy IS DISTINCT FROM 'allow'"
    )
    assert non_default == 0, (
        "cron_schedules: pre-existing rows must read overlap_policy='allow' after "
        f"01.00.59_01:pre - {non_default}/{total} rows did not default to allow"
    )
    validated = await conn.fetchval(
        "SELECT c.convalidated FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = 'cron_schedules' "
        "AND c.conname = 'cron_schedules_overlap_policy_check'",
        schema,
    )
    assert validated is True, "cron_schedules_overlap_policy_check must exist and be validated"


async def _check_jobs_active_cron_schedule_index_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.59_02:pre``: the active cron-schedule partial expression
    index exists and is VALID on the populated table."""
    assert await _index_validity(conn, schema, "jobs_active_cron_schedule_idx") is True, (
        "jobs_active_cron_schedule_idx must exist and be VALID after 01.00.59_02:pre"
    )


async def _check_jobs_archive_batch_id_index_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.60_01:pre``: the archived batch-member partial expression
    index exists and is VALID on the populated archive."""
    assert await _index_validity(conn, schema, "jobs_archive_batch_id_idx") is True, (
        "jobs_archive_batch_id_idx must exist and be VALID after 01.00.60_01:pre"
    )


async def _check_queue_override_columns_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.61_01:pre``: every PRE-EXISTING job and archived job reads
    ``queue_override IS NULL`` (no backfill, no default)."""
    for table in ("jobs", "jobs_archive"):
        total = await conn.fetchval(f'SELECT count(*) FROM "{schema}"."{table}"')
        assert total > 0, f"precondition: earlier slices must have seeded {table} rows"
        non_null = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}"."{table}" WHERE queue_override IS NOT NULL'
        )
        assert non_null == 0, (
            f"{table}: pre-existing rows must read queue_override IS NULL after "
            f"01.00.61_01:pre - {non_null}/{total} rows were backfilled"
        )


async def _check_queues_retiring_at_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.61_02:pre``: every PRE-EXISTING queue row reads
    ``retiring_at IS NULL``."""
    total = await conn.fetchval(f'SELECT count(*) FROM "{schema}".queues')
    assert total > 0, "precondition: earlier slices must have seeded queues rows"
    non_null = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".queues WHERE retiring_at IS NOT NULL'
    )
    assert non_null == 0, (
        f"queues: pre-existing rows must read retiring_at IS NULL after "
        f"01.00.61_02:pre - {non_null}/{total} rows arrived retiring"
    )


async def _check_queue_retiring_trigger_pre(conn: asyncpg.Connection, schema: str) -> None:
    """After ``01.00.61_03:pre``: the jobs placement fence trigger exists."""
    trigger = await conn.fetchval(
        """
        SELECT tg.tgname
        FROM pg_catalog.pg_trigger tg
        JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = 'jobs'
          AND tg.tgname = 'jobs_queue_not_retiring'
          AND NOT tg.tgisinternal
        """,
        schema,
    )
    assert trigger == "jobs_queue_not_retiring", (
        "01.00.61_03:pre must install the jobs_queue_not_retiring trigger on jobs"
    )


_MIGRATION_SPECIFIC_CHECKS: dict[str, _MigrationCheck] = {
    "01.00.03_01:post": _check_idempotency_scope_post,
    "01.00.10_02:pre": _check_keyed_row_fleet_reclaim_pre,
    "01.00.50_01:pre": _check_reservation_slots_draining_pre,
    "01.00.58_01:pre": _check_actor_defaults_pre,
    "01.00.59_01:pre": _check_cron_overlap_pre,
    "01.00.59_02:pre": _check_jobs_active_cron_schedule_index_pre,
    "01.00.60_01:pre": _check_jobs_archive_batch_id_index_pre,
    "01.00.61_01:pre": _check_queue_override_columns_pre,
    "01.00.61_02:pre": _check_queues_retiring_at_pre,
    "01.00.61_03:pre": _check_queue_retiring_trigger_pre,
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


@dataclass(frozen=True, slots=True)
class _StepwiseWorkEnvelope:
    """Cumulative inserted-row and repeated count-scan work for N migration steps."""

    migration_count: int
    jobs_per_slice: int
    per_slice_rows: int
    total_jobs: int
    total_active_jobs: int
    total_inserted_rows: int
    cumulative_count_scan_rows: int


def _slice_row_count(sample: _SliceSeed) -> int:
    """Total additive rows inserted into all ten per-slice tables."""
    return (
        len(sample.workers)
        + len(sample.jobs)
        + len(sample.job_events)
        + len(sample.job_attempts)
        + len(sample.jobs_archive)
        + len(sample.job_attempts_archive)
        + len(sample.queues)
        + len(sample.cron_schedules)
        + len(sample.rate_limit_buckets)
        + len(sample.reservation_slots)
    )


def _compute_work_envelope(
    migration_count: int,
    *,
    sample: _SliceSeed,
) -> _StepwiseWorkEnvelope:
    """Compute cumulative inserted rows and per-step count(*) scan visits.

    Each migration step inserts ``per_slice_rows`` additive rows across ten
    tables, keeps ``actor_config`` idempotent at ``len(DEFAULT_ACTORS)`` rows,
    and then executes ``SELECT count(*)`` on every table in
    ``_assert_table_counts``. Across ``N`` steps, cumulative row visits are
    ``per_slice_rows * N * (N + 1) // 2 + len(DEFAULT_ACTORS) * N``.
    """
    jobs_per_slice = len(sample.jobs)
    active_per_slice = sum(1 for row in sample.jobs if str(row["status"]) in _ACTIVE_STATUSES)
    per_slice_rows = _slice_row_count(sample)
    constant_rows = len(DEFAULT_ACTORS)
    return _StepwiseWorkEnvelope(
        migration_count=migration_count,
        jobs_per_slice=jobs_per_slice,
        per_slice_rows=per_slice_rows,
        total_jobs=jobs_per_slice * migration_count,
        total_active_jobs=active_per_slice * migration_count,
        total_inserted_rows=per_slice_rows * migration_count + constant_rows,
        cumulative_count_scan_rows=(
            per_slice_rows * migration_count * (migration_count + 1) // 2
            + constant_rows * migration_count
        ),
    )


def _assert_slice_population_contract(sample: _SliceSeed, *, expected_jobs: int) -> None:
    """Verify a generated slice carries the full event, attempt, and archive mix."""
    jobs_per_slice = len(sample.jobs)
    assert jobs_per_slice == expected_jobs
    assert jobs_per_slice >= 100 and jobs_per_slice % 100 == 0, (
        f"each slice must cover at least one full 100-slot status wheel, got {jobs_per_slice}"
    )

    job_status_counts = Counter(str(row["status"]) for row in sample.jobs)
    assert job_status_counts == {
        status: jobs_per_slice * weight // 100 for status, weight in _STATUS_MIX
    }

    # Events: exactly two per job, expected per-kind counts, and lock_expired
    # state_change rows so 01.00.02_01's reclaim partial index is never empty.
    assert len(sample.job_events) == 2 * jobs_per_slice, (
        f"each job must produce exactly two events, got {len(sample.job_events)} "
        f"for {jobs_per_slice} jobs"
    )
    events_per_job = Counter(row["job_id"] for row in sample.job_events)
    assert len(events_per_job) == jobs_per_slice
    assert set(events_per_job.values()) == {2}, "every seeded job must have exactly two events"
    quarter = jobs_per_slice // 4
    event_kind_counts = Counter(str(row["kind"]) for row in sample.job_events)
    assert event_kind_counts == {
        "state_change": jobs_per_slice + quarter,
        "progress": quarter,
        "cancel_request": quarter,
        "heartbeat_miss": quarter,
    }
    lock_expired_events = [
        row
        for row in sample.job_events
        if row["kind"] == "state_change"
        and isinstance(row["detail"], dict)
        and row["detail"].get("reason") == "lock_expired"
    ]
    assert len(lock_expired_events) == quarter, (
        "every slice must seed lock_expired state_change events so "
        "job_events_reclaim_idx indexes real rows"
    )

    # Attempts: one quarter of slice jobs distributed across the full status
    # wheel, giving retried active jobs an earlier failed attempt and covering
    # every attempt outcome plus failed/crashed error payloads.
    assert len(sample.job_attempts) == jobs_per_slice // _ATTEMPT_STRIDE
    jobs_by_id = {row["id"]: row for row in sample.jobs}
    attempted_job_statuses = {
        str(jobs_by_id[row["job_id"]]["status"]) for row in sample.job_attempts
    }
    assert attempted_job_statuses == {status for status, _ in _STATUS_MIX}, (
        f"attempts must span every job status, got {sorted(attempted_job_statuses)}"
    )
    active_retry_attempts = [
        row
        for row in sample.job_attempts
        if str(jobs_by_id[row["job_id"]]["status"]) in _ACTIVE_STATUSES
    ]
    assert {
        str(jobs_by_id[row["job_id"]]["status"]) for row in active_retry_attempts
    } == _ACTIVE_STATUSES, (
        "every active status (pending, scheduled, running) must have retried attempts"
    )
    assert {str(row["outcome"]) for row in active_retry_attempts} == {"failed"}, (
        "retried active jobs must carry an earlier failed attempt"
    )

    expected_outcomes = set(_ATTEMPT_OUTCOME.values())
    assert {str(row["outcome"]) for row in sample.job_attempts} == expected_outcomes
    error_classes: set[str] = set()
    error_messages: set[str] = set()
    for attempt in sample.job_attempts:
        outcome = str(attempt["outcome"])
        if outcome in ("failed", "crashed"):
            assert isinstance(attempt["error_class"], str) and attempt["error_class"]
            assert isinstance(attempt["error_message"], str) and attempt["error_message"]
            error_classes.add(attempt["error_class"])
            error_messages.add(attempt["error_message"])
        else:
            assert attempt["error_class"] is None
            assert attempt["error_message"] is None
    assert error_classes == {"SeedError", "WorkerCrashed"}, (
        f"attempts must cover both failed and crashed error classes, got {sorted(error_classes)}"
    )
    assert len(error_messages) >= 2, (
        "failed and crashed attempts must carry distinct error messages"
    )

    # Archive: one eighth of slice jobs covering all five terminal statuses,
    # paired with archive attempts covering all four outcomes.
    expected_archive = jobs_per_slice // _ARCHIVE_DIVISOR
    assert len(sample.jobs_archive) == expected_archive
    assert len(sample.job_attempts_archive) == expected_archive
    archive_statuses = {str(row["status"]) for row in sample.jobs_archive}
    assert archive_statuses == set(_TERMINAL_ORDER), (
        f"jobs_archive must cover all five terminal statuses, got {sorted(archive_statuses)}"
    )
    archive_attempt_outcomes = {str(row["outcome"]) for row in sample.job_attempts_archive}
    assert archive_attempt_outcomes == expected_outcomes, (
        f"job_attempts_archive must cover all attempt outcomes, got "
        f"{sorted(archive_attempt_outcomes)}"
    )


def test_stepwise_seed_volume_stays_within_budget() -> None:
    """Live slice population and cumulative stepwise work stay within budget.

    The stepwise integration test seeds one slice after every migration in
    ``migrate_mod.discover()`` and runs per-table ``SELECT count(*)`` checks
    after every step. Dividing ``_STEPWISE_RUN_JOBS_BUDGET`` by the migration
    count bounds inserted rows until the 100-job floor binds, while cumulative
    count-scan visits still grow with the migration count (linearly before the
    floor, quadratically once the floor binds). This guard pins both the live
    slice population contract and the cumulative work envelope.
    """
    fixed_now = datetime(2026, 3, 1, tzinfo=UTC)
    migration_count = len(migrate_mod.discover())
    sample = _generate_slice(0, now=fixed_now)

    _assert_slice_population_contract(sample, expected_jobs=SEED_JOBS)
    envelope = _compute_work_envelope(migration_count, sample=sample)

    assert envelope.total_active_jobs >= _MIN_ACTIVE_JOBS, (
        f"stepwise run across {migration_count} migrations seeds "
        f"{envelope.total_active_jobs:,} active-status jobs ({envelope.total_jobs:,} "
        f"total jobs); expected >= {_MIN_ACTIVE_JOBS:,} active rows so hot partial "
        "indexes stay meaningfully exercised"
    )
    assert envelope.total_inserted_rows <= _MAX_TOTAL_INSERTED_ROWS, (
        f"stepwise run across {migration_count} migrations inserts "
        f"{envelope.total_inserted_rows:,} cumulative rows across all seeded tables; "
        f"expected <= {_MAX_TOTAL_INSERTED_ROWS:,} rows to keep bulk COPY and index "
        "build volume within budget"
    )
    assert envelope.cumulative_count_scan_rows <= _MAX_CUMULATIVE_COUNT_SCAN_ROWS, (
        f"stepwise run across {migration_count} migrations scans "
        f"{envelope.cumulative_count_scan_rows:,} cumulative rows across per-step "
        f"count(*) checks; expected <= {_MAX_CUMULATIVE_COUNT_SCAN_ROWS:,} visits "
        "so runtime stays well below the 300s CI timeout"
    )


def test_stepwise_envelope_and_population_across_future_migration_counts() -> None:
    """Derived slice shapes and work bounds hold across current and future N.

    Verifies that every rounding tier (118, 121, 161, 240, and the 100-job
    floor from 241 onward) preserves the full event, attempt, and archive
    population contract, that cumulative count-scan work reflects both
    pre-floor linear growth and post-floor quadratic growth, that the standing
    scan alarm fires at N=373, and that budget tuning honors both the
    active-jobs floor and inserted-row ceiling.
    """
    fixed_now = datetime(2026, 3, 1, tzinfo=UTC)

    expected_tiers = (
        (118, 400),
        (121, 300),
        (161, 200),
        (240, 200),
        (241, 100),
    )
    envelopes: dict[int, _StepwiseWorkEnvelope] = {}
    for migration_count, expected_jobs in expected_tiers:
        derived_jobs = _derive_slice_jobs(migration_count)
        assert derived_jobs == expected_jobs
        sample = _generate_slice(0, now=fixed_now, seed_jobs=derived_jobs)
        _assert_slice_population_contract(sample, expected_jobs=expected_jobs)
        envelope = _compute_work_envelope(migration_count, sample=sample)
        assert envelope.total_active_jobs >= _MIN_ACTIVE_JOBS
        assert envelope.total_inserted_rows <= _MAX_TOTAL_INSERTED_ROWS
        assert envelope.cumulative_count_scan_rows <= _MAX_CUMULATIVE_COUNT_SCAN_ROWS
        envelopes[migration_count] = envelope

    # Pre-floor scaling: total inserted rows stay roughly flat between N=118
    # and N=240, while cumulative count(*) scan visits more than double.
    assert envelopes[240].total_inserted_rows <= _MAX_TOTAL_INSERTED_ROWS
    assert envelopes[240].cumulative_count_scan_rows > 2 * envelopes[118].cumulative_count_scan_rows

    # Post-floor scaling: once the 100-job floor binds at N=241, inserted rows
    # grow linearly and cumulative count(*) scan visits grow quadratically,
    # tripping the standing alarm at N=373 well before the old 300s timeout load.
    floor_sample = _generate_slice(0, now=fixed_now, seed_jobs=100)
    env_372 = _compute_work_envelope(372, sample=floor_sample)
    env_373 = _compute_work_envelope(373, sample=floor_sample)
    assert env_372.total_inserted_rows > envelopes[241].total_inserted_rows
    assert env_372.cumulative_count_scan_rows <= _MAX_CUMULATIVE_COUNT_SCAN_ROWS
    assert env_373.cumulative_count_scan_rows > _MAX_CUMULATIVE_COUNT_SCAN_ROWS

    # Budget tuning alignment at N=118: lowering the budget works down to the
    # active-jobs floor (SEED_JOBS=200 at budget=24,000), while dropping to
    # SEED_JOBS=100 (budget=20,000) breaches _MIN_ACTIVE_JOBS and raising to
    # SEED_JOBS=500 (budget=60,000) breaches _MAX_TOTAL_INSERTED_ROWS.
    low_ok_jobs = _derive_slice_jobs(118, jobs_budget=24_000)
    assert low_ok_jobs == 200
    low_ok_env = _compute_work_envelope(
        118, sample=_generate_slice(0, now=fixed_now, seed_jobs=low_ok_jobs)
    )
    assert low_ok_env.total_active_jobs >= _MIN_ACTIVE_JOBS
    assert low_ok_env.total_inserted_rows <= _MAX_TOTAL_INSERTED_ROWS
    assert low_ok_env.cumulative_count_scan_rows <= _MAX_CUMULATIVE_COUNT_SCAN_ROWS

    too_low_jobs = _derive_slice_jobs(118, jobs_budget=20_000)
    assert too_low_jobs == 100
    too_low_env = _compute_work_envelope(
        118, sample=_generate_slice(0, now=fixed_now, seed_jobs=too_low_jobs)
    )
    assert too_low_env.total_active_jobs < _MIN_ACTIVE_JOBS

    too_high_jobs = _derive_slice_jobs(118, jobs_budget=60_000)
    assert too_high_jobs == 500
    too_high_env = _compute_work_envelope(
        118, sample=_generate_slice(0, now=fixed_now, seed_jobs=too_high_jobs)
    )
    assert too_high_env.total_inserted_rows > _MAX_TOTAL_INSERTED_ROWS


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

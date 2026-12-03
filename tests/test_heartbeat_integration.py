"""Integration tests for heartbeat_loop and isolate_self against real PG18.

Each test asserts the behavioral contract - leases are renewed to live
future values, liveness timestamps stay fresh, jobs transition correctly -
using single-domain comparisons: one statement reads the server clock and
the row together, so the assertion cannot be corrupted by divergence
between the application and database clocks (VM pause/resume and NTP
drift are common causes of such divergence in containerized environments).
Cross-moment wall-clock comparisons test the environment's clock
alignment, not the contract.

Each test uses small intervals (heartbeat_interval=0.5s, lock_lease=2.0s)
so the suite completes in seconds rather than minutes.
"""

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq.backend.postgres import _SWEEP_1_SQL
from taskq.constants import (
    DEFAULT_CLAIM_LEASE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_MAX_RETRY_BACKOFF,
)
from taskq.testing.assertions import assert_job_status, wait_for_condition
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import (
    create_pending_job,
    create_running_job,
    reset_schema,
    setup_running_job,
)
from taskq.testing.settings import make_integration_settings
from taskq.worker.cancel import make_cancel_controller
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.heartbeat import (
    _ISOLATE_CRASHED_MESSAGE,  # pyright: ignore[reportPrivateUsage]  # Why: the pin asserts the exact crashed-arm message the template renders; importing the constant keeps the assertion from drifting with the wording.
    heartbeat_loop,
    isolate_self,
)
from taskq.worker.run import producer_loop, register_worker
from taskq.workflows._capability import WORKER_BOOT_WORKFLOW_SCHEMA

pytestmark = pytest.mark.integration

_HEARTBEAT_INTERVAL = 0.5
# The worst gap between a beat's renewal and the next one (interval + the
# tick's command budget), which the gated statement binds as $5 to split its
# skipped rows into at-risk and safe counts.
_AT_RISK_GAP_S = _HEARTBEAT_INTERVAL + 0.1
# 3.0 >= the cascade floor 2.8 at the factory defaults (h=0.5, c=0.1);
# the renewal threshold (2.8) then sits just under the lease, so a crafted
# row renews on its first beat and every beat after.
_LOCK_LEASE = 3.0
# Liveness freshness bound: a healthy heartbeat loop misses at most one
# tick, so a liveness timestamp is never older than 2x heartbeat_interval
# when read alongside the server clock in the same statement. This bound
# is part of the behavioral contract (staleness detection), not a fudge
# factor for clock skew.
_STALENESS_BOUND = timedelta(seconds=2 * _HEARTBEAT_INTERVAL)


async def _setup_fast(
    module_pg_schema: ModulePgSchema,
    **overrides: str,
) -> tuple[AsyncExitStack[bool | None], WorkerDeps, str, asyncpg.Connection]:
    """Create WorkerDeps with fast heartbeat intervals per test.

    Uses the module-scoped PG schema (migrated once per test file) and
    truncates all tables for per-test isolation. ``overrides`` pass
    through to :func:`make_integration_settings` for tests that need a
    non-default lease or cadence.

    Returns (stack, deps, schema, obs_conn) - the caller MUST ``await
    stack.aclose()``; *obs_conn* is the test's dedicated DML connection
    (no command timeout) and closes with the stack.
    """
    import asyncpg

    settings = make_integration_settings(
        module_pg_schema.pg_dsn,
        SCHEMA_NAME=module_pg_schema.schema_name,
        HEARTBEAT_INTERVAL=str(_HEARTBEAT_INTERVAL),
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
        LOCK_LEASE=overrides.pop("LOCK_LEASE", str(_LOCK_LEASE)),
        **overrides,
    )
    schema = settings.schema_name

    # Per-test isolation: truncate all tables
    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await reset_schema(conn, schema)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None
    assert settings.pg_dsn_pooled is not None

    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))
    # The test's own DB traffic (setup dml, observation reads) rides a
    # dedicated connection, never deps.heartbeat_pool: the heartbeat pool's
    # connections carry the tick's command budget (0.1s at the factory
    # defaults), and that budget is calibrated for the tick's own liveness
    # statement sequence, not for arbitrary test dml. A setup INSERT that
    # waits out a co-tenant's scheduling hiccup (a -n 4 runner's other
    # workers, coverage tracing, the containers' own PG) blew the 0.1s
    # budget and red the setup with a bare asyncpg TimeoutError - the
    # runner being slow, never the heartbeat contract failing. The
    # dedicated connection carries no command timeout; the suite-wide
    # pytest-timeout bounds it. The pool stays exclusively the loop's tick
    # traffic, its documented contract, and the test's reads also stop
    # contending with the loop's own acquires on the same small pool.
    obs_conn = await asyncpg.connect(str(settings.pg_dsn_direct))
    stack.push_async_callback(obs_conn.close)
    return stack, deps, schema, obs_conn


# ── Real PG last_seen_at increments ──────────────────────────────


async def test_last_seen_at_and_heartbeat_advance(module_pg_schema: ModulePgSchema) -> None:
    """The heartbeat loop keeps worker and job liveness fresh.

    Behavioral contract: while the loop runs, ``workers.last_seen_at`` and
    ``jobs.last_heartbeat_at`` are refreshed at the heartbeat cadence, so
    neither is ever staler than one missed tick (``_STALENESS_BOUND``) when
    read alongside the server clock. Each read is one statement that
    observes the clock and the value atomically: cross-moment clock
    comparisons (pairwise progress, first-vs-last) couple the assertion to
    the application and database clocks staying aligned across the whole
    window - they are separate clocks, and divergence or a step between
    them (VM pause/resume, NTP drift) produces false regressions, which is
    exactly how the previous pairwise form failed. A stalled heartbeat
    shows up here as a stale value against the clock read in the same
    statement - the failure mode the contract actually cares about.

    The freshness loop starts only after the first tick has landed: the
    loop ticks immediately on start, but under a parallel ``-n`` run
    contending on the shared PG container the first tick's pool acquire
    and writes can take seconds, and liveness is NULL until it commits.
    Waiting for the first tick tests the cadence contract from a running
    loop instead of racing its startup.
    """
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, _job_id = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-ti1",
        )
        try:
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                async with contextlib.nullcontext(obs_conn) as conn:
                    seen = await conn.fetchrow(
                        f'SELECT last_seen_at FROM "{schema}".workers WHERE id = $1',
                        worker_id,
                    )
                assert seen is not None
                if seen["last_seen_at"] is not None:
                    break
                await asyncio.sleep(0.2)
            else:
                pytest.fail("heartbeat loop never landed its first tick")

            for _ in range(3):
                await asyncio.sleep(_HEARTBEAT_INTERVAL + 0.05)
                async with contextlib.nullcontext(obs_conn) as conn:
                    # One statement per read: the server clock and the
                    # liveness value are observed atomically, so the
                    # freshness comparison below cannot be skewed by a
                    # wall-clock step between write and read.
                    ws = await conn.fetchrow(
                        f"SELECT now() AS pg_now, last_seen_at "
                        f'FROM "{schema}".workers WHERE id = $1',
                        worker_id,
                    )
                    assert ws is not None
                    assert ws["last_seen_at"] is not None
                    assert ws["pg_now"] - ws["last_seen_at"] <= _STALENESS_BOUND

                    jb = await conn.fetchrow(
                        f"SELECT now() AS pg_now, last_heartbeat_at "
                        f'FROM "{schema}".jobs WHERE locked_by_worker = $1',
                        worker_id,
                    )
                    assert jb is not None
                    assert jb["last_heartbeat_at"] is not None
                    assert jb["pg_now"] - jb["last_heartbeat_at"] <= _STALENESS_BOUND
        finally:
            shutdown.set()
            await task
    finally:
        await stack.aclose()


# ── Multi-job lock_expires_at extension under contention ─────────


async def test_multi_job_lock_extension(module_pg_schema: ModulePgSchema) -> None:
    """Heartbeat ticks renew every running job's lock, tightly clustered.

    Behavioral contract: one tick rewrites all four running jobs' locks to
    live future values (one UPDATE, one server clock read), so each lock
    post-tick is dated in the future of the clock observed alongside it,
    and the four leases stay within 2*heartbeat_interval of each other.

    The renewal is detected by polling until every lease is strictly later
    than every setup-time lease (a tick stamps ``clock_timestamp() +
    lock_lease`` and runs after setup, so a rewrite always lands later than
    the originals) instead of assuming a tick lands within a fixed ~1s
    window - under a parallel ``-n`` run contending on the shared PG
    container the first tick can land seconds late, and reading un-renewed
    setup stamps would test the setup, not the renewal."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, _ = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )
            for _ in range(3):
                await create_running_job(
                    conn,
                    schema,
                    worker_id,
                    lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
                )

            dispatched_count = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE locked_by_worker = $1',
                worker_id,
            )
            assert dispatched_count == 4

            originals = await conn.fetch(
                f'SELECT lock_expires_at FROM "{schema}".jobs WHERE locked_by_worker = $1',
                worker_id,
            )
            assert len(originals) == 4
            original_max = max(r["lock_expires_at"] for r in originals)
            assert original_max is not None

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-multi-lock",
        )
        try:
            current_locks: list[asyncpg.Record] = []
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                async with contextlib.nullcontext(obs_conn) as conn:
                    # Single statement: every lock is compared against the
                    # server clock observed in the same read, so a
                    # wall-clock step between the tick and this read
                    # cannot corrupt the assertion.
                    current_locks = await conn.fetch(
                        f"SELECT now() AS pg_now, lock_expires_at "
                        f'FROM "{schema}".jobs WHERE locked_by_worker = $1 ORDER BY id',
                        worker_id,
                    )
                assert len(current_locks) == 4
                times = [r["lock_expires_at"] for r in current_locks]
                if all(t is not None and t > original_max for t in times):
                    break
                await asyncio.sleep(0.2)
            else:
                pytest.fail("heartbeat loop never rewrote the four job locks")

            times = [r["lock_expires_at"] for r in current_locks]
            assert all(t is not None for t in times)

            # A just-extended lock is live: dated in the future of the
            # server clock read alongside it (tick clock + lock_lease,
            # read in the same statement that observed the rewrite).
            for r in current_locks:
                assert r["lock_expires_at"] > r["pg_now"]

            # All four jobs were extended by the same tick (one UPDATE,
            # one clock read), so their leases stay tightly clustered.
            min_t = min(times)
            max_t = max(times)
            assert (max_t - min_t) <= timedelta(seconds=2 * _HEARTBEAT_INTERVAL)
        finally:
            shutdown.set()
            await task
    finally:
        await stack.aclose()


# ── Reservation lease extension ──────────────────────────────────


async def test_reservation_lease_extension(module_pg_schema: ModulePgSchema) -> None:
    """Heartbeat ticks renew reservation leases to live future values.

    The reservation is inserted with a 1s lease; once a heartbeat tick has
    run, the lease must be live - dated in the future of the server clock
    observed in the same statement that reads it. An unrenewed lease
    (inserted 1s ahead) is already in the past by read time, so a live
    lease proves a tick renewed it. The read polls until the lease is live
    instead of assuming the first tick lands within a fixed ~1s window:
    under a parallel ``-n`` run contending on the shared PG container, the
    loop's first tick can land seconds late - waiting only strengthens the
    unrenewed-lease-is-past proof, and a renewal still shows up as a live
    lease. Comparing against the initial lease instead (the old form)
    coupled the assertion to the application and database clocks staying
    aligned across the whole test window - they are separate clocks and
    can diverge or step (VM pause/resume, NTP drift).
    """
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

            await conn.execute(
                f'INSERT INTO "{schema}".reservation_slots '
                "(job_id, bucket_name, slot_index, acquired_at, lease_expires_at) "
                "VALUES ($1, $2, 0, now(), now() + interval '1 second')",
                job_id,
                "default",
            )

            initial = await conn.fetchrow(
                f'SELECT lease_expires_at FROM "{schema}".reservation_slots WHERE job_id = $1',
                job_id,
            )
            assert initial is not None
            assert initial["lease_expires_at"] is not None

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-reservation-lease",
        )
        try:
            row: asyncpg.Record | None = None
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                async with contextlib.nullcontext(obs_conn) as conn:
                    row = await conn.fetchrow(
                        f"SELECT now() AS pg_now, lease_expires_at "
                        f'FROM "{schema}".reservation_slots WHERE job_id = $1',
                        job_id,
                    )
                assert row is not None
                if row["lease_expires_at"] is not None and row["lease_expires_at"] > row["pg_now"]:
                    break
                await asyncio.sleep(0.2)
            assert row is not None
            assert row["lease_expires_at"] is not None, (
                "reservation lease was never renewed to a live value"
            )
            assert row["lease_expires_at"] > row["pg_now"]
        finally:
            shutdown.set()
            await task
    finally:
        await stack.aclose()


# ── Sweep 1 consistency ──────────────────────────────────────────


async def test_sweep1_consistency(module_pg_schema: ModulePgSchema) -> None:
    """Sweep 1 consistency.
    After heartbeat stops and lock is forced expired,
    Sweep 1 SQL transitions the job to pending or crashed."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-ti4",
        )
        try:
            await asyncio.sleep(_HEARTBEAT_INTERVAL + 0.05)
        finally:
            shutdown.set()
            await task

        async with contextlib.nullcontext(obs_conn) as conn:
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET lock_expires_at = now() - interval '60 seconds' WHERE id = $1",
                job_id,
            )

            # Third argument is the sweep's batch cap (LIMIT $3), added when
            # the sweep was bounded; the fourth is the reclaim delay's
            # effective-cap ceiling ($4, max_retry_backoff in seconds); the
            # fifth is the claim lease granted to a caller-held page instead
            # of re-pending it ($5). The production defaults are used so this
            # direct-SQL drive mirrors what the sweep loop executes.
            await conn.execute(
                _SWEEP_1_SQL.format(schema=schema),
                timedelta(seconds=30),
                timedelta(seconds=30),
                DEFAULT_EVENT_WRITER_BATCH_SIZE,
                DEFAULT_MAX_RETRY_BACKOFF.total_seconds(),
                DEFAULT_CLAIM_LEASE.total_seconds(),
            )

            row = await conn.fetchrow(
                f'SELECT status FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            assert row["status"] in ("pending", "crashed")
    finally:
        await stack.aclose()


# ── isolate_self transitions jobs with cancel_phase > 0 ──────────


async def test_isolate_self_transitions_cancel_phase_gt_zero(
    module_pg_schema: ModulePgSchema,
) -> None:
    """isolate_self transitions jobs with cancel_phase > 0 to
    terminal 'cancelled', whatever the retry budget, mirroring
    _SWEEP_1_SQL's operator-intent-first CASE ordering (see
    tests/test_leader_property.py's isolate≡sweep invariant).
    A departing worker is the only writer that could have honoured the
    request cooperatively, so the honest resolution is the caller's
    explicit terminal label, with the cancel columns preserved as the
    audit trail of the honored request, the same doctrine
    mark_cancelled carries."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                cancel_phase=1,
                cancel_requested_at=datetime.now(UTC),
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as captured:
            await isolate_self(deps, worker_id, shutdown)
        assert shutdown.is_set()

        async with contextlib.nullcontext(obs_conn) as conn:
            row = await conn.fetchrow(
                f"SELECT status, cancel_phase, cancel_requested_at, finished_at "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            assert row["status"] == "cancelled", (
                "a cancel in flight must outrank the retry budget at "
                "isolation: the unguarded template re-pended the row 'pending' "
                "and wiped the operator's cancel"
            )
            assert row["cancel_phase"] == 1
            assert row["cancel_requested_at"] is not None
            assert row["finished_at"] is not None

        complete = [e for e in captured if e["event"] == "isolate-self-complete"]
        assert len(complete) == 1
        assert complete[0]["jobs_cancelled_count"] == 1
        assert complete[0]["jobs_pending_count"] == 0
    finally:
        await stack.aclose()


async def test_isolate_self_cancel_in_flight_exhausted_lands_cancelled(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Mirror of the sweep's exhausted branch: a job with an in-flight
    cancel request and no retries remaining lands on 'cancelled' - the
    caller's explicit request is the honest terminal label.  The cancel
    columns are PRESERVED as the audit trail of the honored request
    (the same doctrine mark_cancelled carries), the attempt row
    still records outcome='crashed'/
    error_class='HeartbeatLost' (that IS what happened to the attempt),
    and isolate-self-complete telemetry counts the job as cancelled, not
    crashed."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                attempt=1,
                max_attempts=1,
                cancel_phase=1,
                cancel_requested_at=datetime.now(UTC),
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as captured:
            await isolate_self(deps, worker_id, shutdown)
        assert shutdown.is_set()

        async with contextlib.nullcontext(obs_conn) as conn:
            row = await conn.fetchrow(
                f"SELECT status, cancel_phase, cancel_requested_at, finished_at "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempt_row = await conn.fetchrow(
                f'SELECT outcome, error_class FROM "{schema}".job_attempts WHERE job_id = $1',
                job_id,
            )

        assert row is not None
        assert row["status"] == "cancelled"
        assert row["cancel_phase"] == 1, (
            "the cancelled arm preserves the phase as the audit trail of "
            "the honored request; mark_cancelled keeps it too"
        )
        assert row["cancel_requested_at"] is not None
        assert row["finished_at"] is not None

        assert attempt_row is not None
        assert attempt_row["outcome"] == "crashed"
        assert attempt_row["error_class"] == "HeartbeatLost"

        complete = [e for e in captured if e["event"] == "isolate-self-complete"]
        assert len(complete) == 1
        assert complete[0]["jobs_cancelled_count"] == 1
        assert complete[0]["jobs_crashed_count"] == 0
    finally:
        await stack.aclose()


async def test_isolate_self_hands_back_an_indefinite_job_past_max_attempts(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker isolating itself must not terminalise an ``indefinite``
    job whose attempt count has passed ``max_attempts``.

    ``max_attempts`` is documented as ignored for the retry decision of an
    ``indefinite`` job - its budget is the ``schedule_to_close`` deadline,
    and the consumer's own failure path reschedules such a job whatever
    its attempt number. Isolation happens on the least conclusive events
    there are (a lost heartbeat pool, a rolling deploy), so it must hand
    the work back rather than end it.

    The operator symptom when it does not: a routine restart silently
    kills long-running jobs that were deliberately configured to outlive
    transient failure. They land in ``crashed`` with deadline budget to
    spare, and nothing on the row names a cause.
    """
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        deadline = datetime.now(UTC) + timedelta(hours=6)
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                attempt=3,
                max_attempts=3,
                retry_kind="indefinite",
                schedule_to_close=deadline,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        await isolate_self(deps, worker_id, shutdown)
        assert shutdown.is_set()

        async with contextlib.nullcontext(obs_conn) as conn:
            row = await conn.fetchrow(
                f"SELECT status, finished_at, error_class, schedule_to_close "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )

        assert row is not None
        assert row["schedule_to_close"] is not None
        assert row["schedule_to_close"] > datetime.now(UTC), (
            "the scenario requires a deadline that has not yet passed"
        )
        assert row["status"] == "pending", (
            f"an isolating worker left an indefinite job with an open "
            f"schedule_to_close in {row['status']!r} rather than handing it back "
            f"for another attempt; max_attempts does not bound an indefinite "
            f"job's retries, and error_class={row['error_class']!r} gives an "
            f"operator nothing to explain the terminal state"
        )
        assert row["finished_at"] is None, (
            "a job handed back for another attempt must not carry a finished_at"
        )
    finally:
        await stack.aclose()


# ── isolate_self writes one AttemptRow per transition ────────────


async def test_isolate_self_writes_attempt_rows(module_pg_schema: ModulePgSchema) -> None:
    """isolate_self writes one AttemptRow per transition.
    3 running jobs → 3 rows in job_attempts with outcome='crashed',
    error_class='HeartbeatLost', and attempt matching each job."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        job_ids: list[UUID] = []
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, jid1 = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )
            job_ids.append(jid1)
            for _ in range(2):
                jid = await create_running_job(
                    conn,
                    schema,
                    worker_id,
                    lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
                )
                job_ids.append(jid)

        shutdown = asyncio.Event()
        await isolate_self(deps, worker_id, shutdown)
        assert shutdown.is_set()

        async with contextlib.nullcontext(obs_conn) as conn:
            attempts = await conn.fetch(
                f'SELECT job_id, attempt, outcome, error_class FROM "{schema}".job_attempts '
                "WHERE job_id = ANY($1) ORDER BY job_id",
                job_ids,
            )
            assert len(attempts) == 3

            for a in attempts:
                assert a["outcome"] == "crashed"
                assert a["error_class"] == "HeartbeatLost"

            jobs = await conn.fetch(
                f'SELECT id, attempt FROM "{schema}".jobs WHERE id = ANY($1) ORDER BY id',
                job_ids,
            )
            for j, a in zip(jobs, attempts, strict=True):  # pyright: ignore[reportUnknownVariableType] # Why: asyncpg Record typing is incomplete via asyncpg-stubs.
                assert a["job_id"] == j["id"]
                assert a["attempt"] == j["attempt"]
    finally:
        await stack.aclose()


# ── isolate_self non_retryable mirrors Sweep 1 ───────────────────


async def test_isolate_self_non_retryable_mirrors_sweep1(
    module_pg_schema: ModulePgSchema,
) -> None:
    """isolate_self non_retryable + budget-remaining mirrors Sweep 1 exactly.
    For a non_retryable job with attempt < max_attempts: status='crashed',
    finished_at IS not NULL, scheduled_at unchanged, AttemptRow written,
    and the crashed arm self-describes on the JOB row too: the
    unguarded template leaves error_class/error_message NULL there while the
    sweep stamped its own, despite the branch-for-branch mirror claim."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                retry_kind="non_retryable",
                attempt=0,
                max_attempts=3,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )
            orig = await conn.fetchrow(
                f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert orig is not None
            original_scheduled_at = orig["scheduled_at"]

        shutdown = asyncio.Event()
        await isolate_self(deps, worker_id, shutdown)
        assert shutdown.is_set()

        async with contextlib.nullcontext(obs_conn) as conn:
            row = await conn.fetchrow(
                f"SELECT status, finished_at, scheduled_at, error_class, error_message "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            assert_job_status(row, "crashed", finished=True)
            assert row["scheduled_at"] == original_scheduled_at
            assert row["error_class"] == "HeartbeatLost", (
                "the isolate's crashed arm must self-describe on the job row: "
                "shape-mirror of the sweep's WorkerCrashed stamp, with the "
                "intentionally distinct class the attempt rows have always "
                "carried"
            )
            assert row["error_message"] == _ISOLATE_CRASHED_MESSAGE

            attempts = await conn.fetch(
                f'SELECT outcome, error_class FROM "{schema}".job_attempts WHERE job_id = $1',
                job_id,
            )
            assert len(attempts) == 1
            assert attempts[0]["outcome"] == "crashed"
            assert attempts[0]["error_class"] == "HeartbeatLost"
    finally:
        await stack.aclose()


# ── Acceptance-definition: heartbeat extension over 3 ticks ─────────────


async def test_acceptance_definition_heartbeat_extension(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Acceptance-definition: while the loop runs, every running job's
    lock_expires_at is live (future-dated against the server clock read
    alongside it), and last_heartbeat_at / workers.last_seen_at stay
    fresh (never staler than one missed tick), sampled three times."""
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, j1 = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )
            j2 = await create_running_job(
                conn,
                schema,
                worker_id,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=_LOCK_LEASE),
            )

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-acceptance",
        )
        try:
            for _ in range(3):
                await asyncio.sleep(_HEARTBEAT_INTERVAL + 0.05)

                async with contextlib.nullcontext(obs_conn) as conn:
                    ws = await conn.fetchrow(
                        f"SELECT now() AS pg_now, last_seen_at "
                        f'FROM "{schema}".workers WHERE id = $1',
                        worker_id,
                    )
                    assert ws is not None
                    assert ws["last_seen_at"] is not None
                    assert ws["pg_now"] - ws["last_seen_at"] <= _STALENESS_BOUND

                    for jid in (j1, j2):
                        j = await conn.fetchrow(
                            f"SELECT now() AS pg_now, lock_expires_at, last_heartbeat_at "
                            f'FROM "{schema}".jobs WHERE id = $1',
                            jid,
                        )
                        assert j is not None
                        assert j["lock_expires_at"] is not None
                        assert j["lock_expires_at"] > j["pg_now"]
                        assert j["last_heartbeat_at"] is not None
                        assert j["pg_now"] - j["last_heartbeat_at"] <= _STALENESS_BOUND
        finally:
            shutdown.set()
            await task
    finally:
        await stack.aclose()


# ── Threshold-gated renewal: which rows a beat rewrites ──────


async def test_threshold_gated_renewal_selects_rows_by_remaining_lease(
    module_pg_schema: ModulePgSchema,
) -> None:
    """The gated jobs-lock renewal rewrites exactly the rows that need it.

    Row-level contract of ``UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE``, driven
    directly (the loop's threshold math is pinned separately in
    tests/test_heartbeat.py) with a lease of 60s and the SHIPPED
    default-config threshold - 58s, the enforced-bound floor
    ``max(interval, command_timeout) + (F+1) * (interval + command_timeout)``
    at 10s/3/2s:

    * a row with 65s of lease remaining (above the threshold) is left
      entirely alone - its ``lock_expires_at`` and ``last_heartbeat_at``
      keep their exact prior values, which is the point of the change: a
      healthy beat no longer pays a non-HOT update per running row;
    * a row with 50s remaining - inside the (30, 58] band that
      discriminates the shipped floor from the issue's naive half-lease
      (30s) - RENEWS: a naive-threshold build of this statement would
      leave it alone (rowcount 3, not 4), so this pin fails green-only
      on the shipped sizing, not on the naive one (a seed with no row
      in this band answers identically under both sizings - the
      false-green trap this seed avoids);
    * a row with 25s remaining (at/under any sane threshold) renews to a
      live future lease;
    * a row carrying a per-job ``heartbeat_timeout`` renews even with a
      fresh lease - the reclaim sweep's heartbeat arm reclaims such rows
      on a stale ``last_heartbeat_at`` while the lease is still valid, so
      their beats must stay per-tick fresh (a naive policy without the
      heartbeat_timeout arm would falsely crash-reclaim them);
    * a row with no lease stamp (direct-SQL shape) renews;
    * a disowned row renews nothing - its lease must lapse for the
      reclaim sweep;
    * another worker's row is never touched.
    """
    from taskq._ids import new_uuid
    from taskq.backend._sql import build_heartbeat_sql
    from taskq.worker.heartbeat import _lease_renewal_threshold

    stack, _deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        lease = timedelta(seconds=60.0)
        # The shipped default-config threshold (10s interval, 3 tolerated
        # failures, 2s command timeout): the tail max(10, 2) + 4 * (10 + 2)
        # = 58s.
        threshold = _lease_renewal_threshold(
            lock_lease=lease,
            heartbeat_interval=10.0,
            max_heartbeat_failures=3,
            heartbeat_command_timeout=2.0,
        )
        assert threshold == timedelta(seconds=58.0)
        _liveness, gated_sql, _slots = build_heartbeat_sql(schema, renewal_threshold=threshold)
        worker_id = new_uuid()
        other_worker = new_uuid()
        fresh_id = new_uuid()
        discriminating_id = new_uuid()
        due_id = new_uuid()
        promise_id = new_uuid()
        no_lease_id = new_uuid()
        disowned_id = new_uuid()

        async with contextlib.nullcontext(obs_conn) as conn:
            for wid in (worker_id, other_worker):
                await conn.execute(
                    f'INSERT INTO "{schema}".workers '  # Why: schema is the fixture's throwaway identifier; every value is $n-bound.
                    "(id, hostname, pid, queues) VALUES ($1, 'gt-host', 1, ARRAY['default'])",
                    wid,
                )

            async def _seed(
                job_id: UUID,
                *,
                holder: UUID,
                expires_in: float | None,
                heartbeat_timeout: timedelta | None = None,
            ) -> None:
                await conn.execute(
                    f"""INSERT INTO "{schema}".jobs (
                        id, actor, queue, payload, status, priority, attempt,
                        scheduled_at, max_attempts, retry_kind, locked_by_worker,
                        lock_expires_at, started_at, last_heartbeat_at,
                        heartbeat_timeout
                    ) VALUES (
                        $1, 'gt_actor', 'default', '{{"v": 1}}'::jsonb, 'running', 0, 1,
                        clock_timestamp(), 3, 'transient', $2,
                        $3, clock_timestamp(), clock_timestamp(), $4
                    )""",  # Why: schema is the fixture's throwaway identifier; every value is $n-bound.
                    job_id,
                    holder,
                    (
                        datetime.now(UTC) + timedelta(seconds=expires_in)
                        if expires_in is not None
                        else None
                    ),
                    heartbeat_timeout,
                )

            await _seed(fresh_id, holder=worker_id, expires_in=65.0)
            # The discriminating band (30, 58]: renewed by the shipped
            # floor, skipped by the naive half-lease.
            await _seed(discriminating_id, holder=worker_id, expires_in=50.0)
            await _seed(due_id, holder=worker_id, expires_in=25.0)
            await _seed(
                promise_id,
                holder=worker_id,
                expires_in=58.0,
                heartbeat_timeout=timedelta(hours=1),
            )
            await _seed(no_lease_id, holder=worker_id, expires_in=None)
            await _seed(disowned_id, holder=worker_id, expires_in=25.0)
            await _seed(new_uuid(), holder=other_worker, expires_in=25.0)

            before = await conn.fetchrow(
                f'SELECT lock_expires_at, last_heartbeat_at FROM "{schema}".jobs WHERE id = $1',
                fresh_id,
            )
            assert before is not None

            renewal = await conn.fetchrow(
                gated_sql,
                worker_id,
                lease,
                [disowned_id],
                threshold,
                _AT_RISK_GAP_S,
            )
            assert renewal is not None
            assert int(renewal["renewed_count"]) == 4, (
                "the gated renewal must renew exactly the (30, 58]-band row, "
                "the under-threshold row, the heartbeat_timeout row, and the "
                "NULL-lease row - not the fresh row, not the disowned row, "
                "not another worker's row. A renewal count of 3 here means "
                "the naive half-lease threshold is what this build carries"
            )
            assert int(renewal["skipped_count"]) == 0, (
                "nothing holds these rows, so the lock-first winner set had "
                "nothing to step over: " + repr(dict(renewal))
            )

            # One statement per read: the server clock and the lease are
            # observed atomically (this file's standing doctrine).
            rows = {
                r["id"]: r
                for r in await conn.fetch(
                    f"SELECT id, now() AS pg_now, lock_expires_at, "
                    "last_heartbeat_at "
                    f'FROM "{schema}".jobs WHERE locked_by_worker = $1',
                    worker_id,
                )
            }
            # The fresh row was not rewritten at all - byte-identical
            # stamps, the non-hot update it no longer pays.
            assert rows[fresh_id]["lock_expires_at"] == before["lock_expires_at"]
            assert rows[fresh_id]["last_heartbeat_at"] == before["last_heartbeat_at"]
            # The renewed rows carry a live full lease and a fresh beat -
            # the discriminating row included (the naive policy would
            # have left its stamps byte-identical like the fresh row's).
            for job_id in (discriminating_id, due_id, promise_id, no_lease_id):
                row = rows[job_id]
                assert row["lock_expires_at"] is not None
                assert row["lock_expires_at"] > row["pg_now"]
                assert row["lock_expires_at"] - row["pg_now"] <= lease
                assert row["pg_now"] - row["last_heartbeat_at"] <= timedelta(seconds=5)
            # The disowned row keeps its decaying lease: the reclaim
            # sweep's hand-back depends on it lapsing.
            assert rows[disowned_id]["lock_expires_at"] is not None
            assert rows[disowned_id]["lock_expires_at"] - rows[disowned_id]["pg_now"] <= timedelta(
                seconds=25.0
            )
    finally:
        await stack.aclose()


# ── Threshold-gated renewal: the live loop's skip-then-renew arc ──────


async def test_live_loop_skips_a_fresh_row_then_renews_it_on_decay(
    module_pg_schema: ModulePgSchema,
) -> None:
    """The gated renewal, driven by the REAL loop end to end.

    The statement-level pin above drives the gated SQL directly and the
    loop-level pins run against fakes whose rowcounts are canned, so the
    wiring in between - the loop deriving the threshold from its settings,
    binding it as the gated statement's ``$4``, and the resulting
    skip-then-renew arc on real rows - was pinned by neither: deleting the
    gate from the loop's binding (or making it unconditional) survives
    every existing pin. This pin closes that gap at integration speed.

    Sizing: lease 30s with the factory cadence (interval 0.5s, command
    timeout 0.1s, max failures 2) puts the threshold at the half-lease
    arm, ``max(2.3, 15) = 15s``. A row seeded 20s above expiry sits ABOVE
    the threshold:

    * the first beat must SKIP it - the observed stamp decays from the
      seed instead of jumping to a full fresh lease, which an
      unconditional per-beat renewal (the gate deleted) cannot produce;
    * beats then decay the row past the threshold, and the first beat at
      or under it must RENEW - a fresh full lease stamped while the old
      one is still live (the lease never lapses mid-arc), which an
      over-aggressive gate (skip past expiry) cannot produce: the last
      decay sample read alongside the server clock must still show a
      future lease, and a gate that let the row lapse would show a lapsed
      sample at the sampler's 0.25s resolution (the lapsed window before
      the next beat outlives one sampling cadence);
    """
    stack, deps, schema, obs_conn = await _setup_fast(
        module_pg_schema, LOCK_LEASE="30.0", MAX_HEARTBEAT_FAILURES="2"
    )
    try:
        # The threshold the loop will actually derive: the half-lease arm
        # dominates at this lease (the safety floor is 2.3s there).
        from taskq.worker.heartbeat import _lease_renewal_threshold

        lease = timedelta(seconds=30.0)
        threshold = _lease_renewal_threshold(
            lock_lease=lease,
            heartbeat_interval=_HEARTBEAT_INTERVAL,
            max_heartbeat_failures=2,
            heartbeat_command_timeout=0.1,
        )
        assert threshold == timedelta(seconds=15.0)

        async with contextlib.nullcontext(obs_conn) as conn:
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=20.0),
            )

        seeded = await conn.fetchval(
            f'SELECT lock_expires_at FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert seeded is not None

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-gated-arc",
        )
        try:
            # Sample the row beside the server clock (one statement per
            # read, this file's standing doctrine) from the first landed
            # beat until the renewal is observed. The skip phase lasts
            # ~5s of beat decay, an order of magnitude wider than the
            # sampling cadence, so the arc is sampled throughout.
            renewed_at: datetime | None = None
            first_stamp: datetime | None = None
            last_stamp: datetime | None = None
            pre_renewal_last_seen: datetime | None = None
            pre_renewal_pg_now: datetime | None = None
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                async with contextlib.nullcontext(obs_conn) as conn:
                    row = await conn.fetchrow(
                        f"SELECT now() AS pg_now, lock_expires_at, last_heartbeat_at "
                        f'FROM "{schema}".jobs WHERE id = $1',
                        job_id,
                    )
                assert row is not None
                stamp = row["lock_expires_at"]
                if stamp is None:
                    await asyncio.sleep(0.25)
                    continue
                if first_stamp is None:
                    first_stamp = stamp
                    # the first observed stamp is at or under the seed
                    # (byte-identical when the beat landed within the same
                    # microsecond, decayed otherwise). An unconditional
                    # per-beat renewal stamps now + 30s - strictly above the
                    # 20s seed - on the very first beat, so a first stamp
                    # at/under the seed proves the first beat chose not to
                    # rewrite the row.
                    assert stamp <= seeded, (
                        f"the first beat's stamp ({stamp}) is above the "
                        f"seeded lease ({seeded}): a row 5s above the renewal "
                        "threshold was rewritten anyway - the loop is paying "
                        "the per-beat non-HOT update the gate exists to save "
                        "(the gate is missing, or an unconditional renewal is "
                        "bound instead)"
                    )
                elif last_stamp is not None and stamp > last_stamp:
                    # the gated arc only ever decays between renewals (the skip
                    # writes nothing), so the first observed increase is the
                    # fresh full lease the threshold-crossing beat stamped.
                    renewed_at = stamp
                    break
                last_stamp = stamp
                pre_renewal_last_seen = row["last_heartbeat_at"]
                pre_renewal_pg_now = row["pg_now"]
                await asyncio.sleep(0.25)
            else:
                pytest.fail(
                    "the live loop never renewed the decaying row within 30s "
                    "- the gate skipped past the threshold and never came back"
                )

            # The renewal must land while the old lease is still live: the
            # last decay sample observed before the jump carries the
            # server clock read alongside it, and its lease stamp must be
            # in that clock's future. An over-aggressive gate (a skip
            # that outlives the lease) shows a lapsed sample here at the
            # sampler's 0.25s resolution - the lapsed window before the
            # next beat outlives one sampling cadence.
            assert pre_renewal_last_seen is not None
            assert pre_renewal_pg_now is not None
            assert renewed_at is not None
            assert renewed_at > first_stamp
            assert last_stamp is not None and last_stamp > pre_renewal_pg_now, (
                f"the last pre-renewal sample showed lease {last_stamp} against "
                f"server clock {pre_renewal_pg_now}: the gate held the row past "
                "its own expiry before renewing it, and a sweep in that window "
                "reclaims a live worker's job"
            )
            async with contextlib.nullcontext(obs_conn) as conn:
                row = await conn.fetchrow(
                    f'SELECT now() AS pg_now, lock_expires_at FROM "{schema}".jobs WHERE id = $1',
                    job_id,
                )
            assert row is not None
            assert row["lock_expires_at"] is not None
            # Plain freshness: the renewed lease reads in the future of the
            # clock read alongside it (the lapse check itself lives on the
            # pre-renewal sample above, where the old lease's decay is
            # observable).
            assert row["lock_expires_at"] > row["pg_now"], (
                "the renewal stamped a lease already in the past - the row "
                "is reclaimable the instant the write lands"
            )
        finally:
            shutdown.set()
            await task
    finally:
        await stack.aclose()


# ── The lock-first renewal: a caller-held row is stepped over ─────


def _patch_skipped_renewal_counter(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Swap the skipped-renewal counter for a test-metered one; return its
    reader (the import-time instrument rides the proxy meter)."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs._otel as otel_mod  # pyright: ignore[reportPrivateUsage]  # Why: the counter is a module global the recorder reads at call time; the pin reads the same name an operator's dashboard would.

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter("heartbeat-lease-renewal-skip")
    monkeypatch.setattr(
        otel_mod,
        "_lease_renewal_skipped",
        meter.create_counter("taskq.heartbeat.lease_renewal_skipped", unit="{row}"),
    )
    return reader


async def _seed_worker_with_two_due_jobs(
    conn: asyncpg.Connection, schema: str, *, lease_s: float
) -> tuple[UUID, UUID, UUID]:
    """One worker and two running jobs of its own, both leases due."""
    from datetime import UTC

    from taskq._ids import new_uuid
    from taskq.testing.pg import create_running_job, create_worker

    worker_id = new_uuid()
    await create_worker(conn, schema, worker_id)
    expires = datetime.now(UTC) + timedelta(seconds=lease_s)
    blocked_id = await create_running_job(
        conn, schema, worker_id, lock_expires_at=expires, with_events=False
    )
    free_id = await create_running_job(
        conn, schema, worker_id, lock_expires_at=expires, with_events=False
    )
    return worker_id, blocked_id, free_id


async def _hold_job_row(blocker: asyncpg.Connection, schema: str, job_id: UUID) -> None:
    """Take the row lock a caller-owned workflow transaction takes on its
    source row (an ``UPDATE`` is ``FOR NO KEY UPDATE``)."""
    await blocker.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata WHERE id = $1',
        job_id,
    )


async def test_the_lock_first_renewal_steps_over_a_caller_held_row(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A due row another transaction holds is SKIPPED, not waited for.

    The statement's own facts are its contract: the free row renews, the held
    row keeps its stamps, and the statement reports the skip with the held
    row's server-side remaining lease. The control proves the row really is
    locked: the waiting shape (a plain ``UPDATE`` with a short
    ``statement_timeout``) is cut — the shape that used to stall a whole beat
    past ``heartbeat_command_timeout``.
    """
    from taskq.backend._sql import build_heartbeat_sql
    from taskq.worker.heartbeat import _lease_renewal_threshold

    stack, _deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        lease = timedelta(seconds=3.0)
        threshold = _lease_renewal_threshold(lease, _HEARTBEAT_INTERVAL, 3, 0.1)
        _liveness, gated_sql, _slots = build_heartbeat_sql(schema, renewal_threshold=threshold)
        worker_id, blocked_id, free_id = await _seed_worker_with_two_due_jobs(
            obs_conn, schema, lease_s=0.3
        )
        blocked_before = await obs_conn.fetchrow(
            f'SELECT last_heartbeat_at, lock_expires_at FROM "{schema}".jobs WHERE id = $1',
            blocked_id,
        )
        assert blocked_before is not None

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            tx = blocker.transaction()
            await tx.start()
            await _hold_job_row(blocker, schema, blocked_id)

            renewal = await obs_conn.fetchrow(
                gated_sql, worker_id, lease, [], threshold, _AT_RISK_GAP_S
            )
            assert renewal is not None
            assert int(renewal["renewed_count"]) == 1, dict(renewal)
            assert int(renewal["skipped_count"]) == 1, (
                "the held row was not reported as skipped: " + repr(dict(renewal))
            )
            remaining = float(renewal["skipped_min_remaining_s"])
            assert 0.0 < remaining <= 1.0, (
                f"the reported remaining lease ({remaining}) is not the held row's "
                "server-measured one"
            )

            # The held row kept its stamps; the free row was renewed.
            held = await obs_conn.fetchrow(
                f"SELECT last_heartbeat_at, lock_expires_at, EXTRACT(epoch FROM "
                f"(lock_expires_at - clock_timestamp())) AS remaining_s "
                f'FROM "{schema}".jobs WHERE id = $1',
                blocked_id,
            )
            assert held is not None
            assert held["lock_expires_at"] == blocked_before["lock_expires_at"]
            assert held["last_heartbeat_at"] == blocked_before["last_heartbeat_at"]
            free = await obs_conn.fetchrow(
                f"SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
                f'AS remaining_s FROM "{schema}".jobs WHERE id = $1',
                free_id,
            )
            free_remaining = None if free is None else float(free["remaining_s"])
            assert free_remaining is not None and free_remaining > 2.0, (
                f"the free row's lease was not renewed: {free_remaining!r}s remaining"
            )

            # The control: the WAITING shape on the same row is cut by the
            # command budget, so a beat that waited would fail exactly as the
            # pre-fix statement did.
            waiter = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                waiter_tx = waiter.transaction()
                await waiter_tx.start()
                await waiter.execute("SET LOCAL statement_timeout = '100ms'")
                with pytest.raises(asyncpg.QueryCanceledError):
                    await waiter.execute(
                        f'UPDATE "{schema}".jobs SET metadata = metadata WHERE id = $1',
                        blocked_id,
                    )
                await waiter_tx.rollback()
            finally:
                await waiter.close()

            # Release the holder: the next beat owns the row and renews it.
            await tx.commit()
        finally:
            await blocker.close()

        renewed = await obs_conn.fetchrow(
            gated_sql, worker_id, lease, [], threshold, _AT_RISK_GAP_S
        )
        assert renewed is not None
        assert int(renewed["skipped_count"]) == 0, dict(renewed)
        assert int(renewed["renewed_count"]) >= 1, dict(renewed)
        after = await obs_conn.fetchrow(
            f"SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
            f'AS remaining_s FROM "{schema}".jobs WHERE id = $1',
            blocked_id,
        )
        after_remaining = None if after is None else float(after["remaining_s"])
        assert after_remaining is not None and after_remaining > 2.0, (
            f"the released row was not renewed: {after_remaining!r}s remaining"
        )
    finally:
        await stack.aclose()


@pytest.mark.load_sensitive
async def test_a_caller_held_lock_neither_stalls_the_beat_nor_isolates_the_worker(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The self-isolation bomb, defused end to end.

    A caller-owned transaction holds one of the worker's due rows open across
    more than two seconds of beats (five beats at the fixture cadence). The
    heartbeat pool's per-statement command budget
    (``heartbeat_command_timeout``) is much shorter than the hold, so a beat
    that WAITED on the row would time out and count a failure toward
    ``max_heartbeat_failures``; the lock-first renewal steps over it instead:
    every beat commits, the other job keeps its lease, the skip is warned
    about (at-risk) and counted, the worker never isolates, and the held row
    is renewed on the first beat after the holder commits.
    """
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.otel import counter_data_points

    reader = _patch_skipped_renewal_counter(monkeypatch)
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    shutdown = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        worker_id, blocked_id, free_id = await _seed_worker_with_two_due_jobs(
            obs_conn, schema, lease_s=0.3
        )
        blocked_before = await obs_conn.fetchval(
            f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', blocked_id
        )

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        tx = blocker.transaction()
        await tx.start()
        await _hold_job_row(blocker, schema, blocked_id)

        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown), name="heartbeat-caller-held"
        )
        try:
            with structlog.testing.capture_logs() as captured:
                await wait_for_condition(
                    lambda: any(
                        entry.get("event") == "heartbeat-lease-renewal-skipped"
                        for entry in captured
                    ),
                    description="the at-risk skip warning while a caller holds a due row",
                    timeout=20.0,
                )
                await wait_for_condition(
                    lambda: (
                        len(
                            [
                                entry
                                for entry in captured
                                if entry.get("event") == "heartbeat-tick-success"
                            ]
                        )
                        >= 5
                    ),
                    description=(
                        "five committed beats (over two seconds at the fixture cadence) "
                        "while the row stays held"
                    ),
                    timeout=20.0,
                )

            # No beat timed out on the held row: the loop never counted a
            # failure and never isolated.
            assert deps.heartbeat_failures == 0, (
                "a beat blocked on the caller-held row and counted a failure "
                f"({deps.heartbeat_failures}) - the renewal is waiting, not skipping"
            )
            assert not task.done(), "the heartbeat loop stopped (isolated) while a row was held"
            assert not shutdown.is_set(), "the worker signalled shutdown while a row was held"

            warnings = [
                entry
                for entry in captured
                if entry.get("event") == "heartbeat-lease-renewal-skipped"
            ]
            assert warnings and warnings[0]["skipped"] >= 1, warnings
            assert warnings[0]["log_level"] == "warning"
            points = counter_data_points(reader, "taskq.heartbeat.lease_renewal_skipped")
            at_risk = [p for p in points if str(dict(p.attributes or {}).get("at_risk")) == "true"]
            assert at_risk and sum(int(p.value) for p in at_risk) >= 1, (
                f"the at-risk skip was not counted: {[dict(p.attributes or {}) for p in points]}"
            )

            # The held row's own beat stamp never moved: it was stepped over.
            assert (
                await obs_conn.fetchval(
                    f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1',
                    blocked_id,
                )
                == blocked_before
            ), "the held row was renewed anyway - it was not actually held"

            # The worker's OTHER job kept its lease alive through the hold.
            free = await obs_conn.fetchrow(
                f"SELECT EXTRACT(epoch FROM (lock_expires_at - clock_timestamp())) "
                f'AS remaining_s FROM "{schema}".jobs WHERE id = $1',
                free_id,
            )
            sibling_remaining = None if free is None else float(free["remaining_s"])
            assert sibling_remaining is not None and sibling_remaining > 0.0, (
                "the worker's other job lost its lease while a sibling was held: "
                f"{sibling_remaining!r}s remaining"
            )
        finally:
            await tx.rollback()
            await blocker.close()

        # Release the hold: the held row is renewed by a later beat (the skip
        # defers, it never starves), and the loop is still beating.
        await wait_for_condition(
            lambda: _held_row_renewed(obs_conn, schema, blocked_id, blocked_before),
            description="the released row renewed on a later beat",
            timeout=20.0,
        )
        assert deps.heartbeat_failures == 0
        assert not shutdown.is_set()
    finally:
        shutdown.set()
        if task is not None:
            await asyncio.wait_for(task, timeout=20.0)
        await stack.aclose()


async def _held_row_renewed(
    conn: asyncpg.Connection, schema: str, job_id: UUID, before: object
) -> bool:
    """The released row's beat stamp moved past its pre-hold value."""
    after = await conn.fetchval(
        f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', job_id
    )
    return after != before


async def test_tick_issues_no_maintenance_leader_statement(
    module_pg_schema: ModulePgSchema,
) -> None:
    """The heartbeat's statements never touch the lease row, on the real
    statements the tick issues: a RECORDING PROXY over the module pool
    counts, never answers - the lease is the election loop's fenced row,
    and an unfenced refresh from this loop would hold a lapsed leader
    open past the takeover horizon.

    (Converted from tests/test_heartbeat.py's fake arm in the
    mock-subtraction cure: the fake asserted the SQL substrings it
    answered; this counts the real statements.)"""
    from taskq._ids import new_uuid

    stack, deps, _schema, _obs_conn = await _setup_fast(module_pg_schema)

    seen: list[str] = []

    class _RecordingPool:
        def __init__(self, pool: asyncpg.Pool) -> None:
            self._pool = pool

        def acquire(self, **kwargs: object) -> object:
            outer = self

            class _Ctx:
                async def __aenter__(self) -> object:
                    conn = await outer._pool.acquire(**kwargs)

                    class _Conn:
                        async def execute(self, sql: str, *args: object) -> str:
                            seen.append(sql)
                            return await conn.execute(sql, *args)

                        def __getattr__(self, name: str) -> object:
                            return getattr(conn, name)

                    return _Conn()

                async def __aexit__(self, *args: object) -> None:
                    pass

            return _Ctx()

    deps.heartbeat_pool = _RecordingPool(deps.heartbeat_pool)  # type: ignore[assignment]
    try:
        worker_id = new_uuid()
        shutdown = asyncio.Event()
        task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
        await asyncio.sleep(0.3)
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    finally:
        await stack.aclose()

    assert seen, "fixture broken: the loop issued no statement through the proxy"
    offenders = [sql for sql in seen if "maintenance_leader" in sql]
    assert not offenders, (
        f"the heartbeat tick wrote the lease row: {offenders[:1]!r} - the "
        "lease is renewed only by the election loop, fenced on the term it holds"
    )


# ── The zero-row liveness write: reaped-row repair ────────────────


async def test_a_reaped_capable_worker_is_restored_with_its_boot_metadata(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker whose row was reaped comes back dispatch-eligible.

    The zero-row liveness write restores the registration in the same
    transaction, and the restored row carries the full boot registration
    metadata - the capability keys the dispatch claim's execution fence
    reads as data (``workflow_execution``, ``workflow_execution_schema``)
    plus capacity and notify - not just the bare identity columns. A
    repair that restored a narrower payload would silently downgrade a
    workflow-capable worker to vanilla. The reap itself is the exact
    state ``cleanup_stale_workers`` leaves; the real sweep is driven
    end-to-end in tests/test_reaped_worker_liveness.py, this pin is what
    the repair writes back.
    """
    from taskq._ids import new_uuid  # Why: local import matches the file's per-test idiom.

    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    try:
        worker_id = new_uuid()
        boot_metadata = {
            "notify_enabled": True,
            "max_concurrency": 4,
            "workflow_execution": True,
            "workflow_execution_schema": WORKER_BOOT_WORKFLOW_SCHEMA,
        }
        async with obs_conn.transaction():
            await obs_conn.execute(
                f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '  # Why: schema is a validated identifier constant, not user input; values are bound.
                "VALUES ($1, 'test-host', 12345, ARRAY['default']::text[], $2::jsonb)",
                worker_id,
                json.dumps(boot_metadata),
            )
            await obs_conn.execute(
                f'DELETE FROM "{schema}".workers WHERE id = $1',  # Why: see above.
                worker_id,
            )

        # The boot's assignment (taskq.worker._bootstrap) supplies this in
        # production; a capable worker is what makes the downgrade visible.
        deps.workflow_execution_capable = True

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-restored-capable",
        )
        try:
            found: asyncpg.Record | None = None
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                found = await obs_conn.fetchrow(
                    f'SELECT metadata FROM "{schema}".workers WHERE id = $1',  # Why: see above.
                    worker_id,
                )
                if found is not None:
                    break
                await asyncio.sleep(0.2)
            assert found is not None, (
                "the reaped worker's row never came back: the zero-row liveness "
                "write did not restore the registration"
            )
            metadata = json.loads(found["metadata"])
            assert metadata["workflow_execution"] is True, (
                f"the restored row downgraded the workflow capability: {metadata}"
            )
            assert metadata["workflow_execution_schema"] == WORKER_BOOT_WORKFLOW_SCHEMA
            # Capacity and notify are settings-derived (the registration
            # keys win over anything the reap deleted): the restored row
            # matches what boot registration would have stamped.
            assert metadata["max_concurrency"] == deps.settings.max_concurrency
            assert metadata["notify_enabled"] is getattr(deps.settings, "notify_enabled", False)
        finally:
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    finally:
        await stack.aclose()


# ── The idle worker: the job statements are owed, not unconditional ────


class _PerBeatStatementRecorder:
    """Heartbeat-pool proxy that records every statement each beat issues.

    It DELEGATES to the real pool, so the statements are executed by PG and
    the recording observes the real tick rather than modelling it; the slice
    per acquire is one beat, because the heartbeat takes exactly one
    connection per tick.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.beats: list[list[str]] = []

    @contextlib.asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[object, None]:
        async with self._pool.acquire(**kwargs) as conn:
            statements: list[str] = []
            self.beats.append(statements)

            class _Conn:
                async def execute(self, sql: str, *args: object) -> str:
                    statements.append(sql)
                    return await conn.execute(sql, *args)

                async def fetch(self, sql: str, *args: object) -> object:
                    statements.append(sql)
                    return await conn.fetch(sql, *args)

                async def fetchrow(self, sql: str, *args: object) -> object:
                    statements.append(sql)
                    return await conn.fetchrow(sql, *args)

                async def fetchval(self, sql: str, *args: object) -> object:
                    statements.append(sql)
                    return await conn.fetchval(sql, *args)

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _Conn()


def _is_liveness_only(statements: list[str]) -> bool:
    """Whether a beat issued the workers liveness write and nothing else."""
    return len(statements) == 1 and "last_seen_at" in statements[0] and "workers" in statements[0]


async def test_an_idle_worker_issues_only_the_liveness_statement(
    clean_jobs_app: JobsApp,
) -> None:
    """A steady-state idle worker's beats are one statement each.

    The loop's first beats run the whole sequence: a fresh process has no
    observation of which rows it holds, so the claim-loss window is open
    until a beat has swept past its aging instant. After that, a worker
    holding nothing issues the ``workers`` liveness write alone - no
    lock/lease renewal, no still-held probe, no claim-loss reconcile, no
    cancel poll - and keeps doing so for every beat it stays idle.
    """
    deps = clean_jobs_app.deps
    assert isinstance(deps, WorkerDeps)
    interval = deps.settings.heartbeat_interval
    lease = deps.settings.lock_lease
    worker_id = await register_worker(deps.worker_pool, deps.settings)
    recorder = _PerBeatStatementRecorder(deps.heartbeat_pool)
    deps.heartbeat_pool = recorder  # type: ignore[assignment]  # Why: the proxy is a drop-in acquire() surface; nothing else on a pool is used by the tick.
    controller = make_cancel_controller(deps, worker_id, clean_jobs_app.backend)

    shutdown = asyncio.Event()
    task = asyncio.create_task(
        heartbeat_loop(deps, worker_id, shutdown, cancel_controller=controller),
        name="heartbeat-idle-skip",
    )
    try:
        # Wait until the startup reconciliation window settles and three
        # consecutive completed beats emit only the liveness write (dropping
        # the tail slot, which may still be an in-flight acquire).
        await wait_for_condition(
            lambda: (
                len(recorder.beats) >= 4
                and all(_is_liveness_only(beat) for beat in recorder.beats[-4:-1])
            ),
            description="three consecutive completed liveness-only idle beats",
            timeout=lease + 4 * interval + 15.0,
        )
        settled = len(recorder.beats) - 1
        await wait_for_condition(
            lambda: len(recorder.beats) >= settled + 4,
            description="three additional completed idle beats after settling",
            timeout=6 * interval + 15.0,
        )
        idle_beats = recorder.beats[settled:-1]
    finally:
        shutdown.set()
        await task

    assert len(idle_beats) >= 3, "fixture broken: fewer than three completed idle beats landed"
    assert all(_is_liveness_only(statements) for statements in idle_beats), (
        "an idle worker re-armed its job statements after skipping them: "
        f"{[s[:1] for s in idle_beats]}"
    )


@pytest.mark.load_sensitive
async def test_a_held_row_keeps_its_lease_alive_past_the_idle_window(
    clean_jobs_app: JobsApp,
) -> None:
    """A row in hand is still renewed after the settling window has closed.

    The row is seeded with a lease well inside the renewal threshold and
    marked in the local queue - the claim the producer hands to a consumer.
    A tick that skipped the renewal for it (because the hold maps are the
    only thing keeping the beat full) would let that lease expire, and the
    reclaim sweep would hand live work to the fleet.

    LOAD-SENSITIVE by construction: it judges a live loop by wall clock (a
    fixed multi-second window over a beat whose pool acquire is bounded by
    ``heartbeat_interval``), so one CPU-stalled tick cascades into
    ``isolate_self`` and the lapsed lease this asserts against. That is the
    beat's own designed response to a worker it cannot keep alive, not the
    idle skip this test guards - the hold-maps-keep-the-beat-full decision
    itself is pinned deterministically, without wall clock, by
    ``tests/test_heartbeat.py::test_each_hold_class_keeps_every_beat_full``.
    """
    deps = clean_jobs_app.deps
    assert isinstance(deps, WorkerDeps)
    assert deps.settings.pg_dsn_direct is not None
    schema = deps.settings.schema_name
    interval = deps.settings.heartbeat_interval
    lease = deps.settings.lock_lease
    obs_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
    try:
        worker_id = await register_worker(deps.worker_pool, deps.settings)
        job_id = await create_running_job(
            obs_conn,
            schema,
            worker_id,
            lock_expires_at=datetime.now(UTC) + timedelta(seconds=interval / 2),
        )
        claim_epoch = await obs_conn.fetchval(
            f'SELECT claim_epoch FROM "{schema}".jobs WHERE id = $1',  # Why: schema is the fixture's throwaway identifier.
            job_id,
        )
        assert claim_epoch is not None
        # The producer's mark: the claim is parked in this worker's queue.
        deps.active_jobs.mark_enqueued(job_id, int(claim_epoch))

        shutdown = asyncio.Event()
        task = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-held-row",
        )
        try:
            await asyncio.sleep(lease + 2 * interval + min(interval, 2.0) + 1.0)
            row = await obs_conn.fetchrow(
                f"SELECT now() AS pg_now, lock_expires_at, last_heartbeat_at "  # Why: schema is the fixture's throwaway identifier.
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
        finally:
            shutdown.set()
            await task

        assert row is not None
        assert row["lock_expires_at"] is not None
        assert row["lock_expires_at"] > row["pg_now"], (
            "the held row's lease lapsed: the idle skip dropped a renewal for "
            "a claim this worker is holding"
        )
        assert row["pg_now"] - row["last_heartbeat_at"] <= timedelta(seconds=interval * 2 + 1.0)
    finally:
        await obs_conn.close()


class _LostDispatchResponse:
    """Backend proxy: the claim commits, the response dies with the connection.

    This is the one producer-side event that orphans a running row with no
    in-memory holder, reproduced exactly: the real ``dispatch_batch`` runs
    (the claim lands in PG) and the caller then sees a transient connection
    error, as if the reply were lost on the way back.
    """

    def __init__(self, backend: object) -> None:
        self._backend = backend
        self.rounds = 0

    async def dispatch_batch(
        self, *, worker_id: UUID, queues: object, limit: int, lock_lease: object
    ) -> list[object]:
        self.rounds += 1
        claimed = await self._backend.dispatch_batch(  # type: ignore[attr-defined]  # Why: the proxy's only surface is the real backend's own method.
            worker_id=worker_id,
            queues=queues,
            limit=limit,
            lock_lease=lock_lease,
        )
        assert claimed, "fixture broken: the round claimed nothing to lose"
        raise asyncpg.PostgresConnectionError("connection lost after the claim committed")


async def _job_started_at_is_null(conn: asyncpg.Connection, schema: str, job_id: UUID) -> bool:
    """Whether the reconcile's refund has un-stamped *job_id*."""
    started_at = await conn.fetchval(
        f'SELECT started_at FROM "{schema}".jobs WHERE id = $1',  # Why: schema is the fixture's throwaway identifier.
        job_id,
    )
    return started_at is None


async def _claimed_by(conn: asyncpg.Connection, schema: str, job_id: UUID, worker_id: UUID) -> bool:
    """Whether *job_id* is running under *worker_id*'s lock."""
    row = await conn.fetchrow(
        f"SELECT status::text AS status, locked_by_worker "  # Why: schema is the fixture's throwaway identifier.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    return row is not None and row["status"] == "running" and row["locked_by_worker"] == worker_id


async def _status_is(conn: asyncpg.Connection, schema: str, job_id: UUID, status: str) -> bool:
    """Whether *job_id* currently carries *status*."""
    current = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # Why: schema is the fixture's throwaway identifier.
        job_id,
    )
    return current == status


async def test_a_lost_dispatch_response_is_reconciled_past_the_lease_horizon(
    clean_jobs_app: JobsApp,
) -> None:
    """A claim whose response was lost is refunded and disowned as before.

    The row is running and locked to this worker with nothing in memory
    pointing at it - the shape only the claim-loss reconcile can recover. The
    producer's failed round arms the tick's job statements, so the reconcile
    keeps running until the row's ``started_at`` is a full lease old and the
    refund lands; a window that closed early would leave the lease to lapse and
    the sweep to reclaim the row at its charged attempt (a 'crashed, never ran'
    record for work that never started).
    """
    deps = clean_jobs_app.deps
    assert isinstance(deps, WorkerDeps)
    assert deps.settings.pg_dsn_direct is not None
    schema = deps.settings.schema_name
    lease = deps.settings.lock_lease
    obs_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
    try:
        worker_id = await register_worker(deps.worker_pool, deps.settings)
        job_id = await create_pending_job(
            obs_conn,
            schema,
            scheduled_at=datetime.now(UTC) - timedelta(seconds=5),
        )
        seeded_attempt = await obs_conn.fetchval(
            f'SELECT attempt FROM "{schema}".jobs WHERE id = $1',  # Why: schema is the fixture's throwaway identifier.
            job_id,
        )

        shutdown = asyncio.Event()
        lost = _LostDispatchResponse(clean_jobs_app.backend)
        heartbeat = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown),
            name="heartbeat-lost-claim",
        )
        producer: asyncio.Task[None] | None = None
        try:
            # The claim must be lost AFTER the loop's opening window has
            # closed, so only the producer's own arming can keep the job
            # statements running past the claim's aging instant.
            await wait_for_condition(
                lambda: not deps.job_dml_window.armed(),
                description="the loop's opening claim-loss window to close",
                timeout=lease + 15.0,
                poll_interval=0.05,
            )
            producer = asyncio.create_task(
                producer_loop(
                    deps,
                    asyncio.Queue(maxsize=deps.settings.max_concurrency),
                    shutdown,
                    deps.producer_stop_event,
                    backend=lost,  # type: ignore[arg-type]  # Why: structural backend proxy; only dispatch_batch is reached.
                    worker_id=worker_id,
                ),
                name="producer-lost-claim",
            )
            # The claim lands server-side before its response is lost: that
            # running-and-locked row with nothing in memory pointing at it is
            # the shape under test.
            await wait_for_condition(
                lambda: _claimed_by(obs_conn, schema, job_id, worker_id),
                description="the lost-response claim to commit",
                timeout=10.0,
                poll_interval=0.05,
            )
            assert lost.rounds >= 1
            assert deps.active_jobs.held_ids() == []
            assert deps.disowned_jobs == set()
            assert not await _job_started_at_is_null(obs_conn, schema, job_id), (
                "a fresh claim must not be reconciled: the reconcile's aging "
                "horizon is a full lease"
            )
            await wait_for_condition(
                lambda: _job_started_at_is_null(obs_conn, schema, job_id),
                description="the lost claim to be refunded by the reconcile",
                timeout=lease + 15.0,
                poll_interval=0.1,
            )
        finally:
            shutdown.set()
            if producer is not None:
                producer.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await producer
            await heartbeat

        row = await obs_conn.fetchrow(
            f"SELECT status::text AS status, attempt, started_at, locked_by_worker "  # Why: schema is the fixture's throwaway identifier.
            f'FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        assert row is not None
        assert row["started_at"] is None, "the refund must un-stamp started_at"
        assert row["attempt"] == seeded_attempt, "the never-started attempt must be refunded"
        assert row["status"] == "running", (
            "the reconcile hands the row back by letting its lease lapse, not by terminalising it"
        )
        assert row["locked_by_worker"] == worker_id
        assert job_id in deps.disowned_jobs, (
            "the reconciled row must be disowned so the renewal stops and the "
            "sweep owns the reclaim"
        )
    finally:
        await obs_conn.close()


async def test_a_cancel_fenced_row_is_abandoned_after_the_window_closed(
    clean_jobs_app: JobsApp,
) -> None:
    """An unheld cancelling row still walks the ladder on a settled worker.

    The shape is a body that ran, whose outcome write a concurrent cancel
    fenced, whose consumer then deregistered: the row is still running and
    locked to this worker, carries ``cancel_phase = 2``, and no in-memory map
    holds it. The consumer's release is the only signal the next beat gets, and
    from there the poll must keep running (it owns the ladder) until the row is
    abandoned - a tick that skipped the poll after the release would leave the
    row running with nothing left to write it.

    The row is seeded and the release is driven only after the loop's opening
    window has closed, so the startup sweep cannot be what carries the ladder.
    """
    deps = clean_jobs_app.deps
    assert isinstance(deps, WorkerDeps)
    assert deps.settings.pg_dsn_direct is not None
    schema = deps.settings.schema_name
    interval = deps.settings.heartbeat_interval
    lease = deps.settings.lock_lease
    obs_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
    try:
        worker_id = await register_worker(deps.worker_pool, deps.settings)
        controller = make_cancel_controller(deps, worker_id, clean_jobs_app.backend)
        shutdown = asyncio.Event()
        heartbeat = asyncio.create_task(
            heartbeat_loop(deps, worker_id, shutdown, cancel_controller=controller),
            name="heartbeat-cancel-fenced",
        )
        try:
            await wait_for_condition(
                lambda: deps.job_dml_window.armed() is False,
                description="the loop's opening claim-loss window to close",
                timeout=lease + interval + 15.0,
                poll_interval=0.05,
            )
            job_id = await create_running_job(
                obs_conn,
                schema,
                worker_id,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=lease),
                cancel_phase=2,
                cancel_requested_at=datetime.now(UTC),
            )
            claim_epoch = await obs_conn.fetchval(
                f'SELECT claim_epoch FROM "{schema}".jobs WHERE id = $1',  # Why: schema is the fixture's throwaway identifier.
                job_id,
            )
            assert claim_epoch is not None
            # The consumer's take and its exit: the hold exists and ends
            # inside one beat gap, exactly as a fenced terminal write leaves it.
            deps.active_jobs.mark_enqueued(job_id, int(claim_epoch))
            token = deps.active_jobs.mark_claimed(job_id, int(claim_epoch))
            deps.active_jobs.resolve_claim(job_id, token)
            assert deps.active_jobs.held_ids() == []

            await wait_for_condition(
                lambda: _status_is(obs_conn, schema, job_id, "abandoned"),
                description="the unheld ladder to abandon the fenced row",
                timeout=lease + 15.0,
                poll_interval=0.1,
            )
        finally:
            shutdown.set()
            await heartbeat
    finally:
        await obs_conn.close()


async def test_heartbeat_renewal_counts_at_risk_and_safe_skipped_rows_separately(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When one heartbeat beat skips both an at-risk row (remaining lease <=
    next-beat gap) and a safe row (comfortable remaining lease), the
    ``taskq.heartbeat.lease_renewal_skipped`` counter must attribute each row
    individually rather than classifying every skipped row from the beat's
    minimum remaining lease."""
    from datetime import UTC

    from taskq._ids import new_uuid
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.otel import counter_data_points
    from taskq.testing.pg import create_running_job, create_worker

    reader = _patch_skipped_renewal_counter(monkeypatch)
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    shutdown = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        worker_id = new_uuid()
        await create_worker(obs_conn, schema, worker_id)
        now = datetime.now(UTC)
        # Row A: remaining lease (~0.2s) <= next_beat_gap_s -> at_risk=True.
        at_risk_job = await create_running_job(
            obs_conn,
            schema,
            worker_id,
            lock_expires_at=now + timedelta(seconds=0.2),
            with_events=False,
        )
        # Row B: heartbeat_timeout keeps it in the `due` set on every beat,
        # while its remaining lease (120s) is far above next_beat_gap_s -> at_risk=False.
        safe_job = await create_running_job(
            obs_conn,
            schema,
            worker_id,
            lock_expires_at=now + timedelta(seconds=120.0),
            with_events=False,
        )
        await obs_conn.execute(
            f'UPDATE "{schema}".jobs SET heartbeat_timeout = $2 WHERE id = $1',
            safe_job,
            timedelta(seconds=60.0),
        )

        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        tx = blocker.transaction()
        await tx.start()
        try:
            await _hold_job_row(blocker, schema, at_risk_job)
            await _hold_job_row(blocker, schema, safe_job)

            task = asyncio.create_task(
                heartbeat_loop(deps, worker_id, shutdown),
                name="heartbeat-mixed-skip-split",
            )
            with structlog.testing.capture_logs() as captured:
                await wait_for_condition(
                    lambda: any(
                        entry.get("event") == "heartbeat-tick-success" for entry in captured
                    ),
                    description="at least one committed heartbeat beat over the two held rows",
                    timeout=20.0,
                )
            shutdown.set()
            await asyncio.wait_for(task, timeout=10.0)
            task = None
        finally:
            await tx.rollback()
            await blocker.close()

        points = counter_data_points(reader, "taskq.heartbeat.lease_renewal_skipped")
        by_risk: dict[str, int] = {}
        for point in points:
            flag = str(dict(point.attributes or {}).get("at_risk"))
            by_risk[flag] = by_risk.get(flag, 0) + int(point.value)

        assert by_risk.get("true", 0) >= 1 and by_risk.get("false", 0) >= 1, (
            "mixed skipped beat (1 at-risk row + 1 safe row) must attribute "
            f"each row separately; got {by_risk!r}"
        )
        assert by_risk["true"] == by_risk["false"], (
            "each committed beat skipped 1 at-risk row and 1 safe row, so "
            f"both counts must match; got {by_risk!r}"
        )
    finally:
        if task is not None:
            shutdown.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=10.0)
        await obs_conn.close()
        await stack.aclose()


async def test_consecutive_at_risk_skip_beats_do_not_warn_unboundedly(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated at-risk skipped beats during a sustained caller hold must keep
    incrementing the counter on every beat without emitting an unbounded
    ``heartbeat-lease-renewal-skipped`` WARNING on every single beat."""
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.otel import counter_data_points

    reader = _patch_skipped_renewal_counter(monkeypatch)
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    shutdown = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        worker_id, blocked_id, _free_id = await _seed_worker_with_two_due_jobs(
            obs_conn, schema, lease_s=0.3
        )
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        tx = blocker.transaction()
        await tx.start()
        try:
            await _hold_job_row(blocker, schema, blocked_id)
            task = asyncio.create_task(
                heartbeat_loop(deps, worker_id, shutdown),
                name="heartbeat-skip-warning-throttle",
            )
            with structlog.testing.capture_logs() as captured:
                await wait_for_condition(
                    lambda: (
                        sum(
                            1
                            for entry in captured
                            if entry.get("event") == "heartbeat-tick-success"
                        )
                        >= 5
                    ),
                    description="five committed beats while the at-risk row stays held",
                    timeout=20.0,
                )
            shutdown.set()
            await asyncio.wait_for(task, timeout=10.0)
            task = None
        finally:
            await tx.rollback()
            await blocker.close()

        ticks = sum(1 for entry in captured if entry.get("event") == "heartbeat-tick-success")
        warnings = [
            entry for entry in captured if entry.get("event") == "heartbeat-lease-renewal-skipped"
        ]
        points = counter_data_points(reader, "taskq.heartbeat.lease_renewal_skipped")
        at_risk_total = sum(
            int(p.value) for p in points if str(dict(p.attributes or {}).get("at_risk")) == "true"
        )
        assert at_risk_total >= ticks, (
            f"the counter must still count every committed beat: total={at_risk_total}, ticks={ticks}"
        )
        assert 1 <= len(warnings) < ticks, (
            "sustained caller hold emitted a WARNING on every single heartbeat "
            f"beat ({len(warnings)} warnings across {ticks} ticks); expected "
            "transition-gated or throttled warning cadence"
        )
    finally:
        if task is not None:
            shutdown.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=10.0)
        await obs_conn.close()
        await stack.aclose()


async def test_an_idle_recovery_rearms_the_at_risk_warning_for_the_next_hold(
    module_pg_schema: ModulePgSchema,
) -> None:
    """An idle committed beat is recovery too: the next hold warns on onset.

    The warning throttle must not survive a period in which the worker owed no
    job DML at all. Otherwise a second, unrelated caller hold beginning within
    the reminder interval is silently treated as a continuation of the first.
    """
    stack, deps, schema, obs_conn = await _setup_fast(module_pg_schema)
    shutdown = asyncio.Event()
    task: asyncio.Task[None] | None = None
    blocker: asyncpg.Connection | None = None
    try:
        worker_id, first_held, _free_id = await _seed_worker_with_two_due_jobs(
            obs_conn, schema, lease_s=0.3
        )
        blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
        first_tx = blocker.transaction()
        await first_tx.start()
        await _hold_job_row(blocker, schema, first_held)

        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(
                heartbeat_loop(deps, worker_id, shutdown),
                name="heartbeat-skip-warning-recovery",
            )
            await wait_for_condition(
                lambda: any(
                    entry.get("event") == "heartbeat-lease-renewal-skipped" for entry in captured
                ),
                description="the first held row's onset warning",
                timeout=20.0,
            )
            await first_tx.rollback()
            # The warning gate is the subject here, not JobDmlWindow's aging.
            # Settle its already-swept activity through its own transition so
            # the next committed beat is the idle recovery this test needs.
            deps.job_dml_window.settle(0.0, swept_at=time.monotonic())

            # Let the loop reach a committed beat that owes no job statement.
            # That is observable recovery, not a fixed sleep between holds.
            await wait_for_condition(
                lambda: (
                    task.done()
                    or any(
                        entry.get("event") == "heartbeat-tick-success"
                        and entry.get("job_dml_skipped") is True
                        for entry in captured
                    )
                ),
                description="an idle committed heartbeat after the first hold recovered",
                timeout=20.0,
            )
            if task.done():
                await task
            before_second_hold = len(captured)

            second_held = await create_running_job(
                obs_conn,
                schema,
                worker_id,
                lock_expires_at=datetime.now(UTC) + timedelta(seconds=0.2),
                with_events=False,
            )
            second_tx = blocker.transaction()
            await second_tx.start()
            await _hold_job_row(blocker, schema, second_held)
            deps.job_dml_window.note()

            await wait_for_condition(
                lambda: any(
                    entry.get("event")
                    in (
                        "heartbeat-lease-renewal-skipped",
                        "heartbeat-lease-renewal-skipped-benign",
                    )
                    and int(entry.get("skipped_at_risk", 0)) > 0
                    for entry in captured[before_second_hold:]
                ),
                description="the second held row's first committed at-risk beat",
                timeout=20.0,
            )
            await second_tx.rollback()

        warnings = [
            entry for entry in captured if entry.get("event") == "heartbeat-lease-renewal-skipped"
        ]
        assert len(warnings) == 2, (
            "a committed idle beat must reset the onset gate; the unrelated "
            f"second hold produced no warning of its own: {warnings!r}"
        )
    finally:
        if task is not None:
            shutdown.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=10.0)
        if blocker is not None:
            await blocker.close()
        await obs_conn.close()
        await stack.aclose()

# ruff: noqa: S608  # Why: schema is a fixture identifier, validated by render()/the backend in every caller; every user-supplied value is $-bound.
"""Hunt-gap probe: the heartbeat's lease renewal vs the bulk-cancel drain.

The lock-order inventory's one remaining pair on the jobs rows:
``heartbeat_jobs``' renewal and ``cancel_where``'s running arm (per-id
primary-keys probes in ascending id order, no ``SKIP LOCKED`` - a window
that skips is a window that strands). The renewal takes
``FOR NO KEY UPDATE OF j SKIP LOCKED``, so a row the drain currently holds
is stepped over rather than waited for: no blocking wait, no lock-order
inversion, and no beat starvation behind a long drain statement. A skipped
row keeps its old stamps and the next beat owns it.

The probe seeds contention on purpose (rows INSERTed in DESCENDING id
order) and races the two public surfaces for several rounds. The
assertions are the observable contract:

* both operations complete - neither parks unbounded behind the other;
* the renewal never reports more rows than the worker holds (it may report
  fewer while the drain holds rows), and once the drain releases them a
  post-drain beat renews EVERY held row: skipping deferred a lease, it never
  lost one;
* no lost update: every held row ends the round with cancel_phase = 1
  and a fresh lease, exactly one cancel_request event per row per
  round;
* no 40P01 is raised to either caller - the renewal may not turn an
  operator's bulk cancel into heartbeat tick failures (three in a row
  isolate a healthy worker and crash-reclaim its fleet);
* a client-side command-budget expiry (asyncpg TimeoutError) is a
  failed BEAT, not a deadlock: production tolerates isolated failed
  ticks and isolates only at max_heartbeat_failures consecutive, so
  the probe records them and pins the same line - the third
  consecutive failed beat reds.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.backend._protocol import JobFilter
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from tests._heartbeat_budget import assert_state_heartbeat_budget

pytestmark = pytest.mark.integration

_ROUNDS = 12
_JOBS = 60
_RACE_BOUND_SECS = 60.0

#: Failed-beat tolerance for the renewal loop, mirrored from production:
#: the worker tolerates unexpected heartbeat tick failures until
#: max_heartbeat_failures (the settings default, 3) land consecutively -
#: that is the isolate line. The probe reds at the same line: two
#: isolated client-side command-budget expiries under a starved runner
#: are tolerated beats (recorded, retried), the third consecutive one
#: means the drain is starving the renewal into an isolate.
_ISOLATE_THRESHOLD_BEATS = 3


@pytest_asyncio.fixture(scope="module")
async def post_drain_jobs_app(module_pg_schema: ModulePgSchema) -> AsyncIterator[JobsApp]:
    """The post-drain beat's app: the production heartbeat budget on the module schema.

    The contention loop keeps ``module_jobs_app``'s blitz budget - a
    command-budget expiry there is a recorded failed beat, which is the
    contract being exercised. The post-drain beat is an unguarded state
    assertion, so it runs on a pool whose command_timeout absorbs cold
    statement preparation (the 12s lease meets the cascade floor
    max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0).
    """
    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.testing.settings import make_integration_settings
    from taskq.worker.deps import open_worker_deps

    settings = make_integration_settings(
        module_pg_schema.pg_dsn,
        SCHEMA_NAME=module_pg_schema.schema_name,
        HEARTBEAT_COMMAND_TIMEOUT="2.0",
        LOCK_LEASE="12.0",
    )
    stack = AsyncExitStack()
    try:
        deps = await stack.enter_async_context(open_worker_deps(settings))
        backend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=deps.settings.cancellation_grace_period),
            cleanup_grace_period=timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        yield JobsApp(deps=deps, backend=backend)
    finally:
        await stack.aclose()


async def _seed_inverted_running_backlog(
    conn: asyncpg.Connection,
    schema: str,
    tag: str,
    worker_id: UUID,
    count: int,
) -> list[UUID]:
    """Seed *count* running jobs owned by *worker_id*, INSERTed in
    DESCENDING id order so the renewal's heap-ordered row locks run
    opposite the drain's ascending id probes."""
    ids = sorted((new_uuid() for _ in range(count)), reverse=True)
    await conn.executemany(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        "locked_by_worker, lock_expires_at, started_at, tags) "
        "VALUES ($1, 'rt_actor', 'default', '{}'::jsonb, 'running', 3, 'transient', "
        "$2, clock_timestamp() + interval '30 seconds', clock_timestamp(), ARRAY[$3::text])",
        [(i, worker_id, tag) for i in ids],
    )
    return ids


async def _reset_round(conn: asyncpg.Connection, schema: str, tag: str, ids: list[UUID]) -> None:
    await conn.execute(
        f'UPDATE "{schema}".jobs SET cancel_phase = 0, cancel_requested_at = NULL '
        "WHERE id = ANY($1::uuid[])",
        ids,
    )
    await conn.execute(f'DELETE FROM "{schema}".job_events WHERE job_id = ANY($1::uuid[])', ids)


async def _round_states(
    conn: asyncpg.Connection, schema: str, ids: list[UUID]
) -> list[dict[str, Any]]:
    return [
        dict(r)
        for r in await conn.fetch(
            f"SELECT id, status::text AS status, cancel_phase, cancel_requested_at "
            f'IS NOT NULL AS requested FROM "{schema}".jobs '
            f"WHERE id = ANY($1::uuid[]) ORDER BY id",
            ids,
        )
    ]


@pytest.mark.parametrize("trial", range(3))
async def test_heartbeat_renewal_vs_bulk_cancel_running_arm_no_deadlock_no_lost_update(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    post_drain_jobs_app: JobsApp,
    trial: int,
) -> None:
    """The inverted-order probe: both surfaces complete every round, the
    cancel request lands exactly once per row per round, and no deadlock
    reaches either caller."""
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    tag = f"hbrevtx_trial{trial}"
    worker_id = new_uuid()
    ids = await _seed_inverted_running_backlog(clean_pg_conn, schema, tag, worker_id, _JOBS)
    assert len(ids) == _JOBS, "fixture broken: seeding"
    flt = JobFilter(tags=(tag,))
    deadlocks: list[tuple[str, str | None]] = []

    for round_no in range(_ROUNDS):
        await _reset_round(clean_pg_conn, schema, tag, ids)

        # Production renews every beat while an operator drain runs, so the
        # probe renews in a loop across the drain's whole paging window,
        # not once at the start.
        renewals: list[int] = []
        failed_beats: list[str] = []
        stop_renewals = asyncio.Event()

        async def _renew_loop(
            renewals: list[int] = renewals,
            failed_beats: list[str] = failed_beats,
            stop_renewals: asyncio.Event = stop_renewals,
            round_no: int = round_no,
        ) -> None:
            consecutive_failed_beats = 0
            while not stop_renewals.is_set():
                try:
                    renewed = await backend.heartbeat_jobs(worker_id, timedelta(seconds=30))
                except asyncpg.PostgresError as exc:
                    deadlocks.append(("heartbeat_jobs", getattr(exc, "sqlstate", None)))
                    raise
                except TimeoutError as exc:
                    # A client-side budget expiry (the heartbeat pool's
                    # command_timeout, or a pool-acquire budget), not a
                    # server verdict: under a starved runner the renewal
                    # can wait on row locks the drain holds - the exact
                    # blocking this probe races - and legitimately outlive
                    # the budget. Production does not crash on such a
                    # beat: a failed tick is tolerated until
                    # max_heartbeat_failures (3) land consecutively, which
                    # is the isolate threshold. The probe pins the same
                    # line: a failed beat is recorded and retried, the
                    # third consecutive one reds (the worker would
                    # isolate), and a server-side 40P01 stays fatal above.
                    failed_beats.append(f"beat {len(failed_beats) + 1}")
                    consecutive_failed_beats += 1
                    if consecutive_failed_beats >= _ISOLATE_THRESHOLD_BEATS:
                        raise AssertionError(
                            f"round {round_no}: the renewal burned "
                            f"{_ISOLATE_THRESHOLD_BEATS} consecutive command "
                            f"budgets ({failed_beats}) - production isolates "
                            "a worker at this line (max_heartbeat_failures); "
                            "the drain is starving the renewal, not deadlocking it"
                        ) from exc
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_renewals.wait(), timeout=0.02)
                    continue
                renewals.append(renewed)
                consecutive_failed_beats = 0
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_renewals.wait(), timeout=0.02)

        hb_task = asyncio.create_task(_renew_loop())
        cancel_task = asyncio.create_task(backend.cancel_where(flt, "offboard"))
        try:
            await asyncio.wait_for(cancel_task, timeout=_RACE_BOUND_SECS)
        except asyncpg.PostgresError as exc:
            deadlocks.append(("cancel_where", getattr(exc, "sqlstate", None)))
            raise
        stop_renewals.set()
        await asyncio.wait_for(hb_task, timeout=_RACE_BOUND_SECS)

        for renewed in renewals:
            assert 0 <= renewed <= _JOBS, (
                f"round {round_no}: the renewal reported {renewed} rows from a held set of {_JOBS}"
            )
        # The post-drain beat: with the drain's row locks released, every held
        # row is lockable again, so a skip deferred a lease instead of losing it.
        assert_state_heartbeat_budget(post_drain_jobs_app.deps)
        settled = await post_drain_jobs_app.backend.heartbeat_jobs(worker_id, timedelta(seconds=30))
        assert settled == _JOBS, (
            f"round {round_no}: only {settled}/{_JOBS} held rows were renewable "
            "once the drain released its row locks - a skipped lease was lost"
        )
        # The loop-liveness teeth: the renewal raced this round - it either
        # landed stamps (renewals) or its beats were starved by the drain's
        # row locks and recorded (failed_beats). A round with neither means
        # the loop never ran at all, which is the dead-renewal red. (A
        # starved round is real: one command budget burned while the drain
        # holds the rows, then the drain finishes and the loop exits before
        # the next beat - production tolerates exactly that shape.)
        assert renewals or failed_beats, f"round {round_no}: the renewal never ran"

        states = await _round_states(clean_pg_conn, schema, ids)
        for row in states:
            assert row["status"] == "running", (
                f"round {round_no}: job {row['id']} left running, found "
                f"{row['status']!r} - a lost lease or a lost cancel must "
                "not crash-reclaim a live row"
            )
            assert row["cancel_phase"] == 1, (
                f"round {round_no}: job {row['id']} has cancel_phase "
                f"{row['cancel_phase']} - the drain's request was lost"
            )
            assert row["requested"], (
                f"round {round_no}: job {row['id']} carries no cancel_requested_at"
            )
        events = await clean_pg_conn.fetch(
            f'SELECT job_id, count(*)::int AS n FROM "{schema}".job_events '
            "WHERE job_id = ANY($1::uuid[]) AND kind = 'cancel_request' "
            "GROUP BY job_id",
            ids,
        )
        assert len(events) == _JOBS, (
            f"round {round_no}: {_JOBS - len(events)} rows carry no cancel_request event"
        )
        assert all(r["n"] == 1 for r in events), (
            f"round {round_no}: a cancel_request event was double-applied"
        )

    assert not deadlocks, (
        f"REALIZED DEADLOCK between the heartbeat lease renewal and the "
        f"bulk-cancel running arm under inverted row orders: {deadlocks} - "
        "a 40P01 here is a heartbeat tick failure; three in a row isolate "
        "a healthy worker and crash-reclaim its fleet mid-cancel"
    )

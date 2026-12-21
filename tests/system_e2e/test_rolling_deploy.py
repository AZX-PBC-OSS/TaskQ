"""Lifecycle 1: a rolling deploy.

Generation A runs jobs while generation B boots; A drains and exits; B
takes ownership. Jobs in flight across the boundary must all terminate -
the deploy may change what serves the queue, never what happens to a job
already admitted.

The scenario: A boots and fills its slots with long jobs; B boots into
the same fleet (the new generation is live while the old one still holds
work - the overlap window every real deploy has); A is SIGTERMed and
drains; MORE jobs are enqueued during A's drain window, the shape a
deploy cannot pause; B must be the one that serves them.

System invariants: A exits cleanly (graceful drain, not a crash), every
job in flight at the SIGTERM reaches ``succeeded`` (drained to
completion, never abandoned, never re-run), the post-drain enqueues
terminate, and the conservation counter balances across the whole
population.
"""

# ruff: noqa: S608  # Why: schema is a fixture identifier validated at settings load; every value is $-bound.

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING, Any

import pytest

from tests.system_e2e._harness import (
    WorkerProc,
    graceful_stop,
    hold_ready_registration,
    read_ready_body,
    reap,
    spawn_worker,
    wait_registered,
    wait_worker_ready,
)
from tests.system_e2e._invariants import (
    assert_balanced,
    assert_effects_balance,
    delete_tagged,
)
from tests.system_e2e.actors import SysPayload, sys_fast, sys_slow

if TYPE_CHECKING:
    import asyncpg

    from taskq import TaskQ
    from taskq.testing.fixtures import ModulePgSchema

pytestmark = [pytest.mark.integration, pytest.mark.system]

_TAG = "sys-s1"


async def _wait_running(
    conn: asyncpg.Connection, schema: str, tag: str, want: int, cap_secs: float
) -> set[str]:
    """Block until ``want`` tagged jobs are running; return their ids."""
    deadline = time.monotonic() + cap_secs
    while time.monotonic() < deadline:
        rows = await conn.fetch(
            f'SELECT id FROM "{schema}".jobs '
            "WHERE tags @> ARRAY[$1::text] AND status = 'running'",
            tag,
        )
        if len(rows) >= want:
            return {str(r["id"]) for r in rows}
        await asyncio.sleep(0.05)
    raise AssertionError(f"fewer than {want} jobs claimed within {cap_secs}s")


@pytest.mark.timeout(240)
async def test_rolling_deploy_jobs_in_flight_across_the_boundary_all_terminate(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_client: TaskQ,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger

    worker_a: WorkerProc | None = None
    worker_b: WorkerProc | None = None
    try:
        # Generation A boots and fills its slots with long jobs.
        worker_a = spawn_worker(pg_dsn, schema, tag="s1-a")
        wait_worker_ready(worker_a)

        slow_handles = [
            await sys_client.enqueue(sys_slow, SysPayload(sleep=6.0), tags=[_TAG]) for _ in range(4)
        ]
        in_flight = await _wait_running(conn, schema, _TAG, want=4, cap_secs=30.0)
        # Running is only the claim write, not a consumer's registration:
        # establish that all four jobs entered A's registry before B boots.
        await wait_registered(worker_a, want=4, cap_secs=30.0)

        # Generation B boots into the live fleet: the deploy's overlap
        # window, both generations serving one queue.
        worker_b = spawn_worker(pg_dsn, schema, tag="s1-b")
        wait_worker_ready(worker_b)
        # B's boot can outlast A's six-second bodies. Recheck the actual
        # trigger premise instead of draining an already-idle A and passing
        # without exercising any job across the deploy boundary.
        await wait_registered(worker_a, want=4, cap_secs=1.0)

        # A is SIGTERMed with all four slots full: the drain begins, and
        # the deploy keeps enqueueing while it runs.
        rc = graceful_stop(worker_a, timeout=60.0)
        worker_a = None  # exited cleanly; nothing left to reap
        assert rc == 0, (
            f"generation A exited rc={rc} - the rolling deploy's drain was "
            "not graceful (a crashed or force-killed drain)"
        )

        for _ in range(3):
            await sys_client.enqueue(sys_fast, SysPayload(), tags=[_TAG])

        # The in-flight set must drain to completion, never abandoned.
        counts = await assert_balanced(conn, schema, _TAG)
        for job_id in in_flight:
            status = await conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', job_id
            )
            if status is None:
                status = await conn.fetchval(
                    f'SELECT status::text FROM "{schema}".jobs_archive WHERE id = $1',
                    job_id,
                )
            assert status == "succeeded", (
                f"in-flight job {job_id} ended {status!r} across the deploy "
                "boundary - the drain did not carry it to completion"
            )
        assert counts.get("succeeded", 0) == len(slow_handles) + 3, (
            f"the fleet did not complete every job it admitted: {counts}"
        )
        assert set(counts) <= {"succeeded"}, (
            f"a rolling deploy must not manufacture other outcomes: {counts}"
        )
        await assert_effects_balance(conn, schema, _TAG)
    finally:
        if worker_a is not None:
            reap(worker_a)
        if worker_b is not None:
            reap(worker_b)
        await delete_tagged(conn, schema, _TAG)


@pytest.mark.timeout(240)
async def test_rolling_deploy_waits_for_registration_before_graceful_stop(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_client: TaskQ,
    sys_ledger: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SIGTERM must not be sent to generation A while /ready still reports zero
    registered active_jobs: the rolling deploy must synchronize on generation A's
    registration handshake after _wait_running rather than signalling on the
    claim write alone."""
    import tests.system_e2e.test_rolling_deploy as mod

    with hold_ready_registration(monkeypatch, mod, worker_tag="s1-a") as held:
        await test_rolling_deploy_jobs_in_flight_across_the_boundary_all_terminate(
            pg_dsn,
            module_pg_schema,
            sys_client,
            sys_ledger,
        )

    assert not held.early_signals, (
        "SIGTERM was sent to generation A after _wait_running before waiting "
        "for /ready active_jobs registration"
    )
    assert held.registration_wait_observed.is_set(), (
        "generation A never polled /ready active_jobs to confirm job registration before signalling"
    )


@pytest.mark.timeout(240)
async def test_rolling_deploy_rejects_an_already_drained_generation_before_graceful_stop(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_client: TaskQ,
    sys_ledger: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A slow generation-B boot must not turn the in-flight drain into a no-op."""
    import tests.system_e2e.test_rolling_deploy as mod

    real_spawn_worker = mod.spawn_worker
    real_wait_ready = mod.wait_worker_ready
    real_graceful_stop = mod.graceful_stop
    workers_by_tag: dict[str, WorkerProc] = {}
    generation_b_stalled = False

    def _capturing_spawn_worker(*args: Any, **kwargs: Any) -> WorkerProc:
        worker = real_spawn_worker(*args, **kwargs)
        tag = kwargs.get("tag")
        if isinstance(tag, str):
            workers_by_tag[tag] = worker
        return worker

    def _wait_until_drained(worker: WorkerProc, *, cap_secs: float = 30.0) -> None:
        deadline = time.monotonic() + cap_secs
        last_active: object = None
        while time.monotonic() < deadline:
            if worker.poll() is not None:
                raise RuntimeError(
                    f"generation A exited rc={worker.returncode} while waiting for drain"
                )
            remaining = deadline - time.monotonic()
            body = read_ready_body(worker.sock_path, timeout=min(1.0, remaining))
            if body is not None:
                last_active = body.get("active_jobs")
                if last_active == 0:
                    return
            time.sleep(0.05)
        raise RuntimeError(
            f"generation A did not drain to active_jobs=0 within {cap_secs}s "
            f"(last active_jobs={last_active!r})"
        )

    def _delayed_generation_b_ready(worker: WorkerProc) -> None:
        nonlocal generation_b_stalled
        real_wait_ready(worker)
        if worker is workers_by_tag.get("s1-b"):
            worker_a = workers_by_tag.get("s1-a")
            if worker_a is None:
                raise RuntimeError("generation A handle was not captured before generation B boot")
            # Hold generation B's boot boundary until generation A actually
            # reports zero active jobs, regardless of body length or host load.
            _wait_until_drained(worker_a)
            generation_b_stalled = True

    def _require_in_flight_slots_at_stop(worker: WorkerProc, timeout: float = 60.0) -> int:
        if worker is workers_by_tag.get("s1-a"):
            body = read_ready_body(worker.sock_path)
            active_jobs = body.get("active_jobs") if body is not None else None
            if active_jobs != 4:
                raise RuntimeError(
                    "generation A was signalled after its in-flight jobs drained: "
                    f"/ready active_jobs={active_jobs!r}"
                )
        return real_graceful_stop(worker, timeout=timeout)

    monkeypatch.setattr(mod, "spawn_worker", _capturing_spawn_worker)
    monkeypatch.setattr(mod, "wait_worker_ready", _delayed_generation_b_ready)
    monkeypatch.setattr(mod, "graceful_stop", _require_in_flight_slots_at_stop)
    with pytest.raises(AssertionError, match=r"did not report 4 registered job\(s\)"):
        await test_rolling_deploy_jobs_in_flight_across_the_boundary_all_terminate(
            pg_dsn,
            module_pg_schema,
            sys_client,
            sys_ledger,
        )
    assert generation_b_stalled, "generation A failed before the slow-B boundary was reached"

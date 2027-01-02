"""The fleet demo's orchestrator: one script, eight acts, real services.

Run from the repo root:

    uv run python -m examples.fleet_demo.run_demo

By default the script brings up the demo's own Postgres 18 + Redis Compose
stack (project ``taskq-fleet-demo``, Postgres on port 5433, Redis on port
6380), applies migrations, runs real worker subprocesses, and walks the
fleet story through them:

  1. enqueue, dispatch, and succeed
  2. rate limiting: the token bucket and GCRA window denials, each with its
     Retry-After, and the job rows they reschedule
  3. the operator cancel: the ownership verdict, cancelled and never abandoned
  4. the cron tick budget (budget deferral) and the catch-up window (budget
     skipping, then the sequential catch-up crawl)
  5. the deploy story: SIGTERM mid-job, so the job is interrupted and
     released and a deploy never terminalises a row
  6. ``taskq doctor`` on a deliberately sick config: the finding families
  7. ``taskq insights`` reading the same run back
  8. the workflow: the doc-ingest shape's smallest leg on a replacement worker

Set both ``TASKQ_PG_DSN`` and ``TASKQ_REDIS_URL`` to use externally managed
services and bypass Docker Compose. Pass ``--acts`` with a comma-separated
list of act numbers (for example ``--acts 1`` or ``--acts 1,2``) or ``all``
to choose which acts run. Act 0 (infrastructure setup and migrations) always
runs first.

Every act prints the worker's own structlog events as its proof. Nothing
here talks to anything but Postgres and Redis.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import asyncpg

from examples._demo_runtime import (
    WorkerProcess,
    close_pool,
    finish_cleanup,
    run_with_termination,
    wait_for_worker_exit,
    wait_until,
)
from examples.fleet_demo.runtime import (
    FleetEnvironment,
    log_contains_event,
    resolve_environment,
    run_compose,
    run_taskq_cli,
    running_fleet_worker,
    wait_for_worker_ready,
)
from taskq import new_uuid

ALL_ACTS: tuple[int, ...] = tuple(range(1, 9))
WORKER_ACTS: frozenset[int] = frozenset({1, 2, 3, 4, 5})
BANNER = f"\n{'=' * 72}\n"


def _parse_acts(value: str) -> tuple[int, ...]:
    text = value.strip()
    if text.lower() == "all":
        return ALL_ACTS
    selected: list[int] = []
    for part in text.split(","):
        token = part.strip()
        if not token:
            raise argparse.ArgumentTypeError("--acts contains an empty act number")
        try:
            number = int(token)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"act {token!r} is not a number from 1 to 8") from exc
        if number not in ALL_ACTS:
            raise argparse.ArgumentTypeError(f"act {number} is outside 1 to 8")
        if number not in selected:
            selected.append(number)
    if not selected:
        raise argparse.ArgumentTypeError("--acts must name at least one act")
    return tuple(sorted(selected))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.fleet_demo.run_demo",
        description="Run the narrated fleet demo against PostgreSQL and Redis.",
    )
    parser.add_argument(
        "--acts",
        type=_parse_acts,
        default=ALL_ACTS,
        help="Comma-separated act numbers from 1 to 8, or 'all' (default).",
    )
    return parser


def _banner(title: str) -> None:
    print(f"{BANNER}{title}\n{'-' * 72}")


def _worker_log_lines(log_path: Path, needle: str) -> list[str]:
    """Every worker-log line whose JSON event field matches *needle*."""
    hits: list[str] = []
    try:
        text = log_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return hits
    for line in text.splitlines():
        if f'"event":"{needle}"' in line:
            hits.append(line)
    return hits


def _print_log_events(log_path: Path, needle: str, *, limit: int = 4) -> int:
    hits = _worker_log_lines(log_path, needle)
    print(f"  worker events '{needle}': {len(hits)}")
    for line in hits[-limit:]:
        row = json.loads(line)
        keep = {
            key: row[key]
            for key in (
                "event",
                "actor",
                "bucket_name",
                "backend",
                "allowed",
                "remaining",
                "retry_after_seconds",
                "skipped_slots",
                "skipped_slots_partial",
                "next_fire_at",
                "schedule_id",
            )
            if key in row
        }
        print(f"    {keep}")
    return len(hits)


async def _wait_for_status(
    handle: Any,
    want: str,
    *,
    worker: WorkerProcess,
    budget_s: float = 30.0,
) -> str:
    """Wait for a job handle to reach *want* while its worker is alive."""

    async def _probe() -> str | None:
        status = str(await handle.status())
        return status if status == want else None

    return await wait_until(
        f"job {handle.job_id} to reach {want}",
        _probe,
        budget_seconds=budget_s,
        worker=worker,
    )


async def _execute_sql(
    environment: FleetEnvironment,
    sql: str,
    *args: object,
) -> None:
    conn = await asyncpg.connect(environment.pg_dsn)
    try:
        await conn.execute(sql, *args)
    finally:
        await conn.close()


async def _wait_for_log_event(
    log_path: Path,
    event: str,
    *,
    worker: WorkerProcess,
    budget_seconds: float,
) -> None:
    await wait_until(
        f"worker log event {event!r}",
        lambda: asyncio.to_thread(log_contains_event, log_path, event) or None,
        budget_seconds=budget_seconds,
        worker=worker,
    )


# The acts


async def act0_infrastructure(environment: FleetEnvironment) -> None:
    if environment.uses_compose:
        _banner("ACT 0 - infrastructure: compose up + migrate up")
        print("  docker compose -p taskq-fleet-demo up -d --wait ...")
        await run_compose(["up", "-d", "--wait"])
    else:
        _banner("ACT 0 - infrastructure: external services + migrate up")
        print("  using external PostgreSQL and Redis from TASKQ_PG_DSN and TASKQ_REDIS_URL")
    print("  taskq migrate up ...")
    output = await run_taskq_cli(environment, ["migrate", "up"])
    applied = [line.strip() for line in output.splitlines() if line.strip().endswith(".sql")]
    print(f"  migrations applied: {len(applied)}")


async def act1_enqueue_dispatch(
    environment: FleetEnvironment,
    worker: WorkerProcess,
    log_path: Path,
) -> None:
    _banner("ACT 1 - enqueue, dispatch, and succeed")
    from examples.fleet_demo.actors import ShipPayload, ship_order
    from taskq import TaskQ

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        handles = [
            await tq.enqueue(ship_order, ShipPayload(order_id=f"ORD-{1000 + index}"))
            for index in range(3)
        ]
        print(
            f"  enqueued {len(handles)} ship_order jobs: "
            f"{[str(handle.job_id)[:8] for handle in handles]}"
        )
        for handle in handles:
            status = await _wait_for_status(handle, "succeeded", worker=worker)
            print(f"    {str(handle.job_id)[:8]} -> {status}")

    print("\n  the worker's own dispatch and state events for the last job:")
    for line in _worker_log_lines(log_path, "dispatch")[-1:]:
        print(f"    {line[:160]}...")
    for line in _worker_log_lines(log_path, "state-change")[-2:]:
        print(f"    {line[:160]}...")


async def act2_rate_limiting(
    environment: FleetEnvironment,
    worker: WorkerProcess,
    log_path: Path,
) -> None:
    _banner("ACT 2 - rate limiting: the denial and the Retry-After")
    from examples.fleet_demo.actors import MeterPayload, token_metered, window_metered
    from taskq import TaskQ

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        token_jobs = [
            await tq.enqueue(token_metered, MeterPayload(batch="token")) for _ in range(6)
        ]
        window_jobs = [
            await tq.enqueue(window_metered, MeterPayload(batch="window")) for _ in range(6)
        ]
        print(
            "  enqueued 6 token_metered (bucket: capacity 2, refill 1/s) + "
            "6 window_metered (GCRA: 3 per 15s)"
        )
        for handle in (*token_jobs, *window_jobs):
            status = await _wait_for_status(handle, "succeeded", worker=worker, budget_s=60.0)
            print(f"    {str(handle.job_id)[:8]} -> {status}")

    print("\n  the registry's decision log: each denial carries its Retry-After")
    _print_log_events(log_path, "rate-limit-decision", limit=6)

    print("\n  what the denial did to the job rows: a denied dispatch re-pends the")
    print("  row as 'scheduled' after retry jitter spreads the retry_after hint, never")
    print("  consuming retry budget. The insights wait split below reads these")
    print("  rows as the 'deferred' segment.")
    insight = await run_taskq_cli(
        environment,
        ["insights", "wait", "--window", "1h"],
    )
    print("  " + insight.strip().replace("\n", "\n  "))


async def act3_operator_cancel(
    environment: FleetEnvironment,
    worker: WorkerProcess,
    log_path: Path,
) -> None:
    _banner("ACT 3 - the operator cancel: the ownership verdict")
    from examples.fleet_demo.actors import LongHaulPayload, long_haul
    from taskq import TaskQ

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        handle = await tq.enqueue(long_haul, LongHaulPayload(seconds=45))
        print(f"  enqueued long_haul {str(handle.job_id)[:8]} (45s of work)")
        status = await _wait_for_status(handle, "running", worker=worker)
        print(f"    row is {status}")
        job_id = str(handle.job_id)

    print("\n  the operator cancels it through the CLI:")
    output = await run_taskq_cli(
        environment,
        ["job", "cancel", job_id, "--reason", "operator drill"],
    )
    print("  " + output.strip().replace("\n", "\n  "))

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        handle = await tq.get(job_id)
        if handle is None:
            raise RuntimeError(f"job {job_id} disappeared after the cancel request")
        status = await _wait_for_status(handle, "cancelled", worker=worker)
        print(f"\n  the row terminalised: {status}")
        print("    the verdict is 'cancelled': an operator cancel owns the row;")
        print("    'abandoned' is never its outcome, and the cancel bookkeeping")
        print("    (cancel_requested_at, cancel_phase) stays on the row. The")
        print("    operator-vs-shutdown origin is the worker's routing stamp;")
        print("    act 5's cancel_origin_counts event is where a shutdown origin")
        print("    surfaces.")

    print("\n  the job's event trail (the cancel_request entry with the operator's reason):")
    events = await run_taskq_cli(environment, ["job", "events", job_id])
    for line in events.splitlines():
        if line.strip():
            print(f"    {line.strip()[:170]}")


async def act4_cron_budget(
    environment: FleetEnvironment,
    worker: WorkerProcess,
    log_path: Path,
) -> None:
    _banner("ACT 4 - the cron tick budget and the catch-up window")
    print("  three cron schedules are live (every worker startup registers them):")
    print("    cron_digest      */15  - fast factory, the honest peer")
    print("    cron_greedy_one  */5   - factory burns 4.0s of the tick's 4.5s funded budget")
    print("    cron_greedy_two  */5   - same; the tick can fund ONE of the two")
    print()
    print("  watching the leader's cron loop for 12s ...")
    await asyncio.sleep(12)
    if not worker.is_running():
        raise RuntimeError(
            f"worker exited while observing cron budgets; log tail:\n{worker.log_tail()}"
        )
    print("\n  the tick-budget refusal: every tick that fires a greedy factory")
    print("  leaves a leftover (~0.45s) below the minimum fundable grant (a")
    print("  quarter of the funded budget), so the NEXT schedule in the tick's")
    print("  plan (the other greedy, and the honest digest peer on greedy ticks)")
    print("  is DEFERRED: next_fire_at advances one cadence, no strike, no retry")
    print("  budget burned:")
    _print_log_events(log_path, "cron-fire-budget-deferred", limit=4)

    print("\n  -- the catch-up window's BUDGET SKIPPING --")
    print("  the operator mutes the monopolizers (and lets the in-flight tick's")
    print("  own next_fire_at write settle, because an operator replay that raced")
    print("  the leader's suppression commit would be clobbered by it):")
    await _execute_sql(
        environment,
        f'UPDATE "{environment.schema}".cron_schedules SET enabled = false '  # noqa: S608  # Why: only the validated schema identifier is interpolated; the actor pattern is bound.
        "WHERE actor LIKE $1",
        "cron_greedy%",
    )
    await asyncio.sleep(6)
    print("  now replay cron_digest's clock 65 minutes into the past, OUTSIDE")
    print("  the 1h catch-up window. The tick admits it lost the race: it drops")
    print("  every owed slot and hops to the next future occurrence (the window")
    print("  acting as a budget: it bounds how far back the fleet will pay):")
    await _execute_sql(
        environment,
        f'UPDATE "{environment.schema}".cron_schedules '  # noqa: S608  # Why: only the validated schema identifier is interpolated; the actor name is bound.
        "SET next_fire_at = now() - interval '65 minutes' WHERE actor = $1",
        "cron_digest",
    )
    await _wait_for_log_event(
        log_path,
        "cron missed slots skipped",
        worker=worker,
        budget_seconds=45.0,
    )
    _print_log_events(log_path, "cron missed slots skipped", limit=2)

    print("\n  -- the catch-up CRAWL --")
    print("  now the replay lands INSIDE the window: 75 seconds back at a 15s")
    print("  cadence = 5 owed slots. Each tick fires the oldest owed slot and")
    print("  advances next_fire_at by one cadence, the sequential catch-up crawl,")
    print("  no budget consumed, no retry spent:")
    await asyncio.sleep(6)
    digest_fires_before = len(
        [
            line
            for line in _worker_log_lines(log_path, "cron fired")
            if '"actor":"cron_digest"' in line
        ]
    )
    await _execute_sql(
        environment,
        f'UPDATE "{environment.schema}".cron_schedules '  # noqa: S608  # Why: only the validated schema identifier is interpolated; the actor name is bound.
        "SET next_fire_at = now() - interval '75 seconds' WHERE actor = $1",
        "cron_digest",
    )
    await asyncio.sleep(9)
    fires = _worker_log_lines(log_path, "cron fired")
    crawl = [line for line in fires if '"actor":"cron_digest"' in line][digest_fires_before:]
    print(f"  digest 'cron fired' events during the crawl: {len(crawl)}")
    for line in crawl[:6]:
        row = json.loads(line)
        print(
            f"    actor={row['actor']} fired_at={row['timestamp'][11:19]} "
            f"skipped_slots={row['skipped_slots']}"
        )
    if len(crawl) > 6:
        print(f"    ... and {len(crawl) - 6} more")


async def act5_sigterm_deploy(
    environment: FleetEnvironment,
    worker: WorkerProcess,
    log_path: Path,
) -> None:
    _banner("ACT 5 - the deploy story: SIGTERM mid-job")
    print("  a deploy is an infrastructure event: it never terminalises a job.")
    from examples.fleet_demo.actors import LongHaulPayload, long_haul
    from taskq import TaskQ

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        handle = await tq.enqueue(long_haul, LongHaulPayload(seconds=45))
        status = await _wait_for_status(handle, "running", worker=worker)
        print(f"  enqueued long_haul {str(handle.job_id)[:8]}, row is {status}")
        job_id = str(handle.job_id)

    print("\n  SIGTERM #1 (the deploy arrives) ...")
    os.kill(worker.pid, signal.SIGTERM)
    await asyncio.sleep(1.5)
    print("  SIGTERM #2 (the orchestrator's escalation probe) ...")
    try:
        os.kill(worker.pid, signal.SIGTERM)
    except ProcessLookupError:
        print("    (worker already exited)")
    code = await wait_for_worker_exit(worker)
    print(f"  worker exited (code {code})")
    await asyncio.sleep(1)

    print("\n  the shutdown orchestration's phases, from the worker log:")
    for line in _worker_log_lines(log_path, "shutdown-phase"):
        row = json.loads(line)
        detail = {
            key: row[key]
            for key in ("phase", "active_jobs_count", "cancel_origin_counts")
            if key in row
        }
        print(f"    {detail}")

    async with TaskQ(
        dsn=environment.pg_dsn,
        schema=environment.schema,
        enable_redis=False,
    ) as tq:
        handle = await tq.get(job_id)
        if handle is None:
            raise RuntimeError(f"job {job_id} disappeared during the deploy")
        row = await handle.refresh()
        print(f"\n  the interrupted job's row after the deploy: status={row.status}")
        print("    released back to the fleet with its spent attempt standing,")
        print("    NOT failed, NOT abandoned: nobody lied about what happened.")


async def act6_doctor(environment: FleetEnvironment) -> None:
    _banner("ACT 6 - taskq doctor on a deliberately sick config")
    print("  the worker is DOWN (act 5's deploy took it). Staging the sickness:")
    print("    1. a leftover operator tune: max_pending 1 below max_concurrent 4")
    output = await run_taskq_cli(
        environment,
        [
            "actor-config",
            "set",
            "ship_order",
            "--max-concurrent",
            "4",
            "--max-pending",
            "1",
        ],
    )
    last_line = output.strip().splitlines()[-1] if output.strip() else ""
    print("       " + last_line[:150])
    print("    2. a stale queues row capping a queue no actor is assigned to")
    output = await run_taskq_cli(
        environment,
        ["queues", "set-max-concurrent", "legacy-ingest", "--max-concurrent", "4"],
    )
    print(f"       {output.strip()[:150]}")
    print("    3. a typo'd TASKQ_ env var (set for the doctor invocation)")
    print("    4. a platform stop grace of 1s (below the modelled worst case)")
    print("    5. offline_meter: in the doctor's registry only, its queue never")
    print("       subscribed, so a second actor with no stored actor_config row")
    print("    6. ghost_job: in the doctor's registry, absent from the worker's,")
    print("       so it has no stored actor_config row")
    await asyncio.sleep(8)

    print("\n  the report (read-only, exit 0, safe mid-incident):")
    output = await run_taskq_cli(
        environment,
        [
            "doctor",
            "--actors",
            "examples.fleet_demo.actors:SICK_ACTORS",
            "--platform-grace-seconds",
            "1",
        ],
        extra_env={"TASKQ_NOT_A_REAL_KNOB": "1"},
    )
    print("  " + output.strip().replace("\n", "\n  "))


async def act7_insights(environment: FleetEnvironment) -> None:
    _banner("ACT 7 - taskq insights reads the same run back")
    output = await run_taskq_cli(environment, ["insights"])
    print("  " + output.strip().replace("\n", "\n  "))
    print(
        "\n  wait: the 'deferred' segment IS the rate-limit act, rows whose\n"
        "  scheduled_at a Retry-After moved forward. balance: the worker is\n"
        "  down, so the fleet shows 'no capacity'. cron: the digest schedule's\n"
        "  ledger, fires vs cleared, the same run the acts above produced."
    )


async def act8_workflow(
    environment: FleetEnvironment,
    worker: WorkerProcess,
) -> None:
    _banner("ACT 8 - the workflow: the doc-ingest shape's smallest leg")
    from examples.fleet_demo.workflows import wf_app
    from taskq.workflows import FlowRunner, HitlClient

    pool = await asyncpg.create_pool(environment.pg_dsn, min_size=1, max_size=3)
    assert pool is not None
    try:
        compiled = wf_app.get("fleet_doc_ingest")
        runner = FlowRunner(compiled, pool, environment.schema)
        claim = await runner.create_flow()
        run_id = str(claim.flow_id)
        print(f"  run {run_id[:8]}... created (the fleet worker executes the rows)")
        print("  waiting for the review hold...")

        import uuid as uuid_mod

        parsed = uuid_mod.UUID(run_id)

        async def _held_signal() -> Any:
            async with pool.acquire() as conn:
                return await conn.fetchval(
                    f'SELECT id FROM "{environment.schema}".wf_signals '  # noqa: S608  # Why: the schema is the demo's validated identifier; the workflow id is bound.
                    "WHERE workflow_id = $1 AND status = 'held' LIMIT 1",
                    parsed,
                )

        hold_id = await wait_until(
            "the run to hold at the review gate",
            _held_signal,
            budget_seconds=120.0,
            worker=worker,
        )
        print(f"  HELD at the review (hold {str(hold_id)[:8]}...), the typed resolve:")
        hitl = HitlClient(pool, schema=environment.schema)
        resolved_holds: set[str] = set()

        async def _advance_run() -> str | None:
            async with pool.acquire() as conn:
                root = await conn.fetchval(
                    f'SELECT status::text FROM "{environment.schema}".jobs WHERE id = $1',  # noqa: S608  # Why: the demo's validated schema identifier; the job id is bound.
                    parsed,
                )
            text = str(root) if root is not None else None
            if text in ("succeeded", "failed", "cancelled"):
                return text
            for hold in await hitl.list(run_id):
                hold_id_text = str(hold.hold_id)
                if hold_id_text in resolved_holds:
                    continue
                delivery = await hitl.resolve(
                    hold.hold_id,
                    {"verdict": "approve", "note": "the fleet demo's resolve"},
                )
                if delivery.status != "delivered":
                    raise RuntimeError(
                        f"review hold {hold_id_text} was {delivery.status!r}, not delivered"
                    )
                resolved_holds.add(hold_id_text)
                print(f"  resolved hold {hold_id_text[:8]}... -> {delivery.status}")
            return None

        print("  waiting for the completion...")
        root = await wait_until(
            "the workflow run to reach a terminal status",
            _advance_run,
            budget_seconds=120.0,
            worker=worker,
        )
        print(f"  run -> {root}")
        if root != "succeeded":
            raise RuntimeError(f"the fleet's workflow run ended {root!r}, not succeeded")
        print(
            "\n  the operator's surfaces for this run:\n"
            f"    taskq flows status {run_id}\n"
            f"    taskq flows holds {run_id}\n"
            "    the admin's run page: the graph, the holds, and the audit trail"
        )
    finally:
        await close_pool(pool)


async def act_cleanup(environment: FleetEnvironment) -> None:
    if not environment.uses_compose:
        print("\n  external services left untouched (no Docker Compose stack owned by this run).")
        return
    _banner("CLEANUP - compose down -v (leave no volume behind)")
    print("  docker compose -p taskq-fleet-demo down -v ...")
    await run_compose(["down", "-v"])
    print("  demo containers and volume dropped: nothing left running.")


async def _run_acts(environment: FleetEnvironment, acts: tuple[int, ...], log_dir: Path) -> int:
    try:
        await act0_infrastructure(environment)
        first_worker_acts = [act for act in acts if act in WORKER_ACTS]
        if first_worker_acts:
            first_log = log_dir / f"worker-{new_uuid()}.log"
            async with running_fleet_worker(environment, log_path=first_log) as worker:
                await wait_for_worker_ready(worker, first_log)
                print(f"  worker pid {worker.pid}, log {first_log}")
                print("  worker is up and in its live loop")
                for act in first_worker_acts:
                    if act == 1:
                        await act1_enqueue_dispatch(environment, worker, first_log)
                    elif act == 2:
                        await act2_rate_limiting(environment, worker, first_log)
                    elif act == 3:
                        await act3_operator_cancel(environment, worker, first_log)
                    elif act == 4:
                        await act4_cron_budget(environment, worker, first_log)
                    elif act == 5:
                        await act5_sigterm_deploy(environment, worker, first_log)
        if 6 in acts:
            await act6_doctor(environment)
        if 7 in acts:
            await act7_insights(environment)
        if 8 in acts:
            workflow_log = log_dir / f"worker-{new_uuid()}.log"
            async with running_fleet_worker(environment, log_path=workflow_log) as worker:
                await wait_for_worker_ready(worker, workflow_log)
                print(f"\n  replacement worker pid {worker.pid} started for act 8")
                await act8_workflow(environment, worker)
        return 0
    finally:
        await finish_cleanup(act_cleanup(environment))


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    namespace = parser.parse_args(list(argv) if argv is not None else None)
    acts = namespace.acts
    assert isinstance(acts, tuple)
    try:
        environment = resolve_environment()
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    with tempfile.TemporaryDirectory(prefix="taskq-fleet-demo-") as tmp:
        return asyncio.run(run_with_termination(lambda: _run_acts(environment, acts, Path(tmp))))


if __name__ == "__main__":
    raise SystemExit(main())

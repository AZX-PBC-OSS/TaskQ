"""Multi-process proofs for live PostgreSQL role rotation and Redis replacement.

A leader worker and a follower worker run against two real PostgreSQL roles
whose username and password pair is published through a rotating credential
provider. While gated jobs admitted through a shared keyed Redis rate limit
are in flight on both workers, the test publishes the second role, retires the
first role's password, and sends SIGHUP to both processes. It proves the
workers rotate every factory-backed pool, all three leader connections
(``leader_conn``, ``_leader_monitor_conn``, ``_cron_conn``), the follower's
leader connection, and the Redis client in place without demotion, with a
stable ``elected_at``, with the fleet's baseline connection count now under
the second role and none under the first, with no false demotion warnings, and
with every in-flight and queued job completing successfully.

The scope is real PostgreSQL role credential rotation plus Redis client
replacement over a static Redis URL (no Redis ACL coupling). Partial factory
failure, cancellation, fencing, and race matrices stay in
``tests/test_leader_integration.py``, ``tests/test_leader_reload.py``, and
``tests/test_reload_credentials.py``.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import asyncpg
import pytest
import pytest_asyncio
import redis.asyncio as redis_async

from taskq import TaskQ
from taskq.ratelimit import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema
from tests.system_e2e._credential_isolation_app import (
    RELOAD_FOLLOWER_QUEUE,
    RELOAD_LEADER_QUEUE,
    RELOAD_RATE_BASE,
    RELOAD_RATE_TENANT,
    ReloadWorkPayload,
    WorkerObservationPayload,
    credential_reload_follower_job,
    credential_reload_follower_observation,
    credential_reload_leader_job,
    credential_reload_leader_observation,
)
from tests.system_e2e._credential_isolation_support import (
    CREDENTIAL_FILE_ENV,
    CREDENTIAL_PROVIDER_REF,
    parse_job_result,
    read_log_events,
    reset_scenario_schema,
    rotating_roles,
    spawn_scenario_worker,
    wait_for_job_terminal,
    worker_scoped_dsn,
)
from tests.system_e2e._harness import (
    BOOT_READY_BOUND_S,
    WorkerProc,
    graceful_stop,
    reap,
    wait_until,
)

pytestmark = [pytest.mark.system, pytest.mark.integration]

_TAG = "credential-reload"


@pytest_asyncio.fixture(autouse=True)
async def _clean_schema(pg_dsn: str, module_pg_schema: ModulePgSchema) -> Any:
    conn = await asyncpg.connect(pg_dsn)
    try:
        await reset_scenario_schema(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()
    yield


def _role_dsn(pg_dsn: str, role: str, password: str) -> str:
    parsed = urlsplit(pg_dsn)
    hostspec = parsed.netloc.rpartition("@")[2]
    netloc = f"{quote(role, safe='')}:{quote(password, safe='')}@{hostspec}"
    return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


async def _connection_count(conn: asyncpg.Connection, schema: str, role: str) -> int:
    return int(
        await conn.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity "
            "WHERE datname = current_database() AND application_name = $1 AND usename = $2",
            schema,
            role,
        )
    )


async def _scoped_usernames(conn: asyncpg.Connection, schema: str) -> set[str]:
    rows = await conn.fetch(
        "SELECT DISTINCT usename::text AS usename FROM pg_stat_activity "
        "WHERE datname = current_database() AND application_name = $1",
        schema,
    )
    return {str(row["usename"]) for row in rows}


async def _leader_row(conn: asyncpg.Connection, schema: str) -> asyncpg.Record:
    row = await conn.fetchrow(
        f'SELECT worker_id::text AS worker_id, elected_at FROM "{schema}".maintenance_leader '
        "WHERE singleton = true"
    )
    assert row is not None, "no maintenance leader row exists"
    return row


async def _observe_worker(
    client: TaskQ,
    conn: asyncpg.Connection,
    schema: str,
    actor_ref: Any,
    *,
    queue: str,
    workers: Sequence[WorkerProc] | None = None,
) -> dict[str, Any]:
    handle = await client.enqueue(actor_ref, WorkerObservationPayload(), queue=queue, tags=[_TAG])
    row = await wait_for_job_terminal(conn, schema, handle.job_id, workers=workers)
    assert row["status"] == "succeeded", f"worker observation job failed: {dict(row)}"
    return parse_job_result(row)


def _events_named(log_path: Path, event_name: str) -> list[dict[str, Any]]:
    return [event for event in read_log_events(log_path) if event.get("event") == event_name]


def _assert_reload_summary(
    events: list[dict[str, Any]],
    *,
    expected_resources: set[str],
    forbidden_resources: set[str],
) -> None:
    assert events, "the worker never logged credentials-reloaded"
    summary = events[-1]
    resources = {str(resource) for resource in summary.get("resources", [])}
    failed = [str(resource) for resource in summary.get("failed", [])]
    assert failed == [], f"credential reload reported failed resources: {failed}"
    missing = expected_resources - resources
    assert not missing, f"credential reload skipped resources: {sorted(missing)} ({resources})"
    extra = forbidden_resources & resources
    assert not extra, f"credential reload rotated non-owned resources: {sorted(extra)}"


def _assert_objects_rotated(before: dict[str, Any], after: dict[str, Any]) -> None:
    before_ids = before["object_ids"]
    after_ids = after["object_ids"]
    assert isinstance(before_ids, dict) and isinstance(after_ids, dict)
    for key in (
        "dispatcher_pool",
        "heartbeat_pool",
        "worker_pool",
        "notify_conn",
        "leader_conn",
        "redis_client",
    ):
        assert before_ids.get(key) is not None, f"baseline process never held {key}"
        assert after_ids.get(key) is not None, f"rotated process never held {key}"
        assert after_ids[key] != before_ids[key], f"{key} was not replaced by the credential reload"


def _assert_pids_rotated(
    before: dict[str, Any],
    after: dict[str, Any],
    *,
    keys: tuple[str, ...],
    absent_keys: tuple[str, ...] = (),
) -> list[int]:
    before_pids = before["leader_conn_pids"]
    after_pids = after["leader_conn_pids"]
    assert isinstance(before_pids, dict) and isinstance(after_pids, dict)
    rotated: list[int] = []
    for key in keys:
        old_pid = before_pids.get(key)
        new_pid = after_pids.get(key)
        assert isinstance(old_pid, int), f"baseline process never held {key} (pid={old_pid!r})"
        assert isinstance(new_pid, int), f"rotated process never held {key} (pid={new_pid!r})"
        assert new_pid != old_pid, f"{key} kept server pid {old_pid} across the reload"
        rotated.append(new_pid)
    for key in absent_keys:
        assert before_pids.get(key) is None, f"follower held unexpected {key} before reload"
        assert after_pids.get(key) is None, f"follower held unexpected {key} after reload"
    return rotated


@pytest.mark.timeout(360)
async def test_sighup_rotates_roles_leader_connections_and_redis_client(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_ledger: asyncpg.Connection,
    redis_url: str,
    tmp_path: Path,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger
    workers: list[WorkerProc] = []
    log_dir = tmp_path / "worker-logs"
    log_dir.mkdir()

    async with rotating_roles(pg_dsn, schema, tmp_path) as roles:
        leader_log = log_dir / "leader.log"
        follower_log = log_dir / "follower.log"
        try:
            base_env = {
                "TASKQ_PG_DSN": worker_scoped_dsn(pg_dsn, schema),
                "TASKQ_PG_CREDENTIAL_PROVIDER": CREDENTIAL_PROVIDER_REF,
                CREDENTIAL_FILE_ENV: str(roles.credential_file),
                "TASKQ_REDIS_URL": redis_url,
                "TASKQ_RELOAD_INTERVAL": "3600",
                "TASKQ_LEADER_LEASE": "30.0",
                "TASKQ_MAX_CONCURRENCY": "1",
                "TASKQ_DISPATCHER_POOL_SIZE": "1",
                "TASKQ_HEARTBEAT_POOL_SIZE": "1",
            }
            leader, leader_id = await spawn_scenario_worker(
                conn,
                pg_dsn,
                schema,
                "cred-reload-leader",
                {**base_env, "TASKQ_QUEUES": RELOAD_LEADER_QUEUE},
                log_sink=str(leader_log),
            )
            workers.append(leader)
            await wait_until(
                "the first worker never became maintenance leader",
                lambda: _is_leader(conn, schema, leader_id),
                cap_secs=BOOT_READY_BOUND_S,
                workers=workers,
            )
            follower, follower_id = await spawn_scenario_worker(
                conn,
                pg_dsn,
                schema,
                "cred-reload-follower",
                {**base_env, "TASKQ_QUEUES": RELOAD_FOLLOWER_QUEUE},
                log_sink=str(follower_log),
            )
            workers.append(follower)
            assert follower_id != leader_id
            assert str((await _leader_row(conn, schema))["worker_id"]) == leader_id

            async with TaskQ(dsn=pg_dsn, schema=schema, enable_redis=False) as client:
                leader_before = await _observe_worker(
                    client,
                    conn,
                    schema,
                    credential_reload_leader_observation,
                    queue=RELOAD_LEADER_QUEUE,
                    workers=workers,
                )
                follower_before = await _observe_worker(
                    client,
                    conn,
                    schema,
                    credential_reload_follower_observation,
                    queue=RELOAD_FOLLOWER_QUEUE,
                    workers=workers,
                )
                assert leader_before["is_leader"] is True
                assert leader_before["demotion_count"] == 0
                assert isinstance(leader_before["elected_at"], str)
                assert follower_before["is_leader"] is False
                assert follower_before["demotion_count"] == 0
                assert follower_before["elected_at"] is None
                leader_elected_at = str((await _leader_row(conn, schema))["elected_at"])

                baseline = await _connection_count(conn, schema, roles.first_role)
                assert baseline > 0, (
                    "the workers reported no baseline connections under the first role"
                )
                assert await _scoped_usernames(conn, schema) == {roles.first_role}

                await conn.execute(
                    f'INSERT INTO "{schema}".credential_gates (gate_id) VALUES ($1)',
                    "reload",
                )
                leader_jobs = [
                    await client.enqueue(
                        credential_reload_leader_job,
                        ReloadWorkPayload(gate_id="reload"),
                        queue=RELOAD_LEADER_QUEUE,
                        tags=[_TAG],
                    )
                    for _ in range(2)
                ]
                follower_jobs = [
                    await client.enqueue(
                        credential_reload_follower_job,
                        ReloadWorkPayload(gate_id="reload"),
                        queue=RELOAD_FOLLOWER_QUEUE,
                        tags=[_TAG],
                    )
                    for _ in range(2)
                ]
                load_job_ids = [
                    *(handle.job_id for handle in leader_jobs),
                    *(handle.job_id for handle in follower_jobs),
                ]

                async def _started_count() -> int:
                    return int(
                        await conn.fetchval(
                            f'SELECT count(*)::int FROM "{schema}".sys_effects '
                            "WHERE job_id = ANY($1::uuid[]) AND kind = 'start'",
                            load_job_ids,
                        )
                    )

                async def _two_started() -> bool:
                    return await _started_count() == 2

                await wait_until(
                    "two gated keyed-rate-limited jobs must be in flight, one per worker",
                    _two_started,
                    cap_secs=60.0,
                    interval_secs=0.1,
                    workers=workers,
                )
                running_workers = await conn.fetch(
                    f'SELECT DISTINCT locked_by_worker::text AS worker_id FROM "{schema}".jobs '
                    "WHERE id = ANY($1::uuid[]) AND status = 'running'",
                    load_job_ids,
                )
                assert {str(row["worker_id"]) for row in running_workers} == {
                    leader_id,
                    follower_id,
                }

                await roles.rotate_to_second()
                os.kill(leader.proc.pid, signal.SIGHUP)
                os.kill(follower.proc.pid, signal.SIGHUP)

                leader_reload_events = await wait_until(
                    "the leader worker never logged credentials-reloaded",
                    lambda: _events_named(leader_log, "credentials-reloaded") or None,
                    cap_secs=60.0,
                    workers=workers,
                )
                follower_reload_events = await wait_until(
                    "the follower worker never logged credentials-reloaded",
                    lambda: _events_named(follower_log, "credentials-reloaded") or None,
                    cap_secs=60.0,
                    workers=workers,
                )
                # Dispatch resolves its Redis client through the DI cache. Wait until
                # that cache holds the replacement before admitting the queued jobs;
                # otherwise they can pass on the old client during its drain grace.
                await wait_until(
                    "the leader worker never refreshed its dispatch Redis client",
                    lambda: _events_named(leader_log, "di-redis-client-refreshed") or None,
                    cap_secs=60.0,
                    workers=workers,
                )
                await wait_until(
                    "the follower worker never refreshed its dispatch Redis client",
                    lambda: _events_named(follower_log, "di-redis-client-refreshed") or None,
                    cap_secs=60.0,
                    workers=workers,
                )
                _assert_reload_summary(
                    leader_reload_events,
                    expected_resources={
                        "dispatcher",
                        "heartbeat",
                        "worker",
                        "notify_conn",
                        "leader_conn",
                        "leader_monitor_conn",
                        "cron_conn",
                        "redis_client",
                    },
                    forbidden_resources=set(),
                )
                _assert_reload_summary(
                    follower_reload_events,
                    expected_resources={
                        "dispatcher",
                        "heartbeat",
                        "worker",
                        "notify_conn",
                        "leader_conn",
                        "redis_client",
                    },
                    forbidden_resources={"leader_monitor_conn", "cron_conn"},
                )

                await conn.execute(
                    f'UPDATE "{schema}".credential_gates SET released = TRUE WHERE gate_id = $1',
                    "reload",
                )
                for handle in [*leader_jobs, *follower_jobs]:
                    row = await wait_for_job_terminal(conn, schema, handle.job_id, workers=workers)
                    assert row["status"] == "succeeded", f"in-flight job failed: {dict(row)}"

                async def _rotated_connections() -> bool:
                    first_count = await _connection_count(conn, schema, roles.first_role)
                    second_count = await _connection_count(conn, schema, roles.second_role)
                    return first_count == 0 and second_count == baseline

                await wait_until(
                    (
                        "all worker connections must move to the second role at the "
                        f"baseline count of {baseline}"
                    ),
                    _rotated_connections,
                    cap_secs=60.0,
                    interval_secs=0.1,
                    workers=workers,
                )
                assert await _scoped_usernames(conn, schema) == {roles.second_role}

                with pytest.raises(asyncpg.InvalidPasswordError):
                    await asyncpg.connect(_role_dsn(pg_dsn, roles.first_role, roles.first_password))

                leader_after = await _observe_worker(
                    client,
                    conn,
                    schema,
                    credential_reload_leader_observation,
                    queue=RELOAD_LEADER_QUEUE,
                    workers=workers,
                )
                follower_after = await _observe_worker(
                    client,
                    conn,
                    schema,
                    credential_reload_follower_observation,
                    queue=RELOAD_FOLLOWER_QUEUE,
                    workers=workers,
                )

                assert leader_after["is_leader"] is True
                assert leader_after["demotion_count"] == 0
                assert leader_after["elected_at"] == leader_before["elected_at"]
                assert follower_after["is_leader"] is False
                assert follower_after["demotion_count"] == 0
                assert follower_after["elected_at"] is None
                leader_after_row = await _leader_row(conn, schema)
                assert str(leader_after_row["worker_id"]) == leader_id
                assert str(leader_after_row["elected_at"]) == leader_elected_at

                _assert_objects_rotated(leader_before, leader_after)
                _assert_objects_rotated(follower_before, follower_after)
                leader_pids = _assert_pids_rotated(
                    leader_before,
                    leader_after,
                    keys=("leader_conn", "leader_monitor_conn", "cron_conn"),
                )
                follower_pids = _assert_pids_rotated(
                    follower_before,
                    follower_after,
                    keys=("leader_conn",),
                    absent_keys=("leader_monitor_conn", "cron_conn"),
                )

                pid_rows = await conn.fetch(
                    "SELECT pid, usename::text AS usename FROM pg_stat_activity "
                    "WHERE pid = ANY($1::int[])",
                    [*leader_pids, *follower_pids],
                )
                assert {int(row["pid"]) for row in pid_rows} == {
                    *leader_pids,
                    *follower_pids,
                }
                assert {str(row["usename"]) for row in pid_rows} == {roles.second_role}

                redis_client = redis_async.from_url(
                    redis_url, decode_responses=False, socket_timeout=5
                )
                try:
                    bucket = TokenBucket(
                        name=f"{RELOAD_RATE_BASE}:{RELOAD_RATE_TENANT}",
                        capacity=4.0,
                        refill_per_second=0.0,
                        backend="redis",
                    )
                    peek_settings = WorkerSettings.load_from_dict(
                        {
                            "TASKQ_PG_DSN": pg_dsn,
                            "TASKQ_REDIS_URL": redis_url,
                            "TASKQ_SCHEMA_NAME": schema,
                        }
                    )
                    state = await bucket.peek(redis_client=redis_client, settings=peek_settings)
                    assert state.tokens_remaining == pytest.approx(0.0), (
                        "all four keyed admissions must consume the fixed bucket: "
                        f"{state.tokens_remaining!r}"
                    )
                finally:
                    await redis_client.aclose()

            counts = await _assert_reload_balance(conn, schema)
            assert counts == {"succeeded": 8}, counts

            forbidden_events = {
                "loop-unexpected-error",
                "leader-conn-died",
                "leadership-lost",
                "cron-conn-lost",
                "cron-tick-failed",
                "election-attempt-failed",
                "leader-lease-renew-failed",
                "credential-reload-resource-failed",
                "credentials-reload-failed",
                "di-redis-client-refresh-skipped",
            }
            for log_path in (leader_log, follower_log):
                names = {str(event.get("event")) for event in read_log_events(log_path)}
                false_alarms = names & forbidden_events
                assert not false_alarms, (
                    f"{log_path.name} logged false demotion or reload failures: "
                    f"{sorted(false_alarms)}"
                )

            socket_paths = [leader.sock_path, follower.sock_path]
            rc_leader = await asyncio.to_thread(graceful_stop, leader, timeout=45.0)
            rc_follower = await asyncio.to_thread(graceful_stop, follower, timeout=45.0)
            assert rc_leader == 0 and rc_follower == 0, (
                f"workers did not stop cleanly: rc_leader={rc_leader}, rc_follower={rc_follower}"
            )
            workers.clear()
            for socket_path in socket_paths:
                assert not await asyncio.to_thread(os.path.exists, socket_path)
        finally:
            for worker in workers:
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(graceful_stop, worker, timeout=30.0)
                reap(worker)


async def _assert_reload_balance(conn: asyncpg.Connection, schema: str) -> dict[str, int]:
    from tests.system_e2e._invariants import assert_balanced, assert_effects_balance

    counts = await assert_balanced(conn, schema, _TAG)
    await assert_effects_balance(conn, schema, _TAG)
    return counts


async def _is_leader(conn: asyncpg.Connection, schema: str, worker_id: str) -> bool:
    row = await conn.fetchval(
        f'SELECT worker_id::text FROM "{schema}".maintenance_leader WHERE singleton = true'
    )
    return row == worker_id

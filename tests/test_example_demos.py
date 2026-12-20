"""Behavioral integration proofs for the flagship example demos.

The five ``examples.actor_patterns_demo`` scenarios run through the real
CLI against a shared, migrated PostgreSQL schema. Scenario tests read the
machine-readable evidence line and independently check the durable rows.
The shared ``demo_database`` fixture resets the migrated schema before
every scenario test so later example demo cases can run on the same schema
without leaking state.
"""

# ruff: noqa: S608  # Why: every query interpolates only the fixture-validated schema name; all values are bound parameters.

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from examples.actor_patterns_demo import credential_reload, watch_events
from examples.actor_patterns_demo.runtime import DemoEnvironment, run_command

from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import drop_schema_bounded, reset_schema

pytestmark = [pytest.mark.examples, pytest.mark.integration]

REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True, slots=True)
class DemoDatabase:
    """The shared migrated schema and an open observation connection."""

    dsn: str
    schema: str
    connection: asyncpg.Connection


async def _clean_up_interrupted_scenario(conn: asyncpg.Connection, schema: str) -> None:
    """Reap demo processes and roles left behind by an interrupted test."""
    worker_rows = await conn.fetch(f'SELECT pid FROM "{schema}".workers')
    for row in worker_rows:
        pid = int(row["pid"])
        with contextlib.suppress(ProcessLookupError, PermissionError):
            if hasattr(os, "killpg"):
                os.killpg(pid, signal.SIGKILL)
            else:
                os.kill(pid, signal.SIGKILL)

    role_rows = await conn.fetch("SELECT rolname FROM pg_roles WHERE rolname LIKE 'actor_demo_%'")
    roles = [str(row["rolname"]) for row in role_rows]
    if not roles:
        return
    await conn.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE usename = ANY($1::text[]) AND pid <> pg_backend_pid()",
        roles,
    )

    async def _sessions_gone() -> bool:
        remaining = await conn.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity WHERE usename = ANY($1::text[])",
            roles,
        )
        return not remaining

    await wait_for_condition(
        _sessions_gone,
        description="interrupted demo role sessions to terminate",
        timeout=10.0,
    )
    for role in roles:
        for template in (
            "REASSIGN OWNED BY %I TO CURRENT_USER",
            "DROP OWNED BY %I",
            "DROP ROLE IF EXISTS %I",
        ):
            statement = await conn.fetchval(f"SELECT format('{template}', $1::text)", role)
            assert isinstance(statement, str)
            await conn.execute(statement)


@pytest_asyncio.fixture
async def demo_database(module_pg_schema: ModulePgSchema) -> AsyncIterator[DemoDatabase]:
    """Reset the module's migrated schema and yield it for one demo test."""
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await reset_schema(conn, module_pg_schema.schema_name, actors=[])
        try:
            yield DemoDatabase(
                dsn=module_pg_schema.pg_dsn,
                schema=module_pg_schema.schema_name,
                connection=conn,
            )
        finally:
            await _clean_up_interrupted_scenario(conn, module_pg_schema.schema_name)
    finally:
        await conn.close()


def _cli_env(database: DemoDatabase) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("TASKQ_")}
    env.update(
        {
            "TASKQ_PG_DSN": database.dsn,
            "TASKQ_SCHEMA_NAME": database.schema,
            "TASKQ_ENVIRONMENT": "dev",
        }
    )
    return env


def _example_cli_argv(scenario: str) -> list[str]:
    return [
        sys.executable,
        "-m",
        "examples.actor_patterns_demo",
        "--scenario",
        scenario,
    ]


def _invoke_example_cli(database: DemoDatabase, scenario: str) -> list[dict[str, Any]]:
    proc = subprocess.run(  # noqa: S603  # Why: fixed argv invoking this interpreter and the repository's own demo module; no external input reaches the command line.
        _example_cli_argv(scenario),
        cwd=str(REPO_ROOT),
        env=_cli_env(database),
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert proc.returncode == 0, (
        f"scenario {scenario} exited {proc.returncode}\n"
        f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    )
    records: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if not line.startswith("EVIDENCE "):
            continue
        payload = json.loads(line[len("EVIDENCE ") :])
        assert isinstance(payload, dict), payload
        records.append(payload)
    return records


async def _run_scenario(database: DemoDatabase, scenario: str) -> dict[str, Any]:
    records = await asyncio.to_thread(_invoke_example_cli, database, scenario)
    matches = [record for record in records if record.get("scenario") == scenario]
    assert len(matches) == 1, f"expected one evidence line for {scenario}, got {records}"
    return matches[0]


async def _run_all_scenarios(database: DemoDatabase) -> list[dict[str, Any]]:
    return await asyncio.to_thread(_invoke_example_cli, database, "all")


async def _assert_no_registered_workers(database: DemoDatabase) -> None:
    remaining = await database.connection.fetchval(
        f'SELECT count(*)::int FROM "{database.schema}".workers'
    )
    assert remaining == 0, f"{remaining} worker rows remained after the scenario stopped"


def _json_object(value: object) -> dict[str, object]:
    decoded: object = json.loads(value) if isinstance(value, str) else value
    assert isinstance(decoded, dict), f"expected a JSON object, got {decoded!r}"
    return {str(key): item for key, item in decoded.items()}


@pytest.mark.parametrize(
    ("dsn", "expected_sslmode"),
    [
        ("postgresql://taskq:taskq@localhost:5432/taskq", "disable"),
        ("postgresql:///taskq", "disable"),
        ("postgresql://taskq:taskq@db.example.com:5432/taskq", None),
        ("postgresql:///taskq?host=db.example.com", None),
        (
            "postgresql://taskq:taskq@db.example.com:5432/taskq?sslmode=verify-full",
            "verify-full",
        ),
    ],
    ids=["loopback", "unix-socket", "remote-host", "remote-query-host", "explicit-remote-tls"],
)
def test_reload_dsn_disables_tls_only_for_local_endpoints(
    dsn: str, expected_sslmode: str | None
) -> None:
    scoped = credential_reload._scoped_dsn(dsn, application_name="actor-patterns-test")

    query = dict(parse_qsl(urlsplit(scoped).query, keep_blank_values=True))
    assert query.get("sslmode") == expected_sslmode
    assert query["application_name"] == "actor-patterns-test"


async def test_command_cancellation_kills_and_reaps_subprocess(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    processes: list[asyncio.subprocess.Process] = []
    real_create = asyncio.create_subprocess_exec

    async def _capture_process(*args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await real_create(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_process)
    pid_path = tmp_path / "command.pid"
    child_program = (
        "import os, pathlib, threading; "
        f"pathlib.Path({str(pid_path)!r}).write_text(str(os.getpid()), encoding='utf-8'); "
        "threading.Event().wait()"
    )
    task = asyncio.create_task(
        run_command([sys.executable, "-c", child_program], env=dict(os.environ))
    )
    try:
        await wait_for_condition(
            lambda: pid_path.exists(),
            description="command subprocess to start",
            timeout=5.0,
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert len(processes) == 1
        assert processes[0].returncode is not None
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for proc in processes:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            await proc.communicate()


async def test_events_worker_disables_background_retention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_env: dict[str, str] = {}

    async def _capture_worker_env(*args: Any, **kwargs: Any) -> None:
        captured_env.update(kwargs["env"])
        raise RuntimeError("stop after capturing worker configuration")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_worker_env)

    with pytest.raises(RuntimeError, match="stop after capturing worker configuration"):
        await watch_events.run_events(
            DemoEnvironment(dsn="postgresql://localhost/taskq", schema="actor_patterns_demo")
        )

    assert captured_env["TASKQ_EVENT_RETENTION_PERIOD"] == "0"


async def test_defaults_scenario_syncs_stored_defaults_and_merges_subjob_tags(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "defaults")

    assert evidence["producer_priority"] == 7
    assert evidence["producer_tags"] == ["stored-producer", "shared", "call-producer"]
    assert evidence["parent_priority"] == 5
    assert evidence["parent_tags"] == ["stored-parent", "shared", "call-parent"]
    assert evidence["child_priority"] == 4
    assert evidence["child_tags"] == [
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    ]
    assert evidence["actor_config_diff_exit_code"] == 0
    assert evidence["actor_config_get_exit_code"] == 0
    assert evidence["actor_config_list_exit_code"] == 0
    assert "stored-producer" in str(evidence["actor_config_diff_output"])
    assert "default_priority=7" in str(evidence["actor_config_get_output"])
    for actor in (
        "demo_defaults_producer",
        "demo_defaults_parent",
        "demo_defaults_child",
    ):
        assert actor in str(evidence["actor_config_list_output"])

    conn = demo_database.connection
    schema = demo_database.schema
    config_rows = await conn.fetch(
        f'SELECT actor, default_priority, actor_tags FROM "{schema}".actor_config '
        "WHERE actor = ANY($1::text[])",
        [
            "demo_defaults_producer",
            "demo_defaults_parent",
            "demo_defaults_child",
        ],
    )
    stored = {str(row["actor"]): row for row in config_rows}
    assert int(stored["demo_defaults_producer"]["default_priority"]) == 7
    assert tuple(stored["demo_defaults_producer"]["actor_tags"]) == (
        "stored-producer",
        "shared",
    )
    assert int(stored["demo_defaults_parent"]["default_priority"]) == 5
    assert tuple(stored["demo_defaults_parent"]["actor_tags"]) == (
        "stored-parent",
        "shared",
    )
    assert int(stored["demo_defaults_child"]["default_priority"]) == 4
    assert tuple(stored["demo_defaults_child"]["actor_tags"]) == (
        "stored-child",
        "shared",
    )

    producer_id = UUID(str(evidence["producer_job_id"]))
    parent_id = UUID(str(evidence["parent_job_id"]))
    child_id = UUID(str(evidence["child_job_id"]))
    job_rows = await conn.fetch(
        f"SELECT id, parent_id, priority, tags, status::text AS status "
        f'FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        [producer_id, parent_id, child_id],
    )
    jobs = {row["id"]: row for row in job_rows}
    assert set(jobs) == {producer_id, parent_id, child_id}
    assert all(row["status"] == "succeeded" for row in jobs.values())
    assert jobs[producer_id]["priority"] == 7
    assert tuple(jobs[producer_id]["tags"]) == (
        "stored-producer",
        "shared",
        "call-producer",
    )
    assert jobs[parent_id]["priority"] == 5
    assert tuple(jobs[parent_id]["tags"]) == (
        "stored-parent",
        "shared",
        "call-parent",
    )
    assert jobs[child_id]["parent_id"] == parent_id
    assert jobs[child_id]["priority"] == 4
    assert tuple(jobs[child_id]["tags"]) == (
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    )
    await _assert_no_registered_workers(demo_database)


async def test_defaults_scenario_runs_after_other_demo_actor_configs(
    demo_database: DemoDatabase,
) -> None:
    await _run_scenario(demo_database, "dlq")

    evidence = await _run_scenario(demo_database, "defaults")

    assert evidence["actor_config_diff_exit_code"] == 0
    assert evidence["producer_priority"] == 7
    assert evidence["child_tags"] == [
        "stored-child",
        "shared",
        "stored-parent",
        "call-parent",
        "call-child",
    ]


async def test_dlq_scenario_redrives_a_clone_and_discards_another_entry(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "dlq")

    source_id = UUID(str(evidence["redrive_source_job_id"]))
    clone_id = UUID(str(evidence["redrive_clone_job_id"]))
    discard_source_id = UUID(str(evidence["discard_source_job_id"]))
    assert source_id != clone_id
    assert evidence["redrive_status"] == "redriven"
    assert evidence["redriven_entry_state"] == "redriven"
    assert evidence["clone_status"] == "succeeded"
    assert evidence["source_status_after_redrive"] == "failed"
    assert evidence["source_attempts_after_redrive"] == 1
    assert evidence["source_retry_accepted"] is False
    assert sorted(str(value) for value in evidence["listed_open_source_job_ids"]) == sorted(
        [str(source_id), str(discard_source_id)]
    )
    assert evidence["discarded_count"] == 1
    assert evidence["discarded_entry_state"] == "discarded"
    assert evidence["discarded_entry_reason"] == "demonstration discard"
    assert evidence["open_entries_remaining"] == 0

    conn = demo_database.connection
    schema = demo_database.schema
    job_rows = await conn.fetch(
        f'SELECT id, status::text AS status, attempt FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [source_id, clone_id, discard_source_id],
    )
    jobs = {row["id"]: row for row in job_rows}
    assert jobs[source_id]["status"] == "failed"
    assert int(jobs[source_id]["attempt"]) == 1
    assert jobs[clone_id]["status"] == "succeeded"
    assert jobs[discard_source_id]["status"] == "failed"

    entries = await conn.fetch(
        f"SELECT source_job_id, state, redriven_job_id, closed_by, close_reason "
        f'FROM "{schema}".dead_letter_entries '
        "WHERE source_job_id = ANY($1::uuid[])",
        [source_id, discard_source_id],
    )
    by_source = {row["source_job_id"]: row for row in entries}
    assert by_source[source_id]["state"] == "redriven"
    assert by_source[source_id]["redriven_job_id"] == clone_id
    assert by_source[source_id]["closed_by"] == "actor-patterns-demo"
    assert by_source[discard_source_id]["state"] == "discarded"
    assert by_source[discard_source_id]["close_reason"] == "demonstration discard"
    assert by_source[discard_source_id]["redriven_job_id"] is None
    await _assert_no_registered_workers(demo_database)


async def test_events_scenario_resumes_with_dedupe_and_reports_retention_gap(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "events")

    expected_ids = [int(value) for value in evidence["expected_event_ids"]]
    first_seen_ids = [int(value) for value in evidence["first_seen_event_ids"]]
    duplicate_ids = [int(value) for value in evidence["duplicate_event_ids"]]
    assert len(expected_ids) > 1
    assert expected_ids == sorted(set(expected_ids))
    assert first_seen_ids == expected_ids
    assert duplicate_ids == [expected_ids[0]]
    assert evidence["resume_cursor"] == 0
    assert evidence["persisted_cursor"] == expected_ids[-1]
    assert evidence["cursor_file_value"] == expected_ids[-1]
    assert evidence["swept_event_count"] == len(expected_ids)
    assert evidence["gap_error_cursor"] == expected_ids[0]
    assert evidence["gap_error_pruned_through_id"] == expected_ids[-1]
    assert int(evidence["raw_delivery_count"]) >= len(expected_ids) + 1

    conn = demo_database.connection
    schema = demo_database.schema
    job_ids = [UUID(str(value)) for value in evidence["job_ids"]]
    assert len(job_ids) == 7
    statuses = await conn.fetch(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
        job_ids,
    )
    assert [str(row["status"]) for row in statuses] == ["succeeded"] * len(job_ids)

    remaining_events = await conn.fetchval(
        f'SELECT count(*)::int FROM "{schema}".job_events WHERE job_id = ANY($1::uuid[])',
        job_ids,
    )
    assert remaining_events == 0
    watermark = await conn.fetchval(
        f'SELECT pruned_through_id FROM "{schema}".job_events_prune_state WHERE singleton = true'
    )
    assert watermark is not None
    assert int(watermark) >= expected_ids[-1]
    await _assert_no_registered_workers(demo_database)


async def test_events_scenario_restarts_after_its_retention_sweep(
    demo_database: DemoDatabase,
) -> None:
    await _run_scenario(demo_database, "events")

    second = await _run_scenario(demo_database, "events")

    assert second["resume_cursor"] == 0
    assert second["first_seen_event_ids"] == second["expected_event_ids"]
    assert second["duplicate_event_ids"] == [second["expected_event_ids"][0]]
    assert second["swept_event_count"] == len(second["expected_event_ids"])


async def test_isolation_scenario_aborts_for_each_and_contains_isolated_crash(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "isolation")

    worker_pid = int(evidence["worker_pid"])
    crash_child_pid = int(evidence["crash_child_pid"])
    sibling_pid = int(evidence["sibling_result_pid"])
    followup_pid = int(evidence["followup_result_pid"])
    assert evidence["for_each_status"] == "failed"
    assert evidence["for_each_error_class"] == "ItemAbortError"
    assert evidence["for_each_items_started"] == ["ok", "ordinary-failure", "abort"]
    assert evidence["crash_status"] == "failed"
    assert evidence["crash_error_class"] == "IsolatedProcessCrashedError"
    assert evidence["sibling_status"] == "succeeded"
    assert evidence["sibling_result_value"] == 42
    assert evidence["followup_status"] == "succeeded"
    assert evidence["followup_result_value"] == 10
    assert crash_child_pid != worker_pid
    assert sibling_pid != worker_pid
    assert sibling_pid != crash_child_pid
    assert followup_pid != worker_pid
    assert evidence["worker_survived_crash"] is True
    assert evidence["crash_child_alive_after"] is False

    conn = demo_database.connection
    schema = demo_database.schema
    for_each_id = UUID(str(evidence["for_each_job_id"]))
    crash_id = UUID(str(evidence["crash_job_id"]))
    sibling_id = UUID(str(evidence["sibling_job_id"]))
    followup_id = UUID(str(evidence["followup_job_id"]))
    rows = await conn.fetch(
        f'SELECT id, status::text AS status, error_class, result FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        [for_each_id, crash_id, sibling_id, followup_id],
    )
    jobs = {row["id"]: row for row in rows}
    assert jobs[for_each_id]["status"] == "failed"
    assert jobs[for_each_id]["error_class"] == "ItemAbortError"
    assert jobs[crash_id]["status"] == "failed"
    assert jobs[crash_id]["error_class"] == "IsolatedProcessCrashedError"
    assert jobs[sibling_id]["status"] == "succeeded"
    assert jobs[followup_id]["status"] == "succeeded"
    sibling_result = _json_object(jobs[sibling_id]["result"])
    followup_result = _json_object(jobs[followup_id]["result"])
    assert sibling_result["pid"] == sibling_pid
    assert sibling_result["value"] == 42
    assert followup_result["pid"] == followup_pid
    assert followup_result["value"] == 10
    await _assert_no_registered_workers(demo_database)


async def test_reload_scenario_rotates_worker_and_client_connections_in_place(
    demo_database: DemoDatabase,
) -> None:
    evidence = await _run_scenario(demo_database, "reload")

    first_role = str(evidence["first_role"])
    second_role = str(evidence["second_role"])
    assert first_role != second_role
    assert first_role.startswith("actor_demo_")
    assert second_role.startswith("actor_demo_")
    assert float(evidence["configured_reload_interval"]) == 3600.0
    assert float(evidence["lease_duration_seconds"]) == 600.0
    assert float(evidence["schedule_interval"]) == 300.0
    assert evidence["schedule_derived"] is True

    worker_baseline = int(evidence["worker_baseline_connections"])
    worker_rotated = int(evidence["worker_rotated_connections"])
    # Three role pools, the notify and leader connections, and the leader's
    # monitor and cron connections must all be open before the reload.
    assert worker_baseline >= 7
    assert worker_rotated == worker_baseline
    assert evidence["worker_roles_before"] == [first_role]
    assert evidence["worker_roles_after"] == [second_role]

    client_baseline = int(evidence["client_baseline_connections"])
    client_rotated = int(evidence["client_rotated_connections"])
    assert client_baseline >= 1
    assert client_rotated == client_baseline
    assert evidence["client_roles_before"] == [first_role]
    assert evidence["client_roles_after"] == [second_role]

    assert evidence["leader_worker_id_before"] == evidence["leader_worker_id_after"]
    assert evidence["leader_elected_at_before"] == evidence["leader_elected_at_after"]
    assert evidence["post_reload_status"] == "succeeded"
    post_job_id = UUID(str(evidence["post_reload_job_id"]))

    conn = demo_database.connection
    schema = demo_database.schema
    post_status = await conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
        post_job_id,
    )
    assert post_status == "succeeded"
    remaining_roles = await conn.fetchval(
        "SELECT count(*)::int FROM pg_roles WHERE rolname = ANY($1::text[])",
        [first_role, second_role],
    )
    assert remaining_roles == 0
    remaining_sessions = await conn.fetchval(
        "SELECT count(*)::int FROM pg_stat_activity WHERE usename = ANY($1::text[])",
        [first_role, second_role],
    )
    assert remaining_sessions == 0
    await _assert_no_registered_workers(demo_database)


async def test_reload_scenario_supports_a_maximum_length_schema(
    demo_database: DemoDatabase,
) -> None:
    schema = "actor_patterns_demo_" + "s" * (63 - len("actor_patterns_demo_"))
    long_schema_database = DemoDatabase(
        dsn=demo_database.dsn,
        schema=schema,
        connection=demo_database.connection,
    )
    try:
        evidence = await _run_scenario(long_schema_database, "reload")

        assert evidence["post_reload_status"] == "succeeded"
        assert evidence["worker_roles_after"] == [evidence["second_role"]]
        assert evidence["client_roles_after"] == [evidence["second_role"]]
        await _assert_no_registered_workers(long_schema_database)
    finally:
        try:
            await _clean_up_interrupted_scenario(demo_database.connection, schema)
        finally:
            await drop_schema_bounded(demo_database.dsn, schema)


@pytest.mark.parametrize("wait_for_leader", [False, True], ids=["during-startup", "leader-ready"])
async def test_reload_scenario_cleans_up_roles_and_worker_on_sigterm(
    demo_database: DemoDatabase,
    wait_for_leader: bool,
) -> None:
    proc = await asyncio.create_subprocess_exec(
        *_example_cli_argv("reload"),
        cwd=str(REPO_ROOT),
        env=_cli_env(demo_database),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:

        async def _reload_is_active() -> bool:
            role_count = await demo_database.connection.fetchval(
                "SELECT count(*)::int FROM pg_roles WHERE rolname LIKE 'actor_demo_%'"
            )
            worker_count = await demo_database.connection.fetchval(
                f'SELECT count(*)::int FROM "{demo_database.schema}".workers'
            )
            leader_count = await demo_database.connection.fetchval(
                f'SELECT count(*)::int FROM "{demo_database.schema}".maintenance_leader'
            )
            role_sessions = await demo_database.connection.fetchval(
                "SELECT count(*)::int FROM pg_stat_activity WHERE usename LIKE 'actor_demo_%'"
            )
            registered = role_count == 2 and worker_count == 1
            if not wait_for_leader:
                return registered
            return registered and leader_count == 1 and role_sessions >= 8

        await wait_for_condition(
            _reload_is_active,
            description="reload roles and worker to become active",
            timeout=30.0,
        )
        proc.send_signal(signal.SIGTERM)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=40.0)

        remaining_workers = await demo_database.connection.fetchval(
            f'SELECT count(*)::int FROM "{demo_database.schema}".workers'
        )
        remaining_roles = await demo_database.connection.fetchval(
            "SELECT count(*)::int FROM pg_roles WHERE rolname LIKE 'actor_demo_%'"
        )
        remaining_sessions = await demo_database.connection.fetchval(
            "SELECT count(*)::int FROM pg_stat_activity WHERE usename LIKE 'actor_demo_%'"
        )
        observed = {
            "exit_code": proc.returncode,
            "workers": remaining_workers,
            "roles": remaining_roles,
            "role_sessions": remaining_sessions,
        }
        assert observed == {
            "exit_code": 143,
            "workers": 0,
            "roles": 0,
            "role_sessions": 0,
        }, f"stdout:\n{stdout.decode()}\nstderr:\n{stderr.decode()}"
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.communicate()


async def test_cli_all_runs_every_scenario_in_order(
    demo_database: DemoDatabase,
) -> None:
    records = await _run_all_scenarios(demo_database)
    assert [record.get("scenario") for record in records] == [
        "defaults",
        "dlq",
        "events",
        "isolation",
        "reload",
    ]
    await _assert_no_registered_workers(demo_database)

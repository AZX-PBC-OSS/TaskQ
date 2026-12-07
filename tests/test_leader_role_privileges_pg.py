"""Integration tests for MaintenanceLeader and open_worker_deps under least-privilege roles.

Verifies real PostgreSQL role privilege boundaries:
1. With ``workflows_enabled=True``, a role without workflow-table grants fails
   loudly via ``UnexpectedLoopErrorGuard`` on ``InsufficientPrivilegeError``.
2. With ``workflows_enabled=False``, the exact same role acquires leadership,
   runs core sweeps and queue-depth / reservation-slot samplers with zero
   privilege errors, and resigns cleanly.
3. With ``maintenance_leader`` also revoked and ``leader_enabled=False``,
   ``open_worker_deps`` opens with ``leader_conn is None`` and
   ``MaintenanceLeader.run`` stays healthy with ``is_leader`` unset and zero
   privilege errors.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import create_worker
from taskq.worker import _transient as transient_mod
from taskq.worker.deps import open_worker_deps
from taskq.worker.leader import MaintenanceLeader

pytestmark = pytest.mark.integration

_ROLE_PASSWORD = "least_priv_test_pw"  # Throwaway local test container role password.


def _dsn_for_role(dsn: str, role: str, password: str) -> str:
    """Return *dsn* authenticating as *role* against the same database."""
    parts = urlsplit(dsn)
    return urlunsplit(
        (parts.scheme, f"{role}:{password}@{parts.hostname}:{parts.port}", parts.path, "", "")
    )


def _leader_test_settings(
    role_dsn: str,
    schema: str,
    *,
    workflows_enabled: bool,
    leader_enabled: bool,
) -> WorkerSettings:
    """Short-cadence WorkerSettings for real-PG leader integration tests."""
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": role_dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_WORKFLOWS_ENABLED": "true" if workflows_enabled else "false",
            "TASKQ_LEADER_ENABLED": "true" if leader_enabled else "false",
            "TASKQ_HEARTBEAT_INTERVAL": "0.5",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.2",
            "TASKQ_LOCK_LEASE": "60.0",
            "TASKQ_LEADER_LEASE": "10.0",
            "TASKQ_SWEEP_INTERVAL": "1.0",
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
            "TASKQ_STRANDED_JOBS_INTERVAL": "60.0",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "2.0",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "1.0",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
            "TASKQ_MAX_HEARTBEAT_FAILURES": "3",
        }
    )


@asynccontextmanager
async def _least_privilege_role(
    admin_dsn: str,
    schema: str,
    *,
    revoke_maintenance_leader: bool = False,
) -> AsyncGenerator[str, None]:
    """Provision a unique non-superuser role with core TaskQ grants only.

    Grants DML privileges on all core tables and sequences in *schema*, then
    explicitly revokes all privileges on every ``wf_*`` table (and optionally
    ``maintenance_leader``). Drops the role cleanly via ``REASSIGN OWNED`` /
    ``DROP OWNED`` / ``DROP ROLE`` on exit.
    """
    role = f"taskq_lp_{new_base62(10).lower()}"
    admin = await asyncpg.connect(admin_dsn)
    try:
        await admin.execute(f"CREATE ROLE \"{role}\" LOGIN NOSUPERUSER PASSWORD '{_ROLE_PASSWORD}'")
        await admin.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
        await admin.execute(
            f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"'
        )
        await admin.execute(
            f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "{schema}" TO "{role}"'
        )

        wf_tables = [
            str(row["tablename"])
            for row in await admin.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename LIKE 'wf_%'",
                schema,
            )
        ]
        assert wf_tables, f"expected workflow tables in schema {schema!r}"
        for table in wf_tables:
            await admin.execute(f'REVOKE ALL ON TABLE "{schema}"."{table}" FROM "{role}"')

        wf_sequences = [
            str(row["sequencename"])
            for row in await admin.fetch(
                "SELECT sequencename FROM pg_sequences "
                "WHERE schemaname = $1 AND sequencename LIKE 'wf_%'",
                schema,
            )
        ]
        for seq in wf_sequences:
            await admin.execute(f'REVOKE ALL ON SEQUENCE "{schema}"."{seq}" FROM "{role}"')

        if revoke_maintenance_leader:
            await admin.execute(f'REVOKE ALL ON TABLE "{schema}".maintenance_leader FROM "{role}"')

        yield _dsn_for_role(admin_dsn, role, _ROLE_PASSWORD)
    finally:
        try:
            await admin.execute(f'REASSIGN OWNED BY "{role}" TO CURRENT_USER')
            await admin.execute(f'DROP OWNED BY "{role}"')
            await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
        finally:
            await admin.close()


def _iter_leaf_exceptions(exc: BaseException) -> list[BaseException]:
    """Flatten nested ExceptionGroups into leaf exceptions."""
    if isinstance(exc, BaseExceptionGroup):
        leaves: list[BaseException] = []
        for sub in exc.exceptions:
            leaves.extend(_iter_leaf_exceptions(sub))
        return leaves
    return [exc]


async def test_leader_fails_loudly_on_workflow_privilege_error_when_workflows_enabled(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With workflows enabled, revoking ``wf_*`` privileges trips UnexpectedLoopErrorGuard."""
    schema = module_pg_schema.schema_name
    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)

    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        settings = _leader_test_settings(
            role_dsn, schema, workflows_enabled=True, leader_enabled=True
        )
        worker_id = new_uuid()
        await create_worker(clean_pg_conn, schema, worker_id)

        async with open_worker_deps(settings) as deps:
            backend = PostgresBackend(
                deps,
                clock=SystemClock(),
                cancellation_grace_period=timedelta(0),
                cleanup_grace_period=timedelta(0),
            )
            leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
            shutdown = asyncio.Event()
            with pytest.raises(BaseExceptionGroup) as exc_info:
                await asyncio.wait_for(leader.run(shutdown), timeout=15.0)

        leaves = _iter_leaf_exceptions(exc_info.value)
        assert any(isinstance(leaf, asyncpg.InsufficientPrivilegeError) for leaf in leaves), (
            f"expected InsufficientPrivilegeError from workflow sweeps, got {leaves!r}"
        )


async def test_leader_runs_cleanly_without_workflow_privileges_when_workflows_disabled(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With workflows disabled, the same role elects, sweeps core tables, and resigns cleanly."""
    from taskq.obs import update_queue_depth_cache, update_reservation_slots_cache
    from taskq.worker import _leader_sweeps as sweeps_mod

    schema = module_pg_schema.schema_name
    queue_depth_passes = 0
    reservation_slot_passes = 0

    def _track_queue_depth(data: dict[str, int]) -> None:
        nonlocal queue_depth_passes
        queue_depth_passes += 1
        update_queue_depth_cache(data)

    def _track_reservation_slots(data: dict[str, int]) -> None:
        nonlocal reservation_slot_passes
        reservation_slot_passes += 1
        update_reservation_slots_cache(data)

    monkeypatch.setattr(sweeps_mod, "update_queue_depth_cache", _track_queue_depth)
    monkeypatch.setattr(sweeps_mod, "update_reservation_slots_cache", _track_reservation_slots)

    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        settings = _leader_test_settings(
            role_dsn, schema, workflows_enabled=False, leader_enabled=True
        )
        worker_id = new_uuid()
        await create_worker(clean_pg_conn, schema, worker_id)

        with structlog.testing.capture_logs() as captured:
            async with open_worker_deps(settings) as deps:
                backend = PostgresBackend(
                    deps,
                    clock=SystemClock(),
                    cancellation_grace_period=timedelta(0),
                    cleanup_grace_period=timedelta(0),
                )
                leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
                shutdown = asyncio.Event()
                task = asyncio.create_task(leader.run(shutdown))
                try:
                    await wait_for_condition(
                        lambda: deps.is_leader.is_set(),
                        description="least-privilege worker must acquire leadership",
                        timeout=10.0,
                    )
                    # Wait deterministically for core sweeps, queue depth, and
                    # reservation-slot samplers to each finish a full pass while leading.
                    await wait_for_condition(
                        lambda: (
                            any(e.get("event") == "cleanup_stale_workers_tick" for e in captured)
                            and queue_depth_passes >= 1
                            and reservation_slot_passes >= 1
                            and "leader.backlog_detection" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]
                        ),
                        description="core sweeps and samplers must complete while leading",
                        timeout=10.0,
                    )
                finally:
                    shutdown.set()
                    await asyncio.wait_for(task, timeout=10.0)

        privilege_errors = [
            e
            for e in captured
            if "InsufficientPrivilegeError" in str(e.get("error", ""))
            or "permission denied" in str(e.get("error", "")).lower()
        ]
        assert privilege_errors == [], f"unexpected privilege errors: {privilege_errors!r}"
        failed_samplers = [
            e
            for e in captured
            if str(e.get("event", "")).endswith("-sampling-failed")
            or (
                str(e.get("event", "")).startswith("sweep-")
                and str(e.get("event", "")).endswith("-failed")
            )
        ]
        assert failed_samplers == [], f"unexpected sweep/sampler failures: {failed_samplers!r}"

        remaining_row = await clean_pg_conn.fetchrow(
            f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE worker_id = $1',  # noqa: S608  # Why: schema is the validated test schema identifier.
            worker_id,
        )
        assert remaining_row is None, "leader must resign cleanly on shutdown"


async def test_leader_disabled_with_maintenance_leader_revoked_runs_cleanly(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """With leader_enabled=False and maintenance_leader revoked, open_worker_deps skips
    leader_conn and MaintenanceLeader.run stays healthy without electing."""
    schema = module_pg_schema.schema_name

    async with _least_privilege_role(pg_dsn, schema, revoke_maintenance_leader=True) as role_dsn:
        settings = _leader_test_settings(
            role_dsn, schema, workflows_enabled=False, leader_enabled=False
        )
        worker_id = new_uuid()
        await create_worker(clean_pg_conn, schema, worker_id)

        with structlog.testing.capture_logs() as captured:
            async with open_worker_deps(settings) as deps:
                assert deps.leader_conn is None
                assert deps.leader_conn_factory is None
                assert deps.owns_leader_conn is False

                backend = PostgresBackend(
                    deps,
                    clock=SystemClock(),
                    cancellation_grace_period=timedelta(0),
                    cleanup_grace_period=timedelta(0),
                )
                leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
                shutdown = asyncio.Event()
                task = asyncio.create_task(leader.run(shutdown))
                try:
                    await wait_for_condition(
                        lambda: (
                            "leader.sweep" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]
                            and "leader.backlog_detection" in deps.liveness._ticks  # pyright: ignore[reportPrivateUsage]
                        ),
                        description="non-leader loops must tick cleanly",
                        timeout=10.0,
                    )
                    assert deps.is_leader.is_set() is False
                finally:
                    shutdown.set()
                    await asyncio.wait_for(task, timeout=10.0)

        assert any(e.get("event") == "leader-election-disabled" for e in captured)
        privilege_errors = [
            e
            for e in captured
            if "InsufficientPrivilegeError" in str(e.get("error", ""))
            or "permission denied" in str(e.get("error", "")).lower()
        ]
        assert privilege_errors == [], f"unexpected privilege errors: {privilege_errors!r}"
        leader_row = await clean_pg_conn.fetchrow(
            f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE worker_id = $1',  # noqa: S608  # Why: schema is the validated test schema identifier.
            worker_id,
        )
        assert leader_row is None


async def test_prune_and_stranded_jobs_honor_workflows_enabled_under_least_privilege_role(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """Under a least-privilege role without ``wf_*`` grants, ``prune_terminal_jobs``
    and ``fetch_stranded_jobs`` succeed cleanly when ``workflows_enabled=False``
    and fail loudly with ``InsufficientPrivilegeError`` when ``workflows_enabled=True``."""
    from taskq.insights import fetch_stranded_jobs
    from taskq.testing.pg import create_pending_job
    from taskq.worker._leader_shared import prune_terminal_jobs

    schema = module_pg_schema.schema_name
    # Seed one aged succeeded job (default retention loop), one shorter-retention
    # actor-override succeeded job (actor_overrides loop), and one unconfigured
    # pending job so every query path exercises real predicates on populated rows.
    aged_job_id = await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f"""
        UPDATE "{schema}".jobs
           SET actor = 'aged_actor',
               status = 'succeeded',
               scheduled_at = now() - interval '40 days',
               finished_at = now() - interval '40 days'
         WHERE id = $1
        """,  # noqa: S608  # Why: schema is the validated test schema identifier.
        aged_job_id,
    )
    override_job_id = await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f"""
        UPDATE "{schema}".jobs
           SET actor = 'short_retention_actor',
               status = 'succeeded',
               scheduled_at = now() - interval '10 days',
               finished_at = now() - interval '10 days'
         WHERE id = $1
        """,  # noqa: S608  # Why: schema is the validated test schema identifier.
        override_job_id,
    )
    stranded_job_id = await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET actor = $2 WHERE id = $1',  # noqa: S608  # Why: schema is the validated test schema identifier.
        stranded_job_id,
        "unconfigured_actor",
    )

    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        role_conn = await asyncpg.connect(role_dsn)
        try:
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await prune_terminal_jobs(
                    role_conn,
                    retention_per_status={"succeeded": timedelta(days=30)},
                    archive_retention=timedelta(days=365),
                    actor_overrides={"short_retention_actor": timedelta(days=5)},
                    schema=schema,
                    workflows_enabled=True,
                )
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await fetch_stranded_jobs(
                    role_conn,
                    schema=schema,
                    worker_liveness_seconds=60,
                    workflows_enabled=True,
                )

            prune_result = await prune_terminal_jobs(
                role_conn,
                retention_per_status={"succeeded": timedelta(days=30)},
                archive_retention=timedelta(days=365),
                actor_overrides={"short_retention_actor": timedelta(days=5)},
                schema=schema,
                workflows_enabled=False,
            )
            assert prune_result.total_deleted == 2
            assert prune_result.archived == 2
            assert prune_result.by_actor == {"aged_actor": 1, "short_retention_actor": 1}

            stranded = await fetch_stranded_jobs(
                role_conn,
                schema=schema,
                worker_liveness_seconds=60,
                workflows_enabled=False,
            )
            assert any(
                row.actor == "unconfigured_actor" and row.no_actor_config == 1 for row in stranded
            )
        finally:
            await role_conn.close()


async def test_doctor_collect_honors_workflows_enabled_under_least_privilege_role(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``taskq.doctor.fetchers.collect`` succeeds under a least-privilege role
    without ``wf_*`` grants when ``workflows_enabled=False``, and fails loudly
    with ``InsufficientPrivilegeError`` when ``workflows_enabled=True``."""
    from taskq.doctor.fetchers import collect

    schema = module_pg_schema.schema_name
    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        enabled_settings = _leader_test_settings(
            role_dsn, schema, workflows_enabled=True, leader_enabled=True
        )
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await collect(enabled_settings)

        disabled_settings = _leader_test_settings(
            role_dsn, schema, workflows_enabled=False, leader_enabled=True
        )
        reads = await collect(disabled_settings)
        assert isinstance(reads.stranded, list)


async def test_prune_with_workflows_disabled_warns_when_workflow_tables_exist_in_schema(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """When ``workflows_enabled=False`` runs against a schema that still has
    ``wf_*`` relations (probed via catalog without requiring table grants),
    ``prune_terminal_jobs`` emits a structured warning naming the disabled
    workflow integrity holds."""
    from taskq.worker._leader_shared import prune_terminal_jobs

    schema = module_pg_schema.schema_name
    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        role_conn = await asyncpg.connect(role_dsn)
        try:
            with structlog.testing.capture_logs() as captured:
                await prune_terminal_jobs(
                    role_conn,
                    retention_per_status={"succeeded": timedelta(days=30)},
                    archive_retention=timedelta(days=365),
                    schema=schema,
                    workflows_enabled=False,
                )
        finally:
            await role_conn.close()

    warnings = [
        log
        for log in captured
        if log.get("log_level") == "warning" and "workflow" in str(log.get("event", "")).lower()
    ]
    assert warnings, (
        f"expected a structured warning about disabled workflow integrity holds "
        f"when wf_* tables exist in schema {schema!r}, got {captured!r}"
    )


async def test_sweep_expired_results_with_workflows_disabled_warns_once_under_least_privilege_role(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``sweep_expired_results(workflows_enabled=False)`` under the
    least-privilege role: the unguarded core statement runs with zero
    ``wf_*`` grants, and the disabled-hold warning is emitted once per
    process - the catalog probe is privilege-blind (``to_regclass`` reads
    ``pg_class``/``pg_namespace`` only), so exactly the role this switch
    exists for still learns the schema carries workflow relations."""
    from taskq.backend import _sweeps as sweeps_mod

    schema = module_pg_schema.schema_name
    # Reset the process-global latch so this test observes the first-call
    # emission regardless of execution order under pytest-randomly.
    monkeypatch.setattr(sweeps_mod, "_expiry_workflow_hold_disabled_logged", False)

    async with _least_privilege_role(pg_dsn, schema) as role_dsn:
        role_conn = await asyncpg.connect(role_dsn)
        try:
            with structlog.testing.capture_logs() as first_logs:
                first = await sweeps_mod.sweep_expired_results(
                    role_conn, schema=schema, workflows_enabled=False
                )
            with structlog.testing.capture_logs() as second_logs:
                second = await sweeps_mod.sweep_expired_results(
                    role_conn, schema=schema, workflows_enabled=False
                )
        finally:
            await role_conn.close()

    assert first == 0
    assert second == 0
    first_warnings = [
        log for log in first_logs if log.get("event") == "expiry-workflow-hold-disabled"
    ]
    assert len(first_warnings) == 1
    assert first_warnings[0]["schema"] == schema
    assert first_warnings[0]["workflow_tables"] == ["wf_edge"]
    assert not [
        log for log in second_logs if log.get("event") == "expiry-workflow-hold-disabled"
    ], "the latch must keep the once-per-process warning off the 30s sweep cadence"

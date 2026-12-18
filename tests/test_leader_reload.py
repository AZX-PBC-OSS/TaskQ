"""Unit tests for in-place leader connection rotation on credential reload.

Pure-Python behavioural tests covering per-slot rotation, lock-free builds,
concurrent open/reload publication races, lease accounting, generation and
connection-identity fencing across election, watchdog and cron loops,
courtesy-lock handoff, and teardown deregistration.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Literal
from unittest.mock import AsyncMock

import asyncpg
import pytest
import structlog.testing

import taskq.worker.leader as leader_mod
from taskq.auth import PgCredential, ReloadSchedule, make_dedicated_conn_factory
from taskq.testing.assertions import wait_for, wait_for_condition, wait_for_leader
from taskq.worker._transient import UnexpectedLoopErrorGuard
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.worker.leader import MaintenanceLeader, build_leader_lease_sql
from tests.test_leader import (
    FakeConn,
    LeaseProvider,
    _CloseEntryConn,
    _GatedWireConn,
    _is_elect_statement,
    _is_lease_statement,
    _is_server_clock_read,
    _make_leader,
    _won_election,
)


def _sequence_conn_factory(conns: list[FakeConn], builds: list[str] | None = None) -> Any:
    index = 0

    async def factory() -> asyncpg.Connection:
        nonlocal index
        if index >= len(conns):
            raise AssertionError("unexpected extra leader connection build")
        conn = conns[index]
        index += 1
        if builds is not None:
            builds.append(f"build-{index}")
        return conn  # type: ignore[return-value]  # Why: FakeConn is the asyncpg.Connection stand-in used throughout these leader unit tests.

    return factory


async def _make_reloadable_leader(
    *,
    leading: bool = True,
    owns_leader_conn: bool = True,
    factory: Any = None,
) -> tuple[MaintenanceLeader, WorkerDeps, FakeConn, FakeConn, FakeConn, LeaderTerm]:
    old_leader = FakeConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_leader)
    old_monitor = FakeConn()
    old_cron = FakeConn()
    leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used throughout these leader unit tests.
    leader._cron_conn = old_cron  # pyright: ignore[reportAttributeAccessIssue]
    deps.owns_leader_conn = owns_leader_conn
    if factory is not None:
        deps.leader_conn_factory = factory
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    if leading:
        deps.lead(term)
    return leader, deps, old_leader, old_monitor, old_cron, term


async def test_in_place_reload_rotates_active_leader_connections() -> None:
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, old_leader, old_monitor, old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]  # Why: the registration closure is the production hook under test.
    deps.leader_reload_fn = hook

    with structlog.testing.capture_logs() as logs:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert deps.leader_conn is new_leader
    assert leader._leader_monitor_conn is new_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert old_leader.is_closed()
    await wait_for(old_monitor.closed_event, description="old monitor conn drained")
    await wait_for(old_cron.closed_event, description="old cron conn drained")
    assert any("pg_try_advisory_lock" in sql for sql, _ in new_leader.fetchval_calls)
    false_alarms = [
        event
        for event in logs
        if event.get("event")
        in {
            "leader-conn-died",
            "leadership-lost",
            "cron-conn-lost",
            "leader-lease-renew-failed",
            "credential-reload-resource-failed",
        }
    ]
    assert false_alarms == []


async def test_in_place_reload_records_fresh_leases_for_every_leader_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    deps.leader_conn_factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    monkeypatch.setattr(
        asyncpg, "connect", AsyncMock(side_effect=lambda **_: FakeConn(fetchval_result=True))
    )
    deps.leader_conn = None
    deps.leader_conn = await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    leader._leader_monitor_conn = await leader._open_dedicated_conn("leader_monitor_conn")  # pyright: ignore[reportPrivateUsage]
    leader._cron_conn = await leader._open_dedicated_conn("cron_conn")  # pyright: ignore[reportPrivateUsage]
    old_leader = deps.leader_conn
    old_monitor = leader._leader_monitor_conn
    old_cron = leader._cron_conn
    assert schedule.interval == 60.0

    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        )
    )
    provider.lease_duration = 7200
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200
    assert deps.leader_conn is not old_leader
    assert leader._leader_monitor_conn is not old_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is not old_cron  # pyright: ignore[reportPrivateUsage]


async def test_in_place_reload_on_follower_rotates_only_leader_conn() -> None:
    new_leader = FakeConn(fetchval_result=True)
    factory = _sequence_conn_factory([new_leader])
    leader, deps, old_leader, old_monitor, old_cron, _term = await _make_reloadable_leader(
        leading=False, factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn"]
    assert failed == []
    assert deps.leader_conn is new_leader
    assert leader._leader_monitor_conn is old_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is old_cron  # pyright: ignore[reportPrivateUsage]
    assert not old_monitor.is_closed() and not old_cron.is_closed()
    assert not any("pg_try_advisory_lock" in sql for sql, _ in new_leader.fetchval_calls)
    await wait_for(old_leader.closed_event, description="old leader conn drained")


async def test_in_place_reload_skips_caller_owned_leader_conn() -> None:
    builds: list[str] = []
    factory = _sequence_conn_factory([], builds=builds)
    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        owns_leader_conn=False, factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert (reloaded, failed) == ([], [])
    assert builds == []
    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()


@pytest.mark.parametrize(
    ("leader_enabled", "owns_leader_conn"),
    [(False, True), (True, False)],
    ids=["election-disabled", "caller-owned-connection"],
)
async def test_run_does_not_register_reload_hook_without_enabled_owned_leader(
    leader_enabled: bool, owns_leader_conn: bool
) -> None:
    builds: list[str] = []
    factory = _sequence_conn_factory([], builds=builds)
    leader, deps, _old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, owns_leader_conn=owns_leader_conn, factory=factory
    )
    deps.settings.leader_enabled = leader_enabled
    shutdown = asyncio.Event()
    shutdown.set()

    await leader.run(shutdown)

    assert deps.leader_reload_fn is None
    assert builds == []


async def test_run_registers_and_clears_reload_hook_while_running() -> None:
    new_leader = FakeConn(fetchval_result=True)
    factory = _sequence_conn_factory([new_leader])
    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, owns_leader_conn=True, factory=factory
    )
    # Keep the leader as a follower so run() stays parked without opening extra conns.
    old_leader._fetchval_result = None  # pyright: ignore[reportPrivateUsage]
    new_leader._fetchval_result = None  # pyright: ignore[reportPrivateUsage]
    shutdown = asyncio.Event()
    run_task = asyncio.create_task(leader.run(shutdown))
    try:
        await wait_for_condition(
            lambda: deps.leader_reload_fn is not None,
            description="MaintenanceLeader.run installed leader_reload_fn",
        )
        hook = deps.leader_reload_fn
        assert hook is not None
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)
        assert reloaded == ["leader_conn"]
        assert failed == []
        assert deps.leader_conn is new_leader
    finally:
        shutdown.set()
        await run_task

    assert deps.leader_reload_fn is None


async def test_in_place_reload_partial_failure_preserves_live_slot_and_leadership() -> None:
    new_leader = FakeConn(fetchval_result=True)
    new_cron = FakeConn()
    calls = 0

    async def factory() -> asyncpg.Connection:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("cron token denied")
        return new_leader if calls == 1 else new_cron  # type: ignore[return-value]  # Why: FakeConn is the module's asyncpg.Connection stand-in.

    leader, deps, old_leader, old_monitor, old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    with structlog.testing.capture_logs() as logs:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "cron_conn"]
    assert failed == ["leader_monitor_conn"]
    assert deps.leader_conn is new_leader
    assert leader._leader_monitor_conn is old_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    assert not old_monitor.is_closed()
    assert old_leader.is_closed()
    await wait_for(old_cron.closed_event, description="old cron conn drained")
    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    failures = [e for e in logs if e.get("event") == "credential-reload-resource-failed"]
    assert len(failures) == 1
    assert failures[0]["resource"] == "leader_monitor_conn"
    assert "cron token denied" in str(failures[0]["error"])


async def test_in_place_reload_factory_timeout_logs_provider_and_keeps_old_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    monkeypatch.setattr(
        asyncpg, "connect", AsyncMock(side_effect=lambda **_: FakeConn(fetchval_result=True))
    )
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    old_leader = FakeConn(fetchval_result=True)
    old_monitor = FakeConn()
    old_cron = FakeConn()
    deps.leader_conn = old_leader  # type: ignore[assignment]  # Why: FakeConn is the module's asyncpg.Connection stand-in.
    leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportAttributeAccessIssue]
    leader._cron_conn = old_cron  # pyright: ignore[reportAttributeAccessIssue]
    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        )
    )
    never = asyncio.Event()
    original_get = provider.get_pg_credential
    credential_calls = 0

    async def gated_get() -> PgCredential:
        nonlocal credential_calls
        credential_calls += 1
        if credential_calls == 2:
            await never.wait()
        return await original_get()

    provider.get_pg_credential = gated_get  # type: ignore[method-assign]  # Why: test-controlled provider seam; the timeout path must fire before credential two returns.
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    with structlog.testing.capture_logs() as logs:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.05)

    assert reloaded == ["leader_conn", "cron_conn"]
    assert failed == ["leader_monitor_conn"]
    assert leader._leader_monitor_conn is old_monitor  # pyright: ignore[reportPrivateUsage]
    assert not old_monitor.is_closed()
    failures = [e for e in logs if e.get("event") == "credential-reload-resource-failed"]
    assert len(failures) == 1
    assert failures[0]["resource"] == "leader_monitor_conn"
    assert failures[0]["timeout_s"] == 0.05
    assert failures[0]["provider"] == "LeaseProvider"


async def test_in_place_reload_courtesy_lock_miss_logs_without_demoting() -> None:
    new_leader = FakeConn(fetchval_result=False)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, _old_leader, _old_monitor, _old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    with structlog.testing.capture_logs() as logs:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert any(
        e.get("event") == "leader-advisory-lock-unavailable" and e.get("log_level") == "info"
        for e in logs
    )
    assert not any(e.get("event") == "leadership-lost" for e in logs)


async def test_in_place_reload_courtesy_lock_timeout_does_not_fail_or_demote() -> None:
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, _old_leader, _old_monitor, _old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    deps.settings.dispatcher_command_timeout = 0.05
    never = asyncio.Event()

    async def hanging_fetchval(sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            await never.wait()
        return await FakeConn.fetchval(new_leader, sql, *args)

    new_leader.fetchval = hanging_fetchval  # type: ignore[method-assign]  # Why: pin the courtesy probe's bounded wait on the replacement connection.
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    with structlog.testing.capture_logs() as logs:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert any(e.get("event") == "leader-advisory-lock-unavailable" for e in logs)


@pytest.mark.parametrize(
    "state_change",
    ["demotion", "rearmed_generation", "shutdown", "replaced_conn"],
)
async def test_restore_courtesy_lock_after_rotation_skips_probe_when_state_changed(
    state_change: str,
) -> None:
    leader, deps, current_leader, _old_monitor, _old_cron, term = await _make_reloadable_leader()
    start_gen = deps.is_leader.demotion_count
    if state_change == "demotion":
        deps.stop_leading()
    elif state_change == "rearmed_generation":
        deps.stop_leading()
        deps.lead(term)
    elif state_change == "shutdown":
        deps.shutdown_start_event.set()
    elif state_change == "replaced_conn":
        deps.leader_conn = FakeConn(fetchval_result=True)  # type: ignore[assignment]  # Why: simulate a second rotation publishing a newer leader_conn before the probe runs.

    with structlog.testing.capture_logs() as logs:
        await leader._restore_courtesy_lock_after_rotation(  # pyright: ignore[reportPrivateUsage]
            current_leader,  # type: ignore[arg-type]  # Why: FakeConn stands in for asyncpg.Connection.
            start_gen,
        )

    assert current_leader.fetchval_calls == []
    assert not any(e.get("event") == "leader-advisory-lock-unavailable" for e in logs)


async def test_restore_courtesy_lock_rechecks_state_after_waiting_for_io_lock() -> None:
    leader, deps, current_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader()
    start_gen = deps.is_leader.demotion_count

    async with leader._leader_conn_io_lock:  # pyright: ignore[reportPrivateUsage]
        restore_task = asyncio.create_task(
            leader._restore_courtesy_lock_after_rotation(  # pyright: ignore[reportPrivateUsage]
                current_leader,  # type: ignore[arg-type]
                start_gen,
            )
        )
        await asyncio.sleep(0)
        deps.stop_leading()
    await restore_task

    assert current_leader.fetchval_calls == []


async def test_step_down_rejects_stale_expected_conn_under_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    stale_leader = FakeConn(fetchval_result=True)
    live_leader = FakeConn(fetchval_result=True)
    monkeypatch.setattr(asyncpg, "connect", AsyncMock(return_value=live_leader))
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    deps.leader_conn = None
    await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    deps.lead(_matrix_term())
    assert deps.leader_conn is live_leader
    assert schedule.interval == 60.0

    await leader._step_down(  # pyright: ignore[reportPrivateUsage]
        "stale_attempt",
        expected_conn=stale_leader,  # type: ignore[arg-type]  # Why: FakeConn stands in for asyncpg.Connection.
    )
    assert deps.is_leader.is_set()
    assert deps.leader_conn is live_leader
    assert not live_leader.is_closed()
    assert schedule.interval == 60.0

    await leader._step_down(  # pyright: ignore[reportPrivateUsage]
        "current_attempt",
        expected_conn=live_leader,  # type: ignore[arg-type]
    )
    assert not deps.is_leader.is_set()
    assert deps.leader_conn is None
    assert live_leader.is_closed()
    assert schedule.interval is None


async def test_in_place_reload_does_not_block_emergency_demotion_on_old_cron_drain() -> None:
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, _old_leader, _old_monitor, old_cron, _term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    with leader._conn_gate.hold(old_cron):  # pyright: ignore[reportPrivateUsage]
        reloaded, failed = await hook(drain_timeout=5.0, factory_timeout=0.5)
        assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
        assert failed == []
        assert not old_cron.is_closed()
        async with asyncio.timeout(0.5):
            await leader._close_leader_owned_conns()  # pyright: ignore[reportPrivateUsage]
        assert not deps.is_leader.is_set()
        assert new_monitor.is_closed() and new_cron.is_closed()
        assert not old_cron.is_closed()
    await wait_for(old_cron.closed_event, description="old cron conn drained after gate release")


@pytest.mark.parametrize("phase", ["factory", "probe"])
async def test_slow_reload_build_does_not_block_emergency_demotion_or_resurrect_lease(
    monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    built_conns: list[FakeConn] = []
    build_entered = asyncio.Event()
    release_build = asyncio.Event()
    gate_armed = False

    async def fake_connect(**_kwargs: object) -> FakeConn:
        conn = FakeConn(fetchval_result=True)
        built_conns.append(conn)
        if gate_armed and phase == "factory":
            build_entered.set()
            await release_build.wait()
        return conn

    real_probe = leader_mod.probe_pg_capabilities

    async def gated_probe(conn: object, *, prefer_sql: bool = False) -> object:
        if gate_armed and phase == "probe":
            build_entered.set()
            await release_build.wait()
        return await real_probe(conn, prefer_sql=prefer_sql)  # type: ignore[arg-type]

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    monkeypatch.setattr(leader_mod, "probe_pg_capabilities", gated_probe)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    deps.leader_conn = None
    await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    await leader._open_dedicated_conn("leader_monitor_conn")  # pyright: ignore[reportPrivateUsage]
    await leader._open_dedicated_conn("cron_conn")  # pyright: ignore[reportPrivateUsage]
    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        )
    )
    assert schedule.interval == 60.0

    gate_armed = True
    provider.lease_duration = 7200
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=5.0))
    try:
        await build_entered.wait()
        # Emergency demotion must acquire leader_conn_lock immediately without
        # waiting for the blocked factory or capability probe.
        async with asyncio.timeout(0.5):
            await leader._step_down("probe_failed")  # pyright: ignore[reportPrivateUsage]
        assert not deps.is_leader.is_set()
        assert deps.leader_conn is None
        assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
        assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
        if phase == "factory":
            assert schedule.interval is None
        else:
            # All live 120s leases were released immediately; only the
            # in-flight staged 7200s build entry remains until unwind.
            assert schedule.lease_duration == 7200

        release_build.set()
        reloaded, failed = await reload_task
    finally:
        release_build.set()
        if not reload_task.done():
            reload_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reload_task

    assert (reloaded, failed) == ([], [])
    assert deps.leader_conn is None
    assert built_conns[-1].terminated or built_conns[-1].is_closed()
    # The discarded build must not resurrect the released active lease.
    assert schedule.interval is None
    assert schedule.lease_duration is None


async def test_open_leader_conn_and_reload_race_leaves_one_live_conn_when_open_wins() -> None:
    reload_entered = asyncio.Event()
    release_reload = asyncio.Event()
    rotated = FakeConn(fetchval_result=True)
    reopened = FakeConn(fetchval_result=True)
    builds = iter([rotated, reopened])

    async def factory() -> asyncpg.Connection:
        conn = next(builds)
        if conn is rotated:
            reload_entered.set()
            await release_reload.wait()
        return conn  # type: ignore[return-value]

    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, factory=factory
    )
    old_leader.terminate()
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=2.0))
    try:
        await reload_entered.wait()
        open_task = asyncio.create_task(leader._open_leader_conn())  # pyright: ignore[reportPrivateUsage]
        published = await open_task
        release_reload.set()
        reloaded, failed = await reload_task
    finally:
        release_reload.set()
        if not reload_task.done():
            reload_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reload_task

    assert published is reopened
    assert deps.leader_conn is reopened
    assert not reopened.is_closed()
    assert rotated.is_closed() or rotated.terminated
    assert (reloaded, failed) == ([], [])


async def test_open_leader_conn_discards_duplicate_when_reload_publishes_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    old_leader = FakeConn(fetchval_result=True)
    reopened = FakeConn(fetchval_result=True)
    rotated = FakeConn(fetchval_result=True)
    builds = iter([old_leader, reopened, rotated])

    async def fake_connect(**_kwargs: object) -> FakeConn:
        conn = next(builds)
        if conn is reopened:
            open_entered.set()
            await release_open.wait()
        return conn

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    deps.leader_conn = None
    await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    assert deps.leader_conn is old_leader
    old_leader.terminate()
    reopened.terminate_lock = deps.leader_conn_lock

    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    open_task = asyncio.create_task(leader._open_leader_conn())  # pyright: ignore[reportPrivateUsage]
    try:
        await open_entered.wait()
        provider.lease_duration = 7200
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=2.0)
        assert reloaded == ["leader_conn"]
        assert failed == []
        assert deps.leader_conn is rotated
        assert schedule.interval == 3600.0

        release_open.set()
        returned = await open_task
    finally:
        release_open.set()
        if not open_task.done():
            open_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await open_task

    assert returned is rotated
    assert deps.leader_conn is rotated
    assert not rotated.is_closed()
    assert reopened.terminated or reopened.is_closed()
    assert not reopened.terminated_while_locked
    # Discarding the duplicate build must preserve the rotated connection's lease.
    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200


async def test_failed_election_reopen_does_not_clear_concurrently_rotated_leader_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    rotated = FakeConn(fetchval_result=True)
    calls = 0

    async def factory() -> asyncpg.Connection:
        nonlocal calls
        calls += 1
        if calls == 1:
            open_entered.set()
            await release_open.wait()
            raise RuntimeError("transient election open failure")
        return rotated  # type: ignore[return-value]

    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, factory=factory
    )
    old_leader.terminate()
    deps.settings.heartbeat_interval = 0.05

    async def fake_open_dedicated(
        dsn: str,
        *,
        label: str = "",
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> FakeConn:
        return FakeConn()

    monkeypatch.setattr(leader_mod, "open_dedicated_conn", fake_open_dedicated)
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    shutdown = asyncio.Event()
    election_task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await open_entered.wait()
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=2.0)
        assert reloaded == ["leader_conn"]
        assert failed == []
        assert deps.leader_conn is rotated

        release_open.set()
        await wait_for_leader(deps)
        assert deps.leader_conn is rotated
        assert not rotated.is_closed()
    finally:
        release_open.set()
        shutdown.set()
        if not election_task.done():
            election_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await election_task


@pytest.mark.parametrize("slot", ["leader_monitor_conn", "cron_conn"])
async def test_open_dedicated_conn_discards_duplicate_when_slot_already_replaced(
    monkeypatch: pytest.MonkeyPatch, slot: str
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    open_entered = asyncio.Event()
    release_open = asyncio.Event()
    duplicate = FakeConn()
    existing = FakeConn()

    async def fake_connect(**_kwargs: object) -> FakeConn:
        open_entered.set()
        await release_open.wait()
        return duplicate

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory

    duplicate.terminate_lock = deps.leader_conn_lock
    open_task = asyncio.create_task(leader._open_dedicated_conn(slot))  # pyright: ignore[reportPrivateUsage]
    try:
        await open_entered.wait()
        setattr(leader, f"_{slot}", existing)
        release_open.set()
        returned = await open_task
    finally:
        release_open.set()
        if not open_task.done():
            open_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await open_task

    assert returned is existing
    assert getattr(leader, f"_{slot}") is existing
    assert not existing.is_closed()
    assert duplicate.terminated or duplicate.is_closed()
    assert not duplicate.terminated_while_locked
    assert schedule.interval is None


async def test_in_place_reload_watchdog_timeout_on_retired_monitor_does_not_demote() -> None:
    new_monitor = FakeConn()

    class _GatedProbeConn(FakeConn):
        def __init__(self) -> None:
            super().__init__()
            self.probe_entered = asyncio.Event()
            self.release_probe = asyncio.Event()

        async def fetchval(self, sql: str, *args: object) -> object:
            if sql.strip().upper() == "SELECT 1":
                self.probe_entered.set()
                await self.release_probe.wait()
                raise asyncpg.InterfaceError("connection terminated")
            return await super().fetchval(sql, *args)

    gated_old_monitor = _GatedProbeConn()
    old_leader = FakeConn(fetchval_result=True)
    old_cron = FakeConn()
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_leader)
    new_leader = FakeConn(fetchval_result=True)
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    leader._leader_monitor_conn = gated_old_monitor  # pyright: ignore[reportAttributeAccessIssue]
    leader._cron_conn = old_cron  # pyright: ignore[reportAttributeAccessIssue]
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)
    shutdown = asyncio.Event()
    watchdog_task = asyncio.create_task(leader._watchdog_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await gated_old_monitor.probe_entered.wait()
        hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
        deps.leader_reload_fn = hook
        with structlog.testing.capture_logs() as logs:
            reloaded, failed = await hook(drain_timeout=0.05, factory_timeout=0.5)
            assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
            assert failed == []
            await wait_for(gated_old_monitor.closed_event, description="old monitor terminated")
            assert gated_old_monitor.terminated is True
            gated_old_monitor.release_probe.set()
            await wait_for_condition(
                lambda: any(
                    sql.strip().upper() == "SELECT 1" for sql, _ in new_monitor.fetchval_calls
                ),
                description="watchdog retried on the replacement monitor conn",
            )
            assert deps.is_leader.is_set()
            assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
            assert not new_monitor.is_closed()
            assert not any(e.get("event") in {"leadership-lost", "cron-conn-lost"} for e in logs)
    finally:
        shutdown.set()
        watchdog_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watchdog_task


async def test_watchdog_permanent_failure_on_rotated_monitor_stays_visible() -> None:
    new_monitor = FakeConn()

    class _FailingProbeConn(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if sql.strip().upper() == "SELECT 1":
                leader._leader_monitor_conn = new_monitor  # pyright: ignore[reportAttributeAccessIssue]
                raise ValueError("unexpected probe failure")
            return await super().fetchval(sql, *args)

    leader, deps, _old_leader, _old_monitor, _old_cron, term = await _make_reloadable_leader()
    leader._leader_monitor_conn = _FailingProbeConn()  # pyright: ignore[reportAttributeAccessIssue]
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._watchdog_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await wait_for_condition(
                lambda: any(
                    sql.strip().upper() == "SELECT 1" for sql, _ in new_monitor.fetchval_calls
                ),
                description="watchdog recovered on the replacement monitor conn",
            )
        finally:
            shutdown.set()
            await task

    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert not new_monitor.is_closed()
    unexpected = [e for e in logs if e.get("event") == "loop-unexpected-error"]
    assert len(unexpected) == 1
    assert "unexpected probe failure" in str(unexpected[0]["error"])


async def test_in_place_reload_cron_transaction_finishes_before_old_cron_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def fake_tick(*_args: object, **_kwargs: object) -> int:
        entered.set()
        await release.wait()
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", fake_tick)
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, _old_leader, _old_monitor, old_cron, _term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    shutdown = asyncio.Event()
    cron_task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await entered.wait()
        with structlog.testing.capture_logs() as logs:
            reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)
            assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
            assert failed == []
            assert not old_cron.is_closed(), (
                "old cron closed while its in-flight transaction was still running"
            )
            release.set()
            await wait_for(
                old_cron.closed_event, description="old cron drained after tick finished"
            )
            assert not any(e.get("event") == "cron-conn-lost" for e in logs)
    finally:
        release.set()
        shutdown.set()
        cron_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cron_task


async def test_cron_retired_conn_interface_error_preserves_replacement_and_leadership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    retried_on_replacement = asyncio.Event()
    leader, deps, _old_leader, old_monitor, old_cron, term = await _make_reloadable_leader()
    new_cron = FakeConn()
    monkeypatch.setattr(leader_mod, "_CRON_TICK_PERIOD_SECS", 0.01)

    async def fake_tick(conn: object, *_args: object, **_kwargs: object) -> int:
        if conn is old_cron:
            entered.set()
            await release.wait()
            raise asyncpg.InterfaceError("retired cron connection closed")
        assert conn is new_cron
        retried_on_replacement.set()
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", fake_tick)
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await entered.wait()
            leader._cron_conn = new_cron  # pyright: ignore[reportAttributeAccessIssue]
            release.set()
            await wait_for(
                retried_on_replacement, description="cron ticked on replacement connection"
            )
        finally:
            release.set()
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 0
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    assert not new_cron.is_closed()
    assert not old_monitor.is_closed()
    assert not any(e.get("event") == "cron-conn-lost" for e in logs)


async def test_cron_live_conn_interface_error_still_demotes_and_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    leader, deps, _old_leader, old_monitor, old_cron, _term = await _make_reloadable_leader()

    async def failing_tick(*_args: object, **_kwargs: object) -> int:
        raise asyncpg.InterfaceError("live cron connection lost")

    monkeypatch.setattr(leader_mod, "tick_cron", failing_tick)
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await wait_for_condition(
                lambda: not deps.is_leader.is_set(),
                description="cron demoted on live InterfaceError",
            )
        finally:
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert old_cron.is_closed()
    assert old_monitor.is_closed()
    assert any(e.get("event") == "cron-conn-lost" for e in logs)


async def test_cron_retired_conn_unexpected_error_reports_without_closing_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    retried_on_replacement = asyncio.Event()
    leader, deps, _old_leader, old_monitor, old_cron, term = await _make_reloadable_leader()
    new_cron = FakeConn()
    monkeypatch.setattr(leader_mod, "_CRON_TICK_PERIOD_SECS", 0.01)

    async def fake_tick(conn: object, *_args: object, **_kwargs: object) -> int:
        if conn is old_cron:
            entered.set()
            await release.wait()
            raise ValueError("unexpected cron tick error")
        assert conn is new_cron
        retried_on_replacement.set()
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", fake_tick)
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await entered.wait()
            leader._cron_conn = new_cron  # pyright: ignore[reportAttributeAccessIssue]
            release.set()
            await wait_for(
                retried_on_replacement, description="cron recovered on replacement connection"
            )
        finally:
            release.set()
            shutdown.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 0
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    assert not new_cron.is_closed()
    assert not old_monitor.is_closed()
    assert any(
        e.get("event") == "cron-tick-failed" and "unexpected cron tick error" in str(e.get("error"))
        for e in logs
    )
    assert any(
        e.get("event") == "loop-unexpected-error"
        and "unexpected cron tick error" in str(e.get("error"))
        for e in logs
    )


async def test_in_place_reload_waits_for_inflight_renewal_before_closing_old_leader() -> None:
    renewal_entered = asyncio.Event()
    release_renewal = asyncio.Event()

    class _GatedRenewConn(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if _is_lease_statement(sql) and sql.lstrip().upper().startswith("UPDATE"):
                renewal_entered.set()
                await release_renewal.wait()
            return await super().fetchval(sql, *args)

    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, _unused, _old_monitor, _old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    old_leader = _GatedRenewConn(fetchval_result=True)
    deps.leader_conn = old_leader  # type: ignore[assignment]  # Why: FakeConn is the module's asyncpg.Connection stand-in.
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    renewal_task = asyncio.create_task(
        leader._renew_term(term, renew_sql, UnexpectedLoopErrorGuard("test"))  # pyright: ignore[reportPrivateUsage]
    )
    reload_task: asyncio.Task[tuple[list[str], list[str]]] | None = None
    try:
        await renewal_entered.wait()
        reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=0.5))
        await wait_for_condition(
            lambda: deps.leader_conn is new_leader,  # pyright: ignore[reportUnnecessaryComparison]  # Why: the test replaces the typed connection with its stand-in at runtime.
            description="replacement leader published during renewal",
        )
        assert not reload_task.done()
        assert not old_leader.is_closed()

        release_renewal.set()
        assert await renewal_task is True
        reloaded, failed = await reload_task
    finally:
        release_renewal.set()
        for task in (renewal_task, reload_task):
            if task is not None and not task.done():
                task.cancel()
            if task is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert old_leader.is_closed()
    assert deps.is_leader.is_set()
    assert deps.leader_term is not None and deps.leader_term.elected_at == term.elected_at


class _SwapOnRenewConn(FakeConn):
    def __init__(self, outcome: str) -> None:
        super().__init__(fetchval_result=True)
        self.outcome = outcome
        self.on_renew: Callable[[], None] | None = None

    async def fetchval(self, sql: str, *args: object) -> object:
        if _is_lease_statement(sql) and not _is_server_clock_read(sql):
            if self.on_renew is not None:
                callback, self.on_renew = self.on_renew, None
                callback()
            if self.outcome == "none":
                return None
            if self.outcome == "transient":
                raise asyncpg.InterfaceError("retired connection")
            if self.outcome == "permanent":
                raise ValueError("programming failure")
            if self.outcome == "internal_client_error":
                raise asyncpg.InternalClientError("got result for unknown protocol state 3")
        return await super().fetchval(sql, *args)


async def test_successful_renewal_from_demoted_generation_does_not_restore_term() -> None:
    renewal_entered = asyncio.Event()
    release_renewal = asyncio.Event()

    class _GatedRenewConn(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if _is_lease_statement(sql) and sql.lstrip().upper().startswith("UPDATE"):
                renewal_entered.set()
                await release_renewal.wait()
            return await super().fetchval(sql, *args)

    old_conn = _GatedRenewConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    renewal_task = asyncio.create_task(
        leader._renew_term(term, renew_sql, UnexpectedLoopErrorGuard("test"))  # pyright: ignore[reportPrivateUsage]
    )
    await renewal_entered.wait()
    deps.stop_leading()
    release_renewal.set()
    try:
        should_sleep = await renewal_task
    finally:
        release_renewal.set()
        if not renewal_task.done():
            renewal_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renewal_task

    assert should_sleep is False
    assert not deps.is_leader.is_set()
    assert deps.leader_term is None


async def test_renew_transport_error_on_rotated_conn_neither_logs_nor_demotes() -> None:
    old_conn = _SwapOnRenewConn("transient")
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    new_conn = FakeConn(fetchval_result=True)
    old_conn.on_renew = lambda: setattr(deps, "leader_conn", new_conn)
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    with structlog.testing.capture_logs() as logs:
        should_sleep = await leader._renew_term(  # pyright: ignore[reportPrivateUsage]
            term, renew_sql, UnexpectedLoopErrorGuard("test")
        )

    assert should_sleep is False
    assert deps.is_leader.is_set()
    assert deps.leader_term is term
    assert not any(e.get("event") in {"leader-lease-renew-failed", "leadership-lost"} for e in logs)


async def test_renewal_conn_loss_rechecks_leader_connection_under_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reload that replaces a closed leader conn fences stale conn-loss cleanup."""
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, old_leader, old_monitor, old_cron, term = await _make_reloadable_leader(
        factory=factory
    )
    old_leader.terminate()
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]  # Why: rotate through the production credential-reload seam.
    deps.leader_reload_fn = hook
    original_step_down = leader._step_down  # pyright: ignore[reportPrivateUsage]  # Why: interleave the reload at the cleanup boundary.

    async def rotate_before_step_down(reason: str, **kwargs: Any) -> None:
        reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)
        assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
        assert failed == []
        await original_step_down(reason, **kwargs)

    monkeypatch.setattr(leader, "_step_down", rotate_before_step_down)
    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)

    try:
        should_sleep = await leader._renew_term(  # pyright: ignore[reportPrivateUsage]
            term, renew_sql, UnexpectedLoopErrorGuard("test")
        )

        assert should_sleep is False
        assert deps.is_leader.is_set()
        assert deps.leader_term is term
        assert deps.is_leader.demotion_count == 0
        assert deps.leader_conn is new_leader
        assert leader._leader_monitor_conn is new_monitor  # pyright: ignore[reportPrivateUsage]
        assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
        for conn in (new_leader, new_monitor, new_cron):
            assert not conn.is_closed()
    finally:
        await wait_for(old_monitor.closed_event, description="old monitor conn drained")
        await wait_for(old_cron.closed_event, description="old cron conn drained")


async def test_live_renewal_internal_client_error_cleans_up_before_fatal_guard() -> None:
    """A live protocol desync retires its generation even when the guard is fatal."""
    old_conn = _SwapOnRenewConn("internal_client_error")
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    deps.owns_leader_conn = True
    old_monitor = FakeConn()
    old_cron = FakeConn()
    leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportAttributeAccessIssue]
    leader._cron_conn = old_cron  # pyright: ignore[reportAttributeAccessIssue]
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncpg.InternalClientError),
    ):
        await leader._renew_term(  # pyright: ignore[reportPrivateUsage]
            term,
            renew_sql,
            UnexpectedLoopErrorGuard("test", max_consecutive=1),
        )

    assert not deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 1
    assert deps.leader_conn is None
    assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
    for conn in (old_conn, old_monitor, old_cron):
        assert conn.is_closed()
    assert any(e.get("event") == "loop-unexpected-error" for e in logs)


async def test_renew_term_lost_after_conn_swap_still_demotes() -> None:
    old_conn = _SwapOnRenewConn("none")
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    deps.owns_leader_conn = True
    new_conn = FakeConn(fetchval_result=True)
    old_conn.on_renew = lambda: setattr(deps, "leader_conn", new_conn)
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    with structlog.testing.capture_logs() as logs:
        should_sleep = await leader._renew_term(  # pyright: ignore[reportPrivateUsage]
            term, renew_sql, UnexpectedLoopErrorGuard("test")
        )

    assert should_sleep is False
    assert not deps.is_leader.is_set()
    assert any(e.get("event") == "leadership-lost" and e.get("reason") == "term_lost" for e in logs)


async def test_renew_permanent_failure_is_not_suppressed_by_conn_rotation() -> None:
    old_conn = _SwapOnRenewConn("permanent")
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    new_conn = FakeConn(fetchval_result=True)
    old_conn.on_renew = lambda: setattr(deps, "leader_conn", new_conn)
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    deps.lead(term)

    _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
    with structlog.testing.capture_logs() as logs:
        await leader._renew_term(  # pyright: ignore[reportPrivateUsage]
            term, renew_sql, UnexpectedLoopErrorGuard("test")
        )

    assert any(e.get("event") == "leader-lease-renew-failed" for e in logs)


async def test_stale_permanent_renewal_failure_does_not_demote_rearmed_role() -> None:
    old_conn = FakeConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(leader_conn=old_conn)
    original_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() - 1.0,
    )
    replacement_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 120.0,
    )
    deps.lead(original_term)
    deps.stop_leading()
    deps.lead(replacement_term)

    with structlog.testing.capture_logs() as logs:
        should_sleep = await leader._renew_failed(  # pyright: ignore[reportPrivateUsage]
            original_term,
            ValueError("permanent renewal failure"),
            guard=UnexpectedLoopErrorGuard("test"),
            unexpected=True,
            expected_conn=old_conn,  # type: ignore[arg-type]
            expected_demotion_count=0,
        )

    assert should_sleep is False
    assert deps.is_leader.is_set()
    assert deps.leader_term is replacement_term
    assert any(e.get("event") == "leader-lease-renew-failed" for e in logs)
    assert any(e.get("event") == "loop-unexpected-error" for e in logs)


async def test_step_down_generation_and_connection_fences_reject_stale_errors() -> None:
    leader, deps, old_leader, _old_monitor, _old_cron, term = await _make_reloadable_leader()
    start_gen = deps.is_leader.demotion_count
    deps.is_leader.clear()
    deps.lead(term)
    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == start_gen + 1

    await leader._step_down(  # pyright: ignore[reportPrivateUsage]
        "renew_failed",
        error="stale",
        expected_conn=old_leader,  # type: ignore[arg-type]
        expected_demotion_count=start_gen,
    )
    assert deps.is_leader.is_set()
    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()

    new_leader = FakeConn(fetchval_result=True)
    deps.leader_conn = new_leader  # type: ignore[assignment]  # Why: simulate a concurrent replacement between the renewal start and its error handler.
    await leader._step_down(  # pyright: ignore[reportPrivateUsage]
        "probe_failed",
        error="stale",
        expected_conn=old_leader,  # type: ignore[arg-type]
        expected_demotion_count=deps.is_leader.demotion_count,
    )
    assert deps.is_leader.is_set()
    assert not new_leader.is_closed()

    await leader._step_down(  # pyright: ignore[reportPrivateUsage]
        "probe_failed",
        error="current",
        expected_conn=new_leader,  # type: ignore[arg-type]
        expected_demotion_count=deps.is_leader.demotion_count,
    )
    assert not deps.is_leader.is_set()
    assert new_leader.is_closed()


@pytest.mark.parametrize("stale_fence", ["cron_conn", "demotion_count"])
async def test_close_leader_owned_conns_rejects_stale_fences(stale_fence: str) -> None:
    """A stale cron conn or generation call must not touch the replacement."""
    leader, deps, _old_leader, _old_monitor, old_cron, term = await _make_reloadable_leader(
        leading=False
    )
    deps.owns_leader_conn = True
    deps.lead(term)
    initial_gen = deps.is_leader.demotion_count

    if stale_fence == "cron_conn":
        replacement_cron = FakeConn()
        leader._cron_conn = replacement_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: the replacement generation's slot is the guard target and FakeConn stands in for asyncpg.Connection.
        expected_cron_conn = old_cron
        expected_demotion_count = initial_gen
    else:
        deps.stop_leading()
        replacement_leader = FakeConn(fetchval_result=True)
        replacement_monitor = FakeConn()
        replacement_cron = FakeConn()
        deps.leader_conn = replacement_leader  # type: ignore[assignment]  # Why: simulate a replacement generation published by a reload.
        leader._leader_monitor_conn = replacement_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: the replacement generation's slot is the guard target and FakeConn stands in for asyncpg.Connection.
        leader._cron_conn = replacement_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: the replacement generation's slot is the guard target and FakeConn stands in for asyncpg.Connection.
        deps.lead(
            LeaderTerm(
                elected_at=datetime.now(UTC),
                trusted_until=asyncio.get_running_loop().time() + 60.0,
            )
        )
        expected_cron_conn = replacement_cron
        expected_demotion_count = initial_gen

    before_leader = deps.leader_conn
    before_monitor = leader._leader_monitor_conn  # pyright: ignore[reportPrivateUsage]  # Why: the replacement generation's monitor slot is checked by identity.
    before_cron = leader._cron_conn  # pyright: ignore[reportPrivateUsage]  # Why: the replacement generation's cron slot is checked by identity.

    with structlog.testing.capture_logs() as logs:
        await leader._close_leader_owned_conns(  # pyright: ignore[reportPrivateUsage]
            expected_cron_conn=expected_cron_conn,
            expected_demotion_count=expected_demotion_count,
        )

    assert deps.is_leader.is_set()
    assert deps.leader_conn is before_leader
    assert leader._leader_monitor_conn is before_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is before_cron  # pyright: ignore[reportPrivateUsage]
    assert before_monitor is not None and not before_monitor.is_closed()
    assert before_cron is not None and not before_cron.is_closed()
    assert before_leader is not None and not before_leader.is_closed()
    assert not any(e.get("event") == "leadership-lost" for e in logs)


async def test_watchdog_stale_unexpected_probe_cannot_demote_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watchdog's unexpected-error step-down is fenced on its generation."""
    leader, deps, old_leader, _old_monitor, old_cron, term = await _make_reloadable_leader(
        leading=False
    )
    deps.owns_leader_conn = True
    deps.lead(term)
    shutdown = asyncio.Event()

    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _GatedRaisingMonitor(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if sql.strip().upper() == "SELECT 1":
                probe_started.set()
                await release_probe.wait()
                raise ValueError("probe bug")
            return await super().fetchval(sql, *args)

    monitor = _GatedRaisingMonitor()
    leader._leader_monitor_conn = monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    step_down_entered = asyncio.Event()
    original_step_down = leader._step_down  # pyright: ignore[reportPrivateUsage]

    async def observe_step_down(*args: object, **kwargs: object) -> None:
        step_down_entered.set()
        await original_step_down(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(leader, "_step_down", observe_step_down)

    with structlog.testing.capture_logs() as logs:
        watchdog_task = asyncio.create_task(leader._watchdog_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        await deps.leader_conn_lock.acquire()
        try:
            await wait_for(probe_started, description="watchdog probe in flight")
            release_probe.set()
            await asyncio.wait_for(step_down_entered.wait(), timeout=2.0)

            deps.stop_leading()
            replacement_leader = FakeConn(fetchval_result=True)
            replacement_monitor = FakeConn()
            replacement_cron = FakeConn()
            deps.leader_conn = replacement_leader  # type: ignore[assignment]  # Why: simulate a replacement generation published while the stale error is waiting on the lock.
            leader._leader_monitor_conn = replacement_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
            leader._cron_conn = replacement_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
            deps.lead(
                LeaderTerm(
                    elected_at=datetime.now(UTC),
                    trusted_until=asyncio.get_running_loop().time() + 60.0,
                )
            )
            shutdown.set()
        finally:
            deps.leader_conn_lock.release()

        await asyncio.wait_for(watchdog_task, timeout=5.0)

    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 1
    assert deps.leader_conn is replacement_leader
    assert leader._leader_monitor_conn is replacement_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is replacement_cron  # pyright: ignore[reportPrivateUsage]
    for conn in (replacement_leader, replacement_monitor, replacement_cron):
        assert not conn.is_closed()
    assert not monitor.is_closed()
    assert not old_leader.is_closed()
    assert not old_cron.is_closed()
    assert any(e.get("event") == "loop-unexpected-error" for e in logs)
    assert not any(e.get("event") == "leadership-lost" for e in logs)


@pytest.mark.parametrize(
    "error",
    [asyncpg.InterfaceError("retired monitor"), ValueError("probe bug")],
    ids=["transient", "unexpected"],
)
async def test_watchdog_error_cleanup_rechecks_monitor_under_lock(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """A monitor rotated while cleanup waits for the lock stays live."""
    leader, deps, old_leader, _old_monitor, old_cron, term = await _make_reloadable_leader()
    shutdown = asyncio.Event()
    probe_started = asyncio.Event()
    release_probe = asyncio.Event()

    class _GatedRaisingMonitor(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if sql.strip().upper() == "SELECT 1":
                probe_started.set()
                await release_probe.wait()
                raise error
            return await super().fetchval(sql, *args)

    monitor = _GatedRaisingMonitor()
    leader._leader_monitor_conn = monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    step_down_entered = asyncio.Event()
    original_step_down = leader._step_down  # pyright: ignore[reportPrivateUsage]

    async def observe_step_down(*args: object, **kwargs: object) -> None:
        step_down_entered.set()
        await original_step_down(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(leader, "_step_down", observe_step_down)
    replacement_monitor = FakeConn()

    with structlog.testing.capture_logs() as logs:
        watchdog_task = asyncio.create_task(leader._watchdog_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        await deps.leader_conn_lock.acquire()
        try:
            await wait_for(probe_started, description="watchdog probe in flight")
            release_probe.set()
            await asyncio.wait_for(step_down_entered.wait(), timeout=2.0)
            leader._leader_monitor_conn = replacement_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: publish the same-generation replacement while cleanup is lock-blocked.
            shutdown.set()
        finally:
            deps.leader_conn_lock.release()

        await asyncio.wait_for(watchdog_task, timeout=5.0)

    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 0
    assert deps.leader_term is term
    assert deps.leader_conn is old_leader
    assert leader._leader_monitor_conn is replacement_monitor  # pyright: ignore[reportPrivateUsage]
    for conn in (old_leader, old_cron, replacement_monitor):
        assert not conn.is_closed()
    assert any(e.get("event") == "loop-unexpected-error" for e in logs) is isinstance(
        error, ValueError
    )


@pytest.mark.parametrize(
    "error",
    [asyncpg.InterfaceError("transient"), ValueError("bug")],
    ids=["transient", "unexpected"],
)
async def test_stale_won_row_assume_failure_does_not_demote_replacement(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Won-row election cleanup is fenced on the attempt's generation and slot."""
    leader, deps, old_leader, old_monitor, old_cron, _term = await _make_reloadable_leader(
        leading=False
    )
    deps.owns_leader_conn = True
    deps.leader_conn = old_leader  # type: ignore[assignment]  # Why: the election attempt rides the rigged initial leader conn.
    shutdown = asyncio.Event()
    replacement: tuple[FakeConn, FakeConn] | None = None

    async def failing_assume(election: object, attempt_started: float) -> bool:
        nonlocal replacement
        deps.stop_leading()
        replacement_monitor = FakeConn()
        replacement_cron = FakeConn()
        leader._leader_monitor_conn = replacement_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        leader._cron_conn = replacement_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        deps.lead(
            LeaderTerm(
                elected_at=datetime.now(UTC),
                trusted_until=asyncio.get_running_loop().time() + 60.0,
            )
        )
        replacement = (replacement_monitor, replacement_cron)
        shutdown.set()
        raise error

    monkeypatch.setattr(leader, "_assume_leadership", failing_assume)

    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert replacement is not None
    replacement_monitor, replacement_cron = replacement
    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 1
    assert deps.leader_conn is old_leader
    assert leader._leader_monitor_conn is replacement_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is replacement_cron  # pyright: ignore[reportPrivateUsage]
    for conn in (old_leader, replacement_monitor, replacement_cron):
        assert not conn.is_closed()
    assert not old_monitor.is_closed()
    assert not old_cron.is_closed()
    assert any(e.get("event") == "election-attempt-failed" for e in logs)
    assert any(e.get("event") == "loop-unexpected-error" for e in logs) is isinstance(
        error, ValueError
    )


def _matrix_error(case: str) -> BaseException:
    if case == "transient":
        return asyncpg.InterfaceError("transient connection loss")
    if case == "internal_client_error":
        return asyncpg.InternalClientError("got result for unknown protocol state 3")
    if case == "value":
        return ValueError("unexpected bug")
    return RuntimeError("unexpected bug")


def _matrix_term() -> LeaderTerm:
    return LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )


async def _prepare_matrix_leader() -> tuple[MaintenanceLeader, WorkerDeps, FakeConn, asyncio.Event]:
    leader, deps, _backend, old_leader, _pool, shutdown = await _make_leader()
    deps.owns_leader_conn = True
    return leader, deps, old_leader, shutdown


def _advance_matrix_generation(
    leader: MaintenanceLeader, deps: WorkerDeps
) -> tuple[FakeConn, FakeConn, FakeConn]:
    deps.stop_leading()
    replacement_leader = FakeConn(fetchval_result=True)
    replacement_monitor = FakeConn()
    replacement_cron = FakeConn()
    deps.leader_conn = replacement_leader  # type: ignore[assignment]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    leader._leader_monitor_conn = replacement_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    leader._cron_conn = replacement_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    deps.lead(_matrix_term())
    return replacement_leader, replacement_monitor, replacement_cron


_MATRIX_RECOVERY_EVENTS = {
    "loop-unexpected-error",
    "leadership-lost",
    "leader-conn-died",
    "cron-conn-lost",
    "cron-tick-failed",
    "election-attempt-failed",
    "leader-lease-renew-failed",
}


async def _run_matrix_scenario(
    monkeypatch: pytest.MonkeyPatch,
    *,
    loop_name: str,
    state: str,
    error_case: str,
) -> tuple[
    list[Any],
    WorkerDeps,
    MaintenanceLeader,
    FakeConn,
    FakeConn,
    FakeConn,
    tuple[FakeConn, FakeConn, FakeConn] | None,
]:
    error = _matrix_error(error_case)
    replacement: tuple[FakeConn, FakeConn, FakeConn] | None = None

    if loop_name == "watchdog":
        leader, deps, old_leader, shutdown = await _prepare_matrix_leader()

        class _RaisingMonitor(FakeConn):
            async def fetchval(self, sql: str, *args: object) -> object:
                nonlocal replacement
                if sql.strip().upper() == "SELECT 1":
                    if state == "stale":
                        replacement = _advance_matrix_generation(leader, deps)
                    shutdown.set()
                    raise error
                return await super().fetchval(sql, *args)

        old_monitor = _RaisingMonitor()
        old_cron = FakeConn()
        leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        leader._cron_conn = old_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        deps.lead(_matrix_term())
        with structlog.testing.capture_logs() as logs:
            await asyncio.wait_for(leader._watchdog_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]
        return logs, deps, leader, old_leader, old_monitor, old_cron, replacement

    if loop_name == "cron":
        leader, deps, old_leader, shutdown = await _prepare_matrix_leader()
        old_monitor = FakeConn()
        old_cron = FakeConn()
        leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        leader._cron_conn = old_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        deps.lead(_matrix_term())

        async def fake_tick(conn: object, *_args: object, **_kwargs: object) -> int:
            nonlocal replacement
            if conn is old_cron:
                if state == "stale":
                    replacement = _advance_matrix_generation(leader, deps)
                shutdown.set()
                raise error
            return 0

        monkeypatch.setattr(leader_mod, "tick_cron", fake_tick)
        with structlog.testing.capture_logs() as logs:
            await asyncio.wait_for(leader._cron_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]
        return logs, deps, leader, old_leader, old_monitor, old_cron, replacement

    if loop_name == "election":
        leader, deps, _unused_leader, shutdown = await _prepare_matrix_leader()

        class _RaisingElectConn(FakeConn):
            async def fetchrow(self, sql: str, *args: object) -> object | None:
                nonlocal replacement
                if _is_elect_statement(sql):
                    if state == "stale":
                        replacement = _advance_matrix_generation(leader, deps)
                    shutdown.set()
                    raise error
                return await super().fetchrow(sql, *args)

        old_leader = _RaisingElectConn(fetchval_result=True)
        deps.leader_conn = old_leader  # type: ignore[assignment]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        old_monitor = FakeConn()
        old_cron = FakeConn()
        leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        leader._cron_conn = old_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
        with structlog.testing.capture_logs() as logs:
            await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]
        return logs, deps, leader, old_leader, old_monitor, old_cron, replacement

    leader, deps, old_leader, _shutdown = await _prepare_matrix_leader()
    old_monitor = FakeConn()
    old_cron = FakeConn()
    leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    leader._cron_conn = old_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
    deps.lead(_matrix_term())
    expired_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() - 1.0,
    )
    if state == "stale":
        replacement = _advance_matrix_generation(leader, deps)
    guard = UnexpectedLoopErrorGuard("leader.election")
    with structlog.testing.capture_logs() as logs:
        should_sleep = await leader._renew_failed(  # pyright: ignore[reportPrivateUsage]
            expired_term,
            error,
            guard=guard,
            unexpected=error_case != "transient",
            expected_conn=old_leader,  # type: ignore[arg-type]  # Why: FakeConn is the asyncpg.Connection stand-in used across this module.
            expected_demotion_count=0,
        )
    assert should_sleep is False
    return logs, deps, leader, old_leader, old_monitor, old_cron, replacement


@pytest.mark.parametrize("loop_name", ["watchdog", "cron", "election", "renewal"])
@pytest.mark.parametrize("state", ["current", "stale"])
@pytest.mark.parametrize("error_case", ["transient", "internal_client_error", "value", "runtime"])
async def test_loop_exception_classification_matrix(
    monkeypatch: pytest.MonkeyPatch,
    loop_name: str,
    state: str,
    error_case: str,
) -> None:
    logs, deps, leader, old_leader, old_monitor, old_cron, replacement = await _run_matrix_scenario(
        monkeypatch, loop_name=loop_name, state=state, error_case=error_case
    )
    expect_unexpected = error_case in {"value", "runtime"} or (
        error_case == "internal_client_error" and state == "current"
    )
    unexpected_events = [e for e in logs if e.get("event") == "loop-unexpected-error"]
    assert len(unexpected_events) == (1 if expect_unexpected else 0)
    assert deps.is_leader.demotion_count == 1

    if state == "current":
        assert not deps.is_leader.is_set()
        assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
        assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
        assert old_monitor.is_closed()
        assert old_cron.is_closed()
        if loop_name == "cron":
            assert deps.leader_conn is old_leader
            assert not old_leader.is_closed()
            assert old_leader.close_calls == 0
        else:
            assert deps.leader_conn is None
            assert old_leader.is_closed()
    else:
        assert replacement is not None
        replacement_leader, replacement_monitor, replacement_cron = replacement
        assert deps.is_leader.is_set()
        assert deps.leader_conn is replacement_leader
        assert leader._leader_monitor_conn is replacement_monitor  # pyright: ignore[reportPrivateUsage]
        assert leader._cron_conn is replacement_cron  # pyright: ignore[reportPrivateUsage]
        for conn in (replacement_leader, replacement_monitor, replacement_cron):
            assert not conn.is_closed()
            assert conn.close_calls == 0
        for conn in (old_leader, old_monitor, old_cron):
            assert not conn.is_closed()
        if error_case in {"transient", "internal_client_error"}:
            assert not any(e.get("event") in _MATRIX_RECOVERY_EVENTS for e in logs), logs


class _AssumeProbeErrorConn(FakeConn):
    """Leader connection double that raises on the courtesy advisory-lock probe."""

    def __init__(
        self,
        *,
        error: BaseException,
        on_probe: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(fetchval_result=True)
        self._error = error
        self._on_probe = on_probe

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql:
            self.fetchval_calls.append((sql, args))
            if self._on_probe is not None:
                self._on_probe()
            raise self._error
        return await super().fetchval(sql, *args)


@pytest.mark.parametrize(
    "scenario",
    [
        "initial_probe_live",
        "initial_probe_stale",
        "replacement_probe_live",
        "replacement_probe_stale",
    ],
)
async def test_assume_internal_client_error_after_same_generation_rotation(
    monkeypatch: pytest.MonkeyPatch,
    scenario: Literal[
        "initial_probe_live",
        "initial_probe_stale",
        "replacement_probe_live",
        "replacement_probe_stale",
    ],
) -> None:
    """Assume-path classification and fencing use the connection that actually failed."""
    old_leader = FakeConn(fetchval_result=True)
    replacement_leader = FakeConn(fetchval_result=True)
    opened_monitor = FakeConn()
    opened_cron = FakeConn()
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=monkeypatch
    )
    deps.owns_leader_conn = True

    def on_probe() -> None:
        if scenario.endswith("_stale"):
            deps.leader_conn = replacement_leader  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
        shutdown.set()

    failing_leader = _AssumeProbeErrorConn(
        error=asyncpg.InternalClientError("got result for unknown protocol state 3"),
        on_probe=on_probe,
    )

    if scenario.startswith("initial_probe"):
        original_elect = leader._elect  # pyright: ignore[reportPrivateUsage]

        async def elect_then_rotate(*args: Any, **kwargs: Any) -> Any:
            election = await original_elect(*args, **kwargs)
            deps.leader_conn = failing_leader  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
            return election

        monkeypatch.setattr(leader, "_elect", elect_then_rotate)
    else:
        dedicated_calls = 0

        async def open_dedicated_then_rotate() -> asyncpg.Connection:
            nonlocal dedicated_calls
            dedicated_calls += 1
            if dedicated_calls == 1:
                return opened_monitor  # type: ignore[return-value]  # Why: FakeConn stands in for asyncpg.Connection.
            # Same-generation rotation while dedicated opens run forces the
            # replacement-probe path inside _assume_leadership.
            deps.leader_conn = failing_leader  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
            return opened_cron  # type: ignore[return-value]

        deps.leader_conn_factory = open_dedicated_then_rotate

    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert any("pg_try_advisory_lock" in sql for sql, _ in failing_leader.fetchval_calls)

    if scenario.endswith("_live"):
        assert any(e.get("event") == "loop-unexpected-error" for e in logs), logs
        assert any(e.get("event") == "election-attempt-failed" for e in logs), logs
        assert deps.leader_conn is None
        assert failing_leader.is_closed()
        assert leader._resign_fence is not None  # pyright: ignore[reportPrivateUsage]
        assert leader._unassumable_anchor == leader._resign_fence  # pyright: ignore[reportPrivateUsage]
        if scenario == "replacement_probe_live":
            assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
            assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
            assert opened_monitor.is_closed()
            assert opened_cron.is_closed()
    else:
        assert not any(e.get("event") in _MATRIX_RECOVERY_EVENTS for e in logs), logs
        assert deps.leader_conn is replacement_leader
        assert not replacement_leader.is_closed()
        if scenario == "replacement_probe_stale":
            assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
            assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
            assert opened_monitor.is_closed()
            assert opened_cron.is_closed()


async def test_assume_transient_error_after_same_generation_rotation_cleans_up_active_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Transient assume failures fence cleanup on the rotated-in connection, not pre-elect."""
    old_leader = FakeConn(fetchval_result=True)
    rotated_leader = FakeConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=monkeypatch
    )
    deps.owns_leader_conn = True

    original_elect = leader._elect  # pyright: ignore[reportPrivateUsage]

    async def elect_then_rotate(*args: Any, **kwargs: Any) -> Any:
        election = await original_elect(*args, **kwargs)
        deps.leader_conn = rotated_leader  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
        return election

    async def failing_probe(conn: asyncpg.Connection | None) -> bool:
        assert conn is rotated_leader
        shutdown.set()
        raise asyncpg.InterfaceError("connection lost during probe")

    monkeypatch.setattr(leader, "_elect", elect_then_rotate)
    monkeypatch.setattr(leader, "_probe_election_lock", failing_probe)

    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert any(e.get("event") == "election-attempt-failed" for e in logs), logs
    assert not any(e.get("event") == "loop-unexpected-error" for e in logs), logs
    assert deps.leader_conn is None
    assert rotated_leader.is_closed()
    assert not old_leader.is_closed()
    assert leader._resign_fence is not None  # pyright: ignore[reportPrivateUsage]
    assert leader._unassumable_anchor == leader._resign_fence  # pyright: ignore[reportPrivateUsage]


async def test_assume_internal_client_error_after_fk_retry_rotation_is_not_suppressed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FK-retry fall-through classifies and fences assume failures on retry_conn."""
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True

    retry_conn = _AssumeProbeErrorConn(
        error=asyncpg.InternalClientError("got result for unknown protocol state 3"),
        on_probe=shutdown.set,
    )

    class _FkThenRotateConn(FakeConn):
        def __init__(self) -> None:
            super().__init__(fetchval_result=True)
            self.restore_calls = 0

        async def fetchrow(self, sql: str, *args: object) -> object | None:
            if _is_elect_statement(sql):
                raise asyncpg.ForeignKeyViolationError(
                    "insert or update on table 'maintenance_leader' violates "
                    "foreign key constraint 'maintenance_leader_worker_id_fkey'"
                )
            return await super().fetchrow(sql, *args)

        async def execute(self, sql: str, *args: object) -> str:
            normalized = " ".join(sql.split()).upper()
            if ".WORKERS" in normalized and "ON CONFLICT (ID) DO NOTHING" in normalized:
                self.restore_calls += 1
                # Rotate leader_conn before the retry elect runs.
                deps.leader_conn = retry_conn  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
                return "INSERT 0 1"
            return await super().execute(sql, *args)

    initial_conn = _FkThenRotateConn()
    deps.leader_conn = initial_conn  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.

    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert initial_conn.restore_calls == 1
    assert any(e.get("event") == "worker-registration-restored" for e in logs), logs
    assert any("pg_try_advisory_lock" in sql for sql, _ in retry_conn.fetchval_calls)
    assert any(e.get("event") == "loop-unexpected-error" for e in logs), logs
    assert any(e.get("event") == "election-attempt-failed" for e in logs), logs
    assert deps.leader_conn is None
    assert retry_conn.is_closed()
    assert not initial_conn.is_closed()
    assert leader._resign_fence is not None  # pyright: ignore[reportPrivateUsage]
    assert leader._unassumable_anchor == leader._resign_fence  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    "state",
    ["current", "stale_rotation", "stale_generation"],
)
async def test_fk_retry_elect_internal_client_error_classification(
    state: Literal["current", "stale_rotation", "stale_generation"],
) -> None:
    """FK-repair retry elect suppresses InternalClientError only when stale."""
    leader, deps, _unused_leader, shutdown = await _prepare_matrix_leader()
    old_monitor = FakeConn()
    old_cron = FakeConn()
    leader._leader_monitor_conn = old_monitor  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: FakeConn stands in for asyncpg.Connection.
    leader._cron_conn = old_cron  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]
    replacement_leader = FakeConn(fetchval_result=True)
    replacement: tuple[FakeConn, FakeConn, FakeConn] | None = None

    class _FkThenRetryInternalErrorConn(FakeConn):
        def __init__(self) -> None:
            super().__init__(fetchval_result=True)
            self.elect_calls = 0
            self.restore_calls = 0

        async def fetchrow(self, sql: str, *args: object) -> object | None:
            nonlocal replacement
            if _is_elect_statement(sql):
                self.elect_calls += 1
                if self.elect_calls == 1:
                    raise asyncpg.ForeignKeyViolationError(
                        "insert or update on table 'maintenance_leader' violates "
                        "foreign key constraint 'maintenance_leader_worker_id_fkey'"
                    )
                if state == "stale_rotation":
                    deps.leader_conn = replacement_leader  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.
                elif state == "stale_generation":
                    replacement = _advance_matrix_generation(leader, deps)
                shutdown.set()
                raise asyncpg.InternalClientError("got result for unknown protocol state 3")
            return await super().fetchrow(sql, *args)

        async def execute(self, sql: str, *args: object) -> str:
            normalized = " ".join(sql.split()).upper()
            if ".WORKERS" in normalized and "ON CONFLICT (ID) DO NOTHING" in normalized:
                self.restore_calls += 1
                return "INSERT 0 1"
            return await super().execute(sql, *args)

    retry_conn = _FkThenRetryInternalErrorConn()
    deps.leader_conn = retry_conn  # type: ignore[assignment]  # Why: FakeConn stands in for asyncpg.Connection.

    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(leader._election_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert retry_conn.restore_calls == 1
    assert retry_conn.elect_calls == 2

    if state == "current":
        assert any(e.get("event") == "loop-unexpected-error" for e in logs), logs
        assert any(e.get("event") == "election-attempt-failed" for e in logs), logs
        assert deps.is_leader.demotion_count == 1
        assert deps.leader_conn is None
        assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
        assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
        assert retry_conn.is_closed()
        assert old_monitor.is_closed()
        assert old_cron.is_closed()
    else:
        assert not any(e.get("event") in _MATRIX_RECOVERY_EVENTS for e in logs), logs
        assert not retry_conn.is_closed()
        if state == "stale_rotation":
            assert deps.is_leader.demotion_count == 0
            assert deps.leader_conn is replacement_leader
            assert not replacement_leader.is_closed()
            assert not old_monitor.is_closed()
            assert not old_cron.is_closed()
        else:
            assert replacement is not None
            rep_leader, rep_monitor, rep_cron = replacement
            assert deps.is_leader.is_set()
            assert deps.is_leader.demotion_count == 1
            assert deps.leader_conn is rep_leader
            assert leader._leader_monitor_conn is rep_monitor  # pyright: ignore[reportPrivateUsage]
            assert leader._cron_conn is rep_cron  # pyright: ignore[reportPrivateUsage]
            for conn in (rep_leader, rep_monitor, rep_cron):
                assert not conn.is_closed()
                assert conn.close_calls == 0


async def test_captured_reload_hook_refuses_publication_after_teardown_clear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    builds: list[str] = []
    new_leader = FakeConn(fetchval_result=True)
    factory = _sequence_conn_factory([new_leader], builds=builds)
    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, factory=factory
    )
    captured_hooks: list[Any] = []
    original_make_hook = leader._make_reload_hook  # pyright: ignore[reportPrivateUsage]

    def capture_hook() -> Any:
        hook = original_make_hook()
        captured_hooks.append(hook)
        return hook

    @asynccontextmanager
    async def failing_subscription() -> AsyncGenerator[None, None]:
        raise RuntimeError("wake subscription failed")
        yield None

    monkeypatch.setattr(leader, "_make_reload_hook", capture_hook)
    monkeypatch.setattr(leader, "_leader_wake_subscription", failing_subscription)
    shutdown = asyncio.Event()
    with pytest.raises(RuntimeError, match="wake subscription failed"):
        await leader.run(shutdown)

    assert not shutdown.is_set()
    assert deps.leader_reload_fn is None
    assert len(captured_hooks) == 1
    reloaded, failed = await captured_hooks[0](drain_timeout=0.5, factory_timeout=0.5)

    assert (reloaded, failed) == ([], [])
    assert builds == []
    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()
    assert not new_leader.is_closed()


@pytest.mark.parametrize("abort", ["demote", "shutdown"])
async def test_in_place_reload_mid_build_abort_rolls_back_lease_and_discards_conn(
    monkeypatch: pytest.MonkeyPatch, abort: str
) -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    monkeypatch.setattr(
        asyncpg, "connect", AsyncMock(side_effect=lambda **_: FakeConn(fetchval_result=True))
    )
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    deps.leader_conn = None
    deps.leader_conn = await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    old_leader = deps.leader_conn
    leader._leader_monitor_conn = await leader._open_dedicated_conn("leader_monitor_conn")  # pyright: ignore[reportPrivateUsage]
    leader._cron_conn = await leader._open_dedicated_conn("cron_conn")  # pyright: ignore[reportPrivateUsage]
    assert schedule.interval == 60.0
    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        )
    )

    built_conns: list[FakeConn] = []
    real_probe = leader_mod.probe_pg_capabilities

    async def recording_connect(**_kwargs: object) -> FakeConn:
        conn = FakeConn(fetchval_result=True)
        conn.terminate_lock = deps.leader_conn_lock
        built_conns.append(conn)
        return conn

    monkeypatch.setattr(asyncpg, "connect", recording_connect)
    probe_entered = asyncio.Event()
    probe_release = asyncio.Event()
    armed = True

    async def gated_probe(conn: object, *, prefer_sql: bool = False) -> object:
        if armed:
            probe_entered.set()
            await probe_release.wait()
        return await real_probe(conn, prefer_sql=prefer_sql)  # type: ignore[arg-type]  # Why: forwarding the factory-built stand-in connection to the real probe body.

    monkeypatch.setattr(leader_mod, "probe_pg_capabilities", gated_probe)
    provider.lease_duration = 7200
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=0.5))
    try:
        await probe_entered.wait()
        if abort == "demote":
            deps.stop_leading()
        else:
            deps.shutdown_start_event.set()
        probe_release.set()
        reloaded, failed = await task
    finally:
        armed = False
        probe_release.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert (reloaded, failed) == ([], [])
    assert deps.leader_conn is old_leader
    assert old_leader.is_closed() is False
    assert any(conn.terminated or conn.is_closed() for conn in built_conns)
    assert not any(conn.terminated_while_locked for conn in built_conns)
    assert schedule.interval == 60.0
    assert schedule.lease_duration == 120


async def test_in_place_reload_cancellation_during_old_leader_drain_terminates_old_conn() -> None:
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    factory = _sequence_conn_factory([new_leader, new_monitor, new_cron])
    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        factory=factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    gate_entered = asyncio.Event()
    gate_release = asyncio.Event()

    async def hold_old_leader() -> None:
        with leader._conn_gate.hold(old_leader):  # pyright: ignore[reportPrivateUsage]
            gate_entered.set()
            await gate_release.wait()

    holder = asyncio.create_task(hold_old_leader())
    await gate_entered.wait()
    task = asyncio.create_task(hook(drain_timeout=5.0, factory_timeout=0.5))
    try:
        await wait_for_condition(
            lambda: deps.leader_conn is new_leader,  # pyright: ignore[reportUnnecessaryComparison]  # Why: FakeConn is the module's asyncpg.Connection stand-in.
            description="leader slot published before its old conn drain",
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        gate_release.set()
        await holder
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert old_leader.terminated is True
    assert deps.leader_conn is new_leader
    assert not new_leader.is_closed()


async def test_cron_cancellation_does_not_close_a_replaced_conn() -> None:
    class _BlockingTransaction:
        def __init__(self) -> None:
            self.entered = asyncio.Event()
            self.never = asyncio.Event()

        async def __aenter__(self) -> None:
            self.entered.set()
            await self.never.wait()

        async def __aexit__(self, *_args: object) -> None:
            return None

    old_cron = FakeConn()
    tx = _BlockingTransaction()
    old_cron.transaction = lambda: tx  # type: ignore[method-assign]  # Why: hold the loop before tx_entered so the cancellation cleanup path runs.
    leader, _deps, _old_leader, _old_monitor, _cfg, _term = await _make_reloadable_leader()
    leader._cron_conn = old_cron  # pyright: ignore[reportAttributeAccessIssue]
    new_cron = FakeConn()
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._cron_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await tx.entered.wait()
        leader._cron_conn = new_cron  # pyright: ignore[reportAttributeAccessIssue]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        shutdown.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert not old_cron.is_closed()
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    assert not new_cron.is_closed()


@pytest.mark.parametrize("mode", ["elect", "renew"], ids=["election", "renewal"])
async def test_watchdog_step_down_races_inflight_leader_wire_call(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """A demoted leader wire call drains cleanly without a protocol error."""
    conn = _GatedWireConn(
        gate_fetchval=lambda sql: (
            _is_lease_statement(sql)
            and not _is_server_clock_read(sql)
            and sql.lstrip().upper().startswith("UPDATE")
        ),
        gate_fetchrow=_is_elect_statement,
        fetchval_result=True,
    )
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=conn,  # type: ignore[arg-type]  # Why: FakeConn is the asyncpg.Connection stand-in used across these leader unit tests.
        monkeypatch=monkeypatch,
    )
    deps.owns_leader_conn = True
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    if mode == "renew":
        deps.lead(term)
        _elect, renew_sql, _resign = build_leader_lease_sql(deps.settings.schema_name)
        wire_task = asyncio.create_task(
            leader._renew_term(  # pyright: ignore[reportPrivateUsage]
                term, renew_sql, UnexpectedLoopErrorGuard("leader.election")
            )
        )
    else:
        wire_task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]

    with structlog.testing.capture_logs() as logs:
        step_down_task: asyncio.Task[None] | None = None
        try:
            await wait_for(conn.query_started, description="leader wire call in flight")
            step_down_task = asyncio.create_task(
                leader._step_down("probe_failed")  # pyright: ignore[reportPrivateUsage]
            )
            await wait_for_condition(
                lambda: deps.leader_conn is None and not deps.is_leader.is_set(),
                description="leadership demoted and conn detached",
            )
            assert conn.close_calls == 0
            assert not conn.is_closed()
            assert not step_down_task.done()

            shutdown.set()
            conn.release_query.set()
            await asyncio.wait_for(step_down_task, timeout=5.0)
            if mode == "renew":
                assert await asyncio.wait_for(wire_task, timeout=5.0) is False
            else:
                await asyncio.wait_for(wire_task, timeout=5.0)
        finally:
            shutdown.set()
            conn.release_query.set()
            if step_down_task is not None and not step_down_task.done():
                step_down_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await step_down_task
            if not wire_task.done():
                wire_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await wire_task

    assert conn.close_calls == 1
    assert conn.is_closed()
    assert conn.terminated is False
    assert deps.leader_conn is None
    assert deps.leader_term is None
    assert deps.is_leader.demotion_count == 1
    assert not any(isinstance(exc, asyncpg.InternalClientError) for exc in conn.raised)
    assert not any(e.get("event") == "loop-unexpected-error" for e in logs)


@pytest.mark.parametrize(
    "trigger",
    ["step_down", "election_attempt_failed"],
    ids=["step-down", "election-failed"],
)
async def test_retiring_old_episode_lets_replacement_episode_publish_intact(
    monkeypatch: pytest.MonkeyPatch, trigger: str
) -> None:
    """Parked old closes leave the lock free for a full replacement episode."""
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )
    deps.leader_conn_factory = factory
    old_leader = _CloseEntryConn(fetchval_result=True)
    old_monitor = _CloseEntryConn()
    old_cron = _CloseEntryConn()
    new_leader = FakeConn(fetchval_result=True)
    new_monitor = FakeConn()
    new_cron = FakeConn()
    monkeypatch.setattr(
        asyncpg,
        "connect",
        AsyncMock(
            side_effect=[old_leader, old_monitor, old_cron, new_leader, new_monitor, new_cron]
        ),
    )
    deps.leader_conn = None
    deps.leader_conn = await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    leader._leader_monitor_conn = await leader._open_dedicated_conn("leader_monitor_conn")  # pyright: ignore[reportPrivateUsage]
    leader._cron_conn = await leader._open_dedicated_conn("cron_conn")  # pyright: ignore[reportPrivateUsage]
    old_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )
    new_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 120.0,
    )
    deps.lead(old_term)
    assert schedule.interval == 60.0
    provider.lease_duration = 7200
    for old_conn in (old_leader, old_monitor, old_cron):
        old_conn.close_wait.clear()

    async def run_trigger() -> None:
        if trigger == "step_down":
            await leader._step_down("probe_failed")  # pyright: ignore[reportPrivateUsage]
        else:
            await leader._election_attempt_failed(  # pyright: ignore[reportPrivateUsage]
                RuntimeError("election attempt failed"), expected_demotion_count=0
            )

    trigger_task = asyncio.create_task(run_trigger())
    try:
        await asyncio.wait_for(
            asyncio.gather(
                old_leader.close_entered.wait(),
                old_monitor.close_entered.wait(),
                old_cron.close_entered.wait(),
            ),
            timeout=5.0,
        )
        assert deps.leader_conn is None
        assert leader._cron_conn is None
        assert leader._leader_monitor_conn is None
        assert not deps.is_leader.is_set()
        assert deps.is_leader.demotion_count == 1
        assert schedule.interval is None
        async with asyncio.timeout(0.5):
            async with deps.leader_conn_lock:
                pass

        deps.lead(new_term)
        reopened_leader = await asyncio.wait_for(
            leader._open_leader_conn(),  # pyright: ignore[reportPrivateUsage]
            timeout=2.0,
        )
        reopened_monitor = await asyncio.wait_for(
            leader._open_dedicated_conn("leader_monitor_conn"),  # pyright: ignore[reportPrivateUsage]
            timeout=2.0,
        )
        reopened_cron = await asyncio.wait_for(
            leader._open_dedicated_conn("cron_conn"),  # pyright: ignore[reportPrivateUsage]
            timeout=2.0,
        )
        assert reopened_leader is new_leader
        assert reopened_monitor is new_monitor
        assert reopened_cron is new_cron
        assert schedule.interval == 3600.0
        assert schedule.lease_duration == 7200
        assert not trigger_task.done()

        for old_conn in (old_leader, old_monitor, old_cron):
            old_conn.close_wait.set()
        await asyncio.wait_for(trigger_task, timeout=5.0)
    finally:
        for old_conn in (old_leader, old_monitor, old_cron):
            old_conn.close_wait.set()
        if not trigger_task.done():
            trigger_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await trigger_task

    assert deps.is_leader.is_set()
    assert deps.leader_term is new_term
    assert deps.is_leader.demotion_count == 1
    assert deps.leader_conn is new_leader
    assert leader._leader_monitor_conn is new_monitor  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is new_cron  # pyright: ignore[reportPrivateUsage]
    for new_conn in (new_leader, new_monitor, new_cron):
        assert not new_conn.is_closed()
        assert new_conn.terminated is False
    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200
    for old_conn in (old_leader, old_monitor, old_cron):
        assert old_conn.close_calls == 1
        assert old_conn.terminated is False


class _RotateOnInitialLockConn(FakeConn):
    def __init__(self, on_rotate: Callable[[], None]) -> None:
        super().__init__(fetchval_result=True)
        self._on_rotate: Callable[[], None] | None = on_rotate

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_try_advisory_lock" in sql and self._on_rotate is not None:
            callback, self._on_rotate = self._on_rotate, None
            callback()
        return await super().fetchval(sql, *args)


async def test_assume_leadership_retries_courtesy_lock_after_conn_rotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    new_leader = FakeConn(fetchval_result=True)
    # Reload can publish during the initial courtesy probe.
    old_leader = _RotateOnInitialLockConn(lambda: setattr(deps, "leader_conn", new_leader))
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=None
    )
    opens = 0

    async def fake_open(
        dsn: str,
        *,
        label: str = "",
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> FakeConn:
        nonlocal opens
        opens += 1
        return FakeConn()

    monkeypatch.setattr(leader_mod, "open_dedicated_conn", fake_open)
    assumed = await leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]
        _won_election(), asyncio.get_running_loop().time()
    )

    assert assumed is True
    assert deps.is_leader.is_set()
    assert deps.leader_conn is new_leader
    assert opens == 2
    assert any("pg_try_advisory_lock" in sql for sql, _ in old_leader.fetchval_calls)
    assert any("pg_try_advisory_lock" in sql for sql, _ in new_leader.fetchval_calls)


async def test_failed_assume_after_leader_rotation_preserves_the_replacement() -> None:
    """A failed assume retires only its dedicated conns after a leader rotation."""
    old_leader = FakeConn(fetchval_result=True)
    new_leader = FakeConn(fetchval_result=True)
    old_monitor = FakeConn()
    cron_opened = asyncio.Event()
    fail_cron_open = asyncio.Event()
    factory_calls = 0

    async def factory() -> asyncpg.Connection:
        nonlocal factory_calls
        factory_calls += 1
        if factory_calls == 1:
            return old_monitor  # type: ignore[return-value]  # Why: FakeConn is the asyncpg.Connection stand-in used throughout this module.
        if factory_calls == 2:
            cron_opened.set()
            await fail_cron_open.wait()
            raise OSError("cron connection unavailable")
        if factory_calls == 3:
            return new_leader  # type: ignore[return-value]  # Why: FakeConn is the asyncpg.Connection stand-in used throughout this module.
        raise AssertionError("unexpected extra leader connection build")

    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=None
    )
    deps.owns_leader_conn = True
    deps.leader_conn_factory = factory
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]  # Why: drive the production in-place rotation hook concurrently with the failed assume.
    deps.leader_reload_fn = hook
    assume_task = asyncio.create_task(
        leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]
            _won_election(), asyncio.get_running_loop().time()
        )
    )
    reload_task: asyncio.Task[tuple[list[str], list[str]]] | None = None
    try:
        await wait_for(cron_opened, description="failed assume's cron open in flight")
        reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=0.5))
        reloaded, failed = await asyncio.wait_for(reload_task, timeout=2.0)
        assert (reloaded, failed) == (["leader_conn"], [])
        assert deps.leader_conn is new_leader

        fail_cron_open.set()
        assert await asyncio.wait_for(assume_task, timeout=2.0) is False
    finally:
        fail_cron_open.set()
        if reload_task is not None and not reload_task.done():
            reload_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reload_task
        if not assume_task.done():
            assume_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await assume_task

    assert deps.leader_conn is new_leader
    assert not new_leader.is_closed()
    assert new_leader.terminated is False
    assert leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
    assert old_leader.is_closed()
    assert old_monitor.is_closed()
    assert deps.is_leader.demotion_count == 0


async def test_assume_leadership_does_not_promote_when_stop_races_lock_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock_entered = asyncio.Event()
    release_lock = asyncio.Event()

    class _GatedLockConn(FakeConn):
        async def fetchval(self, sql: str, *args: object) -> object:
            if "pg_try_advisory_lock" in sql:
                lock_entered.set()
                await release_lock.wait()
            return await super().fetchval(sql, *args)

    new_leader = _GatedLockConn(fetchval_result=True)
    old_leader = _RotateOnInitialLockConn(lambda: setattr(deps, "leader_conn", new_leader))
    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=None
    )

    async def fake_open(
        dsn: str,
        *,
        label: str = "",
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> FakeConn:
        return FakeConn()

    monkeypatch.setattr(leader_mod, "open_dedicated_conn", fake_open)
    task = asyncio.create_task(
        leader._assume_leadership(  # pyright: ignore[reportPrivateUsage]
            _won_election(), asyncio.get_running_loop().time()
        )
    )
    try:
        await lock_entered.wait()
        deps.shutdown_start_event.set()
        release_lock.set()
        assumed = await task
    finally:
        release_lock.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert assumed is False
    assert not deps.is_leader.is_set()
    assert deps.leader_term is None


async def test_in_place_reload_waits_for_inflight_election_before_closing_old_leader() -> None:
    election_entered = asyncio.Event()
    release_election = asyncio.Event()

    class _GatedElectConn(FakeConn):
        async def fetchrow(self, sql: str, *args: object) -> object | None:
            if _is_elect_statement(sql):
                election_entered.set()
                await release_election.wait()
            return await super().fetchrow(sql, *args)

    async def factory() -> asyncpg.Connection:
        return FakeConn(fetchval_result=True)  # type: ignore[return-value]  # Why: FakeConn is the module's asyncpg.Connection stand-in.

    leader, deps, _unused, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        leading=False, factory=factory
    )
    old_leader = _GatedElectConn(fetchval_result=True)
    deps.leader_conn = old_leader  # type: ignore[assignment]  # Why: FakeConn is the module's asyncpg.Connection stand-in.
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        election_task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        reload_task: asyncio.Task[tuple[list[str], list[str]]] | None = None
        try:
            await election_entered.wait()
            reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=0.5))
            await wait_for_condition(
                lambda: deps.leader_conn is not old_leader,  # pyright: ignore[reportUnnecessaryComparison]  # Why: the test replaces the typed connection with its stand-in at runtime.
                description="replacement leader published during election",
            )
            assert not reload_task.done()
            assert not old_leader.is_closed()

            release_election.set()
            reloaded, failed = await reload_task
            await wait_for_leader(deps)
        finally:
            release_election.set()
            shutdown.set()
            if reload_task is not None and not reload_task.done():
                reload_task.cancel()
            if reload_task is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await reload_task
            if not election_task.done():
                election_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await election_task

    assert "leader_conn" in reloaded
    assert failed == []
    assert old_leader.is_closed()
    assert deps.is_leader.is_set()
    assert not any(
        e.get("event") in {"election-attempt-failed", "leader-conn-died", "leadership-lost"}
        for e in logs
    )


class _SwapOnElectConn(FakeConn):
    def __init__(self) -> None:
        super().__init__()
        self.on_elect: Callable[[], None] | None = None

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        if _is_elect_statement(sql) and self.on_elect is not None:
            callback, self.on_elect = self.on_elect, None
            callback()
            raise asyncpg.InterfaceError("retired election connection")
        return await super().fetchrow(sql, *args)


async def test_election_loop_ignores_transient_elect_error_on_rotated_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old_leader = _SwapOnElectConn()
    new_leader = FakeConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=monkeypatch
    )
    old_leader.on_elect = lambda: setattr(deps, "leader_conn", new_leader)

    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await wait_for_leader(deps)
            assert deps.leader_conn is new_leader
            assert not new_leader.is_closed()
            assert not any(e.get("kind") == "election_attempt_failed" for e in logs)
        finally:
            shutdown.set()
            await task


async def test_election_loop_ignores_transient_error_from_prior_leadership_generation() -> None:
    renewal_started = asyncio.Event()

    class _RearmOnElectConn(FakeConn):
        async def fetchrow(self, sql: str, *args: object) -> object | None:
            if _is_elect_statement(sql):
                deps.is_leader.clear()
                deps.lead(term)
                raise asyncpg.InterfaceError("stale election connection")
            return await super().fetchrow(sql, *args)

        async def fetchval(self, sql: str, *args: object) -> object:
            if _is_lease_statement(sql) and sql.lstrip().upper().startswith("UPDATE"):
                renewal_started.set()
            return await super().fetchval(sql, *args)

    old_leader = _RearmOnElectConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=None
    )
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )

    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
        try:
            await wait_for_condition(
                lambda: (
                    renewal_started.is_set()
                    or any(e.get("event") == "election-attempt-failed" for e in logs)
                ),
                description="stale election error handled",
            )
        finally:
            shutdown.set()
            await task

    assert deps.is_leader.is_set()
    assert deps.is_leader.demotion_count == 1
    assert not old_leader.is_closed()
    assert not any(e.get("event") == "election-attempt-failed" for e in logs)


@pytest.mark.parametrize(
    ("error", "race", "expected_demotions", "unexpected"),
    [
        (ValueError("permanent election failure"), "demotion", 1, True),
        (asyncpg.InterfaceError("retired election connection"), "demotion", 1, False),
        (asyncpg.InterfaceError("retired election connection"), "rotation", 0, False),
    ],
    ids=["permanent-demotion", "transient-demotion", "transient-rotation"],
)
async def test_election_error_cleanup_rechecks_attempt_state_under_lock(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    race: str,
    expected_demotions: int,
    unexpected: bool,
) -> None:
    elect_failed = asyncio.Event()

    class _FailElectConn(FakeConn):
        async def fetchrow(self, sql: str, *args: object) -> object | None:
            if _is_elect_statement(sql):
                elect_failed.set()
                raise error
            return await super().fetchrow(sql, *args)

    old_leader = _FailElectConn(fetchval_result=True)
    leader, deps, _backend, _live, _pool, shutdown = await _make_leader(
        leader_conn=old_leader, monkeypatch=monkeypatch
    )
    replacement_term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 60.0,
    )

    # Hold the lock so the concurrent state change lands while the failure
    # cleanup is waiting to enter its atomic recheck-and-detach section.
    await deps.leader_conn_lock.acquire()
    task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    try:
        await asyncio.wait_for(elect_failed.wait(), timeout=5.0)
        if race == "demotion":
            deps.stop_leading()
        else:
            deps.leader_conn = FakeConn(fetchval_result=True)  # type: ignore[assignment]  # Why: simulate a reload publishing a replacement.
        deps.lead(replacement_term)
    finally:
        deps.leader_conn_lock.release()

    with structlog.testing.capture_logs() as logs:
        try:
            await wait_for_condition(
                lambda: any(e.get("event") == "election-attempt-failed" for e in logs),
                description="election error cleanup completed",
            )
        finally:
            shutdown.set()
            await task

    assert deps.is_leader.is_set()
    assert deps.leader_term is replacement_term
    assert deps.is_leader.demotion_count == expected_demotions
    assert any(e.get("event") == "loop-unexpected-error" for e in logs) is unexpected
    if race == "rotation":
        assert deps.leader_conn is not old_leader
        assert not deps.leader_conn.is_closed()  # pyright: ignore[reportOptionalMemberAccess]  # Why: the replacement published by the simulated reload is present after the fenced cleanup.
    else:
        assert not old_leader.is_closed()


async def test_in_place_reload_cancellation_during_factory_leaves_live_conn_untouched() -> None:
    entered = asyncio.Event()
    never = asyncio.Event()

    async def hanging_factory() -> asyncpg.Connection:
        entered.set()
        await never.wait()
        raise AssertionError("unreachable: the factory hang gate is never released")

    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        factory=hanging_factory
    )
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=5.0))
    try:
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()


async def test_in_place_reload_cancellation_during_probe_terminates_new_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    new_leader = FakeConn(fetchval_result=True)
    factory = _sequence_conn_factory([new_leader])
    leader, deps, old_leader, _old_monitor, _old_cron, _term = await _make_reloadable_leader(
        factory=factory
    )
    real_probe = leader_mod.probe_pg_capabilities
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated_probe(conn: object, *, prefer_sql: bool = False) -> object:
        entered.set()
        await release.wait()
        return await real_probe(conn, prefer_sql=prefer_sql)  # type: ignore[arg-type]  # Why: forwarding the factory-built stand-in connection to the real probe body.

    monkeypatch.setattr(leader_mod, "probe_pg_capabilities", gated_probe)
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=0.5))
    try:
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert new_leader.terminated or new_leader.is_closed()
    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()


async def test_in_place_reload_cancellation_while_waiting_for_publish_lock_terminates_conn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a reload parked on a contended publish lock must terminate
    the built replacement connection, roll back its staged lease, and keep the
    live connection and its active lease intact."""

    class _ContentionTrackingLock(asyncio.Lock):
        def __init__(self) -> None:
            super().__init__()
            self.waiter_parked = asyncio.Event()

        async def acquire(self) -> Literal[True]:
            if self.locked():
                self.waiter_parked.set()
            return await super().acquire()

    leader, deps, _backend, _live, _pool, _shutdown = await _make_leader(monkeypatch=monkeypatch)
    deps.owns_leader_conn = True
    lock = _ContentionTrackingLock()
    deps.leader_conn_lock = lock
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    deps.leader_conn_factory = make_dedicated_conn_factory(
        "postgresql://u:p@h:5432/db", provider, reload_schedule=schedule
    )

    old_leader = FakeConn(fetchval_result=True)
    new_leader = FakeConn(fetchval_result=True)
    connect_started = asyncio.Event()
    allow_connect = asyncio.Event()
    connect_calls = 0

    async def fake_connect(**_kwargs: object) -> FakeConn:
        nonlocal connect_calls
        connect_calls += 1
        if connect_calls == 1:
            return old_leader
        connect_started.set()
        await allow_connect.wait()
        return new_leader

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    deps.leader_conn = None
    deps.leader_conn = await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]
    assert deps.leader_conn is old_leader
    assert schedule.lease_duration == 120
    assert schedule.interval == 60.0

    deps.lead(
        LeaderTerm(
            elected_at=datetime.now(UTC),
            trusted_until=asyncio.get_running_loop().time() + 60.0,
        )
    )
    provider.lease_duration = 60
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    deps.leader_reload_fn = hook
    reload_task = asyncio.create_task(hook(drain_timeout=0.5, factory_timeout=5.0))
    try:
        await wait_for(connect_started, description="replacement connect entered")
        async with lock:
            allow_connect.set()
            await wait_for(
                lock.waiter_parked,
                description="reload task parked on contended leader_conn_lock",
            )
            assert not reload_task.done()
            assert schedule.lease_duration == 60
            assert not new_leader.is_closed()
            assert not new_leader.terminated
            reload_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reload_task
    finally:
        allow_connect.set()
        if not reload_task.done():
            reload_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reload_task

    assert new_leader.terminated
    assert new_leader.is_closed()
    assert deps.leader_conn is old_leader
    assert not old_leader.is_closed()
    assert deps.is_leader.is_set()
    assert schedule.lease_duration == 120
    assert schedule.interval == 60.0

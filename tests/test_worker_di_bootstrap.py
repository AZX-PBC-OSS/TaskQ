"""Unit and integration tests for worker DI bootstrap wiring
(ProviderRegistry, ProcessScope, ThreadScope, LoopScope,
validate-before-bootstrap, scope teardown LIFO, Clock auto-registration).

Covers:
  - Bootstrap sequence happy path
  - WorkerSettings registered at PROCESS scope
  - validate() is called after all registrations, before scope.bootstrap()
  - Validate-time MissingProvider raises before TaskGroup starts
  - Validate-time DependencyCycle raises before TaskGroup starts
  - Validate-time ScopeViolation raises before TaskGroup starts
  - Scope teardown LIFO on shutdown
  - pre-registered Clock survives bootstrap
  - fresh registry auto-registers SystemClock
  - integration - worker bootstrap auto-registers SystemClock
  - integration - pre-registered FakeClock survives bootstrap
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, create_autospec, patch

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope, make_resolver
from taskq._ids import new_base62, new_job_id, new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend._protocol import Backend, CancelPhase, JobRow
from taskq.backend.clock import Clock, SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.exceptions import DependencyCycle, DIError, MissingProvider, ScopeViolation
from taskq.obs import ErrorReporter
from taskq.settings import WorkerSettings
from taskq.testing.actor import EmptyPayload
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.health import unique_health_sock_path
from taskq.worker.deps import WorkerDeps
from taskq.worker.health import HealthTcpBindError
from taskq.worker.run import _main
from tests._di_scopes import bootstrap_scopes, make_scopes
from tests._isolate_helpers import pid_is_gone as _pid_is_gone
from tests.conftest import _FakePool

# ── Helpers ────────────────────────────────────────────────────────


class _LoopDep:
    pass


class _ProcessDep:
    pass


class _Unregistered:
    pass


class _CycleA:
    pass


class _CycleB:
    pass


class _LoopToTransient:
    pass


def _settings(redis_url: str | None = None, **overrides: object) -> WorkerSettings:
    config: dict[str, object] = {
        "PG_DSN": "postgres://u:p@localhost:5432/db",
        "LOCK_LEASE": 60,
        "HEARTBEAT_INTERVAL": 10,
        # _main starts a real HealthServer - never the shared default path.
        "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("worker_di_bootstrap"),
    }
    if redis_url is not None:
        config["TASKQ_REDIS_URL"] = redis_url
    config.update(overrides)
    return WorkerSettings.load_from_dict(config)


def _backend_methods_stub() -> Backend:
    class _Methods:
        async def mark_succeeded(
            self,
            job_id: object,
            worker_id: object,
            result: object,
            fallback_result_ttl: object = None,
            *,
            result_bytes: object = None,
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> bool:
            return True

        async def mark_succeeded_with_conn(
            self,
            conn: object,
            job_id: object,
            worker_id: object,
            result: object,
            fallback_result_ttl: object = None,
            *,
            result_bytes: object = None,
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> bool:
            return True

        async def mark_cancelled(
            self,
            job_id: object,
            worker_id: object,
            progress_seq: int = 0,
            progress_state: dict[str, object] | None = None,
            *,
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> bool:
            return True

        async def write_cancel_escalation(
            self, job_id: object, worker_id: object, phase: object
        ) -> bool:
            return True

        async def mark_abandoned(
            self, job_id: object, progress_seq: object = 0, progress_state: object = None
        ) -> bool:
            return True

    raw = create_autospec(_Methods, instance=True)
    return raw  # type: ignore[return-value]


def _stub_deps(
    settings: WorkerSettings,
    *,
    redis_client: Any = None,
    redis_client_factory: Any = None,
) -> WorkerDeps:
    pool = _FakePool()
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]
        heartbeat_pool=pool,  # type: ignore[arg-type]
        worker_pool=pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
        redis_client=redis_client,
        redis_client_factory=redis_client_factory,
        # The bootstrap asserts the incremental stack exists after
        # open_worker_deps yields (it pushes the boot-failure deregister
        # backstop onto it); the real open_worker_deps owns that stack,
        # the harness __aexit__ below owns this one the same way.
        _exit_stack=contextlib.AsyncExitStack(),
    )


def _fake_open_worker_deps_exit(deps: WorkerDeps) -> Callable[[object, object, object], Any]:
    """Build an ``open_worker_deps.__aexit__`` stand-in for a stub deps.

    Mirrors open_worker_deps' real exit: unwind the incremental stack
    (the boot-failure deregister backstop rides it) and null the attribute
    so a late reload_credentials fails fast on a dead stack (see
    open_worker_deps' own finally).
    """

    async def _exit(*args: object) -> None:
        stack = deps._exit_stack
        if stack is not None:
            await stack.aclose()
        deps._exit_stack = None

    return _exit


def _fake_install_with_holder(
    loop: asyncio.AbstractEventLoop,
    shutdown_event: asyncio.Event,
    holder: list[asyncio.Task[int]],
) -> None:
    shutdown_event.set()
    fut: asyncio.Future[int] = loop.create_future()
    fut.set_result(0)
    holder.append(fut)  # type: ignore[arg-type]


def _integration_settings(pg_dsn: str, *, schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "pg_dsn": pg_dsn,
            "schema_name": schema,
            # _main starts a real HealthServer - never the shared default path.
            "health_socket_path": unique_health_sock_path("worker_di_bootstrap"),
        },
    )


async def _run_main_with_mocked_deps(
    settings: WorkerSettings,
    *,
    _registry: ProviderRegistry | None = None,
    actor_registry: dict[str, ActorRef[Any, Any]] | None = None,
    loops_started: list[str] | None = None,
    leader_kwargs: dict[str, Any] | None = None,
    redis_client: Any = None,
    redis_client_factory: Any = None,
    captured_loop_scopes: list[LoopScope] | None = None,
    captured_deps: list[WorkerDeps] | None = None,
    captured_register_kwargs: list[dict[str, object]] | None = None,
    hold_shutdown: asyncio.Event | None = None,
) -> int:
    """Run ``_main`` with every pool, loop and signal seam faked.

    *loops_started* collects the name of each worker loop the bootstrap
    reached (``producer``, ``consumer``, ...), so a test can prove a
    refusal happened before any of them started.  *leader_kwargs* collects
    the keyword arguments the bootstrap handed ``MaintenanceLeader``, so a
    test can assert the composition the leader actually received.
    *captured_deps* exposes the constructed :class:`WorkerDeps` (the
    reload-coordinator and Redis DI wiring run real against it), and
    *redis_client_factory* threads a factory onto the stub deps so
    ``reload_credentials`` has a Redis resource to rotate.
    """
    fake_backend = _backend_methods_stub()
    worker_id_val = new_uuid()
    deps = _stub_deps(
        settings,
        redis_client=redis_client,
        redis_client_factory=redis_client_factory,
    )
    if captured_deps is not None:
        captured_deps.append(deps)

    async def _fake_register(pool: object, s: WorkerSettings, **kwargs: object) -> object:
        if captured_register_kwargs is not None:
            captured_register_kwargs.append(dict(kwargs))
        return worker_id_val

    def _fake_install(
        loop: asyncio.AbstractEventLoop,
        deps: WorkerDeps,
        wid: object,
        sh_ev: asyncio.Event,
        esc_ev: asyncio.Event,
        backend: Backend,
        holder: list[asyncio.Task[int]],
    ) -> None:
        if hold_shutdown is None:
            _fake_install_with_holder(loop, sh_ev, holder)
        else:
            fut: asyncio.Future[int] = loop.create_future()
            fut.set_result(0)
            holder.append(fut)  # type: ignore[arg-type]

    async def _fake_all(*args: object, **kwargs: object) -> None:
        if hold_shutdown is not None:
            await asyncio.Event().wait()

    def _fake_loop(name: str) -> Any:
        async def _loop(*args: object, **kwargs: object) -> None:
            if captured_loop_scopes is not None and "loop_scope" in kwargs:
                captured_loop_scopes.append(kwargs["loop_scope"])  # type: ignore[arg-type]
            if loops_started is not None:
                loops_started.append(name)
            if hold_shutdown is not None:
                hold_shutdown.set()
                await asyncio.Event().wait()

        return _loop

    with (
        patch("taskq.worker._bootstrap.PostgresBackend", return_value=fake_backend),
        patch("taskq.worker._bootstrap.open_worker_deps") as mock_open,
        patch("taskq.worker.run.register_worker", side_effect=_fake_register),
        patch("taskq.worker._bootstrap.install_signal_handlers", side_effect=_fake_install),
        patch("taskq.worker._bootstrap.heartbeat_loop", side_effect=_fake_loop("heartbeat")),
        patch("taskq.worker._bootstrap.notify_listener_loop", side_effect=_fake_loop("notify")),
        patch("taskq.worker._bootstrap.MaintenanceLeader") as mock_leader_cls,
        patch("taskq.worker.run.producer_loop", side_effect=_fake_loop("producer")),
        patch("taskq.worker.run.consumer_loop_stub", side_effect=_fake_loop("consumer")),
        patch("taskq.worker.run.di_consumer_loop", side_effect=_fake_loop("consumer")),
        patch("taskq.worker.run.deregister_worker", new_callable=AsyncMock),
    ):
        mock_leader_instance = MagicMock()
        mock_leader_instance.run.side_effect = _fake_all
        mock_leader_cls.return_value = mock_leader_instance

        mock_open.return_value.__aenter__ = AsyncMock(return_value=deps)
        mock_open.return_value.__aexit__ = _fake_open_worker_deps_exit(deps)

        rc = await _main(settings, actor_registry=actor_registry, _registry=_registry)
        if leader_kwargs is not None and mock_leader_cls.call_args is not None:
            leader_kwargs.update(mock_leader_cls.call_args.kwargs)
        return rc


# ── Bootstrap sequence happy path ───────────────────────────────


async def test_bootstrap_happy_path() -> None:
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_factory(_ProcessDep, Scope.PROCESS, lambda: _ProcessDep())
    registry.register_factory(_LoopDep, Scope.LOOP, lambda: _LoopDep())
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    assert process_scope.get(WorkerSettings) is settings
    assert isinstance(process_scope.get(_ProcessDep), _ProcessDep)
    assert isinstance(loop_scope.get(_LoopDep), _LoopDep)
    assert thread_scope.get(_ProcessDep) is None

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


# ── the cron leader inherits every declared fire default ──────────


async def test_bootstrap_projects_every_declared_fire_default_for_the_cron_tick() -> None:
    """Through the real bootstrap: the ``MaintenanceLeader`` receives each
    actor's whole declared fire policy (singleton, ``max_pending`` literal,
    priority, ``start_to_close`` and the indefinite retry budget's
    schedule-to-close interval), because the cron tick can only stamp what it
    is handed.  A field dropped here silently downgrades every scheduled fire
    for that actor relative to its client enqueues."""
    from taskq._fire_policy import ActorFirePolicy
    from taskq.retry import RetryPolicy

    @actor(
        singleton=True,
        max_pending=4,
        priority=6,
        start_to_close=timedelta(minutes=5),
        retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=3)),
    )
    async def cron_declared_actor(payload: EmptyPayload) -> None:
        pass

    leader_kwargs: dict[str, Any] = {}
    rc = await _run_main_with_mocked_deps(
        _settings(),
        actor_registry={cron_declared_actor.name: cron_declared_actor},
        leader_kwargs=leader_kwargs,
    )

    assert rc == 0
    policies = leader_kwargs["actor_policies"]
    assert isinstance(policies, Mapping)
    assert policies[cron_declared_actor.name] == ActorFirePolicy(
        singleton=True,
        max_pending=4,
        priority=6,
        start_to_close=timedelta(minutes=5),
        schedule_to_close_interval=timedelta(hours=3),
    )


# ── WorkerSettings registered at process scope ────────────────────


async def test_worker_settings_registered_at_process() -> None:
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.validate()

    entry = registry.get(WorkerSettings)
    assert entry.scope == Scope.PROCESS
    assert entry.kind == "value"
    assert entry.impl is settings


# ── validate() is called after all registrations, before bootstrap ─


async def test_validate_called_once_after_registrations() -> None:
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.validate()

    with pytest.raises(RuntimeError, match="sealed"):
        registry.register_value(_ProcessDep, Scope.PROCESS, _ProcessDep())


# ── Validate-time MissingProvider raises before TaskGroup starts ──


async def test_missing_provider_raises_before_taskgroup() -> None:
    @actor(name="needs_unregistered")
    async def needs_unregistered(
        payload: BaseModel,
        ctx: JobContext[BaseModel],
        dep: _Unregistered,
    ) -> None: ...

    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    actors_list: list[ActorRef[Any, Any]] = [needs_unregistered]

    with pytest.raises(MissingProvider):
        registry.validate(actors=actors_list)


# ── Bootstrap refuses an ErrorReporter the hook's scope cannot support ──


def test_validate_error_reporter_scope_accepts_hook_lifetimes() -> None:
    """PROCESS, THREAD and LOOP registrations outlive the actor invocation,
    so bootstrap accepts them. (That the per-dispatch resolution then
    serves the hook is the DI scope containers' own contract - the
    resolver's scope walk - not this validator's.)"""
    from taskq.worker._di_guards import validate_error_reporter_scope

    for scope in (Scope.PROCESS, Scope.THREAD, Scope.LOOP):
        registry = ProviderRegistry()
        registry.register_factory(ErrorReporter, scope, lambda: object())
        validate_error_reporter_scope(registry)


def test_validate_error_reporter_scope_refuses_transient() -> None:
    """A TRANSIENT registration can never resolve (the hook runs after the
    actor's scope closed), so worker startup refuses it loudly instead of
    the per-dispatch guard quietly skipping the hook for the fleet's life."""
    from taskq.worker._di_guards import validate_error_reporter_scope

    registry = ProviderRegistry()
    registry.register_factory(
        ErrorReporter,
        Scope.TRANSIENT,
        lambda: object(),  # type: ignore[arg-type,return-value]
    )
    with pytest.raises(DIError, match="TRANSIENT"):
        validate_error_reporter_scope(registry)


def test_validate_error_reporter_scope_noop_without_registration() -> None:
    """No reporter registered: nothing to validate, no error."""
    from taskq.worker._di_guards import validate_error_reporter_scope

    validate_error_reporter_scope(ProviderRegistry())


# ── Validate-time DependencyCycle raises before TaskGroup starts ──


async def test_dependency_cycle_raises_before_taskgroup() -> None:
    registry = ProviderRegistry()

    async def make_a(dep_b: _CycleB) -> _CycleA:
        return _CycleA()

    async def make_b(dep_a: _CycleA) -> _CycleB:
        return _CycleB()

    registry.register_factory(_CycleA, Scope.LOOP, make_a)
    registry.register_factory(_CycleB, Scope.LOOP, make_b)

    with pytest.raises(DependencyCycle):
        registry.validate()


# ── Validate-time ScopeViolation raises before TaskGroup starts ──


async def test_scope_violation_raises_before_taskgroup() -> None:
    registry = ProviderRegistry()

    class _TransientDep:
        pass

    async def make_loop_dep(trans: _TransientDep) -> _LoopToTransient:
        return _LoopToTransient()

    registry.register_factory(_TransientDep, Scope.TRANSIENT, lambda: _TransientDep())
    registry.register_factory(_LoopToTransient, Scope.LOOP, make_loop_dep)

    with pytest.raises(ScopeViolation):
        registry.validate()


# ── Scope teardown lifo on shutdown ──────────────────────────────


async def test_scope_teardown_lifo() -> None:
    teardown_order: list[str] = []

    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    async def make_process() -> AsyncIterator[_ProcessDep]:
        yield _ProcessDep()
        teardown_order.append("process")

    async def make_loop() -> AsyncIterator[_LoopDep]:
        yield _LoopDep()
        teardown_order.append("loop")

    registry.register_factory(_ProcessDep, Scope.PROCESS, make_process)
    registry.register_factory(_LoopDep, Scope.LOOP, make_loop)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    async with contextlib.AsyncExitStack() as stack:
        stack.push_async_callback(process_scope.shutdown)
        stack.push_async_callback(thread_scope.shutdown)
        stack.push_async_callback(loop_scope.shutdown)

    assert teardown_order == ["loop", "process"]


# ── Scope teardown runs via AsyncExitStack even on exception ──────


async def test_scope_teardown_on_exception() -> None:
    teardown_order: list[str] = []

    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    async def make_loop() -> AsyncIterator[_LoopDep]:
        yield _LoopDep()
        teardown_order.append("loop")

    registry.register_factory(_LoopDep, Scope.LOOP, make_loop)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    with pytest.raises(RuntimeError, match="boom"):
        async with contextlib.AsyncExitStack() as stack:
            stack.push_async_callback(process_scope.shutdown)
            stack.push_async_callback(thread_scope.shutdown)
            stack.push_async_callback(loop_scope.shutdown)
            raise RuntimeError("boom")

    assert teardown_order == ["loop"]


# ── pre-registered Clock survives bootstrap ─────────────


async def test_pre_registered_clock_survives_bootstrap() -> None:
    """pre-registered Clock survives bootstrap."""
    fake_clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, fake_clock)

    assert registry.has_provider(Clock) is True

    result = await _run_main_with_mocked_deps(settings, _registry=registry)
    assert result == 0

    clock_entry = registry.get(Clock)
    assert clock_entry.impl is fake_clock
    assert isinstance(clock_entry.impl, FakeClock)
    assert not isinstance(clock_entry.impl, SystemClock)


async def test_bootstrap_refuses_a_non_process_clock_before_any_loop_starts() -> None:
    """The backend and consumers read Clock from ProcessScope, so another
    registration scope is a startup configuration error, not a valid override."""
    registry = ProviderRegistry()
    registry.register_value(Clock, Scope.LOOP, SystemClock())
    loops_started: list[str] = []

    with pytest.raises(DIError, match=r"Clock.*LOOP.*PROCESS") as exc_info:
        await _run_main_with_mocked_deps(
            _settings(), _registry=registry, loops_started=loops_started
        )

    assert not isinstance(exc_info.value, MissingProvider)
    assert "no provider registered" not in str(exc_info.value)
    assert loops_started == []


@pytest.mark.parametrize("scope", [Scope.PROCESS, Scope.THREAD, Scope.TRANSIENT])
async def test_bootstrap_refuses_a_shared_connection_value_outside_loop_scope(
    scope: Scope,
) -> None:
    """A shared value cannot substitute for the LOOP transaction connection."""
    registry = ProviderRegistry()
    registry.register_value(asyncpg.Connection, scope, cast(Any, object()))
    loops_started: list[str] = []

    with pytest.raises(
        DIError, match=rf"asyncpg\.Connection.*{scope.name}.*LOOP.*teardown-bearing"
    ) as exc_info:
        await _run_main_with_mocked_deps(
            _settings(), _registry=registry, loops_started=loops_started
        )

    assert not isinstance(exc_info.value, MissingProvider)
    assert "no provider registered" not in str(exc_info.value)
    assert loops_started == []


async def test_bootstrap_allows_a_transient_connection_factory_for_actor_injection() -> None:
    """A teardown-bearing per-invocation factory is safe on the autonomous commit path."""
    registry = ProviderRegistry()
    released: list[object] = []

    async def open_connection() -> AsyncIterator[asyncpg.Connection]:
        conn = cast(Any, object())
        try:
            yield conn
        finally:
            released.append(conn)

    registry.register_factory(asyncpg.Connection, Scope.TRANSIENT, open_connection)

    result = await _run_main_with_mocked_deps(_settings(), _registry=registry)

    assert result == 0


async def test_bootstrap_allows_a_shared_connection_for_a_single_slot_worker() -> None:
    """One consumer slot cannot interleave transactions on a shared connection."""
    registry = ProviderRegistry()
    registry.register_value(asyncpg.Connection, Scope.PROCESS, cast(Any, object()))

    result = await _run_main_with_mocked_deps(
        _settings(TASKQ_MAX_CONCURRENCY="1"), _registry=registry
    )

    assert result == 0


# ── fresh registry auto-registers SystemClock ────────


async def test_fresh_registry_auto_registers_system_clock() -> None:
    """has_provider(Clock) False on fresh registry; guard registers SystemClock."""
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    assert registry.has_provider(Clock) is False

    result = await _run_main_with_mocked_deps(settings, _registry=registry)
    assert result == 0

    assert registry.has_provider(Clock) is True
    clock_entry = registry.get(Clock)
    assert isinstance(clock_entry.impl, SystemClock)
    assert clock_entry.scope == Scope.PROCESS


# ── fail fast when a Redis-backend rate limit lacks TASKQ_REDIS_URL ──


async def test_bootstrap_refuses_a_transient_error_reporter_before_any_loop_starts() -> None:
    """Through the real bootstrap: a TRANSIENT-scoped ErrorReporter fails
    worker startup with the DI error naming the allowed scopes, and no
    consumer loop is ever started - the misregistration cannot reach a
    job."""
    from taskq.obs import ErrorReporter

    class _Reporter:
        async def report(self, job: object, exception: BaseException) -> None:
            return None

    registry = ProviderRegistry()
    registry.register_factory(ErrorReporter, Scope.TRANSIENT, lambda: _Reporter())
    loops_started: list[str] = []

    with pytest.raises(DIError, match=r"TRANSIENT.*PROCESS, THREAD or LOOP"):
        await _run_main_with_mocked_deps(
            _settings(), _registry=registry, loops_started=loops_started
        )
    assert loops_started == []


async def test_bootstrap_fails_fast_on_redis_rate_limit_without_redis_url() -> None:
    """_main raises at bootstrap when a backend="redis" rate limit is
    registered but redis_url is None.

    Regression: without the startup check, the misconfiguration surfaced
    per-dispatch as a confusing RuntimeError from get_redis_pool - after
    the job had already burned retries. Bootstrap must fail fast and name
    the offending limiter(s). The scan is scoped to actors this worker
    actually serves, so the actor declaring the limit must be registered.
    """
    from taskq.ratelimit.registry import registry as rl_registry
    from taskq.ratelimit.token_bucket import TokenBucket

    rl_registry.register(
        TokenBucket(
            name="redis_bucket_requires_url",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    @actor(rate_limits=["redis_bucket_requires_url"])
    async def served_actor(payload: EmptyPayload) -> None:
        pass

    with pytest.raises(
        RuntimeError,
        match=r"redis_bucket_requires_url.*WorkerConnections\(redis_client=\.\.\.\).*redis_client_factory",
    ):
        await _run_main_with_mocked_deps(
            _settings(),
            actor_registry={served_actor.name: served_actor},
        )


async def test_a_workflow_only_worker_boots_and_stamps_the_capability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker whose process mounts a WorkflowApp and whose actor
    registry is empty boots and runs its loops: the workflow cohorts'
    dispatch is this worker's job (the capability stamp lands on the
    workers row), and the loader's gate admits the empty registry for
    exactly this shape."""
    from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
    from taskq.workflows._worker_execution import (
        project_workflow_actor_configs,
        reset_app_registry_for_tests,
    )

    reset_app_registry_for_tests()
    app = WorkflowApp()

    async def probe_body(ctx: StepContext) -> dict[str, object]:
        return {}

    @app.workflow("boot-probe-flow")
    def boot_probe_flow() -> Promise[object]:
        return build(step(probe_body, key="noop"))

    try:
        loops_started: list[str] = []
        rc = await _run_main_with_mocked_deps(
            _settings(), actor_registry={}, loops_started=loops_started
        )
        cohorts = project_workflow_actor_configs()
    finally:
        reset_app_registry_for_tests()
    assert rc == 0
    assert "producer" in loops_started
    assert "consumer" in loops_started
    # the boot projection yields the mounted app's workflow cohorts from this
    # process — the rows the fleet claim's capability fence admits to this
    # worker.
    assert any(c.actor == "wf" and c.queue == "default" for c in cohorts)


async def test_worker_boots_without_redis_extra_installed_and_no_redis_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker with no [redis] extra and no TASKQ_REDIS_URL must boot cleanly.

    This is the documented core-only install path: docs/getting-started/
    quick-start.md and docs/index.md both say ``pip install taskq-py`` (no
    extras) is sufficient to run a worker, and docs/getting-started/
    installation.md's feature-degradation table says progress/rate-limiting
    "degrade gracefully" without [redis] - it does not say the worker fails
    to start.

    Root cause: ``_redis_extra_installed()`` (src/taskq/worker/_bootstrap.py)
    calls ``importlib.util.find_spec("redis.asyncio")`` to probe for the
    extra. When the *parent* package ``redis`` is not installed at all (the
    real core-only state - not merely ``redis.asyncio`` missing under an
    installed ``redis``), ``find_spec`` on a dotted submodule name raises
    ``ModuleNotFoundError`` instead of returning ``None`` - this is
    documented stdlib behavior for ``importlib.util.find_spec``, not a
    platform quirk. The bug is a bare ``find_spec`` call where the standard
    idiom is ``try: importlib.import_module(name) except ImportError``:
    an ``except ImportError`` around ``importlib.import_module``, wrapping
    unavailability instead of letting it propagate. The result: every
    worker boot without the optional [redis] extra crashes with an
    unhandled ``ModuleNotFoundError: No module named 'redis'`` before
    reaching the intended graceful-degradation branch in
    ``_redis_configured`` (which the surrounding code comments describe as
    "fail fast at bootstrap, naming the offending limiter(s)" - i.e. the
    author's intent was a clean, actor-naming RuntimeError, not a raw
    ModuleNotFoundError with no actors declared at all).

    Test seam: ``sys.modules["redis"] = None`` forces the next import of
    ``redis`` (and any submodule) to raise ModuleNotFoundError, faithfully
    reproducing "redis is not installed" without needing a separate venv.
    This is the same poisoning idiom already used in
    tests/test_cli_ui.py::test_ui_serve_lifespan_redis_import_error_wrapped_with_install_hint,
    except here the *parent* module is poisoned (matching a truly absent
    package) rather than only ``redis.asyncio``.
    """
    import sys

    monkeypatch.setitem(sys.modules, "redis", None)

    # No actors, no rate limits, no TASKQ_REDIS_URL: this is the exact
    # docs/getting-started/quick-start.md happy path with zero extras.
    result = await _run_main_with_mocked_deps(_settings())
    assert result == 0


async def test_bootstrap_allows_redis_rate_limit_with_user_redis_provider() -> None:
    """A user-supplied redis.asyncio.Redis DI provider satisfies the guard.

    Regression: user provider precedence is the documented pre-guard path
    (``register_redis_pool`` skips registration when a provider exists),
    so checking only ``settings.redis_url`` crash-loops those deployments
    at boot. A registered Redis provider must count as "redis available".
    """
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    from taskq.ratelimit.registry import registry as rl_registry
    from taskq.ratelimit.token_bucket import TokenBucket

    rl_registry.register(
        TokenBucket(
            name="redis_bucket_user_provider",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    @actor(rate_limits=["redis_bucket_user_provider"])
    async def served_actor(payload: EmptyPayload) -> None:
        pass

    registry = ProviderRegistry()
    # fakeredis: a real async redis client (in-memory), not a hand-rolled double.
    registry.register_value(redis_async.Redis, Scope.LOOP, fakeredis.aioredis.FakeRedis())

    result = await _run_main_with_mocked_deps(
        _settings(),
        _registry=registry,
        actor_registry={served_actor.name: served_actor},
    )
    assert result == 0


async def test_bootstrap_fails_fast_on_keyed_redis_rate_limit_without_redis() -> None:
    """KeyedRateLimitRef(backend="redis") with no Redis configured fails fast.

    Regression: keyed refs materialize in the registry only at first
    acquire, so scanning ``rl_registry.rate_limits`` never sees them - a
    worker serving an actor with a keyed redis ref failed per-dispatch,
    which is the exact failure class the guard exists to close. The scan
    must walk served actors' keyed refs too.
    """
    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _TenantPayload(BaseModel):
        tenant: str = "t"

    @actor(
        rate_limits=[
            KeyedRateLimitRef.typed(
                _TenantPayload,
                base_name="keyed-tenant-budget",
                key_fn=lambda p: p.tenant,
                capacity=5.0,
                refill_per_second=1.0,
            )
        ]
    )
    async def keyed_actor(payload: EmptyPayload) -> None:
        pass

    with pytest.raises(RuntimeError, match="keyed-tenant-budget"):
        await _run_main_with_mocked_deps(
            _settings(),
            actor_registry={keyed_actor.name: keyed_actor},
        )


async def test_bootstrap_ignores_redis_rate_limit_of_unserved_actor() -> None:
    """A redis-backed limit no served actor references must not brick the worker.

    Regression: the rate-limit registry is process-global - a shared actor
    package can register a redis-backed limit for an actor THIS worker
    does not serve. Scanning the whole registry at bootstrap crash-loops
    an unrelated worker. The guard is scoped to served actors.
    """
    from taskq.ratelimit.registry import registry as rl_registry
    from taskq.ratelimit.token_bucket import TokenBucket

    rl_registry.register(
        TokenBucket(
            name="redis_bucket_unserved",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    result = await _run_main_with_mocked_deps(_settings())
    assert result == 0


# ── the extra probe itself, against genuinely absent/present packages ──
#
# ``_redis_extra_installed`` answers one question - is the [redis] extra
# importable here - and both answers are pinned against the real function:
# a probe that always answered one way would leave half the bootstrap
# guards above untestable.


async def test_redis_extra_probe_false_when_redis_package_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No ``redis`` package at all → False, and never a raised
    ModuleNotFoundError (the dotted-``find_spec`` defect this pins).

    Only the parent is poisoned: that is the genuinely-absent state, and
    the one under which ``find_spec("redis.asyncio")`` raises instead of
    returning ``None`` (poisoning ``redis.asyncio`` itself would let
    ``find_spec`` answer ``None`` without ever walking to the parent -
    the probe's defect would survive the test).
    """
    import sys

    from taskq.worker._di_guards import redis_extra_installed

    monkeypatch.setitem(sys.modules, "redis", None)

    assert redis_extra_installed() is False


async def test_redis_extra_probe_true_when_redis_installed() -> None:
    """The dev suite installs the extra (sibling tests import redis.asyncio
    unconditionally), so the probe must answer True - a probe hardwired to
    False would silently disable every Redis-backed limiter."""
    from taskq.worker._di_guards import redis_extra_installed

    assert redis_extra_installed() is True


# ── served_redis_rate_limits uses the injected registry, not the singleton ──


async def test_served_redis_rate_limits_uses_injected_registry() -> None:
    """served_redis_rate_limits scans the injected registry, not the module singleton.

    Regression: ``served_redis_rate_limits`` read the
    module-level ``rl_registry`` singleton instead of the resolved
    registry from ``resolve_rate_limit_registry``. With a custom
    ``RateLimitRegistry``:

    - **False negative:** custom registry has Redis-backed limits,
      singleton doesn't → startup check finds nothing → worker crashes
      per-dispatch with MissingProvider.
    - **False positive:** singleton has Redis-backed limits from another
      registration, custom registry doesn't → spurious RuntimeError at
      startup.

    This test exercises both directions directly against the function.
    """
    from taskq.ratelimit.registry import (
        RateLimitRegistry,
    )
    from taskq.ratelimit.registry import (
        registry as singleton_registry,
    )
    from taskq.ratelimit.token_bucket import TokenBucket
    from taskq.worker._di_guards import served_redis_rate_limits

    # ── False negative: custom registry has a Redis-backed limit ──
    custom = RateLimitRegistry()
    custom.register(
        TokenBucket(
            name="di_custom_redis_bucket_26",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    @actor(rate_limits=["di_custom_redis_bucket_26"])
    async def served_by_custom(payload: EmptyPayload) -> None:
        pass

    # The custom registry has the limit → detected
    result = served_redis_rate_limits({served_by_custom.name: served_by_custom}, custom)
    assert result == ["di_custom_redis_bucket_26"]

    # The singleton does not have this limit → not detected when scanning
    # the singleton (this was the bug: the old code always used the singleton)
    assert "di_custom_redis_bucket_26" not in singleton_registry.rate_limits
    result_singleton = served_redis_rate_limits(
        {served_by_custom.name: served_by_custom}, singleton_registry
    )
    assert result_singleton == []

    # ── False positive: singleton has a Redis-backed limit the custom doesn't ──
    singleton_registry.register(
        TokenBucket(
            name="singleton_only_redis_bucket_26",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    @actor(rate_limits=["singleton_only_redis_bucket_26"])
    async def served_by_singleton(payload: EmptyPayload) -> None:
        pass

    # Scanning the custom registry must not see the singleton's limit
    result_custom = served_redis_rate_limits(
        {served_by_singleton.name: served_by_singleton}, custom
    )
    assert result_custom == []


async def test_bootstrap_rejects_actor_registry_key_name_mismatch() -> None:
    """An actor_registry entry whose key differs from its ActorRef's name
    fails fast at bootstrap, naming the mismatch.

    Regression: a mismapped entry (e.g. ``{"quick_result": <ref named
    "enrich_order">}``) otherwise surfaces deep in ``sync_actor_config``
    as a raw ``ON CONFLICT DO UPDATE command cannot affect row a second
    time`` CardinalityViolation - the batch UPSERT hits the same actor row
    twice when two refs share a ``.name``. The key-equals-name check also
    makes duplicate names impossible (same name means same key, so the
    dict itself dedupes at construction).
    """

    @actor(name="enrich_order", queue="e2e")
    async def mismapped(payload: EmptyPayload) -> None:
        pass

    with pytest.raises((RuntimeError, ValueError), match=r"quick_result.*enrich_order"):
        await _run_main_with_mocked_deps(
            _settings(),
            actor_registry={"quick_result": mismapped},
        )


# ── caller-supplied registry auto-registers WorkerSettings ────────


async def test_caller_registry_auto_registers_worker_settings() -> None:
    """_main registers WorkerSettings at PROCESS scope even when the caller
    supplied ``_registry`` without it.

    Pins the worker_main docstring contract ("WorkerSettings and Clock are
    registered automatically if not already present") - required by
    providers with a WorkerSettings dep edge (e.g. the Redis rate-limit
    pool factory) when di_registry carries only user providers, as in the
    e2e worker container topology.
    """
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_factory(_ProcessDep, Scope.PROCESS, lambda: _ProcessDep())

    assert registry.has_provider(WorkerSettings) is False

    result = await _run_main_with_mocked_deps(settings, _registry=registry)
    assert result == 0

    assert registry.has_provider(WorkerSettings) is True
    settings_entry = registry.get(WorkerSettings)
    assert settings_entry.scope == Scope.PROCESS
    assert settings_entry.impl is settings


# ── Integration tests ─────────────────────────────────────────────────


# ── integration - worker bootstrap auto-registers SystemClock ─


@pytest.mark.integration
async def test_integration_worker_bootstrap_auto_registers_system_clock(
    pg_dsn: str,
) -> None:
    """after bootstrap, resolved Clock is SystemClock with UTC now()."""

    from taskq.migrate import apply_pending

    schema = f"twdb_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()

    settings = _integration_settings(pg_dsn, schema=schema)

    registry = ProviderRegistry()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    result = await _run_main_with_mocked_deps(settings, _registry=registry)
    assert result == 0

    assert registry.has_provider(Clock) is True
    clock_entry = registry.get(Clock)
    assert isinstance(clock_entry.impl, SystemClock)
    assert clock_entry.scope == Scope.PROCESS

    scope_containers: dict[Scope, Any] = {}
    resolver = make_resolver(registry, scope_containers)
    process_scope = ProcessScope(resolver=resolver)
    scope_containers[Scope.PROCESS] = process_scope
    thread_scope = ThreadScope(resolver=resolver)
    scope_containers[Scope.THREAD] = thread_scope
    loop_scope = LoopScope(resolver=resolver)
    scope_containers[Scope.LOOP] = loop_scope

    registry.validate()
    await process_scope.bootstrap(registry, settings)
    await thread_scope.bootstrap(registry, process_scope)
    await loop_scope.bootstrap(registry, process_scope, thread_scope)

    resolved = process_scope.get(Clock)
    assert resolved is not None
    assert isinstance(resolved, SystemClock)
    now_val = resolved.now()
    assert isinstance(now_val, datetime)
    assert now_val.tzinfo is not None
    delta = abs((now_val - datetime.now(UTC)).total_seconds())
    assert delta < 2.0

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


# ── integration - pre-registered FakeClock survives bootstrap ─


@pytest.mark.integration
async def test_integration_pre_registered_fake_clock_survives_bootstrap(
    pg_dsn: str,
) -> None:
    """pre-registered FakeClock at PROCESS scope survives _main bootstrap."""

    from taskq.migrate import apply_pending

    schema = f"twdb_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()

    settings = _integration_settings(pg_dsn, schema=schema)
    fake_clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))

    registry = ProviderRegistry()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, fake_clock)

    result = await _run_main_with_mocked_deps(settings, _registry=registry)
    assert result == 0

    clock_entry = registry.get(Clock)
    assert clock_entry.impl is fake_clock
    assert not isinstance(clock_entry.impl, SystemClock)

    scope_containers: dict[Scope, Any] = {}
    resolver = make_resolver(registry, scope_containers)
    process_scope = ProcessScope(resolver=resolver)
    scope_containers[Scope.PROCESS] = process_scope
    thread_scope = ThreadScope(resolver=resolver)
    scope_containers[Scope.THREAD] = thread_scope
    loop_scope = LoopScope(resolver=resolver)
    scope_containers[Scope.LOOP] = loop_scope

    registry.validate()
    await process_scope.bootstrap(registry, settings)
    await thread_scope.bootstrap(registry, process_scope)
    await loop_scope.bootstrap(registry, process_scope, thread_scope)

    resolved = process_scope.get(Clock)
    assert resolved is fake_clock
    assert not isinstance(resolved, SystemClock)

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


# ── di_consumer_loop uses ProcessScope-cached Clock ────


async def test_di_consumer_loop_uses_process_scope_clock() -> None:
    """di_consumer_loop resolves Clock from ProcessScope, not SystemClock()."""
    from taskq.worker.run import di_consumer_loop

    fake_clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, fake_clock)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    captured_clock: Clock | None = None
    dispatch_event = asyncio.Event()

    async def _fake_dispatch(*args: object, **kwargs: object) -> None:
        nonlocal captured_clock
        captured_clock = kwargs.get("clock")  # type: ignore[assignment] # Why: kwargs.get() returns object | None; captured_clock is Clock | None - the assertion below verifies the runtime type.
        dispatch_event.set()

    shutdown_event = asyncio.Event()

    @actor(name="test_actor_scope_override_11")
    async def _test_actor(payload: BaseModel, ctx: JobContext[BaseModel]) -> None: ...

    job = JobRow(
        id=new_job_id(),
        actor=_test_actor.name,
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload={},
        payload_schema_ver=0,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=None,
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=None,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=CancelPhase.NONE,
        error_class=None,
        error_message=None,
        error_traceback=None,
        progress_state={},
        progress_seq=0,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata={},
        tags=(),
    )

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue()
    await local_queue.put(job)

    deps = _stub_deps(settings)
    backend = _backend_methods_stub()

    with patch("taskq.worker.run.dispatch_one_job", side_effect=_fake_dispatch):
        loop_task = asyncio.create_task(
            di_consumer_loop(
                deps,
                local_queue,
                shutdown_event,
                backend=backend,
                worker_id=new_uuid(),
                registry=registry,
                process_scope=process_scope,
                thread_scope=thread_scope,
                loop_scope=loop_scope,
                actor_registry={_test_actor.name: _test_actor},
                enqueuer=SubJobEnqueuer(
                    loop_scope_resolved=None,
                    worker_pool=None,
                    backend=backend,
                ),
            )
        )
        await asyncio.wait_for(dispatch_event.wait(), timeout=2.0)
        shutdown_event.set()
        await asyncio.wait_for(loop_task, timeout=2.0)

    assert captured_clock is fake_clock

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


# ── MissingProvider when ProcessScope has no Clock ──────


async def test_di_consumer_loop_raises_missing_provider_no_clock() -> None:
    """di_consumer_loop raises MissingProvider when ProcessScope has no cached Clock."""
    from taskq.worker.run import di_consumer_loop

    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    deps = _stub_deps(settings)
    backend = _backend_methods_stub()

    with pytest.raises(MissingProvider, match="Clock"):
        await di_consumer_loop(
            deps,
            local_queue,
            shutdown_event,
            backend=backend,
            worker_id=new_uuid(),
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            actor_registry={},
            enqueuer=SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=None,
                backend=backend,
            ),
        )

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


# ── Unknown actor releases the claimed job instead of stranding it ──


def _running_unstarted_job(*, actor: str, cancel_phase: CancelPhase = CancelPhase.NONE) -> JobRow:
    """A claimed, still-running row with no body run yet."""
    return JobRow(
        id=new_job_id(),
        actor=actor,
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload={},
        payload_schema_ver=0,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=datetime(2025, 1, 1, tzinfo=UTC),
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        started_at=None,
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=None,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=cancel_phase,
        error_class=None,
        error_message=None,
        error_traceback=None,
        progress_state={},
        progress_seq=0,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata={},
        tags=(),
    )


async def test_di_consumer_loop_releases_job_for_unknown_actor() -> None:
    """A dispatched job whose actor is absent from actor_registry is
    released via mark_snoozed (short delay) rather than left 'running'
    until lock-lease expiry."""
    from taskq.worker.run import di_consumer_loop

    fake_clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, fake_clock)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    backend = _backend_methods_stub()
    released = asyncio.Event()
    snooze_calls: list[tuple[object, object, object, dict[str, object] | None]] = []

    async def _spy_mark_snoozed(
        job_id: object,
        worker_id: object,
        delay: object,
        *,
        metadata_update: dict[str, object] | None = None,
        **_kwargs: object,
    ) -> str:
        snooze_calls.append((job_id, worker_id, delay, metadata_update))
        released.set()
        return "scheduled"

    backend.mark_snoozed = _spy_mark_snoozed  # type: ignore[attr-defined] # Why: stub backend is a plain object; spy attribute injection is the established pattern in this file.

    job = _running_unstarted_job(actor="actor-not-in-registry")

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue()
    await local_queue.put(job)

    deps = _stub_deps(settings)
    shutdown_event = asyncio.Event()

    loop_task = asyncio.create_task(
        di_consumer_loop(
            deps,
            local_queue,
            shutdown_event,
            backend=backend,
            worker_id=new_uuid(),
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            actor_registry={},
            enqueuer=SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=None,
                backend=backend,
            ),
        )
    )
    await asyncio.wait_for(released.wait(), timeout=2.0)
    shutdown_event.set()
    await asyncio.wait_for(loop_task, timeout=2.0)

    assert len(snooze_calls) == 1
    released_job_id, _wid, delay, metadata_update = snooze_calls[0]
    assert released_job_id == job.id
    assert delay == timedelta(seconds=10)
    assert metadata_update == {"released_reason": "actor-not-found"}

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


async def test_di_consumer_loop_terminalises_an_operator_cancelled_unstarted_row() -> None:
    """A pre-dispatch release that no-ops terminalises the operator's row.

    ``mark_snoozed`` fences on ``cancel_phase = 0``, so a row an operator
    cancelled while it sat in this worker's local queue matches no arm and
    answers ``noop``. No registry entry exists on this path, so the cancel
    ladder cannot reach the row either: returning on the noop stranded it
    ``running`` under this worker's lock, and the ladder's unheld walk later
    abandoned it as ``failed`` / ``CancellationAbandoned`` (or the worker shut
    down first and left it with no writer at all). The release falls through to
    the same fenced ``mark_cancelled`` the consumer's other cancellation arms
    use, so the row takes the operator's own verdict immediately.
    """
    from taskq.worker.run import di_consumer_loop

    fake_clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    registry = ProviderRegistry()
    settings = _settings()
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)
    registry.register_value(Clock, Scope.PROCESS, fake_clock)
    registry.validate()

    process_scope, thread_scope, loop_scope = make_scopes(registry)
    await bootstrap_scopes(registry, process_scope, thread_scope, loop_scope, _settings())

    backend = _backend_methods_stub()
    cancelled = asyncio.Event()
    cancel_calls: list[dict[str, object]] = []

    async def _noop_mark_snoozed(*_args: object, **_kwargs: object) -> str:
        return "noop"

    async def _spy_mark_cancelled(
        job_id: object,
        worker_id: object,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool:
        cancel_calls.append(
            {
                "job_id": job_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "epoch": claim_epoch,
                "progress_seq": progress_seq,
            }
        )
        cancelled.set()
        return True

    backend.mark_snoozed = _noop_mark_snoozed  # type: ignore[attr-defined]  # Why: stub backend is a plain autospec object; spy attribute injection is the established pattern in this file.
    backend.mark_cancelled = _spy_mark_cancelled  # type: ignore[attr-defined]  # Why: as above.

    job = _running_unstarted_job(
        actor="actor-not-in-registry", cancel_phase=CancelPhase.COOPERATIVE
    )

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue()
    await local_queue.put(job)

    deps = _stub_deps(settings)
    shutdown_event = asyncio.Event()

    loop_task = asyncio.create_task(
        di_consumer_loop(
            deps,
            local_queue,
            shutdown_event,
            backend=backend,
            worker_id=new_uuid(),
            registry=registry,
            process_scope=process_scope,
            thread_scope=thread_scope,
            loop_scope=loop_scope,
            actor_registry={},
            enqueuer=SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=None,
                backend=backend,
            ),
        )
    )
    await asyncio.wait_for(cancelled.wait(), timeout=2.0)
    shutdown_event.set()
    await asyncio.wait_for(loop_task, timeout=2.0)

    assert len(cancel_calls) == 1
    assert cancel_calls[0]["job_id"] == job.id
    assert cancel_calls[0]["attempt"] == job.attempt
    assert cancel_calls[0]["epoch"] == job.claim_epoch, (
        "the cancel write must carry the claim's epoch: an unfenced write could "
        "terminalise a row a peer re-claimed"
    )
    assert cancel_calls[0]["progress_seq"] == job.progress_seq + 1, (
        "the cancel write must carry the consumed seq (one past the row's durable "
        "head): the publish that follows uses it as the wire event's seq"
    )
    assert job.id not in deps.disowned_jobs, (
        "the row terminalised, so nothing is left for the lock-lease reclaim "
        "and the job must not be disowned"
    )

    await loop_scope.shutdown()
    await thread_scope.shutdown()
    await process_scope.shutdown()


async def _assert_still_owned(task: asyncio.Task[Any], *, what: str) -> None:
    """A cancelled release must still own *what* until its write lands.

    The row has no registry entry, so the release's caller is its only writer
    and the pool it writes through is closed by a teardown ordered after that
    caller. A detached operation outlives its caller instead.
    """
    with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError):
        await asyncio.wait_for(asyncio.shield(task), timeout=0.25)
    assert not task.done(), (
        f"the release dropped ownership of the {what} at cancellation: the write "
        "is now detached from the pool the teardown closes after this task"
    )


async def test_release_unstarted_claim_owns_cancel_write_through_teardown() -> None:
    """The DI release's cancel write must outlive consumer-loop teardown.

    The release has no registry entry, so shutdown can cancel the loop while
    this write is the row's only remaining writer. A bare await cancels that
    writer, and a detached shield leaves it running after the loop is gone,
    against a pool about to close; the loop must own the write through its own
    cancellation.
    """
    from taskq.worker.run import _release_unstarted_claim

    backend = _backend_methods_stub()
    cancel_entered = asyncio.Event()
    cancel_release = asyncio.Event()
    cancel_finished = asyncio.Event()

    async def _noop_mark_snoozed(*_args: object, **_kwargs: object) -> str:
        return "noop"

    async def _blocking_mark_cancelled(*_args: object, **_kwargs: object) -> bool:
        cancel_entered.set()
        await cancel_release.wait()
        cancel_finished.set()
        return True

    backend.mark_snoozed = _noop_mark_snoozed  # type: ignore[attr-defined]  # Why: stub backend is a plain autospec object; spy attribute injection is the established pattern in this file.
    backend.mark_cancelled = _blocking_mark_cancelled  # type: ignore[attr-defined]  # Why: as above.
    deps = _stub_deps(_settings())
    job = _running_unstarted_job(
        actor="actor-not-in-registry", cancel_phase=CancelPhase.COOPERATIVE
    )
    release_task = asyncio.create_task(
        _release_unstarted_claim(
            backend,
            job,
            new_uuid(),
            deps,
            event_prefix="dispatch-actor-not-found",
            snooze_for=timedelta(seconds=10),
            metadata_update={"released_reason": "actor-not-found"},
        )
    )
    await asyncio.wait_for(cancel_entered.wait(), timeout=2.0)
    release_task.cancel()
    await _assert_still_owned(release_task, what="fenced cancel write")

    cancel_release.set()
    try:
        await asyncio.wait_for(cancel_finished.wait(), timeout=1.0)
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(release_task, timeout=2.0)
        assert release_task.cancelled(), "the held cancellation must still be re-raised"
    finally:
        cancel_release.set()
        await asyncio.gather(release_task, return_exceptions=True)


async def test_release_unstarted_claim_owns_release_before_cancel_fallback() -> None:
    """Teardown during mark_snoozed must not skip the cancel fall-through."""
    from taskq.worker.run import _release_unstarted_claim

    backend = _backend_methods_stub()
    snooze_entered = asyncio.Event()
    snooze_release = asyncio.Event()
    cancel_finished = asyncio.Event()

    async def _blocking_mark_snoozed(*_args: object, **_kwargs: object) -> str:
        snooze_entered.set()
        await snooze_release.wait()
        return "noop"

    async def _mark_cancelled(*_args: object, **_kwargs: object) -> bool:
        cancel_finished.set()
        return True

    backend.mark_snoozed = _blocking_mark_snoozed  # type: ignore[attr-defined]  # Why: stub backend is a plain autospec object; spy attribute injection is the established pattern in this file.
    backend.mark_cancelled = _mark_cancelled  # type: ignore[attr-defined]  # Why: as above.
    deps = _stub_deps(_settings())
    job = _running_unstarted_job(
        actor="actor-not-in-registry", cancel_phase=CancelPhase.COOPERATIVE
    )
    release_task = asyncio.create_task(
        _release_unstarted_claim(
            backend,
            job,
            new_uuid(),
            deps,
            event_prefix="dispatch-actor-not-found",
            snooze_for=timedelta(seconds=10),
            metadata_update={"released_reason": "actor-not-found"},
        )
    )
    await asyncio.wait_for(snooze_entered.wait(), timeout=2.0)
    release_task.cancel()
    await _assert_still_owned(release_task, what="release write and its cancel fall-through")

    snooze_release.set()
    try:
        await asyncio.wait_for(cancel_finished.wait(), timeout=1.0)
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(release_task, timeout=2.0)
    finally:
        snooze_release.set()
        await asyncio.gather(release_task, return_exceptions=True)


# ── Watchdog wiring through the real _main bootstrap path ────────


async def test_bootstrap_with_watchdog_disabled_does_not_spawn_or_fail() -> None:
    """TASKQ_WATCHDOG_ENABLED=false must boot cleanly: the stale-tick loop
    is not spawned. An early-return loop with no shutdown in
    progress would trip detector 3 - the master kill-switch is the one
    path that must never fail."""
    result = await _run_main_with_mocked_deps(_settings(TASKQ_WATCHDOG_ENABLED="false"))
    assert result == 0


# ── Health listener bind failures: fail-closed on the probe port ──


async def test_health_tcp_bind_failure_refuses_startup() -> None:
    """The probe port the deployment manifest routed to this replica cannot
    be served: the worker refuses to start. A booting worker with dead
    probes is the silent kind of down, and a tcpSocket probe on a port some
    other process holds would pass while checking nothing."""
    import socket as socket_mod

    with socket_mod.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        probe.listen(1)
        taken = probe.getsockname()[1]
        settings = _settings(TASKQ_HEALTH_PORT=taken, TASKQ_HEALTH_HOST="127.0.0.1")
        with pytest.raises(HealthTcpBindError):
            await _run_main_with_mocked_deps(settings)


async def test_health_socket_collision_warns_and_boots() -> None:
    """A unix-socket path collision means a live PEER worker owns the path;
    refusing to boot would crash-loop a healthy pair during a rolling
    restart. The boot warns and carries on."""

    async def _peer_serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # A real peer worker answers probes and closes. Closing matters:
        # without it the accepted transport lingers, and on Python 3.12
        # ``wait_closed()`` below waits for it forever.
        writer.close()
        with contextlib.suppress(ConnectionError):
            await writer.wait_closed()

    peer_path = unique_health_sock_path("health_collision_peer")
    peer = await asyncio.start_unix_server(_peer_serve, path=peer_path)
    try:
        settings = _settings(TASKQ_HEALTH_SOCKET_PATH=peer_path)
        with structlog.testing.capture_logs() as logs:
            await _run_main_with_mocked_deps(settings)
        unavailable = [e for e in logs if e.get("event") == "health-server-unavailable"]
        assert len(unavailable) == 1
        assert unavailable[0]["socket_path"] == peer_path
    finally:
        peer.close()
        await peer.wait_closed()


# ── Shared deps.redis_client DI registration and lifecycle ───────


class _CapabilityFakeConn:
    """Stub asyncpg.Connection that answers the startup PG capability probe."""

    def get_server_version(self) -> object:
        from tests._pg_capability_stub import server_version_metadata

        return server_version_metadata()

    async def execute(self, *args: object, **kwargs: object) -> str:
        return "OK"

    async def fetch(self, *args: object, **kwargs: object) -> list[object]:
        return []

    async def fetchrow(self, *args: object, **kwargs: object) -> None:
        return None

    async def close(self) -> None:
        return None


class _CapabilityFakePool:
    """Stub asyncpg.Pool compatible with real open_worker_deps."""

    def __init__(self) -> None:
        self._conn = _CapabilityFakeConn()

    def acquire(self, timeout: float | None = None) -> Any:
        @contextlib.asynccontextmanager
        async def _ctx() -> AsyncGenerator[_CapabilityFakeConn]:
            yield self._conn

        return _ctx()

    async def close(self) -> None:
        return None


async def test_bootstrap_shares_deps_redis_client_in_di_without_duplicate_client() -> None:
    """When deps.redis_client is populated and redis_url is also set, bootstrap
    registers deps.redis_client as the LOOP-scope redis.asyncio.Redis value
    instead of building a second URL-only client via build_redis_client."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    shared_redis = fakeredis.aioredis.FakeRedis()
    registry = ProviderRegistry()
    settings = _settings(redis_url="redis://localhost:6379/0")
    captured_loop_scopes: list[LoopScope] = []

    @actor(name="redis_di_consumer_actor")
    async def redis_di_consumer_actor(
        payload: EmptyPayload,
        redis_client: redis_async.Redis,  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic.
    ) -> None:
        pass

    with patch(
        "taskq._redis_client.build_redis_client",
        side_effect=AssertionError("build_redis_client must not be called"),
    ):
        result = await _run_main_with_mocked_deps(
            settings,
            _registry=registry,
            actor_registry={redis_di_consumer_actor.name: redis_di_consumer_actor},
            redis_client=shared_redis,
            captured_loop_scopes=captured_loop_scopes,
        )

    assert result == 0
    assert registry.has_provider(redis_async.Redis) is True
    redis_entry = registry.get(redis_async.Redis)
    assert redis_entry.scope == Scope.LOOP
    assert redis_entry.kind == "value"
    assert redis_entry.impl is shared_redis
    assert captured_loop_scopes
    assert captured_loop_scopes[0].get(redis_async.Redis) is shared_redis


async def test_bootstrap_allows_redis_rate_limit_with_worker_connections_redis_client() -> None:
    """A worker configured with WorkerConnections(redis_client=...) and no
    TASKQ_REDIS_URL satisfies the Redis rate-limit startup gate and exposes
    that client through DI."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    from taskq.ratelimit.registry import registry as rl_registry
    from taskq.ratelimit.token_bucket import TokenBucket

    rl_registry.register(
        TokenBucket(
            name="redis_bucket_worker_connections_client",
            capacity=10.0,
            refill_per_second=1.0,
            backend="redis",
        )
    )

    @actor(rate_limits=["redis_bucket_worker_connections_client"])
    async def rate_limited_actor(payload: EmptyPayload) -> None:
        pass

    shared_redis = fakeredis.aioredis.FakeRedis()
    registry = ProviderRegistry()
    captured_loop_scopes: list[LoopScope] = []

    result = await _run_main_with_mocked_deps(
        _settings(),  # redis_url is None
        _registry=registry,
        actor_registry={rate_limited_actor.name: rate_limited_actor},
        redis_client=shared_redis,
        captured_loop_scopes=captured_loop_scopes,
    )

    assert result == 0
    assert registry.has_provider(redis_async.Redis) is True
    assert registry.get(redis_async.Redis).impl is shared_redis
    assert captured_loop_scopes
    assert captured_loop_scopes[0].get(redis_async.Redis) is shared_redis


async def test_bootstrap_refuses_non_loop_redis_for_a_redis_rate_limit() -> None:
    """A PROCESS Redis provider serves actor injection, but rate-limit dispatch
    reads only LoopScope and would otherwise fail after claiming a job."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.token_bucket import TokenBucket

    registry = ProviderRegistry()
    registry.register_value(RateLimitRegistry, Scope.LOOP, RateLimitRegistry())
    registry.register_value(redis_async.Redis, Scope.PROCESS, fakeredis.aioredis.FakeRedis())

    @actor(
        rate_limits=[
            TokenBucket(
                name="redis_bucket_process_scoped_client",
                capacity=1.0,
                refill_per_second=1.0,
                backend="redis",
            )
        ]
    )
    async def rate_limited_actor(payload: EmptyPayload) -> None:
        pass

    loops_started: list[str] = []
    with pytest.raises(DIError, match=r"redis\.asyncio\.Redis.*Scope\.LOOP"):
        await _run_main_with_mocked_deps(
            _settings(),
            _registry=registry,
            actor_registry={rate_limited_actor.name: rate_limited_actor},
            loops_started=loops_started,
        )

    assert loops_started == []


async def test_bootstrap_allows_process_redis_for_actor_injection() -> None:
    """The scope walk supports PROCESS Redis when no rate limit reads LoopScope."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    registry = ProviderRegistry()
    registry.register_value(redis_async.Redis, Scope.PROCESS, fakeredis.aioredis.FakeRedis())

    @actor(name="process_redis_di_consumer_actor")
    async def redis_consumer(
        payload: EmptyPayload,
        redis_client: redis_async.Redis,  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic.
    ) -> None:
        pass

    result = await _run_main_with_mocked_deps(
        _settings(),
        _registry=registry,
        actor_registry={redis_consumer.name: redis_consumer},
    )

    assert result == 0


async def test_bootstrap_user_redis_provider_takes_precedence_over_deps_redis_client() -> None:
    """A caller pre-registered redis.asyncio.Redis DI provider is preserved
    over deps.redis_client, build_redis_client is never called, and the reload
    coordinator is told not to overwrite the user's DI binding."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    user_redis = fakeredis.aioredis.FakeRedis()
    deps_redis = fakeredis.aioredis.FakeRedis()
    registry = ProviderRegistry()
    registry.register_value(redis_async.Redis, Scope.LOOP, user_redis)
    captured_loop_scopes: list[LoopScope] = []
    captured_deps: list[WorkerDeps] = []
    coordinator_kwargs: list[dict[str, object]] = []

    async def _capture_coordinator(*args: object, **kwargs: object) -> None:
        coordinator_kwargs.append(dict(kwargs))

    with (
        patch(
            "taskq._redis_client.build_redis_client",
            side_effect=AssertionError("build_redis_client must not be called"),
        ),
        patch(
            "taskq.worker._bootstrap._reload_coordinator_loop",
            side_effect=_capture_coordinator,
        ),
    ):
        result = await _run_main_with_mocked_deps(
            _settings(redis_url="redis://localhost:6379/0"),
            _registry=registry,
            actor_registry={},
            redis_client=deps_redis,
            captured_loop_scopes=captured_loop_scopes,
            captured_deps=captured_deps,
        )

    assert result == 0
    assert captured_deps[0].redis_client_registered_in_di is False
    assert registry.get(redis_async.Redis).impl is user_redis
    assert captured_loop_scopes
    assert captured_loop_scopes[0].get(redis_async.Redis) is user_redis
    assert coordinator_kwargs
    assert coordinator_kwargs[0].get("refresh_redis_client_di") is False


@pytest.mark.parametrize("exit_mode", ["normal", "bootstrap_error", "cancellation"])
async def test_bootstrap_shared_redis_client_not_closed_by_loop_scope_across_exits(
    exit_mode: str,
) -> None:
    """Registering deps.redis_client as a DI value registers no teardown in
    LoopScope: loop_scope.shutdown() never closes it on normal exit,
    post-bootstrap error, or cancellation (open_worker_deps remains sole owner)."""
    import socket as socket_mod

    import fakeredis.aioredis

    shared_redis = fakeredis.aioredis.FakeRedis()
    aclose_spy = AsyncMock(wraps=shared_redis.aclose)
    shared_redis.aclose = aclose_spy  # type: ignore[method-assign]  # Why: spy on aclose to prove LoopScope.shutdown never closes value-registered deps.redis_client.

    if exit_mode == "normal":
        result = await _run_main_with_mocked_deps(
            _settings(redis_url="redis://localhost:6379/0"),
            redis_client=shared_redis,
        )
        assert result == 0
    elif exit_mode == "bootstrap_error":
        with socket_mod.socket() as bound_socket:
            bound_socket.bind(("127.0.0.1", 0))
            bound_socket.listen(1)
            taken = bound_socket.getsockname()[1]
            settings = _settings(
                redis_url="redis://localhost:6379/0",
                TASKQ_HEALTH_PORT=taken,
                TASKQ_HEALTH_HOST="127.0.0.1",
            )
            with pytest.raises(HealthTcpBindError):
                await _run_main_with_mocked_deps(settings, redis_client=shared_redis)
    else:
        started = asyncio.Event()
        task = asyncio.create_task(
            _run_main_with_mocked_deps(
                _settings(redis_url="redis://localhost:6379/0"),
                redis_client=shared_redis,
                hold_shutdown=started,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert aclose_spy.await_count == 0


async def _run_main_with_real_open_worker_deps(
    settings: WorkerSettings,
    *,
    connections: Any,
    registry: ProviderRegistry,
    captured_loop_scopes: list[LoopScope],
) -> int:
    """Run ``_main`` through the real ``open_worker_deps`` with faked sibling loops."""
    fake_backend = _backend_methods_stub()
    worker_id_val = new_uuid()

    async def _fake_register(pool: object, s: WorkerSettings, **kwargs: object) -> object:
        return worker_id_val

    def _fake_install(
        loop: asyncio.AbstractEventLoop,
        deps: WorkerDeps,
        wid: object,
        sh_ev: asyncio.Event,
        esc_ev: asyncio.Event,
        backend: Backend,
        holder: list[asyncio.Task[int]],
    ) -> None:
        _fake_install_with_holder(loop, sh_ev, holder)

    async def _fake_consumer(*args: object, **kwargs: object) -> None:
        if "loop_scope" in kwargs:
            captured_loop_scopes.append(kwargs["loop_scope"])  # type: ignore[arg-type]

    async def _fake_noop(*args: object, **kwargs: object) -> None:
        pass

    with (
        patch(
            "taskq._redis_client.build_redis_client",
            side_effect=AssertionError("build_redis_client must not be called"),
        ),
        patch("taskq.worker._bootstrap.PostgresBackend", return_value=fake_backend),
        patch("taskq.worker.run.register_worker", side_effect=_fake_register),
        patch("taskq.worker._bootstrap.install_signal_handlers", side_effect=_fake_install),
        patch("taskq.worker._bootstrap.heartbeat_loop", side_effect=_fake_noop),
        patch("taskq.worker._bootstrap.notify_listener_loop", side_effect=_fake_noop),
        patch("taskq.worker._bootstrap.MaintenanceLeader") as mock_leader_cls,
        patch("taskq.worker.run.producer_loop", side_effect=_fake_noop),
        patch("taskq.worker.run.di_consumer_loop", side_effect=_fake_consumer),
        patch("taskq.worker.run.deregister_worker", new_callable=AsyncMock),
    ):
        mock_leader_instance = MagicMock()
        mock_leader_instance.run.side_effect = _fake_noop
        mock_leader_cls.return_value = mock_leader_instance

        return await _main(
            settings,
            actor_registry={},
            _registry=registry,
            connections=connections,
        )


async def test_bootstrap_real_open_worker_deps_redis_factory_builds_once_and_closes_once() -> None:
    """Through real open_worker_deps + _main with WorkerConnections(redis_client_factory=...)
    and settings.redis_url set: the factory runs once, build_redis_client is never called,
    DI resolves the factory-built client, and open_worker_deps closes it exactly once."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    from taskq.connections import WorkerConnections

    factory_redis = fakeredis.aioredis.FakeRedis()
    aclose_spy = AsyncMock(wraps=factory_redis.aclose)
    factory_redis.aclose = aclose_spy  # type: ignore[method-assign]  # Why: observe exact close count across LoopScope + open_worker_deps teardown.
    factory_calls = 0

    async def _redis_factory() -> Any:
        nonlocal factory_calls
        factory_calls += 1
        return factory_redis

    conns = WorkerConnections(
        dispatcher_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        worker_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        notify_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
        leader_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
        redis_client_factory=_redis_factory,
    )
    settings = _settings(redis_url="redis://localhost:6379/0", TASKQ_HEALTH_ENABLED="false")
    registry = ProviderRegistry()
    captured_loop_scopes: list[LoopScope] = []

    result = await _run_main_with_real_open_worker_deps(
        settings,
        connections=conns,
        registry=registry,
        captured_loop_scopes=captured_loop_scopes,
    )

    assert result == 0
    assert factory_calls == 1
    assert captured_loop_scopes
    assert captured_loop_scopes[0].get(redis_async.Redis) is factory_redis
    assert aclose_spy.await_count == 1


async def test_bootstrap_real_open_worker_deps_caller_owned_redis_never_closed() -> None:
    """Through real open_worker_deps + _main with caller-owned
    WorkerConnections(redis_client=...) and settings.redis_url set:
    build_redis_client is never called, DI resolves the caller's client,
    and teardown never closes it."""
    import fakeredis.aioredis
    import redis.asyncio as redis_async

    from taskq.connections import WorkerConnections

    caller_redis = fakeredis.aioredis.FakeRedis()
    aclose_spy = AsyncMock(wraps=caller_redis.aclose)
    caller_redis.aclose = aclose_spy  # type: ignore[method-assign]  # Why: verify caller-owned Redis client is never closed by worker teardown.

    conns = WorkerConnections(
        dispatcher_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        worker_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        notify_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
        leader_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
        redis_client=caller_redis,
    )
    settings = _settings(redis_url="redis://localhost:6379/0", TASKQ_HEALTH_ENABLED="false")
    registry = ProviderRegistry()
    captured_loop_scopes: list[LoopScope] = []

    result = await _run_main_with_real_open_worker_deps(
        settings,
        connections=conns,
        registry=registry,
        captured_loop_scopes=captured_loop_scopes,
    )

    assert result == 0
    assert captured_loop_scopes
    assert captured_loop_scopes[0].get(redis_async.Redis) is caller_redis
    assert aclose_spy.await_count == 0


async def test_main_reload_replaces_redis_loop_di_binding_from_first_to_second_client() -> None:
    """``_main``'s own reload wiring end to end: the Redis DI binding moves
    from the first factory-built client to the second after
    ``deps.request_reload()``.

    Drives the real ``_main`` bootstrap (real Redis LOOP-DI value
    registration, real reload coordinator spawned with
    ``refresh_redis_client_di=redis_client_registered_in_di``) against a
    stub deps carrying a real ``redis.asyncio.Redis`` client and a factory
    that builds a second one; only the pools, sibling loops and signal
    seams are faked. The old client's bounded drain close and the new
    client's cleanup are both verified, so a reload that swaps the DI
    binding but leaks either client fails here.
    """
    import redis.asyncio as redis_async

    first_client = redis_async.Redis()
    second_client = redis_async.Redis()
    first_close_spy = AsyncMock(wraps=first_client.aclose)
    first_client.aclose = first_close_spy  # type: ignore[method-assign]  # Why: prove the reload's bounded drain closes the replaced client.
    second_close_spy = AsyncMock(wraps=second_client.aclose)
    second_client.aclose = second_close_spy  # type: ignore[method-assign]  # Why: prove the swapped-in client is closed exactly once at teardown.

    async def _second_factory() -> Any:
        return second_client

    @actor(name="redis_reload_consumer_actor")
    async def _redis_reload_consumer_actor(payload: EmptyPayload) -> None:
        pass

    captured_deps: list[WorkerDeps] = []
    captured_loop_scopes: list[LoopScope] = []
    started = asyncio.Event()

    task = asyncio.create_task(
        _run_main_with_mocked_deps(
            _settings(redis_url="redis://localhost:6379/0", TASKQ_HEALTH_ENABLED="false"),
            actor_registry={_redis_reload_consumer_actor.name: _redis_reload_consumer_actor},
            redis_client=first_client,
            redis_client_factory=_second_factory,
            captured_deps=captured_deps,
            captured_loop_scopes=captured_loop_scopes,
            hold_shutdown=started,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=10.0)
        deps = captured_deps[0]
        assert deps.redis_client_registered_in_di is True
        # ``started`` fires on the first fake loop (heartbeat); the loop
        # that carries ``loop_scope`` is a later sibling, so wait for its
        # capture rather than racing the TaskGroup's spawn order.
        await wait_for_condition(
            lambda: bool(captured_loop_scopes),
            description="the loop-scope-carrying consumer loop must start",
        )
        loop_scope = captured_loop_scopes[0]
        assert loop_scope.get(redis_async.Redis) is first_client

        deps.request_reload()
        await wait_for_condition(
            lambda: loop_scope.get(redis_async.Redis) is second_client,
            description="LOOP DI redis binding must move to the reloaded client",
        )
        # The reload's bounded drain closes the replaced client in the
        # background; it must land, and exactly once.
        await wait_for_condition(
            lambda: first_close_spy.await_count == 1,
            description="replaced redis client must be drained closed",
        )
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    # The stub deps owns no teardown for the swapped-in client (the real
    # open_worker_deps would close it on its exit stack); close it here and
    # assert both clients ended closed exactly once.
    await second_client.aclose()
    assert first_close_spy.await_count == 1
    assert second_close_spy.await_count == 1


async def test_bootstrap_workflows_disabled_skips_workflow_capability_and_projection() -> None:
    """When ``workflows_enabled=False``, bootstrap skips workflow execution
    projection even if workflows are registered in-process and registers the
    worker with ``workflow_execution=False``."""
    from taskq.workflows import _worker_execution as wf_exec_mod

    register_calls: list[dict[str, object]] = []

    with (
        patch.object(
            wf_exec_mod,
            "workflow_execution_capable",
            side_effect=AssertionError("workflow_execution_capable must not be called"),
        ),
        patch.object(
            wf_exec_mod,
            "project_workflow_actor_configs",
            side_effect=AssertionError("project_workflow_actor_configs must not be called"),
        ),
    ):
        result = await _run_main_with_mocked_deps(
            _settings(TASKQ_WORKFLOWS_ENABLED="false"),
            captured_register_kwargs=register_calls,
        )

    assert result == 0
    assert register_calls
    assert register_calls[0]["workflow_execution"] is False


async def test_bootstrap_leaderless_replica_logs_workflows_disabled_at_boot() -> None:
    """A leaderless replica booted with ``workflows_enabled=False`` emits a visible
    structured boot log stating workflow execution is disabled on this worker."""
    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        result = await _run_main_with_mocked_deps(
            _settings(
                TASKQ_LEADER_ENABLED="false",
                TASKQ_WORKFLOWS_ENABLED="false",
            )
        )

    assert result == 0
    disabled_events = [
        log
        for log in captured
        if "workflow" in str(log.get("event", "")).lower()
        and "disabled" in str(log.get("event", "")).lower()
    ]
    assert disabled_events, (
        f"expected a visible boot log on leaderless replica with workflows_enabled=False, "
        f"got {captured!r}"
    )


async def test_open_worker_deps_redis_url_without_extra_raises_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real ``open_worker_deps`` with ``TASKQ_REDIS_URL`` set and the ``[redis]``
    extra absent fails immediately with an ``ImportError`` naming the install hint."""
    import sys

    from taskq.connections import WorkerConnections
    from taskq.worker.deps import open_worker_deps

    for mod_name in list(sys.modules):
        if mod_name == "redis" or mod_name.startswith("redis."):
            monkeypatch.setitem(sys.modules, mod_name, None)
    monkeypatch.setitem(sys.modules, "redis", None)

    conns = WorkerConnections(
        dispatcher_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        worker_pool=_CapabilityFakePool(),  # type: ignore[arg-type]
        notify_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
        leader_conn=_CapabilityFakeConn(),  # type: ignore[arg-type]
    )
    settings = _settings(redis_url="redis://localhost:6379/0", TASKQ_HEALTH_ENABLED="false")

    with pytest.raises(ImportError, match=r"taskq-py\[redis\]"):
        async with open_worker_deps(settings, connections=conns):
            pass


# ── Isolated sync-actor pool bootstrap & cancellation-safe teardown ──


@contextlib.asynccontextmanager
async def _isolated_main_harness(
    *,
    producer_loop_fn: Callable[..., Any],
    deregister_fn: Callable[..., Any] | None = None,
    reap_fn: Callable[[], Any] | None = None,
) -> AsyncGenerator[None, None]:
    """Single consolidated ``_main`` boot harness for isolated-pool lifecycle tests."""

    @contextlib.asynccontextmanager
    async def _fake_open(_s: WorkerSettings, **_kw: object) -> AsyncGenerator[WorkerDeps, None]:
        pool = _FakePool()
        async with contextlib.AsyncExitStack() as inc_stack:
            deps = WorkerDeps(
                settings=_s,
                dispatcher_pool=pool,  # type: ignore[arg-type]
                heartbeat_pool=pool,  # type: ignore[arg-type]
                worker_pool=pool,  # type: ignore[arg-type]
                notify_conn=None,
                leader_conn=None,
                _exit_stack=inc_stack,
            )
            yield deps

    class _NoopLeader:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        async def run(self, shutdown_event: asyncio.Event) -> None:
            await shutdown_event.wait()

    async def _wait_shutdown(*args: Any, **_kw: Any) -> None:
        for arg in args:
            if isinstance(arg, asyncio.Event):
                await arg.wait()
                return

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return

    async def _fake_register(*_a: Any, **_kw: Any) -> Any:
        return new_uuid()

    async def _default_deregister(*_a: Any, **_kw: Any) -> bool:
        return True

    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("taskq.worker._bootstrap.open_worker_deps", _fake_open))
        stack.enter_context(
            patch("taskq.worker._bootstrap._refuse_boot_on_pending_migrations", _noop)
        )
        stack.enter_context(patch("taskq.worker._bootstrap.sync_actor_config", _noop))
        stack.enter_context(patch("taskq.worker._bootstrap.refresh_subscribed_queue_caps", _noop))
        stack.enter_context(
            patch("taskq.worker._bootstrap.install_signal_handlers", lambda *_a, **_kw: None)
        )
        stack.enter_context(patch("taskq.worker._bootstrap.heartbeat_loop", _wait_shutdown))
        stack.enter_context(patch("taskq.worker._bootstrap.progress_flush_loop", _wait_shutdown))
        stack.enter_context(patch("taskq.worker._bootstrap.notify_listener_loop", _noop))
        stack.enter_context(patch("taskq.worker._bootstrap.MaintenanceLeader", _NoopLeader))
        stack.enter_context(
            patch("taskq.worker._bootstrap.queue_config_refresh_loop", _wait_shutdown)
        )
        stack.enter_context(patch("taskq.worker._bootstrap.loop_watchdog_loop", _wait_shutdown))
        if reap_fn is not None:
            stack.enter_context(patch("taskq.worker._bootstrap.await_tracked_actor_reap", reap_fn))
        stack.enter_context(patch("taskq.worker.run.register_worker", _fake_register))
        stack.enter_context(
            patch(
                "taskq.worker.run.deregister_worker",
                deregister_fn if deregister_fn is not None else _default_deregister,
            )
        )
        stack.enter_context(patch("taskq.worker.run.producer_loop", producer_loop_fn))
        stack.enter_context(patch("taskq.worker.run.di_consumer_loop", _wait_shutdown))
        yield


async def test_worker_bootstrap_zero_cost_gate_and_real_isolated_lifecycle() -> None:
    """``_main`` spawns zero isolated child processes when no ``isolate=True``
    actor is registered, and pre-warms + cleanly reaps the real process pool
    when an ``isolate=True`` actor is present."""
    import os

    from taskq.worker._isolate import IsolatedProcessPool
    from tests._isolate_actors import ComputeInput, ComputeOutput, compute_isolated

    @actor
    async def plain_actor(payload: ComputeInput) -> ComputeOutput:
        return ComputeOutput(result=payload.value, pid=os.getpid(), label="plain")

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_HEALTH_ENABLED="false",
        TASKQ_WATCHDOG_ENABLED="false",
    )
    observed_pools: list[IsolatedProcessPool | None] = []
    observed_pids: list[int] = []

    async def _shutdown_immediately(
        deps: WorkerDeps,
        _local_queue: Any,
        shutdown_event: asyncio.Event,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        observed_pools.append(deps.isolated_pool)
        if deps.isolated_pool is not None:
            for p in deps.isolated_pool.slot_pids().values():
                if p is not None:
                    observed_pids.append(p)
            res = await deps.isolated_pool.execute(
                actor_name=compute_isolated.name,
                job_id=new_job_id(),
                attempt=1,
                payload_json=ComputeInput(value=25, label="boot").model_dump_json(),
                result_max_bytes=deps.settings.result_max_bytes,
                result_adapter=compute_isolated.result_adapter,
            )
            assert isinstance(res.typed_result, ComputeOutput)
            assert res.typed_result.result == 50
            assert res.typed_result.pid != os.getpid()
        shutdown_event.set()

    async with _isolated_main_harness(producer_loop_fn=_shutdown_immediately):
        with structlog.testing.capture_logs() as plain_logs:
            rc_plain = await _main(settings, actor_registry={plain_actor.name: plain_actor})
        assert rc_plain == 0
        assert observed_pools == [None]
        assert not [
            e for e in plain_logs if e.get("event") == "shutdown-budget-exceeds-termination-grace"
        ], "non-isolated worker at default 90s termination grace must not emit budget warning"

        with structlog.testing.capture_logs() as iso_logs:
            rc_iso = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})
        assert rc_iso == 0
        assert len(observed_pools) == 2
        assert observed_pools[1] is not None
        assert observed_pools[1].closed is True
        assert observed_pids, "expected pre-warmed child PID"
        for pid in observed_pids:
            assert _pid_is_gone(pid), f"child PID {pid} survived worker shutdown"
        budget_warnings = [
            e for e in iso_logs if e.get("event") == "shutdown-budget-exceeds-termination-grace"
        ]
        assert len(budget_warnings) == 1
        assert budget_warnings[0]["has_isolated_actors"] is True
        assert budget_warnings[0]["worst_case_seconds"] == 91.0
        assert budget_warnings[0]["termination_grace_period"] == 90.0


async def test_worker_bootstrap_watchdog_enabled_closes_isolated_pool_before_reap_and_watchdog_cancel() -> (
    None
):
    """With ``TASKQ_WATCHDOG_ENABLED=true``, ``_main``'s teardown must close
    ``deps.isolated_pool`` BEFORE ``await_tracked_actor_reap()`` and
    ``shutdown_watchdog.cancel()``."""
    from taskq.worker._isolate import IsolatedProcessPool
    from taskq.worker._watchdog import ShutdownWatchdog
    from tests._isolate_actors import compute_isolated

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_HEALTH_ENABLED="false",
        TASKQ_WATCHDOG_ENABLED="true",
        TASKQ_TERMINATION_GRACE_PERIOD="100.0",
    )
    events: list[str] = []
    observed_pids: list[int] = []

    orig_pool_close = IsolatedProcessPool.close
    orig_watchdog_cancel = ShutdownWatchdog.cancel

    async def _traced_pool_close(self: IsolatedProcessPool) -> None:
        events.append("isolated_pool.close")
        await orig_pool_close(self)

    async def _traced_reap() -> bool:
        events.append("await_tracked_actor_reap")
        return True

    async def _traced_watchdog_cancel(self: ShutdownWatchdog) -> None:
        events.append("shutdown_watchdog.cancel")
        await orig_watchdog_cancel(self)

    async def _shutdown_with_stamp(
        deps: WorkerDeps,
        _local_queue: Any,
        shutdown_event: asyncio.Event,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        if deps.isolated_pool is not None:
            for p in deps.isolated_pool.slot_pids().values():
                if p is not None:
                    observed_pids.append(p)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        shutdown_event.set()

    async with _isolated_main_harness(
        producer_loop_fn=_shutdown_with_stamp,
        reap_fn=_traced_reap,
    ):
        with (
            patch.object(IsolatedProcessPool, "close", _traced_pool_close),
            patch.object(ShutdownWatchdog, "cancel", _traced_watchdog_cancel),
        ):
            rc = await _main(settings, actor_registry={compute_isolated.name: compute_isolated})

    assert rc == 0
    assert events[:3] == [
        "isolated_pool.close",
        "await_tracked_actor_reap",
        "shutdown_watchdog.cancel",
    ]
    assert observed_pids
    for pid in observed_pids:
        assert _pid_is_gone(pid)


async def test_worker_bootstrap_cancellation_during_isolated_pool_close_finishes_mandatory_tail() -> (
    None
):
    """Cancelling ``_main`` while ``deps.isolated_pool.close()`` is awaiting
    teardown must still finish closing the pool, reap tracked actors, disarm
    watchdogs, and deregister the worker before re-raising ``CancelledError``."""
    from taskq.worker._isolate import IsolatedProcessPool
    from taskq.worker._watchdog import ShutdownWatchdog
    from tests._isolate_actors import compute_isolated

    settings = _settings(
        TASKQ_MAX_CONCURRENCY="2",
        TASKQ_ISOLATE_POOL_SIZE="1",
        TASKQ_HEALTH_ENABLED="false",
        TASKQ_WATCHDOG_ENABLED="true",
        TASKQ_TERMINATION_GRACE_PERIOD="100.0",
    )
    close_entered = asyncio.Event()
    release_close = asyncio.Event()
    events: list[str] = []
    observed_pools: list[IsolatedProcessPool] = []
    observed_pids: list[int] = []
    deregister_calls = 0

    orig_pool_close = IsolatedProcessPool.close
    orig_watchdog_cancel = ShutdownWatchdog.cancel

    async def _gated_pool_close(self: IsolatedProcessPool) -> None:
        if not close_entered.is_set():
            close_entered.set()
            await release_close.wait()
        events.append("isolated_pool.close")
        await orig_pool_close(self)

    async def _traced_reap() -> bool:
        events.append("await_tracked_actor_reap")
        return True

    async def _traced_watchdog_cancel(self: ShutdownWatchdog) -> None:
        events.append("shutdown_watchdog.cancel")
        await orig_watchdog_cancel(self)

    async def _traced_deregister(*_a: Any, **_kw: Any) -> bool:
        nonlocal deregister_calls
        deregister_calls += 1
        events.append("deregister_worker")
        return True

    async def _shutdown_with_stamp(
        deps: WorkerDeps,
        _local_queue: Any,
        shutdown_event: asyncio.Event,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        if deps.isolated_pool is not None:
            observed_pools.append(deps.isolated_pool)
            for p in deps.isolated_pool.slot_pids().values():
                if p is not None:
                    observed_pids.append(p)
        deps.shutdown_started_at = asyncio.get_running_loop().time()
        shutdown_event.set()

    async with _isolated_main_harness(
        producer_loop_fn=_shutdown_with_stamp,
        deregister_fn=_traced_deregister,
        reap_fn=_traced_reap,
    ):
        with (
            patch.object(IsolatedProcessPool, "close", _gated_pool_close),
            patch.object(ShutdownWatchdog, "cancel", _traced_watchdog_cancel),
        ):
            main_task = asyncio.create_task(
                _main(settings, actor_registry={compute_isolated.name: compute_isolated})
            )
            await asyncio.wait_for(close_entered.wait(), timeout=10.0)
            main_task.cancel()
            # Yield so cancellation hits _main while isolated_pool.close() is paused.
            await asyncio.sleep(0)
            release_close.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(main_task, timeout=10.0)

    assert events[:4] == [
        "isolated_pool.close",
        "await_tracked_actor_reap",
        "shutdown_watchdog.cancel",
        "deregister_worker",
    ]
    assert deregister_calls == 1
    assert observed_pools and observed_pools[0].closed is True
    assert observed_pids
    for pid in observed_pids:
        assert _pid_is_gone(pid)
    # Second close() after completed teardown is a safe idempotent no-op.
    await observed_pools[0].close()
    assert observed_pools[0].closed is True

"""Unit tests for worker_main, _main, register_worker, and deregister_worker.

Wiring shape - all siblings called with correct args.
Single orchestrator entry point - _main MUST not call orchestrate_shutdown.
Exit code retrieval from orchestrator_holder.
Signal handler installation order.
Failure isolation - ExceptionGroup propagation.
register_worker / deregister_worker SQL shape and timeout uniformity.
Try/finally cleanup paths.
Test seam - _local_queue_seed injects jobs into consumer stubs.
ready_event - raised at the live-loop boundary, never on a failed boot.
"""

import asyncio
import contextlib
import inspect
import json
import logging
import signal
from collections.abc import AsyncIterator, Callable, Coroutine, Generator
from contextlib import AsyncExitStack, ExitStack, contextmanager
from datetime import timedelta
from typing import Any, Never, cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import pytest
import structlog.testing

from taskq import ActorFirePolicy, project_actor_fire_policy
from taskq._di.scopes import LoopScope, ProcessScope, ThreadScope
from taskq._ids import new_uuid
from taskq.backend._protocol import Backend, JobRow
from taskq.connections import WorkerConnections
from taskq.di import ProviderRegistry, Scope
from taskq.settings import WorkerSettings
from taskq.testing.actor import FakeBackend
from taskq.testing.health import unique_health_sock_path
from taskq.worker.deps import WorkerDeps
from taskq.worker.run import (
    _main,
    deregister_worker,
    register_worker,
    worker_main,
    worker_main_async,
)
from tests._stub_job_row import make_job as _make_job
from tests.conftest import _FakePool

# ── Fixtures ────────────────────────────────────────────────────────────


@pytest.fixture
def settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10.0",
            "TASKQ_TERMINATION_GRACE_PERIOD": "60.0",
            "TASKQ_LOCK_LEASE": "45.0",
            "TASKQ_HEARTBEAT_INTERVAL": "5.0",
            "TASKQ_MAX_CONCURRENCY": "2",
            # _main starts a real HealthServer - never the shared default path.
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("worker_main"),
        }
    )


# ── Helpers ─────────────────────────────────────────────────────────────


def _sigterm_mask() -> set[int | signal.Signals] | None:
    """Read the host mask where POSIX exposes it (Windows has no mask API)."""
    sigmask = getattr(signal, "pthread_sigmask", None)
    return sigmask(signal.SIG_BLOCK, set()) if sigmask is not None else None


@contextmanager
def _patch_main_recording(captured: dict[str, object], *, exit_code: int = 0) -> Generator[None]:
    """Replace ``_main`` with a recorder of the keyword arguments forwarded.

    ``**kwargs`` on purpose: this fake stands in for a private seam whose
    surface grows, and a hand-copied signature turns every new parameter into
    a failure here even when the wrapper forwards it correctly. These tests
    assert the forwarded values, not the seam's shape.
    """

    async def _fake_main(s: WorkerSettings, **kwargs: object) -> int:
        captured.update(kwargs)
        return exit_code

    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        yield


def _stub_deps(settings: WorkerSettings) -> WorkerDeps:
    pool = _FakePool()
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]
        heartbeat_pool=pool,  # type: ignore[arg-type]
        worker_pool=pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
        # The bootstrap asserts the incremental stack exists after
        # open_worker_deps yields (it pushes the boot-failure deregister
        # backstop onto it); the real open_worker_deps owns that stack,
        # the harness fake below owns this one the same way.
        _exit_stack=AsyncExitStack(),
    )
    return deps


class Harness:
    """Mutable state carrier shared between wiring tests and the harness
    context manager.

    Create via ``_use_test_harness(settings)``, set override attributes
    on the instance, then call ``await _main(settings)``. All patched
    sibling functions update counters and captures on this instance.
    """

    def __init__(
        self,
        settings: WorkerSettings,
        *,
        exit_value: int = 0,
        set_shutdown: bool = True,
    ) -> None:
        self.settings = settings
        self.backend: Backend = cast(Backend, FakeBackend())
        self.worker_id: UUID = new_uuid()
        self.exit_value = exit_value
        self.set_shutdown = set_shutdown

        # ── Call counters ──────────────────────────────────────────────
        self.heartbeat_count = 0
        self.notify_count = 0
        self.leader_count = 0
        self.producer_count = 0
        self.consumer_count = 0
        self.register_count = 0
        self.install_count = 0
        self.dereg_count = 0

        # ── Override points (set after creation, before _main) ─────────
        self.heartbeat_exc: BaseException | None = None
        # Captured from install_signal_handlers so the sibling fakes can
        # park on it (see _park_until_shutdown).
        self.shutdown_event: asyncio.Event | None = None
        # The WorkerDeps instance _main runs against, so tests can assert
        # on state _main configures (e.g. watchdog liveness budgets).
        self.deps: WorkerDeps | None = None
        self.dereg_side_effect: Callable[..., object] | None = None
        self.consumer_side_effect: Callable[..., object] | None = None
        self.install_fn: Callable[..., object] | None = None

        # ── Captures ───────────────────────────────────────────────────
        self.captured_backends: list[Backend] = []
        self.captured_holder: list[object] = []
        self.probe: list[str] = []
        self.leader_init_kwargs: dict[str, object] | None = None


def _fake_install_with_holder(
    loop: asyncio.AbstractEventLoop,
    shutdown_event: asyncio.Event,
    holder: list[asyncio.Task[int]],
    exit_value: int = 0,
) -> None:
    """Simulate signal handler: set shutdown_event and populate holder.

    The holder receives a pre-resolved asyncio.Future so
    ``await orchestrator_holder[0]`` completes synchronously.
    """
    shutdown_event.set()
    fut: asyncio.Future[int] = loop.create_future()
    fut.set_result(exit_value)
    holder.append(fut)  # type: ignore[arg-type]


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


@contextmanager
def _use_test_harness(
    settings: WorkerSettings,
    *,
    exit_value: int = 0,
    set_shutdown: bool = True,
) -> Generator["Harness", None, None]:
    """Shared context manager that patches _main's sibling functions.

    Yields a :class:`Harness` instance with FakeBackend, call counters,
    and override points. All patches are applied on enter and restored
    on exit.
    """
    h = Harness(settings, exit_value=exit_value, set_shutdown=set_shutdown)

    # ── Fake sibling functions (closures over h) ────────────────────────

    async def _fake_register(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
        h.register_count += 1
        return h.worker_id

    def _fake_install(
        loop: asyncio.AbstractEventLoop,
        deps: WorkerDeps,
        wid: UUID,
        sh_ev: asyncio.Event,
        esc_ev: asyncio.Event,
        backend: Backend,
        holder: list[asyncio.Task[int]],
    ) -> None:
        if h.install_fn is not None:
            h.install_fn(loop, deps, wid, sh_ev, esc_ev, backend, holder)
            return
        h.install_count += 1
        h.captured_backends.append(backend)
        h.captured_holder.append(holder)
        h.shutdown_event = sh_ev
        if h.set_shutdown:
            _fake_install_with_holder(loop, sh_ev, holder, exit_value=h.exit_value)

    async def _park_until_shutdown() -> None:
        """Model a long-lived sibling: keep running until shutdown fires.

        The real siblings never return while the worker is healthy, and the
        sibling contract (watchdog detector 3) treats a clean return while
        no shutdown is in progress as a bug. A fake that returned
        immediately would trip that contract and tear down the TaskGroup,
        so the fakes must park exactly as production loops do.
        """
        if h.shutdown_event is not None:
            await h.shutdown_event.wait()

    async def _fake_heartbeat(
        deps: WorkerDeps, wid: UUID, shutdown: asyncio.Event, **kwargs: object
    ) -> None:
        h.heartbeat_count += 1
        if h.heartbeat_exc is not None:
            raise h.heartbeat_exc
        await _park_until_shutdown()

    async def _fake_notify(
        deps: WorkerDeps, backend: Backend, shutdown: asyncio.Event, worker_id: UUID
    ) -> None:
        h.notify_count += 1
        await _park_until_shutdown()

    async def _fake_leader_run(shutdown: asyncio.Event) -> None:
        h.leader_count += 1
        await _park_until_shutdown()

    async def _fake_producer(*args: object, **kwargs: object) -> None:
        h.producer_count += 1
        await _park_until_shutdown()

    async def _fake_consumer(*args: object, **kwargs: object) -> None:
        h.consumer_count += 1
        if h.consumer_side_effect is not None:
            await h.consumer_side_effect(*args, **kwargs)  # pyright: ignore[reportGeneralTypeIssues] # Why: consumer_side_effect is Callable[..., object] (sync or async); runtime callable is async.
        await _park_until_shutdown()

    async def _fake_dereg(pool: object, s: WorkerSettings, wid: UUID) -> object:
        h.dereg_count += 1
        if h.dereg_side_effect is not None:
            # Propagate the outcome: the TaskGroup's finally gate reads
            # deregister_worker's return (True / False / None), so an
            # override that reports an outcome must reach the gate.
            return await h.dereg_side_effect(pool, s, wid)  # pyright: ignore[reportGeneralTypeIssues] # Why: dereg_side_effect is Callable[..., object] (sync or async); runtime callable is async.
        return None

    deps = _stub_deps(settings)
    h.deps = deps

    with ExitStack() as stack:
        stack.enter_context(
            patch("taskq.worker._bootstrap.PostgresBackend", return_value=h.backend)
        )

        mock_open = stack.enter_context(patch("taskq.worker._bootstrap.open_worker_deps"))
        mock_open.return_value.__aenter__ = AsyncMock(return_value=deps)
        mock_open.return_value.__aexit__ = _fake_open_worker_deps_exit(deps)

        stack.enter_context(patch("taskq.worker.run.register_worker", side_effect=_fake_register))
        stack.enter_context(
            patch("taskq.worker._bootstrap.install_signal_handlers", side_effect=_fake_install)
        )
        stack.enter_context(
            patch("taskq.worker._bootstrap.heartbeat_loop", side_effect=_fake_heartbeat)
        )
        stack.enter_context(
            patch("taskq.worker._bootstrap.notify_listener_loop", side_effect=_fake_notify)
        )

        mock_leader_cls = stack.enter_context(patch("taskq.worker._bootstrap.MaintenanceLeader"))
        mock_leader_instance = MagicMock()
        mock_leader_instance.run.side_effect = _fake_leader_run

        def _construct_leader(
            _deps: object, _worker_id: object, _backend: object, **kwargs: object
        ) -> object:
            h.leader_init_kwargs = dict(kwargs)
            return mock_leader_instance

        mock_leader_cls.side_effect = _construct_leader

        stack.enter_context(patch("taskq.worker.run.producer_loop", side_effect=_fake_producer))
        stack.enter_context(
            patch("taskq.worker.run.consumer_loop_stub", side_effect=_fake_consumer)
        )
        stack.enter_context(patch("taskq.worker.run.deregister_worker", side_effect=_fake_dereg))

        yield h


# ── wiring shape ────────────────────────────────────────────


async def test_wiring_shape_siblings_called_once(settings: WorkerSettings) -> None:
    """All siblings called exactly once with documented arguments."""
    with _use_test_harness(settings) as h:
        result = await _main(settings)

    assert result == 0
    assert h.register_count == 1
    assert h.install_count == 1
    assert len(h.captured_holder) == 1 and len(h.captured_holder[0]) > 0  # type: ignore[arg-type]
    assert h.heartbeat_count == 1
    assert h.notify_count == 1
    assert h.leader_count == 1
    assert h.producer_count == 1
    assert h.consumer_count == settings.max_concurrency


def test_progress_signal_preserves_existing_worker_deps_positional_order() -> None:
    """The new defaulted field cannot shift existing public constructor arguments."""
    parameters = tuple(inspect.signature(WorkerDeps).parameters)
    progress_buffers_index = parameters.index("progress_buffers")
    pending_publish_index = parameters.index("pending_publish_tasks")
    assert parameters[progress_buffers_index : pending_publish_index + 1] == (
        "progress_buffers",
        "redis_client",
        "pending_publish_tasks",
    )


async def test_progress_flush_receives_the_dirty_signal_and_checkout_budget(
    settings: WorkerSettings,
) -> None:
    """Bootstrap wires the deps event the consumer signals and the flush budget."""
    captured: list[dict[str, object]] = []

    with _use_test_harness(settings) as h:

        async def _capture_flush(*args: object, **kwargs: object) -> None:
            captured.append(dict(kwargs))
            if h.shutdown_event is not None:
                await h.shutdown_event.wait()

        with patch("taskq.worker._bootstrap.progress_flush_loop", side_effect=_capture_flush):
            assert await _main(settings) == 0

        assert h.deps is not None
        assert captured == [
            {
                "liveness": h.deps.liveness,
                "dirty_event": h.deps.progress_dirty_event,
                "acquire_timeout": settings.dispatcher_command_timeout,
            }
        ], f"the flush loop must be spawned with the worker's own wiring: {captured}"


async def test_main_emits_actor_capacity_lines_from_the_post_sync_read(
    settings: WorkerSettings,
) -> None:
    """The capacity lines resolve from the read that follows ``sync_actor_config``.

    The stored ``actor_config`` row is operator-owned, and only the read-back
    after the sync is guaranteed to see it. The read fake answers with the row
    only once the sync has run, so an emission moved before the sync (or a
    startup path that dropped the sync) reports ``no-stored-row`` and fails
    here rather than shipping a boot log that misnames every actor's capacity.
    """
    from pydantic import BaseModel

    from taskq import actor
    from taskq.actor_config_ops import ActorConfigRow

    class _Payload(BaseModel):
        value: str = "ok"

    @actor(name="bootstrap_capacity_child", max_concurrent=2)
    async def _child(payload: _Payload) -> None:
        del payload

    stored_row = ActorConfigRow(
        actor=_child.name,
        max_concurrent=2,
        max_pending=None,
        queue=_child.queue,
        result_ttl=None,
        metadata={},
        updated_at="2026-01-01 00:00:00+00",
    )
    sync_calls: list[str] = []

    async def _record_sync(*_args: object, **_kwargs: object) -> None:
        sync_calls.append(_child.name)

    async def _read_actor_rows(*_args: object, **_kwargs: object) -> list[ActorConfigRow]:
        return [stored_row] if sync_calls else []

    with (
        _use_test_harness(settings),
        patch("taskq.worker._bootstrap.sync_actor_config", new=_record_sync),
        patch("taskq.worker._bootstrap.list_actor_configs", new=_read_actor_rows),
        structlog.testing.capture_logs() as logs,
    ):
        result = await _main(settings, actor_registry={_child.name: _child})

    assert result == 0
    assert sync_calls == [_child.name]
    capacity_lines = [entry for entry in logs if entry["event"] == "actor-resolved-capacity"]
    assert [entry["actor"] for entry in capacity_lines] == [_child.name], (
        f"the boot log must carry one resolved-capacity line per registered actor: {logs}"
    )
    line = capacity_lines[0]
    assert line["binding"] == "actor", line
    assert line["resolved"] == 2, line
    assert line["actor_cap"] == 2, line


async def test_main_suppresses_the_progress_fanout_warning_for_a_resolved_client(
    settings: WorkerSettings,
) -> None:
    """A resolved Redis client reaches the fanout-warning emitter, which stays quiet.

    The publish block keys on ``WorkerDeps.redis_client``, so a boot that
    resolved one must not warn about a fanout gap it does not have.
    """
    import redis.asyncio as redis_async

    from taskq.worker import _bootstrap as bootstrap_mod

    resolved_client = redis_async.Redis(host="127.0.0.1", port=6379)
    emitted_clients: list[object] = []
    real_emit = bootstrap_mod._emit_progress_fanout_unconfigured_warning  # pyright: ignore[reportPrivateUsage]  # Why: wrap the real emitter so the startup handoff and its log outcome are observed together.

    def _record_emit(*, redis_client: object | None) -> None:
        emitted_clients.append(redis_client)
        real_emit(redis_client=redis_client)

    try:
        with _use_test_harness(settings) as h:
            assert h.deps is not None
            h.deps.redis_client = resolved_client
            with (
                patch(
                    "taskq.worker._bootstrap._emit_progress_fanout_unconfigured_warning",
                    new=_record_emit,
                ),
                structlog.testing.capture_logs() as logs,
            ):
                result = await _main(settings)
    finally:
        await resolved_client.aclose()

    assert result == 0
    assert emitted_clients == [resolved_client], (
        "the boot must invoke the fanout-warning emitter exactly once with the "
        "resolved WorkerDeps client; deleting the handoff or substituting another "
        f"predicate would leave the log-only assertion green: {emitted_clients!r}"
    )
    assert [entry for entry in logs if entry["event"] == "progress-fanout-unconfigured"] == []


async def test_main_warns_once_when_no_progress_fanout_client_is_resolved(
    settings: WorkerSettings,
) -> None:
    """Without a resolved client the boot says so exactly once.

    With ``WorkerDeps.redis_client`` ``None`` the per-call publish is skipped
    silently and consumers fall back to polling, so the worker has to be the
    one place that names the gap - once per boot, never per loop.
    """
    with _use_test_harness(settings) as h:
        assert h.deps is not None
        assert h.deps.redis_client is None
        with structlog.testing.capture_logs() as logs:
            result = await _main(settings)

    assert result == 0
    warnings = [entry for entry in logs if entry["event"] == "progress-fanout-unconfigured"]
    assert len(warnings) == 1, f"exactly one fanout warning expected: {logs}"
    assert warnings[0]["log_level"] == "warning"


async def test_maintenance_leader_unconditionally_started_regardless_of_settings() -> None:
    """MaintenanceLeader.run is always started inside _main's TaskGroup -
    there is no settings flag that gates it.  This test varies several
    settings (health_enabled=False, max_concurrency=1) that might plausibly
    be suspected of short-circuiting the leader, and asserts leader_count
    is still exactly 1 - proving the unconditional wiring in
    ``src/taskq/worker/_bootstrap.py``.
    """
    varied_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10.0",
            "TASKQ_TERMINATION_GRACE_PERIOD": "60.0",
            "TASKQ_LOCK_LEASE": "45.0",
            "TASKQ_HEARTBEAT_INTERVAL": "5.0",
            "TASKQ_MAX_CONCURRENCY": "1",
            "TASKQ_HEALTH_ENABLED": "false",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("worker_main_leader"),
        }
    )
    with _use_test_harness(varied_settings) as h:
        await _main(varied_settings)

    assert h.leader_count == 1


async def test_wiring_shape_backend_instance_identity(settings: WorkerSettings) -> None:
    """Same backend instance is passed to every sibling (single-source-of-truth DoD)."""
    backend: Backend = cast(Backend, FakeBackend())
    worker_id_val = new_uuid()
    captured_backends: list[Backend] = []

    def _capture_install(
        loop: asyncio.AbstractEventLoop,
        deps: WorkerDeps,
        wid: UUID,
        sh_ev: asyncio.Event,
        esc_ev: asyncio.Event,
        _backend: Backend,
        holder: list[asyncio.Task[int]],
    ) -> None:
        captured_backends.append(_backend)
        _fake_install_with_holder(loop, sh_ev, holder)

    async def _capture_notify(
        deps: WorkerDeps, _backend: Backend, shutdown: asyncio.Event, worker_id: UUID
    ) -> None:
        captured_backends.append(_backend)

    async def _capture_producer(*args: object, **kwargs: object) -> None:
        if "backend" in kwargs:
            captured_backends.append(kwargs["backend"])  # type: ignore[arg-type]

    async def _capture_consumer(*args: object, **kwargs: object) -> None:
        if "backend" in kwargs:
            captured_backends.append(kwargs["backend"])  # type: ignore[arg-type]

    async def _fake_register(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
        return worker_id_val

    async def _fake_leader_run(shutdown: asyncio.Event) -> None:
        pass

    deps = _stub_deps(settings)

    with ExitStack() as stack:
        stack.enter_context(patch("taskq.worker._bootstrap.PostgresBackend", return_value=backend))
        mock_open = stack.enter_context(patch("taskq.worker._bootstrap.open_worker_deps"))
        mock_open.return_value.__aenter__ = AsyncMock(return_value=deps)
        mock_open.return_value.__aexit__ = _fake_open_worker_deps_exit(deps)
        stack.enter_context(patch("taskq.worker.run.register_worker", side_effect=_fake_register))
        stack.enter_context(
            patch("taskq.worker._bootstrap.install_signal_handlers", side_effect=_capture_install)
        )
        stack.enter_context(patch("taskq.worker._bootstrap.heartbeat_loop", new_callable=AsyncMock))
        stack.enter_context(
            patch("taskq.worker._bootstrap.notify_listener_loop", side_effect=_capture_notify)
        )
        mock_leader_cls = stack.enter_context(patch("taskq.worker._bootstrap.MaintenanceLeader"))
        mock_leader_instance = MagicMock()
        mock_leader_instance.run.side_effect = _fake_leader_run
        mock_leader_cls.return_value = mock_leader_instance
        stack.enter_context(patch("taskq.worker.run.producer_loop", side_effect=_capture_producer))
        stack.enter_context(
            patch("taskq.worker.run.consumer_loop_stub", side_effect=_capture_consumer)
        )
        stack.enter_context(patch("taskq.worker.run.deregister_worker", new_callable=AsyncMock))

        result = await _main(settings)

    assert result == 0
    assert len(captured_backends) == 5  # install, notify, producer, 2x consumer
    for i in range(1, len(captured_backends)):
        assert captured_backends[0] is captured_backends[i]


# ── Single orchestrator entry point ─────────────────────────────────


async def test_main_does_not_call_orchestrate_shutdown(settings: WorkerSettings) -> None:
    """_main MUST not call orchestrate_shutdown directly."""
    with ExitStack() as stack:
        stack.enter_context(_use_test_harness(settings))
        mock_orch = stack.enter_context(patch("taskq.worker.shutdown.orchestrate_shutdown"))
        result = await _main(settings)

    assert result == 0
    assert mock_orch.call_count == 0


# ── Exit code retrieval from holder ─────────────────────────────────


async def test_exit_code_zero_and_one_from_holder(settings: WorkerSettings) -> None:
    """_main returns holder's task value."""

    async def _run_with_exit(value: int) -> int:
        with _use_test_harness(settings, exit_value=value):
            return await _main(settings)

    assert await _run_with_exit(0) == 0
    assert await _run_with_exit(1) == 1


async def test_exit_code_zero_when_holder_empty(settings: WorkerSettings) -> None:
    """_main returns 0 when orchestrator_holder is empty."""
    with _use_test_harness(settings, set_shutdown=True) as h:

        def _install_no_holder(
            loop: asyncio.AbstractEventLoop,
            deps: WorkerDeps,
            wid: UUID,
            sh_ev: asyncio.Event,
            esc_ev: asyncio.Event,
            backend: Backend,
            holder: list[asyncio.Task[int]],
        ) -> None:
            h.install_count += 1
            h.captured_backends.append(backend)
            h.captured_holder.append(holder)
            sh_ev.set()  # signal shutdown but do not append to holder

        h.install_fn = _install_no_holder  # type: ignore[assignment]
        result = await _main(settings)

    assert result == 0


# ── Signal handler installation order ───────────────────────────────


async def test_install_signal_handlers_called_after_deps_and_backend(
    settings: WorkerSettings,
) -> None:
    """install_signal_handlers called after register_worker."""
    import taskq.worker._bootstrap as bootstrap_mod
    import taskq.worker.run as run_mod

    with _use_test_harness(settings) as h:

        def _probe_register(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
            h.probe.append("register")
            return h.worker_id

        def _probe_install(
            loop: asyncio.AbstractEventLoop,
            deps: WorkerDeps,
            wid: UUID,
            sh_ev: asyncio.Event,
            esc_ev: asyncio.Event,
            backend: Backend,
            holder: list[asyncio.Task[int]],
        ) -> None:
            h.probe.append("install")
            _fake_install_with_holder(loop, sh_ev, holder)

        # Override the harness-level patches with probe functions
        with ExitStack() as inner:
            inner.enter_context(
                patch.object(run_mod, "register_worker", side_effect=_probe_register)
            )
            inner.enter_context(
                patch.object(bootstrap_mod, "install_signal_handlers", side_effect=_probe_install)
            )
            result = await _main(settings)

    assert result == 0
    assert h.probe == ["register", "install"]


# ── Failure isolation ───────────────────────────────────────────────


async def test_sibling_raises_exceptiongroup_propagates(settings: WorkerSettings) -> None:
    """Sibling raises mid-run: ExceptionGroup propagates."""
    fake_exc = RuntimeError("heartbeat boom")

    with _use_test_harness(settings, set_shutdown=False) as h:
        h.heartbeat_exc = fake_exc

        with pytest.raises(ExceptionGroup) as exc_info:  # type: ignore[reportGeneralTypeIssues]
            await _main(settings)

        eg = exc_info.value
        assert len(eg.exceptions) == 1
        assert eg.exceptions[0] is fake_exc

    assert h.install_count >= 1
    assert h.dereg_count == 1


# ── DI scope teardown on every startup exit path ────────────────────


class _ProcessScopedResource:
    """PROCESS-scoped provider; its release is the teardown ledger's evidence."""


class _SecondProcessScopedResource:
    """A second PROCESS-scoped provider (LIFO order inside the scope)."""


class _ThreadScopedResource:
    """THREAD-scoped provider."""


class _LoopScopedResource:
    """LOOP-scoped provider."""


class _InterruptedScopedResource:
    """The provider whose factory fails or is cancelled during bootstrap."""


def _register_released_provider[P](
    registry: ProviderRegistry,
    provider_type: type[P],
    scope: Scope,
    marker: str,
    teardown_order: list[str],
) -> None:
    """Register an async-generator provider that records *marker* on release."""

    async def _factory() -> AsyncIterator[P]:
        yield provider_type()
        teardown_order.append(marker)

    registry.register_factory(provider_type, scope, _factory)


def _register_scope_providers(registry: ProviderRegistry, teardown_order: list[str]) -> None:
    """One released provider per scope."""
    _register_released_provider(
        registry, _ProcessScopedResource, Scope.PROCESS, "process", teardown_order
    )
    _register_released_provider(
        registry, _ThreadScopedResource, Scope.THREAD, "thread", teardown_order
    )
    _register_released_provider(registry, _LoopScopedResource, Scope.LOOP, "loop", teardown_order)


def _tap_scope_shutdown(monkeypatch: pytest.MonkeyPatch, lifecycle: list[str]) -> None:
    """Record each DI scope's shutdown entry point, then run the real teardown.

    ``shutdown`` is where a scope releases its providers; recording the call
    proves the bootstrap registered it exactly once and in stack order.
    """

    def _tap(scope_cls: type[ProcessScope | ThreadScope | LoopScope], marker: str) -> None:
        real_shutdown = scope_cls.shutdown

        async def _recording_shutdown(self: ProcessScope | ThreadScope | LoopScope) -> None:
            lifecycle.append(marker)
            await real_shutdown(self)

        monkeypatch.setattr(scope_cls, "shutdown", _recording_shutdown)

    _tap(ProcessScope, "process")
    _tap(ThreadScope, "thread")
    _tap(LoopScope, "loop")


def _tap_workflow_deps_teardown(monkeypatch: pytest.MonkeyPatch, lifecycle: list[str]) -> None:
    """Make the worker workflow-capable and record its deps release.

    The projection and collectors are stubbed empty: this module proves the
    teardown order, the flows suites own what gets projected.
    """
    import taskq.workflows._worker_execution as wf_execution

    monkeypatch.setattr(wf_execution, "workflow_execution_capable", lambda: True)
    monkeypatch.setattr(wf_execution, "project_workflow_actor_configs", list)
    monkeypatch.setattr(wf_execution, "collect_workflow_rate_limits", lambda registry: ([], []))
    monkeypatch.setattr(wf_execution, "collect_workflow_reservations", lambda registry: ([], []))
    monkeypatch.setattr(wf_execution, "workflow_deps_factory_count", lambda: 0)

    async def _teardown_worker_workflow_state(worker_id: UUID) -> None:
        del worker_id
        lifecycle.append("workflow-deps")

    monkeypatch.setattr(
        wf_execution, "teardown_worker_workflow_state", _teardown_worker_workflow_state
    )


@pytest.mark.parametrize(
    ("failed_scope", "expected_teardown"),
    [
        (Scope.PROCESS, ["second-process", "process"]),
        (Scope.THREAD, ["thread", "second-process", "process"]),
        (Scope.LOOP, ["loop", "thread", "second-process", "process"]),
    ],
    ids=["process", "thread", "loop"],
)
async def test_provider_failure_mid_bootstrap_tears_down_opened_di_scopes(
    settings: WorkerSettings,
    failed_scope: Scope,
    expected_teardown: list[str],
) -> None:
    """A factory failure releases every provider already opened, in LIFO
    order, and propagates before worker registration or consumption."""
    teardown_order: list[str] = []
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)
    _register_released_provider(
        registry, _SecondProcessScopedResource, Scope.PROCESS, "second-process", teardown_order
    )
    failure = RuntimeError(f"{failed_scope.name} provider factory exploded")

    async def _exploding_provider() -> _InterruptedScopedResource:
        raise failure

    registry.register_factory(_InterruptedScopedResource, failed_scope, _exploding_provider)

    with _use_test_harness(settings) as h:
        with pytest.raises(RuntimeError) as exc_info:
            await _main(settings, _registry=registry)

        assert exc_info.value is failure
        assert h.register_count == 0
        assert h.consumer_count == 0

    assert teardown_order == expected_teardown


@pytest.mark.parametrize(
    ("cancelled_scope", "expected_teardown"),
    [
        (Scope.PROCESS, ["process"]),
        (Scope.THREAD, ["thread", "process"]),
        (Scope.LOOP, ["loop", "thread", "process"]),
    ],
    ids=["process", "thread", "loop"],
)
async def test_bootstrap_cancellation_tears_down_opened_di_scopes(
    settings: WorkerSettings,
    cancelled_scope: Scope,
    expected_teardown: list[str],
) -> None:
    """Cancelling any scope's bootstrap releases every provider already
    opened, in LIFO order, and lets the cancellation propagate."""
    teardown_order: list[str] = []
    provider_entered = asyncio.Event()
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)

    async def _parked_provider() -> _InterruptedScopedResource:
        provider_entered.set()
        await asyncio.Event().wait()
        return _InterruptedScopedResource()

    registry.register_factory(_InterruptedScopedResource, cancelled_scope, _parked_provider)

    with _use_test_harness(settings) as h:
        worker = asyncio.create_task(_main(settings, _registry=registry))
        await asyncio.wait_for(provider_entered.wait(), timeout=30.0)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker

        assert h.register_count == 0
        assert h.consumer_count == 0

    assert teardown_order == expected_teardown


async def test_actor_config_drift_after_bootstrap_tears_down_opened_di_scopes(
    settings: WorkerSettings,
) -> None:
    """A post-bootstrap startup refusal (actor-config drift) releases every
    scope that opened, in LIFO order, and the refusal still propagates."""
    from pydantic import BaseModel

    from taskq import actor
    from taskq.exceptions import ActorConfigDriftError, ActorConfigDriftList

    teardown_order: list[str] = []
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)

    class _Payload(BaseModel):
        value: str = "ok"

    @actor(name="di_scope_teardown_child")
    async def _child(payload: _Payload) -> None:
        del payload

    async def _raising_drift(*args: object, **kwargs: object) -> None:
        raise ActorConfigDriftList(
            (
                ActorConfigDriftError(
                    actor=_child.name,
                    field="metadata",
                    registered={"cap": 1},
                    stored={"cap": 2},
                ),
            )
        )

    with (
        _use_test_harness(settings),
        patch("taskq.worker._bootstrap.sync_actor_config", new=_raising_drift),
        pytest.raises(ActorConfigDriftList),
    ):
        await _main(settings, actor_registry={_child.name: _child}, _registry=registry)

    assert teardown_order == ["loop", "thread", "process"]


@pytest.mark.parametrize(
    ("patch_target", "wrapped"),
    [
        ("taskq.worker.run.register_worker", False),
        ("taskq.worker._bootstrap.refresh_subscribed_queue_caps", True),
    ],
    ids=["register-worker", "queue-cap-reconcile"],
)
async def test_post_bootstrap_startup_failure_tears_down_opened_di_scopes(
    settings: WorkerSettings,
    patch_target: str,
    wrapped: bool,
) -> None:
    """A required startup step failing after bootstrap releases all scopes;
    queue-cap reconciliation retains its original failure as the cause."""
    teardown_order: list[str] = []
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)
    failure = RuntimeError("required startup step failed")

    async def _failing_startup_step(*args: object, **kwargs: object) -> None:
        raise failure

    with (
        _use_test_harness(settings) as h,
        patch(patch_target, new=_failing_startup_step),
        pytest.raises(RuntimeError) as exc_info,
    ):
        await _main(settings, _registry=registry)

    assert h.consumer_count == 0

    propagated = exc_info.value.__cause__ if wrapped else exc_info.value
    assert propagated is failure
    assert teardown_order == ["loop", "thread", "process"]


@pytest.mark.parametrize(
    "patch_target",
    [
        "taskq.worker.run.register_worker",
        "taskq.worker._bootstrap.refresh_subscribed_queue_caps",
    ],
    ids=["register-worker", "queue-cap-reconcile"],
)
async def test_post_bootstrap_startup_cancellation_tears_down_opened_di_scopes(
    settings: WorkerSettings,
    patch_target: str,
) -> None:
    """Cancelling a required post-bootstrap startup step releases all scopes
    and propagates the cancellation rather than converting it to an error."""
    teardown_order: list[str] = []
    startup_step_entered = asyncio.Event()
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)

    async def _parked_startup_step(*args: object, **kwargs: object) -> None:
        startup_step_entered.set()
        await asyncio.Event().wait()

    with _use_test_harness(settings) as h, patch(patch_target, new=_parked_startup_step):
        worker = asyncio.create_task(_main(settings, _registry=registry))
        await asyncio.wait_for(startup_step_entered.wait(), timeout=30.0)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker

    assert h.consumer_count == 0

    assert teardown_order == ["loop", "thread", "process"]


async def test_graceful_shutdown_tears_down_di_scopes_once_in_lifo_order(
    settings: WorkerSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clean shutdown runs each scope's teardown exactly once, in the
    documented order: workflow deps -> loop -> thread -> process -> deps stack."""
    # The workflow-deps leg of the order only exists on a flows-enabled worker.
    settings.workflows_enabled = True
    teardown_order: list[str] = []
    lifecycle: list[str] = []
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)
    _tap_scope_shutdown(monkeypatch, lifecycle)
    _tap_workflow_deps_teardown(monkeypatch, lifecycle)

    with _use_test_harness(settings) as h:
        deps = h.deps
        assert deps is not None and deps._exit_stack is not None
        deps._exit_stack.callback(lifecycle.append, "worker-deps")

        assert await _main(settings, _registry=registry) == 0

    assert teardown_order == ["loop", "thread", "process"]
    assert lifecycle == ["workflow-deps", "loop", "thread", "process", "worker-deps"]


async def test_runtime_failure_tears_down_di_scopes_in_lifo_order(
    settings: WorkerSettings,
) -> None:
    """A sibling crash drains the TaskGroup, releases every DI scope in LIFO
    order, and preserves the original sibling failure in the ExceptionGroup."""
    teardown_order: list[str] = []
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)
    failure = RuntimeError("heartbeat failed during runtime")

    with _use_test_harness(settings, set_shutdown=False) as h:
        h.heartbeat_exc = failure
        with pytest.raises(ExceptionGroup) as exc_info:
            await _main(settings, _registry=registry)

    assert exc_info.value.exceptions == (failure,)
    assert teardown_order == ["loop", "thread", "process"]


async def test_runtime_cancellation_tears_down_di_scopes_in_lifo_order(
    settings: WorkerSettings,
) -> None:
    """External cancellation drains the running siblings, releases every DI
    scope in LIFO order, and reaches the caller as CancelledError."""
    teardown_order: list[str] = []
    consumer_started = asyncio.Event()
    registry = ProviderRegistry()
    _register_scope_providers(registry, teardown_order)

    async def _mark_consumer_started(*args: object, **kwargs: object) -> None:
        consumer_started.set()

    with _use_test_harness(settings, set_shutdown=False) as h:
        h.consumer_side_effect = _mark_consumer_started
        worker = asyncio.create_task(_main(settings, _registry=registry))
        await asyncio.wait_for(consumer_started.wait(), timeout=30.0)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker

    assert teardown_order == ["loop", "thread", "process"]


# ── register_worker SQL shape ───────────────────────────────────────


async def test_register_worker_insert_shape(settings: WorkerSettings) -> None:
    """register_worker issues INSERT with validation, returns UUID4, timeout 2.0."""
    mock_conn = AsyncMock()
    mock_pool = MagicMock()
    mock_pool.acquire.return_value.__aenter__ = AsyncMock(return_value=mock_conn)
    mock_pool.acquire.return_value.__aexit__ = AsyncMock(return_value=None)

    result = await register_worker(mock_pool, settings)

    assert isinstance(result, UUID)
    mock_pool.acquire.assert_called_once_with(timeout=2.0)
    mock_conn.execute.assert_called_once()
    call_args = mock_conn.execute.call_args
    sql: str = call_args[0][0]
    assert 'INSERT INTO "taskq".workers' in sql
    params = call_args[0][1:]
    assert params[0] == result
    assert isinstance(params[1], str)  # hostname
    assert isinstance(params[2], int)  # pid
    assert params[3] == ["default"]


async def test_register_worker_metadata_carries_binding_concurrency(
    settings: WorkerSettings,
) -> None:
    """The workers-row metadata reports the capacity the worker runs at.

    ``settings.max_concurrency`` sizes ``local_queue`` and bounds every
    dispatch, so the registration write carries it in the row's metadata
    next to ``notify_enabled`` - a fleet's effective parallelism stays
    queryable from the database without introspection into worker code.
    """
    mock_conn = AsyncMock()
    mock_pool = MagicMock()
    mock_pool.acquire.return_value.__aenter__ = AsyncMock(return_value=mock_conn)
    mock_pool.acquire.return_value.__aexit__ = AsyncMock(return_value=None)

    await register_worker(mock_pool, settings)

    call_args = mock_conn.execute.call_args
    params = call_args[0][1:]
    metadata: dict[str, object] = json.loads(params[6])
    assert metadata["max_concurrency"] == settings.max_concurrency == 2, (
        "the metadata must track settings.max_concurrency - the number that "
        f"sizes local_queue and bounds every dispatch; wrote {metadata}"
    )
    assert "notify_enabled" in metadata
    # the metadata carries `workflow_execution` — the value read (`::boolean`),
    # never a key-existence probe: the key is stamped on every worker's row,
    # the value is the capability.
    assert metadata["workflow_execution"] is False


async def test_register_worker_metadata_carries_workflow_execution_stamp(
    settings: WorkerSettings,
) -> None:
    """The capable boot's stamp: `workflow_execution=True` rides the
    workers row's metadata — the claim fence's execution leg reads it as
    data (one pkey probe per round), so a flow row is claimable only by a
    worker whose boot projected its workflow actor definitions."""
    mock_conn = AsyncMock()
    mock_pool = MagicMock()
    mock_pool.acquire.return_value.__aenter__ = AsyncMock(return_value=mock_conn)
    mock_pool.acquire.return_value.__aexit__ = AsyncMock(return_value=None)

    await register_worker(mock_pool, settings, workflow_execution=True)

    params = mock_conn.execute.call_args[0][1:]
    metadata: dict[str, object] = json.loads(params[6])
    assert metadata["workflow_execution"] is True, (
        f"the capable boot must stamp workflow_execution=True; wrote {metadata}"
    )


async def test_register_worker_mocked_timeout_raises(settings: WorkerSettings) -> None:
    """register_worker raises on pool acquire timeout."""
    mock_pool = MagicMock()
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=TimeoutError("pool exhausted"))
    cm.__aexit__ = AsyncMock()
    mock_pool.acquire.return_value = cm

    with pytest.raises(TimeoutError):
        await register_worker(mock_pool, settings)


async def test_register_worker_oserror_raises(settings: WorkerSettings) -> None:
    """register_worker raises on OSError."""
    mock_pool = MagicMock()
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=OSError("connection lost"))
    cm.__aexit__ = AsyncMock()
    mock_pool.acquire.return_value = cm

    with pytest.raises(OSError):
        await register_worker(mock_pool, settings)


async def test_main_records_the_workflow_capability_on_deps(
    settings: WorkerSettings,
    monkeypatch: Any,
) -> None:
    """_main propagates the boot-resolved workflow capability onto deps.

    The live re-registration repairs restore the row from
    ``deps.workflow_execution_capable`` - if the boot never records the
    resolved capability there, a reaped workflow-capable worker would be
    silently restored as vanilla (the claim fence would park its flow
    rows fail-closed forever) with every other check green. The pin is on
    the boot's assignment, so dropping or mis-scoping it fails here
    instead of downgrading the worker in production.
    """
    import taskq.workflows._worker_execution as _wf_exec

    # Pin the resolution itself, so the assignment is what's under test:
    # a capable boot (the real projection/collectors are the flows tests'
    # subject; empty stubs keep this file's DB-free harness intact) and a
    # vanilla boot must land on deps as the value register_worker saw.
    monkeypatch.setattr(_wf_exec, "workflow_execution_capable", lambda: True)
    monkeypatch.setattr(_wf_exec, "project_workflow_actor_configs", list)
    monkeypatch.setattr(_wf_exec, "collect_workflow_rate_limits", lambda registry: ([], []))
    monkeypatch.setattr(_wf_exec, "collect_workflow_reservations", lambda registry: ([], []))
    with _use_test_harness(settings) as h:
        await _main(settings)
    assert h.deps is not None
    assert h.deps.workflow_execution_capable is True

    monkeypatch.setattr(_wf_exec, "workflow_execution_capable", lambda: False)
    with _use_test_harness(settings) as h:
        await _main(settings)
    assert h.deps is not None
    assert h.deps.workflow_execution_capable is False


# ── deregister_worker runs in try/finally ────────────────────────────


async def test_deregister_worker_called_on_happy_path(settings: WorkerSettings) -> None:
    """deregister_worker called exactly once with registered UUID."""
    with _use_test_harness(settings) as h:
        result = await _main(settings)

    assert result == 0
    assert h.dereg_count == 1


async def test_deregister_worker_called_after_sibling_raises(
    settings: WorkerSettings,
) -> None:
    """deregister_worker still called when a sibling raises."""
    with _use_test_harness(settings, set_shutdown=False) as h:
        h.heartbeat_exc = RuntimeError("boom")

        with pytest.raises(ExceptionGroup):
            await _main(settings)

    assert h.dereg_count == 1


# ── deregister_worker timeout uniformity ────────────────────────────


async def test_deregister_worker_delete_shape(settings: WorkerSettings) -> None:
    """deregister_worker uses pool.acquire with timeout 2.0, issues DELETE."""
    mock_conn = AsyncMock()
    mock_pool = MagicMock()
    mock_pool.acquire.return_value.__aenter__ = AsyncMock(return_value=mock_conn)
    mock_pool.acquire.return_value.__aexit__ = AsyncMock(return_value=None)

    wid = new_uuid()
    await deregister_worker(mock_pool, settings, wid)

    mock_pool.acquire.assert_called_once_with(timeout=2.0)
    mock_conn.execute.assert_called_once()
    call_args = mock_conn.execute.call_args
    sql: str = call_args[0][0]
    assert 'DELETE FROM "taskq".workers' in sql
    assert call_args[0][1] == wid


async def test_deregister_worker_returns_on_timeout(settings: WorkerSettings) -> None:
    """deregister_worker logs warning and returns False (unconfirmed) on
    timeout - the row's fate stays unknown, the backstop decides."""
    mock_pool = MagicMock()
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=TimeoutError("pool exhausted"))
    cm.__aexit__ = AsyncMock()
    mock_pool.acquire.return_value = cm

    with structlog.testing.capture_logs() as captured:
        outcome = await deregister_worker(mock_pool, settings, new_uuid())
    assert outcome is False, "a swallowed transient failure must report unconfirmed, not None/True"
    warnings = [e for e in captured if e["event"] == "deregister_worker_failed"]
    assert len(warnings) == 1, f"the timeout warning did not fire exactly once: {captured!r}"


async def test_deregister_worker_returns_on_oserror(settings: WorkerSettings) -> None:
    """deregister_worker logs warning and returns False (unconfirmed) on
    a connection loss - never raising into shutdown."""
    mock_pool = MagicMock()
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=OSError("connection lost"))
    cm.__aexit__ = AsyncMock()
    mock_pool.acquire.return_value = cm

    with structlog.testing.capture_logs() as captured:
        outcome = await deregister_worker(mock_pool, settings, new_uuid())
    assert outcome is False, "a swallowed connection loss must report unconfirmed"
    warnings = [e for e in captured if e["event"] == "deregister_worker_failed"]
    assert len(warnings) == 1, (
        f"the connection-loss warning did not fire exactly once: {captured!r}"
    )


# ── deregister outcome contract: the finally gate and the backstop retry ──


class _DeleteReportingPool:
    """Stub asyncpg.Pool that drives the REAL deregister_worker.

    Every acquire hands out a conn whose DELETE reports ``DELETE 1``,
    unless a transient outage is armed for the first execute (the
    dominant transient class: pool-acquire timeout / conn loss, a
    ``TimeoutError`` is a TRANSIENT_PG_ERRORS member).
    """

    def __init__(self, *, transient_first_execute: bool = False) -> None:
        self.delete_calls = 0
        self.transient_first_execute = transient_first_execute

    def acquire(self, timeout: float | None = None) -> "_DeleteReportingAcquire":
        return _DeleteReportingAcquire(self)


class _DeleteReportingAcquire:
    """``pool.acquire(timeout=...)`` stand-in: the async-conn context."""

    def __init__(self, pool: _DeleteReportingPool) -> None:
        self._pool = pool

    async def __aenter__(self) -> "_DeleteReportingConn":
        return _DeleteReportingConn(self._pool)

    async def __aexit__(self, *exc: object) -> None:
        return None


class _DeleteReportingConn:
    """Stub asyncpg.Connection whose execute speaks asyncpg's DELETE status.

    The dispatcher pool is read elsewhere in the bootstrap too (the
    migration-ledger probe, the seed clock); those reads degrade on the
    empty answers a duck-typed stub gives, so ``fetch``/``fetchval``
    return them and only the DELETE status is crafted.
    """

    def __init__(self, pool: _DeleteReportingPool) -> None:
        self._pool = pool

    async def execute(self, *args: object, **kwargs: object) -> str:
        sql = args[0] if args else ""
        # Count only the workers DELETE; any other statement (the cron
        # re-enable UPDATE, a seed clock read) is not a deregister
        # attempt and answers with its own benign tag.
        if not (isinstance(sql, str) and "DELETE FROM" in sql and ".workers" in sql):
            return "UPDATE 0"
        self._pool.delete_calls += 1
        if self._pool.transient_first_execute and self._pool.delete_calls == 1:
            raise TimeoutError("pool-acquire timeout simulated at the first deregister")
        return "DELETE 1"

    async def fetch(self, *args: object, **kwargs: object) -> list[object]:
        return []

    async def fetchval(self, *args: object, **kwargs: object) -> None:
        return None


async def _real_deregister(pool: object, s: WorkerSettings, wid: UUID) -> object:
    """Route the harness's deregister seam through the REAL
    deregister_worker (the test module's import is bound before the
    harness patches ``taskq.worker.run.deregister_worker``), so the pins
    below exercise the production swallow-and-report contract, not a
    stand-in for it."""
    return await deregister_worker(pool, s, wid)  # type: ignore[arg-type]


async def test_clean_shutdown_deregisters_once_confirmed_and_clears_flag(
    settings: WorkerSettings,
) -> None:
    """Full clean boot-then-shutdown: the row is deleted exactly once.

    The finally's own deregister is the only attempt on the clean path:
    it reports the DELETE confirmed (``DELETE 1`` -> ``True``), the flag
    clears in the finally, and the deps-teardown backstop must not fire
    at all. A mutation that lets the backstop fire on top of a confirmed
    delete doubles the DELETE for nothing; a mutation that leaves the
    flag set on the clean path is caught by the same two asserts.
    """
    pool = _DeleteReportingPool()
    with _use_test_harness(settings) as h:
        assert h.deps is not None
        h.deps.dispatcher_pool = pool  # type: ignore[assignment]
        h.dereg_side_effect = _real_deregister
        result = await _main(settings)

    assert result == 0
    assert pool.delete_calls == 1
    assert h.deps is not None
    assert h.deps.registered_worker_id is None


async def test_transient_failed_deregister_is_retried_by_the_backstop(
    settings: WorkerSettings,
) -> None:
    """A transient-failed finally-deregister leaves the delete to the backstop.

    The finally's deregister hits a transient failure; the real
    deregister_worker swallows it internally and reports ``False`` without
    raising (the dominant failure class would otherwise clear the flag in
    the finally and strand the row until the staleness sweep). The flag
    stays set, so the deps-teardown backstop genuinely retries the DELETE
    against a pool that has recovered: the second execute is that retry's
    delete, and the retry's confirmation clears the flag.
    """
    pool = _DeleteReportingPool(transient_first_execute=True)
    with _use_test_harness(settings) as h:
        assert h.deps is not None
        h.deps.dispatcher_pool = pool  # type: ignore[assignment]
        h.dereg_side_effect = _real_deregister
        result = await _main(settings)

    assert result == 0
    # The finally's failed attempt, then the backstop's retry - not one
    # attempt whose outcome was discarded, and not a third attempt.
    assert pool.delete_calls == 2
    assert h.deps is not None
    assert h.deps.registered_worker_id is None


# ── Test seam ───────────────────────────────────────────────────────


async def test_local_queue_seed_jobs_consumed(settings: WorkerSettings) -> None:
    """_local_queue_seed jobs are consumed by consumer stubs before _main returns."""
    consumed_jobs: list[UUID] = []
    stop_after: int = 2
    job_a = _make_job(actor="actor_a")
    job_b = _make_job(actor="actor_b")

    async def _consumer_recording(
        deps: WorkerDeps,
        local_queue: asyncio.Queue[JobRow],
        shutdown_event: asyncio.Event,
        *,
        backend: Backend,
        worker_id: UUID,
        stub_work_timeout: float = 60.0,
        slot_freed_event: asyncio.Event | None = None,
    ) -> None:
        while not shutdown_event.is_set():
            try:
                job: JobRow = local_queue.get_nowait()
            except asyncio.QueueEmpty:
                shutdown_event.set()
                return
            consumed_jobs.append(job.id)
            nonlocal stop_after
            stop_after -= 1
            if stop_after <= 0:
                shutdown_event.set()
                return

    with _use_test_harness(settings, set_shutdown=False) as h:
        h.consumer_side_effect = _consumer_recording  # type: ignore[assignment]
        result = await _main(settings, _local_queue_seed=[job_a, job_b])

    assert result == 0
    assert len(consumed_jobs) == 2
    assert consumed_jobs == [job_a.id, job_b.id]


# ── Cleanup failure does not mask exit code ─────────────────────────


async def test_cleanup_failure_does_not_mask_shutdown_outcome(
    settings: WorkerSettings,
) -> None:
    """deregister_worker raising in the cleanup never masks the exit code.

    The fake raises on every attempt (it bypasses the real
    deregister_worker's internal transient swallow), so this pins the
    whole log-and-suppress chain: the TaskGroup's finally suppresses the
    first raise, the flag stays set, and the deps-teardown backstop
    retries - which suppresses the identical re-raise. Two attempts, no
    crash, the holder's exit code untouched.
    """
    with _use_test_harness(settings) as h:

        async def _failing_dereg(pool: object, s: WorkerSettings, wid: UUID) -> None:
            raise OSError("cleanup failed")

        h.dereg_side_effect = _failing_dereg  # type: ignore[assignment]
        result = await _main(settings)

    assert result == 0
    assert h.dereg_count == 2


# ── worker_main process entry point ──────────────────────────────────


def test_worker_main_runs_under_asyncio_runner_and_returns_exit_code(
    settings: WorkerSettings,
) -> None:
    """worker_main wraps _main in an asyncio.Runner and returns its result.

    _main itself is patched out - this test exercises the ``worker_main``
    wrapper (Runner construction/teardown, cron_registry resolution,
    setup_logging call) in isolation from the real bootstrap sequence.
    """
    captured_kwargs: dict[str, object] = {}

    with _patch_main_recording(captured_kwargs, exit_code=7):
        result = worker_main(settings, cron_registry=[])

    assert result == 7
    assert captured_kwargs["_cron_registry"] == []


def test_worker_main_uses_get_registered_crons_when_cron_registry_omitted(
    settings: WorkerSettings,
) -> None:
    """worker_main falls back to get_registered_crons() when cron_registry is None."""
    with (
        _patch_main_recording({}),
        patch("taskq.scheduler.get_registered_crons", return_value=[]) as mock_get_registered_crons,
    ):
        result = worker_main(settings)

    assert result == 0
    mock_get_registered_crons.assert_called_once()


def test_worker_main_forwards_connections_to_main(settings: WorkerSettings) -> None:
    """worker_main(connections=…) forwards the exact WorkerConnections object
    to _main - identity is the contract (managed-identity hook point)."""
    sentinel = WorkerConnections()
    captured: dict[str, object] = {}

    with _patch_main_recording(captured):
        result = worker_main(settings, cron_registry=[], connections=sentinel)

    assert result == 0
    assert captured["connections"] is sentinel


def test_worker_main_forwards_actor_fire_policies_to_main(settings: WorkerSettings) -> None:
    policies = {"remote_actor": ActorFirePolicy(singleton=True, max_pending=3)}
    captured: dict[str, object] = {}

    with _patch_main_recording(captured):
        result = worker_main(settings, cron_registry=[], actor_fire_policies=policies)

    assert result == 0
    assert captured["actor_fire_policies"] is policies


def test_worker_main_forwards_default_actor_fire_policies_to_main(
    settings: WorkerSettings,
) -> None:
    captured: dict[str, object] = {}

    with _patch_main_recording(captured):
        result = worker_main(settings, cron_registry=[])

    assert result == 0
    assert captured["actor_fire_policies"] is None


async def test_worker_main_async_forwards_actor_fire_policies_to_main(
    settings: WorkerSettings,
) -> None:
    policies = {"remote_actor": ActorFirePolicy(singleton=True, max_pending=3)}
    captured: dict[str, object] = {}

    with _patch_main_recording(captured):
        result = await worker_main_async(settings, cron_registry=[], actor_fire_policies=policies)

    assert result == 0
    assert captured["actor_fire_policies"] is policies


async def test_worker_main_async_forwards_default_actor_fire_policies_to_main(
    settings: WorkerSettings,
) -> None:
    captured: dict[str, object] = {}

    with _patch_main_recording(captured):
        result = await worker_main_async(settings, cron_registry=[])

    assert result == 0
    assert captured["actor_fire_policies"] is None


async def test_main_projects_actor_registry_when_actor_fire_policies_omitted(
    settings: WorkerSettings,
) -> None:
    from taskq import actor
    from taskq.testing.actor import EmptyPayload

    @actor(
        name="local_projected_actor",
        singleton=True,
        max_pending=5,
        priority=2,
        start_to_close=timedelta(seconds=30),
        tags=["nightly"],
    )
    async def local_actor(payload: EmptyPayload) -> None:
        del payload

    with (
        _use_test_harness(settings) as h,
        patch("taskq.worker._bootstrap.sync_actor_config", new=AsyncMock(return_value=None)),
        patch(
            "taskq.worker._bootstrap.read_stored_queue_assignments",
            new=AsyncMock(return_value={}),
        ),
        patch("taskq.worker._bootstrap.list_actor_configs", new=AsyncMock(return_value=[])),
    ):
        result = await _main(settings, actor_registry={local_actor.name: local_actor})

    assert result == 0
    assert h.leader_init_kwargs is not None
    assert h.leader_init_kwargs["actor_policies"] == {
        local_actor.name: project_actor_fire_policy(local_actor)
    }


async def test_main_merges_supplied_fire_policies_over_local_projection(
    settings: WorkerSettings,
) -> None:
    from taskq import actor
    from taskq.testing.actor import EmptyPayload

    @actor(name="local_overridden_actor", singleton=True, max_pending=2, priority=1)
    async def local_overridden(payload: EmptyPayload) -> None:
        del payload

    @actor(name="local_kept_actor", max_pending=4, priority=3, tags=["kept"])
    async def local_kept(payload: EmptyPayload) -> None:
        del payload

    override = ActorFirePolicy(
        singleton=False,
        max_pending=7,
        priority=4,
        start_to_close=timedelta(seconds=5),
        schedule_to_close_interval=timedelta(minutes=1),
        tags=("remote",),
    )
    remote = ActorFirePolicy(singleton=True, max_pending=3, priority=6, tags=("fleet",))
    supplied = {local_overridden.name: override, "remote_only_actor": remote}

    with (
        _use_test_harness(settings) as h,
        patch("taskq.worker._bootstrap.sync_actor_config", new=AsyncMock(return_value=None)),
        patch(
            "taskq.worker._bootstrap.read_stored_queue_assignments",
            new=AsyncMock(return_value={}),
        ),
        patch("taskq.worker._bootstrap.list_actor_configs", new=AsyncMock(return_value=[])),
    ):
        result = await _main(
            settings,
            actor_registry={
                local_overridden.name: local_overridden,
                local_kept.name: local_kept,
            },
            actor_fire_policies=supplied,
        )

        supplied["remote_only_actor"] = ActorFirePolicy()
        delivered = h.leader_init_kwargs["actor_policies"] if h.leader_init_kwargs else None

    assert result == 0
    assert delivered == {
        local_overridden.name: override,
        local_kept.name: project_actor_fire_policy(local_kept),
        "remote_only_actor": remote,
    }


async def test_main_accepts_actor_fire_policies_without_actor_registry(
    settings: WorkerSettings,
) -> None:
    remote = ActorFirePolicy(singleton=True, max_pending=2, priority=5, tags=("nightly",))
    supplied = {"remote_only_actor": remote}

    with _use_test_harness(settings) as h:
        result = await _main(settings, actor_fire_policies=supplied)

        supplied["remote_only_actor"] = ActorFirePolicy()
        delivered = h.leader_init_kwargs["actor_policies"] if h.leader_init_kwargs else None

    assert result == 0
    assert delivered == {"remote_only_actor": remote}


async def test_main_passes_none_when_registry_and_fire_policies_are_both_absent(
    settings: WorkerSettings,
) -> None:
    with _use_test_harness(settings) as h:
        result = await _main(settings)

    assert result == 0
    assert h.leader_init_kwargs is not None
    assert h.leader_init_kwargs["actor_policies"] is None


@pytest.mark.parametrize(
    ("supplied", "error", "match"),
    [
        pytest.param(["not-a-mapping"], TypeError, "must be a mapping", id="non-mapping"),
        pytest.param(
            {1: ActorFirePolicy()}, TypeError, "keys must be actor name", id="non-string-key"
        ),
        pytest.param({"": ActorFirePolicy()}, ValueError, "non-empty actor name", id="empty-key"),
        pytest.param(
            {"actor": object()},
            TypeError,
            "must provide singleton, max_pending",
            id="missing-contract",
        ),
        pytest.param(
            {"actor": {"singleton": True, "max_pending": None}},
            TypeError,
            "must provide singleton, max_pending",
            id="mapping-value",
        ),
    ],
)
async def test_main_rejects_invalid_actor_fire_policies_before_opening_pools(
    settings: WorkerSettings,
    supplied: object,
    error: type[Exception],
    match: str,
) -> None:
    with (
        patch("taskq.worker._bootstrap.open_worker_deps") as open_worker_deps,
        pytest.raises(error, match=match),
    ):
        await _main(settings, actor_fire_policies=supplied)  # type: ignore[arg-type]  # Why: deliberate runtime-invalid inputs bypass the signature.

    open_worker_deps.assert_not_called()


# ── Watchdog settings wiring ────────────────────────────────────────


async def test_main_applies_every_documented_watchdog_knob() -> None:
    """Every watchdog knob must reach the object that honours it.

    The guide documents eight tunables. A knob that is documented but not
    plumbed is worse than a missing one: an operator raising a budget on a
    starved host would believe they had widened a terminal detector when
    they had not. Deliberately non-default values, so a hardcoded constant
    cannot pass by coincidence.
    """
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("watchdog_knobs"),
            "TASKQ_MAX_CONCURRENCY": "1",
            "TASKQ_TERMINATION_GRACE_PERIOD": "77.0",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "1.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "1.0",
            # Lease sized so the deliberately-large 111s lag budget sits
            # inside it (111 + 10 < 150): the lag-lease invariant must not
            # reject the non-default knob values under test.
            "TASKQ_LOCK_LEASE": "150.0",
            "TASKQ_WATCHDOG_TICK_GRACE_FACTOR": "9.0",
            "TASKQ_WATCHDOG_STALE_FLOOR": "42.0",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "3.5",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "111.0",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "4.5",
            "TASKQ_WATCHDOG_LOOP_LAG_STARTUP_GRACE": "222.0",
            "TASKQ_WATCHDOG_DUMP_INTERVAL": "6.5",
        }
    )
    lag_kwargs: dict[str, object] = {}
    shutdown_kwargs: dict[str, object] = {}
    watchdog_loop_kwargs: dict[str, object] = {}

    class _SpyLag:
        def __init__(self, *args: object, **kwargs: object) -> None:
            lag_kwargs.update(kwargs)

        def start(self) -> None:
            pass

        def stop(self) -> None:
            pass

    class _SpyShutdown:
        def __init__(self, *args: object, **kwargs: object) -> None:
            shutdown_kwargs.update(kwargs)

        def start(self) -> None:
            pass

        async def cancel(self) -> None:
            pass

    async def _spy_watchdog_loop(*args: object, **kwargs: object) -> None:
        watchdog_loop_kwargs.update(kwargs)

    with _use_test_harness(settings) as h, ExitStack() as stack:
        stack.enter_context(patch("taskq.worker._bootstrap.LoopLagWatchdog", _SpyLag))
        stack.enter_context(patch("taskq.worker._bootstrap.ShutdownWatchdog", _SpyShutdown))
        stack.enter_context(patch("taskq.worker._bootstrap.loop_watchdog_loop", _spy_watchdog_loop))
        result = await _main(settings)

    assert result == 0
    assert h.deps is not None
    # Staleness budget inputs land on the shared LoopLiveness.
    assert h.deps.liveness.grace_factor == 9.0
    assert h.deps.liveness.stale_floor == 42.0
    # Detector 4 (thread).
    assert lag_kwargs["budget"] == 111.0
    assert lag_kwargs["warn_budget"] == 4.5
    assert lag_kwargs["startup_grace"] == 222.0
    assert lag_kwargs["poll_interval"] == 3.5
    # Detector 1 reuses termination_grace_period as its deadline.
    assert shutdown_kwargs["deadline"] == 77.0
    assert shutdown_kwargs["dump_interval"] == 6.5
    # Detector 2 sweep cadence.
    assert watchdog_loop_kwargs["check_interval"] == 3.5


async def _capture_bootstrapped_enqueuer(settings: WorkerSettings, actor_ref: Any) -> Any:
    """Run the real bootstrap and return the enqueuer its consumer receives."""
    from taskq.client._enqueuer import SubJobEnqueuer

    captured_enqueuers: list[SubJobEnqueuer] = []
    with _use_test_harness(settings) as h, ExitStack() as stack:

        async def _capture_di_consumer(*args: object, **kwargs: object) -> None:
            enq = kwargs.get("enqueuer")
            assert isinstance(enq, SubJobEnqueuer)
            captured_enqueuers.append(enq)
            if h.shutdown_event is not None:
                await h.shutdown_event.wait()

        stack.enter_context(
            patch("taskq.worker._bootstrap.sync_actor_config", new=AsyncMock(return_value=[]))
        )
        stack.enter_context(
            patch(
                "taskq.worker._bootstrap.read_stored_queue_assignments",
                new=AsyncMock(return_value={}),
            )
        )
        stack.enter_context(
            patch("taskq.worker.run.di_consumer_loop", side_effect=_capture_di_consumer)
        )
        result = await _main(settings, actor_registry={actor_ref.name: actor_ref})

    assert result == 0
    assert len(captured_enqueuers) == 1
    return captured_enqueuers[0]


async def test_main_wires_idempotency_key_max_bytes_into_worker_enqueuer() -> None:
    """Worker bootstrap forwards ``settings.idempotency_key_max_bytes`` into
    the ``SubJobEnqueuer`` handed to ``di_consumer_loop``."""
    from pydantic import BaseModel

    from taskq import actor

    class _SamplePayload(BaseModel):
        value: str = "ok"

    @actor(name="bootstrap_idem_child")
    async def _child(payload: _SamplePayload) -> None:
        del payload

    lowered_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("idem_bound"),
            "TASKQ_MAX_CONCURRENCY": "1",
            "TASKQ_IDEMPOTENCY_KEY_MAX_BYTES": "64",
        }
    )

    enqueuer = await _capture_bootstrapped_enqueuer(lowered_settings, _child)

    assert enqueuer.idempotency_max_bytes == 64
    # 100 bytes passes the default 1024-byte ceiling, proving the configured
    # 64-byte ceiling is actively enforced on the worker's live enqueuer.
    with pytest.raises(ValueError, match="at most 64 UTF-8 bytes"):
        await enqueuer.enqueue(_child, _SamplePayload(), idempotency_key="k" * 100)


async def test_main_wires_actor_defaults_into_worker_enqueuer() -> None:
    """The real bootstrap gives its consumer enqueuer the configured
    actor-defaults mode; resolution behaviour is covered on that public type."""
    from pydantic import BaseModel

    from taskq import actor

    class _SamplePayload(BaseModel):
        value: str = "ok"

    @actor(name="bootstrap_actor_defaults_child")
    async def _child(payload: _SamplePayload) -> None:
        del payload

    stored_settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("actor_defaults"),
            "TASKQ_MAX_CONCURRENCY": "1",
            "TASKQ_ACTOR_DEFAULTS": "stored",
        }
    )

    enqueuer = await _capture_bootstrapped_enqueuer(stored_settings, _child)

    assert enqueuer.actor_defaults == "stored"


@pytest.mark.parametrize(
    ("env_value", "expected_warn"),
    [(None, True), ("true", False)],
    ids=["default_warns", "opt_in_suppresses_warning"],
)
async def test_main_wires_allow_autonomous_sub_enqueues_into_worker_enqueuer(
    env_value: str | None, expected_warn: bool
) -> None:
    """The real bootstrap gives its consumer enqueuer the configured
    autonomous-fallback warning mode: default on, opt-in silences it."""
    from pydantic import BaseModel

    from taskq import actor

    class _SamplePayload(BaseModel):
        value: str = "ok"

    @actor(name="bootstrap_autonomous_sub_enqueue_child")
    async def _child(payload: _SamplePayload) -> None:
        del payload

    raw = {
        "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
        "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path(
            f"autonomous_sub_enqueues_{env_value or 'default'}"
        ),
        "TASKQ_MAX_CONCURRENCY": "1",
    }
    if env_value is not None:
        raw["TASKQ_ALLOW_AUTONOMOUS_SUB_ENQUEUES"] = env_value
    configured_settings = WorkerSettings.load_from_dict(raw)

    enqueuer = await _capture_bootstrapped_enqueuer(configured_settings, _child)

    assert enqueuer.warn_on_autonomous_fallback is expected_warn


# ── Watchdog disarm ordering ────────────────────────────────────────


async def test_watchdogs_disarmed_only_after_taskgroup_drains(
    settings: WorkerSettings,
) -> None:
    """The watchdogs must outlive the TaskGroup's exit.

    Detector 1 exists to bound exactly that exit: a sibling that swallows
    its cancellation wedges ``TaskGroup.__aexit__``, which is where the
    original 120 s silent hang happened. Disarming the watchdogs before
    the group drains makes the detector dead code on the only path that
    matters, so the drain window must fall strictly between arming and
    disarming.
    """
    order: list[str] = []

    class _SpyShutdownWatchdog:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def start(self) -> None:
            order.append("armed")

        async def cancel(self) -> None:
            order.append("disarmed")

    class _SpyLagWatchdog:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        def start(self) -> None:
            pass

        def stop(self) -> None:
            order.append("lag-disarmed")

    with _use_test_harness(settings, set_shutdown=False) as h:

        async def _slow_winddown(*args: object, **kwargs: object) -> None:
            # Signal shutdown, then take time to actually wind down - the
            # window in which __aexit__ is waiting and detector 1 must
            # still be armed.
            assert h.shutdown_event is not None
            h.shutdown_event.set()
            await asyncio.sleep(0.05)
            order.append("sibling-drained")

        h.consumer_side_effect = _slow_winddown  # type: ignore[assignment]
        with ExitStack() as stack:
            stack.enter_context(
                patch("taskq.worker._bootstrap.ShutdownWatchdog", _SpyShutdownWatchdog)
            )
            stack.enter_context(patch("taskq.worker._bootstrap.LoopLagWatchdog", _SpyLagWatchdog))
            result = await _main(settings)

    assert result == 0
    assert order.index("sibling-drained") < order.index("disarmed"), (
        f"watchdog disarmed before the group drained: {order}"
    )
    assert order.index("sibling-drained") < order.index("lag-disarmed"), (
        f"lag watchdog disarmed before the group drained: {order}"
    )


# ── until_idle drain monitor wiring ────────────────────────────────────


@contextlib.asynccontextmanager
async def _patch_orchestrate_for_drain(work_seconds: float = 0.0):
    """Patch orchestrate_shutdown in both namespaces.

    drain.py and shutdown.py each import orchestrate_shutdown at module
    level, so both references must be patched for the drain monitor's
    create_task to invoke the mock.
    """

    async def _mock_orchestrate(
        deps: object,
        settings: object,
        worker_id: object,
        shutdown_event: asyncio.Event,
        escalate_event: object,
        *,
        backend: object,
    ) -> int:
        try:
            await asyncio.sleep(work_seconds)
        finally:
            shutdown_event.set()
        return 0

    with (
        patch("taskq.worker.drain.orchestrate_shutdown", side_effect=_mock_orchestrate),
        patch("taskq.worker.shutdown.orchestrate_shutdown", side_effect=_mock_orchestrate),
    ):
        yield


async def test_until_idle_spawns_drain_monitor(settings: WorkerSettings) -> None:
    """_main with until_idle=True spawns the drain monitor as a sibling."""
    with _use_test_harness(settings, set_shutdown=False) as h:
        h.backend.count_active_jobs = AsyncMock(return_value=0)  # type: ignore[attr-defined]
        async with _patch_orchestrate_for_drain():
            result = await _main(
                settings,
                until_idle=True,
                idle_settle_window=0.1,
                idle_poll_interval=0.1,
                idle_max_runtime=5.0,
            )
    assert result == 0
    assert len(h.captured_holder[0]) == 1  # type: ignore[arg-type]


async def test_until_idle_exit_code_3_on_failures(settings: WorkerSettings) -> None:
    """_main with until_idle=True and drain_failures > 0 exits 3."""
    with _use_test_harness(settings, set_shutdown=False) as h:
        h.backend.count_active_jobs = AsyncMock(return_value=0)  # type: ignore[attr-defined]
        assert h.deps is not None
        h.deps.drain_failures = 1
        async with _patch_orchestrate_for_drain():
            result = await _main(
                settings,
                until_idle=True,
                idle_settle_window=0.1,
                idle_poll_interval=0.1,
                idle_max_runtime=5.0,
            )
    assert result == 3


async def test_until_idle_exit_code_4_on_timeout(settings: WorkerSettings) -> None:
    """_main with until_idle=True and idle_max_runtime exceeded exits 4."""
    with _use_test_harness(settings, set_shutdown=False) as h:
        h.backend.count_active_jobs = AsyncMock(return_value=10)  # type: ignore[attr-defined]
        async with _patch_orchestrate_for_drain():
            result = await _main(
                settings,
                until_idle=True,
                idle_settle_window=10.0,
                idle_poll_interval=0.1,
                idle_max_runtime=0.3,
            )
    assert result == 4
    assert len(h.captured_holder[0]) == 1  # type: ignore[arg-type]


async def test_without_until_idle_no_drain_monitor(settings: WorkerSettings) -> None:
    """_main without until_idle does not spawn the drain monitor."""
    with _use_test_harness(settings, set_shutdown=True):
        result = await _main(settings)
    assert result == 0


# ── ready_event: the in-process startup signal ───────────────────────


async def test_ready_event_is_unset_through_startup_and_raised_once_siblings_run(
    settings: WorkerSettings,
) -> None:
    """``ready_event`` is raised at the live-loop boundary, not during boot.

    A caller that enqueues on this signal can only be correct if readiness
    trails every startup step and every sibling spawn. Registration and health
    startup see the event clear; the drain monitor is also created clear and
    entered with it raised. The entry observation proves no ``await``
    intervenes after the final spawn: one would let the sibling run first.
    """
    import taskq.worker.run as run_mod

    ready_event = asyncio.Event()
    drain_entered = asyncio.Event()
    observed: dict[str, bool] = {}

    with _use_test_harness(settings, set_shutdown=False) as h:

        async def _record_registration(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
            observed["registration"] = ready_event.is_set()
            return h.worker_id

        async def _record_health_start(server: object, deps: WorkerDeps) -> None:
            observed["health_start"] = ready_event.is_set()

        async def _record_drain_entry() -> None:
            observed["drain_entry"] = ready_event.is_set()
            drain_entered.set()
            assert h.shutdown_event is not None
            await h.shutdown_event.wait()

        def _record_drain_spawn(*args: object, **kwargs: object) -> Coroutine[Any, Any, None]:
            observed["drain_spawn"] = ready_event.is_set()
            return _record_drain_entry()

        with (
            patch.object(run_mod, "register_worker", side_effect=_record_registration),
            patch("taskq.worker._bootstrap.HealthServer.start", new=_record_health_start),
            patch("taskq.worker.drain.drain_monitor_loop", new=_record_drain_spawn),
        ):
            worker = asyncio.create_task(
                _main(
                    settings,
                    until_idle=True,
                    idle_settle_window=60.0,
                    idle_poll_interval=0.1,
                    idle_max_runtime=60.0,
                    ready_event=ready_event,
                )
            )
            try:
                async with asyncio.timeout(5.0):
                    await drain_entered.wait()
                assert ready_event.is_set() is True
                assert observed == {
                    "registration": False,
                    "health_start": False,
                    "drain_spawn": False,
                    "drain_entry": True,
                }
                assert h.shutdown_event is not None
                h.shutdown_event.set()
                assert await worker == 0
            finally:
                if not worker.done():
                    worker.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await worker


async def test_ready_event_stays_unset_when_startup_fails_before_the_live_loop(
    settings: WorkerSettings,
) -> None:
    """A failing boot leaves ``ready_event`` unset: the caller learns from the task.

    Raising it in a ``finally`` would hand a waiter a green light for a
    worker that never reached the loop, the hang this parameter removes
    traded for a silent half-started worker.
    """
    import taskq.worker.run as run_mod

    ready_event = asyncio.Event()

    async def _failing_register(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
        raise RuntimeError("workers table unavailable")

    with (
        _use_test_harness(settings),
        patch.object(run_mod, "register_worker", side_effect=_failing_register),
        pytest.raises(RuntimeError, match="workers table unavailable"),
    ):
        await _main(settings, ready_event=ready_event)

    assert ready_event.is_set() is False


async def test_ready_event_from_previous_run_does_not_mark_restart_ready(
    settings: WorkerSettings,
) -> None:
    """A reused event is cleared before a restarted worker begins bootstrap.

    Embedders can keep one event across worker restarts. Its signal from the
    previous run must not release the next readiness wait before dependencies open.
    """
    ready_event = asyncio.Event()
    ready_event.set()
    ready_during_pool_open: list[bool] = []

    async def _fail_dispatcher_pool() -> Never:
        ready_during_pool_open.append(ready_event.is_set())
        raise RuntimeError("dispatcher pool unavailable")

    connections = WorkerConnections(dispatcher_pool_factory=_fail_dispatcher_pool)
    with (
        patch("taskq.worker._bootstrap.setup_logging", autospec=True),
        pytest.raises(RuntimeError, match="dispatcher pool unavailable"),
    ):
        await worker_main_async(
            settings,
            connections=connections,
            cron_registry=[],
            ready_event=ready_event,
        )

    assert ready_during_pool_open == [False]
    assert ready_event.is_set() is False


async def test_reused_ready_event_waits_for_a_successful_restart(
    settings: WorkerSettings,
) -> None:
    """A second wait cannot complete on the previous successful run's signal."""
    import taskq.worker.run as run_mod

    ready_event = asyncio.Event()
    second_registration_started = asyncio.Event()
    finish_second_registration = asyncio.Event()

    async def _gate_second_registration(pool: object, s: WorkerSettings, **kwargs: object) -> UUID:
        second_registration_started.set()
        await finish_second_registration.wait()
        return new_uuid()

    with patch("taskq.worker._bootstrap.setup_logging", autospec=True):
        with _use_test_harness(settings):
            assert await worker_main_async(settings, cron_registry=[], ready_event=ready_event) == 0
            assert ready_event.is_set()

        with (
            _use_test_harness(settings),
            patch.object(run_mod, "register_worker", side_effect=_gate_second_registration),
        ):
            worker = asyncio.create_task(
                worker_main_async(settings, cron_registry=[], ready_event=ready_event)
            )
            ready_waiter = asyncio.create_task(ready_event.wait())
            try:
                async with asyncio.timeout(5.0):
                    await second_registration_started.wait()
                assert not ready_event.is_set()
                assert not ready_waiter.done()

                finish_second_registration.set()
                async with asyncio.timeout(5.0):
                    done, _ = await asyncio.wait(
                        {ready_waiter, worker}, return_when=asyncio.FIRST_COMPLETED
                    )
                assert ready_waiter in done
                assert ready_event.is_set()
                assert await worker == 0
            finally:
                finish_second_registration.set()
                for task in (ready_waiter, worker):
                    if not task.done():
                        task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task


def test_worker_main_leaves_the_host_signal_disposition_alone(
    settings: WorkerSettings,
) -> None:
    """In-process ``worker_main`` must not mutate the host's SIGTERM
    disposition.

    Why this pin exists: ``worker_main`` must end with a HANDLED
    SIGTERM disposition - an ignored one is correct only for the entrypoints that
    ``sys.exit`` immediately, poison for every other caller. An ignored
    disposition is inherited by every process the host forks from then on
    (exec preserves "ignored", unlike handlers), and the proven failure is
    exact: a test spawning a sleeping child after an in-process
    ``worker_main`` saw that child ignore the helper's SIGTERM, eat the
    full 10s escalation budget, and die to SIGKILL - ``rc == -9`` - on
    every CI lane whose xdist worker had already run one of these
    in-process calls. Reproduced deterministically (the child itself
    reported ``SIG_IGN`` and the 10.0s ladder) before the fix; the drain's
    verdict guard now lives at the entrypoints (the taskq worker command,
    the e2e and system-e2e worker entries), where the next act is the
    process's own death, and this pin holds the library honest.
    """
    disposition_before = signal.getsignal(signal.SIGTERM)
    blocked_before = _sigterm_mask()

    async def _fake_main(*args: object, **kwargs: object) -> int:
        return 0

    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        assert worker_main(settings, cron_registry=[]) == 0

    assert signal.getsignal(signal.SIGTERM) is disposition_before
    if blocked_before is not None:
        assert _sigterm_mask() == blocked_before, (
            "a library caller must come back with its signal mask untouched too: a "
            "blocked SIGTERM is inherited across fork/exec exactly as an ignored "
            "disposition is, leaving a spawned child unable to receive its stop signal"
        )


@pytest.mark.skipif(
    not hasattr(signal, "pthread_sigmask"),
    reason="requires POSIX signal masks and asyncio's Unix event loop",
)
def test_worker_main_ignore_sigterm_on_exit_leaves_sigterm_ignored_and_unblocked(
    settings: WorkerSettings,
) -> None:
    """``ignore_sigterm_on_exit=True`` ends with SIGTERM ignored, not blocked.

    The flag's contract for a dedicated worker process: a stop signal landing
    anywhere between the worker returning and ``sys.exit`` - the loop's close,
    the interpreter's exit path, its thread joins - must not replace the
    drain's verdict with ``-15``. Blocking alone would defer that signal into
    the exit and still kill the process, the mask must be restored, and it must
    be restored *after* the ``SIG_IGN`` install or a pending blocked SIGTERM is
    delivered on unblock.
    """

    async def _fake_main(*args: object, **kwargs: object) -> int:
        # The worker's real loop installs a SIGTERM handler; the close is what
        # rewrites the disposition, and this pin is about the ordering around
        # that rewrite.
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, lambda: None)
        return 0

    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        assert worker_main(settings, cron_registry=[], ignore_sigterm_on_exit=True) == 0

    assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN, (
        "a redundant stop signal after the drain must not kill the process: the "
        "entrypoint's remaining work is its own exit, and the drain's verdict is "
        "the exit status"
    )
    blocked_after = _sigterm_mask()
    if blocked_after is not None:
        assert signal.SIGTERM not in blocked_after, (
            "the guard must unblock SIGTERM before returning: a leaked block is "
            "inherited across fork/exec and the child never sees its stop signal"
        )


@pytest.mark.skipif(
    not hasattr(signal, "pthread_sigmask"),
    reason="requires POSIX signal masks and asyncio's Unix event loop",
)
async def test_worker_main_async_ignore_sigterm_on_exit_hands_back_an_ignored_sigterm(
    settings: WorkerSettings,
) -> None:
    """``worker_main_async(..., ignore_sigterm_on_exit=True)`` guards its handover.

    The loop belongs to the caller, so the guard runs where the coroutine
    returns: this loop's own SIGTERM handler is removed (a later ``loop.close()``
    finds nothing to reset to ``SIG_DFL``), the disposition is set to
    ``SIG_IGN``, and the mask is restored. What the caller does next - closing a
    pool, dumping a profile, exiting - then runs with SIGTERM ignored.
    """
    loop = asyncio.get_running_loop()

    async def _fake_main(*args: object, **kwargs: object) -> int:
        loop.add_signal_handler(signal.SIGTERM, lambda: None)
        return 0

    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        assert await worker_main_async(settings, cron_registry=[], ignore_sigterm_on_exit=True) == 0

    assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN
    blocked_after = _sigterm_mask()
    if blocked_after is not None:
        assert signal.SIGTERM not in blocked_after
    assert loop.remove_signal_handler(signal.SIGTERM) is False, (
        "the loop must no longer hold a SIGTERM handler after the handover: "
        "loop.close() rewrites the disposition of every handler it still holds, "
        "which would put SIG_DFL back over the guard's SIG_IGN"
    )


async def test_worker_main_async_ignore_sigterm_tolerates_unsupported_loop_handlers(
    settings: WorkerSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The no-signal-handler loop fallback must still install SIG_IGN.

    Windows' event loops implement ``add_signal_handler`` /
    ``remove_signal_handler`` by raising ``NotImplementedError``. The worker's
    normal installer already treats that as an unsupported optional feature;
    the exit guard must not turn the same platform limitation into a failed
    worker exit before its documented SIG_IGN fallback runs.
    """

    async def _fake_main(*args: object, **kwargs: object) -> int:
        return 0

    class _NoSignalHandlerLoop:
        def remove_signal_handler(self, sig: signal.Signals) -> bool:
            raise NotImplementedError

    monkeypatch.setattr("taskq.worker._bootstrap._main", _fake_main)
    monkeypatch.setattr(
        "taskq.worker._bootstrap.asyncio.get_running_loop",
        lambda: _NoSignalHandlerLoop(),
    )
    # Model the platform without pthread_sigmask as well as the loop without
    # signal handlers. The production fallback explicitly supports both.
    monkeypatch.setattr("taskq.worker._bootstrap.signal.pthread_sigmask", None, raising=False)

    assert await worker_main_async(settings, cron_registry=[], ignore_sigterm_on_exit=True) == 0
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_IGN


# ── Entrypoint verdicts and the guard's documented scope ───────────────


def test_aad_worker_mode_propagates_the_drain_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``examples/fastapi_app/aad.py``'s worker mode must exit with the verdict.

    The example is the Azure/AAD deployment entrypoint operators copy. A
    verdict that is discarded cannot be preserved: ``worker_main``'s ``3``
    (failed jobs in drain mode) and ``4`` (idle-max-runtime exceeded) must
    reach the process exit status.
    """
    import sys
    import types

    from examples.fastapi_app import aad

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@localhost/db",
            "TASKQ_SCHEMA_NAME": "public",
        }
    )

    class _StubCredential:
        pass

    azure_aio = types.ModuleType("azure.identity.aio")
    azure_aio.DefaultAzureCredential = _StubCredential  # type: ignore[attr-defined]  # Why: the stub module stands in for the optional azure package.
    azure_pkg = types.ModuleType("azure")
    azure_identity = types.ModuleType("azure.identity")
    monkeypatch.setitem(sys.modules, "azure", azure_pkg)
    monkeypatch.setitem(sys.modules, "azure.identity", azure_identity)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", azure_aio)
    monkeypatch.setattr(aad, "WorkerSettings", types.SimpleNamespace(load=lambda: settings))
    monkeypatch.setattr(aad, "worker_main", lambda *a, **kw: 3)
    monkeypatch.setattr(sys, "argv", ["aad.py", "worker"])

    with pytest.raises(SystemExit) as exited:
        aad.main()

    assert exited.value.code == 3, (
        "the worker mode discarded worker_main's exit code: a drain that failed "
        f"jobs (3) exits {exited.value.code!r}, so the container reports success"
    )


_PROCESS_SIGTERM_WITH_MASKED_MAIN = """
import signal, sys, threading, time

signal.signal(signal.SIGTERM, signal.SIG_DFL)


def _straggler() -> None:
    time.sleep(30.0)


threading.Thread(target=_straggler, daemon=True).start()
signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
sys.stdout.write("ready\\n")
sys.stdout.flush()
time.sleep(30.0)
"""


@pytest.mark.skipif(
    not hasattr(signal, "pthread_sigmask"),
    reason="requires POSIX signal masks",
)
def test_the_exit_guard_mask_is_per_thread() -> None:
    """The documented guard scope is real: a straggler can still take SIGTERM.

    ``ignore_sigterm_on_exit`` masks SIGTERM in the calling thread while
    ``asyncio`` has put ``SIG_DFL`` back on the process-global disposition. A
    process-directed SIGTERM in that window is delivered to any thread that
    does not block it, so the guarantee is scoped to a process with no other
    live threads at exit.
    """
    import subprocess
    import sys
    import time

    child = subprocess.Popen(  # noqa: S603  # Why: fixed interpreter + literal script, no shell, no external input.
        [sys.executable, "-c", _PROCESS_SIGTERM_WITH_MASKED_MAIN],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready", "child never reached its masked state"
        child.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and child.poll() is None:
            time.sleep(0.01)
        rc = child.poll()
        assert rc is not None, "the child outlived its SIGTERM: no thread took it"
        assert rc == -signal.SIGTERM, (
            f"expected the default action (rc == {int(-signal.SIGTERM)}), got {rc}: a "
            "blocked main thread shielded the process while an unblocked thread "
            "was live, so the guard's per-thread scope claim would be wrong"
        )
    finally:
        if child.poll() is None:  # pragma: no cover - only on a failed expectation
            child.kill()
        child.wait()


#: Drive an entrypoint's own ``__main__`` with the worker bootstrap faked out,
#: and deliver a SIGTERM at the exact instant ``asyncio`` rewrites SIGTERM's
#: disposition to SIG_DFL (``remove_signal_handler`` is what does it). The
#: signal is process-directed: only the guard's mask can keep it from landing
#: on the default disposition.
_LATE_SIGTERM_PRELUDE = """
import asyncio, asyncio.unix_events, os, signal, sys

_sent = False
_orig_remove = asyncio.unix_events._UnixSelectorEventLoop.remove_signal_handler


def _hooked_remove(self, sig):
    global _sent
    res = _orig_remove(self, sig)
    if sig == signal.SIGTERM and not _sent:
        _sent = True
        os.kill(os.getpid(), signal.SIGTERM)
    return res


asyncio.unix_events._UnixSelectorEventLoop.remove_signal_handler = _hooked_remove

import taskq.worker._bootstrap as _bootstrap
import taskq.worker.run as _run


async def _fake_main(*args, **kwargs):
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, lambda: None)
    return 0


_bootstrap._main = _fake_main
_run._main = _fake_main

import runpy

try:
    runpy.run_module({module!r}, run_name="__main__")
except SystemExit as exc:
    sys.exit(exc.code)
"""

#: The rewired entrypoints that drive the worker in this process and whose
#: module is importable outside the e2e container image.
_ENTRYPOINT_MODULES = [
    "tests._worker_harness",
    "tests._worker_harness_consv",
    "tests._worker_harness_consv2",
    "tests.system_e2e._kill_entry",
    "tests.system_e2e._wf_entry",
    "tests.system_e2e._worker_entry",
    "tests.system_e2e._emit_saturation_worker",
    "tests.system_e2e._wf_diag_entry",
]


@pytest.mark.skipif(
    not hasattr(signal, "pthread_sigmask"),
    reason="requires POSIX signal masks and asyncio's Unix event loop",
)
@pytest.mark.parametrize("module", _ENTRYPOINT_MODULES)
def test_entrypoint_keeps_its_verdict_when_sigterm_lands_in_the_close(module: str) -> None:
    """A SIGTERM inside the loop's close must not replace the drain verdict.

    Every rewired ``run_worker_to_exit`` /
    ``worker_main_async(ignore_sigterm_on_exit=True)`` entrypoint must survive
    a signal delivered after the drain returned and exit with that verdict
    instead of ``-15``.
    """
    import os
    import subprocess
    import sys

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = {
        **os.environ,
        # Prefer this worktree's ``src`` so the child imports the checkout
        # under test, not an unrelated parent checkout's installed package.
        "PYTHONPATH": os.pathsep.join([os.path.join(repo_root, "src"), repo_root]),
        "TASKQ_PG_DSN": "postgresql://u:p@localhost/db",
        "TASKQ_ENVIRONMENT": "dev",
        "TASKQ_WATCHDOG_ENABLED": "false",
    }
    proc = subprocess.run(  # noqa: S603  # Why: fixed interpreter + generated script naming a module in this repo.
        [sys.executable, "-c", _LATE_SIGTERM_PRELUDE.format(module=module)],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, (
        f"{module} exited rc={proc.returncode} on a SIGTERM delivered inside the loop "
        f"close: the guard did not preserve the drain verdict. stderr={proc.stderr!r}"
    )


# ── Embedded host logging opt-out (configure_logging=False) ────────────


def _settings_with_logging(
    *,
    log_level: str = "INFO",
    log_events_level: str = "info",
    log_format: str = "json",
) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "30.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "10.0",
            "TASKQ_TERMINATION_GRACE_PERIOD": "60.0",
            "TASKQ_LOCK_LEASE": "45.0",
            "TASKQ_HEARTBEAT_INTERVAL": "5.0",
            "TASKQ_MAX_CONCURRENCY": "2",
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("worker_logging"),
            "TASKQ_LOG_LEVEL": log_level,
            "TASKQ_LOG_EVENTS_LEVEL": log_events_level,
            "TASKQ_LOG_FORMAT": log_format,
        }
    )


@contextmanager
def _opt_out_warning_records() -> Generator[list[logging.LogRecord], None, None]:
    """Record every stdlib record reaching root handlers while the block runs -
    the channel the ``configure_logging=False`` bootstrap diagnostics ride."""
    recorded: list[logging.LogRecord] = []

    class _RecordingHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            recorded.append(record)

    handler = _RecordingHandler()
    saved_root_handlers = list(logging.root.handlers)
    logging.root.handlers = [handler]
    logging.root.setLevel(logging.INFO)
    try:
        yield recorded
    finally:
        logging.root.handlers = saved_root_handlers


async def _run_opt_out_bootstrap(worker_settings: WorkerSettings) -> int:
    """Drive ``worker_main_async(configure_logging=False)`` with a stubbed ``_main``."""

    async def _fake_main(*args: object, **kwargs: object) -> int:
        return 0

    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        return await worker_main_async(
            worker_settings,
            cron_registry=[],
            configure_logging=False,
        )


async def test_worker_main_async_configure_logging_false_preserves_host_pipeline() -> None:
    """``configure_logging=False`` preserves host structlog & root handlers while
    applying ``settings.log_level`` to ``"taskq"`` and ``settings.log_events_level``."""
    import io
    import logging

    import taskq.obs as obs_mod

    class _HostBoundLogger(structlog.stdlib.BoundLogger):
        pass

    otel_seen: list[dict[str, object]] = []

    def _host_redaction(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        if "secret" in event_dict:
            event_dict["secret"] = "[REDACTED]"
        return event_dict

    def _host_otel_bridge(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        otel_seen.append(dict(event_dict))
        return event_dict

    host_buf = io.StringIO()
    host_handler = logging.StreamHandler(host_buf)
    host_handler.setFormatter(logging.Formatter("%(message)s"))
    saved_root_handlers = list(logging.root.handlers)
    saved_third_party_level = logging.getLogger("third_party").level
    logging.root.handlers = [host_handler]
    logging.root.setLevel(logging.WARNING)
    logging.getLogger("third_party").setLevel(logging.NOTSET)

    try:
        host_processors: list[structlog.types.Processor] = [
            structlog.stdlib.filter_by_level,
            obs_mod.events_level_filter,
            structlog.stdlib.add_logger_name,
            _host_redaction,
            _host_otel_bridge,
            structlog.processors.JSONRenderer(),
        ]
        host_factory = structlog.stdlib.LoggerFactory()
        structlog.configure(
            processors=host_processors,
            wrapper_class=_HostBoundLogger,
            logger_factory=host_factory,
            cache_logger_on_first_use=False,
        )

        # Pre-seed an earlier programmatic events level to prove WorkerSettings is authoritative.
        obs_mod.set_events_level("debug")
        assert obs_mod.is_debug_events_enabled() is True

        worker_settings = _settings_with_logging(log_level="DEBUG", log_events_level="warning")

        async def _fake_main(*args: object, **kwargs: object) -> int:
            taskq_log = obs_mod.get_logger("taskq.worker.consumer")
            taskq_log.debug("consumer-detail", secret="top-secret")
            taskq_log.info("state-change", secret="hidden")  # dropped by events_level=warning
            taskq_log.warning("job-failed", secret="db-password")

            third_party_log = structlog.get_logger("third_party.http")
            third_party_log.info("noisy-http-info")  # dropped by root WARNING floor
            third_party_log.warning("http-timeout", secret="api-key")
            return 0

        with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
            rc = await worker_main_async(
                worker_settings,
                cron_registry=[],
                configure_logging=False,
            )

        assert rc == 0
        cfg = structlog.get_config()
        assert cfg["processors"] is host_processors
        assert cfg["wrapper_class"] is _HostBoundLogger
        assert cfg["logger_factory"] is host_factory
        assert cfg["cache_logger_on_first_use"] is False
        assert logging.root.handlers == [host_handler]
        assert logging.root.level == logging.WARNING
        assert logging.getLogger("taskq").level == logging.DEBUG
        assert obs_mod.is_logging_configured() is False
        assert obs_mod.get_events_level() == "warning"
        assert obs_mod.is_debug_events_enabled() is False

        rendered = [json.loads(line) for line in host_buf.getvalue().splitlines() if line.strip()]
        assert [r["event"] for r in rendered] == ["consumer-detail", "job-failed", "http-timeout"]
        assert all(r["secret"] == "[REDACTED]" for r in rendered)
        assert [e["event"] for e in otel_seen] == ["consumer-detail", "job-failed", "http-timeout"]
    finally:
        logging.root.handlers = saved_root_handlers
        logging.getLogger("third_party").setLevel(saved_third_party_level)


def test_worker_main_forwards_configure_logging_false() -> None:
    """Synchronous ``worker_main(..., configure_logging=False)`` forwards the opt-out
    identically to ``worker_main_async``."""
    import io
    import logging

    import taskq.obs as obs_mod

    host_buf = io.StringIO()
    host_handler = logging.StreamHandler(host_buf)
    host_handler.setFormatter(logging.Formatter("%(message)s"))
    saved_root_handlers = list(logging.root.handlers)
    logging.root.handlers = [host_handler]
    logging.root.setLevel(logging.ERROR)

    try:
        host_processors: list[structlog.types.Processor] = [
            structlog.stdlib.filter_by_level,
            obs_mod.events_level_filter,
            structlog.processors.JSONRenderer(),
        ]
        structlog.configure(
            processors=host_processors,
            logger_factory=structlog.stdlib.LoggerFactory(),
            cache_logger_on_first_use=False,
        )
        # Programmatically set warning; settings default ("info") must override it.
        obs_mod.set_events_level("warning")
        worker_settings = _settings_with_logging(log_level="INFO", log_events_level="info")

        async def _fake_main(*args: object, **kwargs: object) -> int:
            obs_mod.get_logger("taskq.worker.bootstrap").info("state-change")
            return 0

        with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
            rc = worker_main(worker_settings, cron_registry=[], configure_logging=False)

        assert rc == 0
        assert obs_mod.is_logging_configured() is False
        assert obs_mod.get_events_level() == "info"
        assert logging.root.handlers == [host_handler]
        assert logging.root.level == logging.ERROR
        assert logging.getLogger("taskq").level == logging.INFO
        rendered = [json.loads(line) for line in host_buf.getvalue().splitlines() if line.strip()]
        assert [r["event"] for r in rendered] == ["state-change"]
    finally:
        logging.root.handlers = saved_root_handlers


async def test_worker_main_async_configure_logging_true_default_runs_setup_logging(
    settings: WorkerSettings,
) -> None:
    """Default ``configure_logging=True`` invokes ``setup_logging`` as before."""
    import logging

    import taskq.obs as obs_mod

    async def _fake_main(*args: object, **kwargs: object) -> int:
        return 0

    assert obs_mod.is_logging_configured() is False
    with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
        rc = await worker_main_async(settings, cron_registry=[])

    assert rc == 0
    assert obs_mod.is_logging_configured() is True
    assert logging.root.level == logging.INFO
    assert any(
        isinstance(h, logging.StreamHandler)
        and isinstance(h.formatter, structlog.stdlib.ProcessorFormatter)
        for h in logging.root.handlers
    )


@pytest.mark.parametrize("events_level", ["warning", "off"])
async def test_worker_main_async_configure_logging_false_warns_when_events_level_filter_missing(
    events_level: str,
) -> None:
    """``configure_logging=False`` with ``warning`` or ``off`` emits a warning on
    ``logging.getLogger('taskq')`` when ``events_level_filter`` is absent from the
    host structlog processor chain, without mutating the host chain."""
    import taskq.obs as obs_mod

    host_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    worker_settings = _settings_with_logging(log_level="INFO", log_events_level=events_level)

    with _opt_out_warning_records() as recorded:
        rc = await _run_opt_out_bootstrap(worker_settings)

    assert rc == 0
    assert structlog.get_config()["processors"] is host_processors
    assert obs_mod.events_level_filter not in host_processors
    warnings = [
        r
        for r in recorded
        if r.levelno == logging.WARNING
        and r.name == "taskq"
        and "events-level-filter-not-installed" in r.getMessage()
    ]
    assert len(warnings) == 1, (
        f"expected missing-filter bootstrap warning, got {[r.getMessage() for r in recorded]}"
    )
    assert "events_level_filter" in warnings[0].getMessage()
    # A named factory satisfies the second precondition, so its diagnostic
    # must stay silent here.
    assert not any("events-level-filter-unnamed-logger-factory" in r.getMessage() for r in recorded)


@pytest.mark.parametrize("events_level", ["warning", "off"])
async def test_worker_main_async_configure_logging_false_no_warning_when_filter_installed(
    events_level: str,
) -> None:
    """No bootstrap diagnostic when ``events_level_filter`` is in the host chain
    and the factory is named (``structlog.stdlib.LoggerFactory``)."""
    import taskq.obs as obs_mod

    host_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        obs_mod.events_level_filter,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    worker_settings = _settings_with_logging(log_level="INFO", log_events_level=events_level)

    with _opt_out_warning_records() as recorded:
        rc = await _run_opt_out_bootstrap(worker_settings)

    assert rc == 0
    tokens = ("events-level-filter-not-installed", "events-level-filter-unnamed-logger-factory")
    diagnostics = [r for r in recorded if any(token in r.getMessage() for token in tokens)]
    assert diagnostics == [], (
        f"both preconditions hold, expected no bootstrap warnings, got "
        f"{[r.getMessage() for r in recorded]}"
    )


@pytest.mark.parametrize("events_level", ["info", "debug"])
async def test_worker_main_async_configure_logging_false_no_warning_at_streaming_levels(
    events_level: str,
) -> None:
    """No bootstrap diagnostic when ``log_events_level`` is ``info`` or ``debug``:
    the filter is inert there (its DEBUG_ONLY arm is mirrored by the call
    sites' own ``is_debug_events_enabled()`` gates), so a missing filter is
    not worth a startup warning."""
    host_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    worker_settings = _settings_with_logging(log_level="INFO", log_events_level=events_level)

    with _opt_out_warning_records() as recorded:
        rc = await _run_opt_out_bootstrap(worker_settings)

    assert rc == 0
    tokens = ("events-level-filter-not-installed", "events-level-filter-unnamed-logger-factory")
    diagnostics = [r for r in recorded if any(token in r.getMessage() for token in tokens)]
    assert diagnostics == []


@pytest.mark.parametrize("factory_kind", ["print", "write"])
async def test_worker_main_async_configure_logging_false_warns_on_unnamed_logger_factory(
    factory_kind: str,
) -> None:
    """``PrintLoggerFactory`` / ``WriteLoggerFactory`` loggers carry no ``.name``,
    so an installed ``events_level_filter`` cannot scope them and fails open:
    the opt-out path emits the unnamed-factory diagnostic even though the
    filter is in the chain."""
    import io

    import taskq.obs as obs_mod

    sink = io.StringIO()
    factory: structlog.PrintLoggerFactory | structlog.WriteLoggerFactory = (
        structlog.PrintLoggerFactory(file=sink)
        if factory_kind == "print"
        else structlog.WriteLoggerFactory(file=sink)
    )
    host_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        obs_mod.events_level_filter,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=factory,
        cache_logger_on_first_use=False,
    )
    worker_settings = _settings_with_logging(log_level="INFO", log_events_level="warning")

    with _opt_out_warning_records() as recorded:
        rc = await _run_opt_out_bootstrap(worker_settings)

    assert rc == 0
    warnings = [
        r
        for r in recorded
        if r.levelno == logging.WARNING
        and r.name == "taskq"
        and "events-level-filter-unnamed-logger-factory" in r.getMessage()
    ]
    assert len(warnings) == 1, (
        f"expected unnamed-factory bootstrap warning, got {[r.getMessage() for r in recorded]}"
    )
    assert "events_level_filter" in warnings[0].getMessage()
    # The filter IS installed, so the missing-filter diagnostic must stay silent.
    assert not any("events-level-filter-not-installed" in r.getMessage() for r in recorded)


async def test_worker_main_async_configure_logging_false_warning_survives_taskq_log_level_error() -> (
    None
):
    """The bootstrap diagnostic is emitted before ``settings.log_level`` is
    applied to ``logging.getLogger("taskq")``, so ``TASKQ_LOG_LEVEL=ERROR``
    cannot swallow the startup warning."""
    host_processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=host_processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )
    worker_settings = _settings_with_logging(log_level="ERROR", log_events_level="warning")

    with _opt_out_warning_records() as recorded:
        rc = await _run_opt_out_bootstrap(worker_settings)

    assert rc == 0
    assert logging.getLogger("taskq").level == logging.ERROR
    warnings = [
        r
        for r in recorded
        if r.levelno == logging.WARNING
        and r.name == "taskq"
        and "events-level-filter-not-installed" in r.getMessage()
    ]
    assert len(warnings) == 1, (
        "the missing-filter warning must emit before the 'taskq' logger level "
        f"is raised to ERROR; got {[r.getMessage() for r in recorded]}"
    )


async def test_worker_main_async_configure_logging_false_closes_record_exc_info_with_safe_wrapper() -> (
    None
):
    """A ``configure_logging=False`` host using ``taskq.obs.ExcInfoSafeBoundLogger``
    and a scrubbing processor closes both the rendered message and stdlib
    ``LogRecord.exc_info`` so vendor root handlers never see raw exception text."""
    import logging

    import asyncpg

    import taskq.obs as obs_mod

    canary = "tenant-4417-secret-detail-value"
    diagnostic = "duplicate key value violates unique constraint"
    seen: list[tuple[object, str, str]] = []

    class _ForeignHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append((record.exc_info, record.getMessage(), logging.Formatter().format(record)))

    def _scrub_and_pop_exc_info(
        logger: object, method: str, event_dict: structlog.types.EventDict
    ) -> structlog.types.EventDict:
        parts = obs_mod.safe_exception_parts(event_dict.pop("exc_info", None))
        if parts is not None:
            event_dict.update(parts)
        return event_dict

    foreign = _ForeignHandler()
    saved_root_handlers = list(logging.root.handlers)
    logging.root.handlers = [foreign]
    logging.root.setLevel(logging.INFO)
    try:
        assert "ExcInfoSafeBoundLogger" in obs_mod.__all__
        host_processors: list[structlog.types.Processor] = [
            structlog.stdlib.filter_by_level,
            obs_mod.events_level_filter,
            _scrub_and_pop_exc_info,
            structlog.processors.JSONRenderer(),
        ]
        structlog.configure(
            processors=host_processors,
            wrapper_class=obs_mod.ExcInfoSafeBoundLogger,
            logger_factory=structlog.stdlib.LoggerFactory(),
            cache_logger_on_first_use=False,
        )
        worker_settings = _settings_with_logging(log_level="INFO", log_events_level="info")

        async def _fake_main(*args: object, **kwargs: object) -> int:
            log = obs_mod.get_logger("taskq.worker.heartbeat")
            try:
                exc = asyncpg.exceptions.UniqueViolationError(
                    f'{diagnostic} "jobs_idempotency_key_key"'
                )
                exc.detail = f"Key (idempotency_key)=({canary}) already exists."
                raise exc
            except asyncpg.exceptions.UniqueViolationError:
                log.exception("heartbeat-tick-unexpected-error")
            return 0

        with patch("taskq.worker._bootstrap._main", side_effect=_fake_main):
            rc = await worker_main_async(
                worker_settings,
                cron_registry=[],
                configure_logging=False,
            )

        assert rc == 0
        assert len(seen) == 1
        exc_info, message, formatted = seen[0]
        assert exc_info is None
        assert canary not in message
        assert canary not in formatted
        rendered = json.loads(message)
        assert rendered["event"] == "heartbeat-tick-unexpected-error"
        assert diagnostic in rendered["exception.message"]
        assert canary not in rendered["exception.message"]
        assert canary not in rendered["exception.stacktrace"]
    finally:
        logging.root.handlers = saved_root_handlers

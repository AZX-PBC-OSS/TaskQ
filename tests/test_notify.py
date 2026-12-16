"""Tests for taskq.worker.notify - listener loop, callback, health-check + reconnect.

Why mock asyncpg at the connection level: the rule "Don't mock
asyncpg" applies to SQL behaviour tests. For listener lifecycle tests -
``add_listener`` / ``remove_listener`` / ``execute("SELECT 1")`` / ``close`` /
``is_closed`` - the asyncpg interaction surface is small enough that a
hand-rolled ``MockConnection`` is acceptable and necessary; full integration
with a real PG connection lives in integration tests.
"""

import asyncio
import contextlib
import inspect
import random
import threading
import uuid
from collections.abc import Callable
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest
import structlog.testing
from opentelemetry.metrics import CallbackOptions

from taskq._forkguard import ForkedInheritedProcessError
from taskq._json import dumps_str
from taskq.auth import ReloadSchedule, make_dedicated_conn_factory
from taskq.backend.clock import Clock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import (
    events_channel,
    leader_wake_channel,
    queue_control_channel,
    wake_channel,
    wf_emit_capacity_channel,
    worker_channel,
)
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.testing.otel import attribute_str
from taskq.worker.notify import (
    _active_listeners,
    _connected_lookup,
    _health_check_loop,
    _make_callback,
    _make_events_callback,
    _make_leader_wake_callback,
    _make_worker_events_callback,
    _NotifyEntry,
    _observe_connected,
    _recover_notify_conn,
    _register_listener,
    _set_listener_connected,
    _unregister_listener,
    notify_listener_loop,
    reconnect_notify_conn,
)
from tests._lease_provider import LeaseProvider
from tests._ns_patch import module_ns_proxy

# ---- Helpers ----------------------------------------------------------------------------------------------------------------------

_GRACE = timedelta(seconds=30)

_WORKER_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")


def _mock_conn() -> Mock:
    m = Mock()
    m.add_listener = AsyncMock()
    m.remove_listener = Mock(side_effect=lambda channel, cb: asyncio.sleep(0))
    m.execute = Mock(side_effect=lambda sql, *args: asyncio.sleep(0))
    m.close = AsyncMock()
    m.is_closed = Mock(return_value=False)
    return m


def _make_mock_deps(
    schema_name: str = "taskq_test",
    health_check_interval: float = 0.001,
    reconnect_backoff_initial: float | None = None,
    listener_setup_timeout: float | None = None,
    reload_factory_timeout: float | None = None,
) -> Mock:
    from taskq.settings import WorkerSettings

    settings_dict: dict[str, str] = {
        "pg_dsn": "postgresql://localhost:5432/taskq",
        "schema_name": schema_name,
        "notify_health_check_interval": str(health_check_interval),
    }
    if reconnect_backoff_initial is not None:
        settings_dict["notify_reconnect_backoff_initial"] = str(reconnect_backoff_initial)
    if listener_setup_timeout is not None:
        settings_dict["notify_listener_setup_timeout"] = str(listener_setup_timeout)
    if reload_factory_timeout is not None:
        settings_dict["reload_factory_timeout"] = str(reload_factory_timeout)
    settings = WorkerSettings.load_from_dict(settings_dict)
    deps = Mock()
    deps.settings = settings
    deps.notify_conn = _mock_conn()

    # Default reconnect factory - returns a fresh mock conn. Individual tests
    # override this to assert on the factory being called.
    async def _default_factory() -> object:
        return _mock_conn()

    deps.notify_conn_factory = _default_factory
    deps.leader_conn_factory = None
    # Real values for the fields the reconnect/health-check paths synchronize
    # on - a plain Mock attribute cannot serve as an async context manager.
    deps.notify_reconnect_lock = asyncio.Lock()
    deps.notify_reconnect_fn = None
    deps.owns_notify_conn = True
    return deps


def _make_backend(schema_name: str = "taskq_test") -> PostgresBackend:
    mock_deps = Mock()
    mock_deps.settings.schema_name = schema_name
    mock_deps.worker_pool = Mock()
    mock_clock = Mock(spec=Clock)
    mock_clock.now.return_value = NotImplemented
    mock_clock.monotonic.return_value = 0.0
    return PostgresBackend(
        deps=mock_deps,
        clock=mock_clock,
        cancellation_grace_period=_GRACE,
        cleanup_grace_period=_GRACE,
    )


def _make_channels(
    backend: PostgresBackend, worker_id: uuid.UUID = _WORKER_ID
) -> list[_NotifyEntry]:
    """Build a minimal channels list (wake + events + worker + leader) for
    tests — the real registry shape (`_NotifyEntry` carries the channel, its
    callback, and the per-entry reconnect-backfill flag the reconnect pass
    reads)."""
    from taskq.constants import (
        events_channel,
        leader_wake_channel,
        wake_channel,
        worker_channel,
    )

    schema = "taskq_test"
    return [
        _NotifyEntry(wake_channel(schema), _make_callback(backend), reconnect_backfill=True),
        _NotifyEntry(events_channel(schema), _make_events_callback(backend, worker_id)),
        _NotifyEntry(worker_channel(schema, str(worker_id)), _make_worker_events_callback(backend)),
        _NotifyEntry(leader_wake_channel(schema), _make_leader_wake_callback(backend, worker_id)),
    ]


def _timeout_attempt_logged_and_lock_released(logger_mock: Mock, deps: Mock) -> Callable[[], bool]:
    """Atomic wait predicate for the reconnect-bound tests: the
    ``error_type=TimeoutError`` reconnect attempt was logged AND
    ``notify_reconnect_lock`` is released at the same observed instant.
    Both facts must be sampled by one poll: after the attempt is logged
    the retry loop sleeps its backoff and re-enters reconnect,
    re-acquiring the lock - a separate post-wait lock assertion would
    race that re-entry under load.
    """

    def _check() -> bool:
        attempt_logged = any(
            c.args[0] == "notify-reconnect-attempt" and c.kwargs.get("error_type") == "TimeoutError"
            for c in logger_mock.warning.call_args_list
        )
        return attempt_logged and not deps.notify_reconnect_lock.locked()

    return _check


# ---- Module-state cleanup fixture ----------------------------------------------------------------------------


# The module-global listener bookkeeping (_active_listeners /
# _connected_lookup) is reset around every test by the conftest-level
# _reset_notify_module_globals autouse fixture - this file's former
# file-local copy of that reset was promoted there (with the four other
# identical copies across the notify suites) so every test gets it.


# ---- Listener startup --------------------------------------------------------------------------------------


class TestListenerStartup:
    async def test_add_listener_called_for_all_channels_at_startup(self) -> None:
        """Listener startup calls add_listener for each channel
        (wake, events, per-worker). Sets the connected gauge to 1.
        """
        deps = _make_mock_deps()
        conn = deps.notify_conn
        backend = _make_backend()
        shutdown = asyncio.Event()
        shutdown.set()

        async def _runner() -> None:
            await notify_listener_loop(deps, backend, shutdown, _WORKER_ID)

        await asyncio.wait_for(_runner(), timeout=2.0)

        assert conn.add_listener.call_count == 6
        channels_registered = [c[0][0] for c in conn.add_listener.call_args_list]
        assert wake_channel("taskq_test") in channels_registered
        assert events_channel("taskq_test") in channels_registered
        assert worker_channel("taskq_test", str(_WORKER_ID)) in channels_registered
        assert leader_wake_channel("taskq_test") in channels_registered
        assert wf_emit_capacity_channel("taskq_test") in channels_registered
        assert queue_control_channel("taskq_test") in channels_registered


# ---- Fan-out (wake channel) ----------------------------------------------------------------------


class TestWakeFanout:
    async def test_callback_sets_two_subscriber_events(self) -> None:
        """two subscribe_wake() contexts open; callback fires;
        both events set.
        """
        backend = _make_backend()
        cb = _make_callback(backend)

        async with (
            backend.subscribe_wake() as event_a,
            backend.subscribe_wake() as event_b,
        ):
            mock_conn = _mock_conn()
            cb(mock_conn, 123, "taskq_wake_x", "")
            await asyncio.wait_for(event_a.wait(), timeout=0.1)
            await asyncio.wait_for(event_b.wait(), timeout=0.1)

    async def test_callback_sets_event_for_single_subscriber(self) -> None:
        """single subscriber; callback fires; event set."""
        backend = _make_backend()
        cb = _make_callback(backend)

        async with backend.subscribe_wake() as event:
            mock_conn = _mock_conn()
            cb(mock_conn, 123, "taskq_wake_x", "")
            await asyncio.wait_for(event.wait(), timeout=0.1)

    async def test_callback_makes_no_log_call_when_debug_is_off(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every enqueue in the schema wakes every listener, and a structlog
        call runs the whole processor chain before the stdlib level check
        drops the record: at INFO the callback must ask the level and stop,
        never build and hand over the record."""
        import logging

        import taskq.worker.notify as notify_mod

        class _LevelOnlyLogger:
            def __init__(self) -> None:
                self.levels_asked: list[int] = []
                self.calls: list[str] = []

            def is_enabled_for(self, level: int) -> bool:
                self.levels_asked.append(level)
                return False

            def debug(self, event: str, **fields: object) -> None:
                self.calls.append(event)

        fake = _LevelOnlyLogger()
        monkeypatch.setattr(notify_mod, "logger", fake)
        backend = _make_backend()
        cb = _make_callback(backend)

        async with backend.subscribe_wake() as event:
            cb(_mock_conn(), 123, "taskq_wake_x", "")
            await asyncio.wait_for(event.wait(), timeout=0.1)

        assert fake.levels_asked == [logging.DEBUG]
        assert fake.calls == [], "the debug record must not be built when DEBUG is off"


# ---- sync callback enforcement ----------------------------------------------------------------


class TestSyncCallbackEnforcement:
    def test_callback_is_not_coroutine_function(self) -> None:
        """inspect.iscoroutinefunction(_make_callback(backend))
        is False (sync-enforcement guard).
        """
        backend = _make_backend()
        cb = _make_callback(backend)
        assert inspect.iscoroutinefunction(cb) is False

    def test_events_callback_is_not_coroutine_function(self) -> None:
        """Events callback must also be sync."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)
        assert inspect.iscoroutinefunction(cb) is False

    def test_worker_events_callback_is_not_coroutine_function(self) -> None:
        """Per-worker callback must also be sync."""
        backend = _make_backend()
        cb = _make_worker_events_callback(backend)
        assert inspect.iscoroutinefunction(cb) is False


# ---- Coalescing ----------------------------------------------------------------------------------------------


class TestCoalescing:
    async def test_callback_coalescing_is_idempotent(self) -> None:
        """one subscriber, callback fires ten times in a tight
        loop, event is set; clear then callback once more - event set
        again (idempotence).
        """
        backend = _make_backend()
        cb = _make_callback(backend)

        async with backend.subscribe_wake() as event:
            mock_conn = _mock_conn()
            for _ in range(10):
                cb(mock_conn, 123, "taskq_wake_x", "")
            await asyncio.wait_for(event.wait(), timeout=0.1)
            event.clear()
            assert not event.is_set()
            cb(mock_conn, 123, "taskq_wake_x", "")
            await asyncio.wait_for(event.wait(), timeout=0.1)


# ---- Reconnect path ----------------------------------------------------------------------------------------


class TestReconnectPath:
    @pytest.mark.parametrize(
        "exc_class",
        [
            asyncpg.PostgresConnectionError,
            asyncpg.InterfaceError,
            asyncpg.AdminShutdownError,
            OSError,
        ],
    )
    async def test_reconnect_on_health_check_failure(self, exc_class: type[BaseException]) -> None:
        """_health_check_loop reconnect path - parametrized over
        four exception classes including AdminShutdownError.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(side_effect=exc_class("simulated failure"))

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()
        new_conn.is_closed = Mock(return_value=False)

        factory_calls: list[None] = []

        async def fake_factory() -> Mock:
            factory_calls.append(None)
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            async def _runner() -> None:
                await _health_check_loop(deps, backend, shutdown, channels)

            task = asyncio.create_task(_runner())
            try:
                # The loop probes after one health-check interval and the
                # reconnect itself does bounded work, so waiting for the swap is
                # what the assertions below need; sleeping a fixed span raced it
                # under parallel load.
                await wait_for_condition(
                    lambda: deps.notify_conn is new_conn,
                    description="the health check to reconnect the notify connection",
                )
            finally:
                shutdown.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            assert old_conn.remove_listener.called
            assert old_conn.close.called
            assert len(factory_calls) >= 1
            assert deps.notify_conn is new_conn
            # add_listener called once per channel on the new connection
            assert new_conn.add_listener.call_count >= 1

    async def test_reconnect_fetch_wakes_subscriber(self) -> None:
        """reconnect-fetch fires wake callback and wakes a subscriber
        registered before the reconnect."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()

        async def fake_factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            async with backend.subscribe_wake() as subscriber_event:

                async def _runner() -> None:
                    await _health_check_loop(deps, backend, shutdown, channels)

                task = asyncio.create_task(_runner())
                try:
                    # Both facts are asserted by one poll: the backfill runs
                    # after the swap, and a fixed sleep raced both under load.
                    await wait_for_condition(
                        lambda: deps.notify_conn is new_conn and subscriber_event.is_set(),
                        description=(
                            "the reconnect to swap the notify connection and wake the subscriber"
                        ),
                    )
                finally:
                    shutdown.set()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

                assert subscriber_event.is_set(), "reconnect-fetch should have set subscriber event"

    @pytest.mark.parametrize(
        "unlisten_error",
        [
            asyncpg.InterfaceError("connection interface closed"),
            asyncpg.ConnectionDoesNotExistError("connection lost"),
            asyncpg.AdminShutdownError("server shutting down"),
            asyncpg.InternalClientError("protocol desynced"),
            asyncpg.QueryCanceledError("canceling statement"),
            TimeoutError("unlisten timed out"),
            OSError("socket closed"),
        ],
        ids=[
            "interface",
            "connection_does_not_exist",
            "admin_shutdown",
            "internal_client",
            "query_canceled",
            "timeout",
            "os_error",
        ],
    )
    async def test_dead_connection_unlisten_errors_do_not_block_recovery(
        self, unlisten_error: BaseException
    ) -> None:
        """The dead conn's best-effort UNLISTEN suppresses dead-connection,
        server-intervention, socket, and timeout failures so recovery still
        reconnects.

        While it reconnects the listener stays registered and publishes
        itself as disconnected, so the gauge never reports a listener whose
        channels are gone.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )
        old_conn.remove_listener = AsyncMock(side_effect=unlisten_error)

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()
        observed_while_reconnecting: list[tuple[bool, bool]] = []

        async def fake_factory() -> Mock:
            observed_while_reconnecting.append(
                (backend in _active_listeners, _connected_lookup.get(backend) is True)
            )
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            task = asyncio.create_task(notify_listener_loop(deps, backend, shutdown, _WORKER_ID))
            try:
                await wait_for_condition(
                    lambda: deps.notify_conn is new_conn and _connected_lookup.get(backend) is True,
                    description="the recovery path to reconnect past the unlisten failure",
                )
            finally:
                shutdown.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        assert observed_while_reconnecting == [(True, False)], (
            "recovery must keep the listener registered and publish it as disconnected"
        )
        assert new_conn.add_listener.call_count == 6

    @pytest.mark.parametrize(
        "error",
        [
            ValueError("teardown bug"),
            AttributeError("connection object closed"),
            RuntimeError("connection closed during reconnect"),
            ForkedInheritedProcessError("inherited notify_conn touched in forked child"),
            asyncio.CancelledError(),
        ],
        ids=[
            "unexpected_value_error",
            "attribute_error",
            "runtime_error",
            "fork_guard_refusal",
            "cancellation",
        ],
    )
    async def test_recovery_unlisten_propagates_cancellation_and_unexpected_errors(
        self, error: BaseException
    ) -> None:
        """Recovery suppresses dead-connection failures, not control flow,
        programming errors (ValueError, AttributeError), or RuntimeError
        (including ForkedInheritedProcessError)."""
        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()
        channels = _make_channels(backend)
        conn = deps.notify_conn
        conn.remove_listener = AsyncMock(side_effect=error)

        with pytest.raises(type(error)):
            await _recover_notify_conn(
                deps,
                backend,
                shutdown,
                channels,
                conn,
                asyncpg.PostgresConnectionError("health check failed"),
            )

        conn.close.assert_not_called()
        assert deps.notify_conn is conn


# ---- Shutdown path ------------------------------------------------------------------------------------------


class TestShutdownPath:
    async def test_shutdown_calls_remove_listener_for_all_channels(self) -> None:
        """Set shutdown before entering notify_listener_loop.
        Assert remove_listener called for each channel (wake, events,
        per-worker). Assert no execute("UNLISTEN...") was made.
        """
        deps = _make_mock_deps()
        conn = deps.notify_conn
        backend = _make_backend()
        shutdown = asyncio.Event()
        shutdown.set()

        async def _runner() -> None:
            await notify_listener_loop(deps, backend, shutdown, _WORKER_ID)

        await asyncio.wait_for(_runner(), timeout=2.0)

        assert conn.remove_listener.call_count == 6
        channels_removed = [c[0][0] for c in conn.remove_listener.call_args_list]
        assert wake_channel("taskq_test") in channels_removed
        assert events_channel("taskq_test") in channels_removed
        assert worker_channel("taskq_test", str(_WORKER_ID)) in channels_removed
        assert wf_emit_capacity_channel("taskq_test") in channels_removed
        assert leader_wake_channel("taskq_test") in channels_removed
        assert queue_control_channel("taskq_test") in channels_removed

        unlisten_calls = [
            c[0][0]
            for c in conn.execute.call_args_list
            if c[0] and "UNLISTEN" in str(c[0][0]).upper()
        ]  # type: ignore[reportUnknownVariableType]
        assert not unlisten_calls, f"execute should not contain UNLISTEN, got: {unlisten_calls}"


# ---- Channel name interpolation ----------------------------------------------------------------


class TestChannelNameInterpolation:
    def test_wake_channel_name_from_constant(self) -> None:
        """wake_channel is the readable prefix plus the schema's tag."""
        from taskq.constants import schema_channel_tag

        result = wake_channel("myschema")
        assert result == f"taskq_wake_{schema_channel_tag('myschema')}"
        assert result != wake_channel("otherschema")

    def test_events_channel_name_from_constant(self) -> None:
        """events_channel is the readable prefix plus the schema's tag."""
        from taskq.constants import schema_channel_tag

        result = events_channel("myschema")
        assert result == f"taskq_events_{schema_channel_tag('myschema')}"

    def test_worker_channel_name_from_constant(self) -> None:
        """worker_channel carries the schema tag and the worker id."""
        from taskq.constants import schema_channel_tag

        result = worker_channel("myschema", "abc123")
        assert result == f"taskq_worker_{schema_channel_tag('myschema')}_abc123"

    def test_channel_names_used_with_worker_settings(self) -> None:
        """When WorkerSettings has schema_name='myapp', the channels are
        derived from that schema and differ from another schema's."""
        deps = _make_mock_deps(schema_name="myapp")
        schema = deps.settings.schema_name
        assert wake_channel(schema) == wake_channel("myapp") != wake_channel("other")
        assert events_channel(schema) == events_channel("myapp") != events_channel("other")
        wch = worker_channel(schema, str(_WORKER_ID))
        assert wch == worker_channel("myapp", str(_WORKER_ID))
        assert wch.endswith(f"_{_WORKER_ID}")


# ---- Reconnect backoff ----------------------------------------------------------------------------------


class TestReconnectBackoff:
    async def _run_reconnects(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        failures: int = 6,
        uniform_value: float | None = None,
    ) -> list[float]:
        """Drive _health_check_loop through *failures* failed reconnects
        followed by a success, returning the reconnect backoff sleeps in
        order.

        When *uniform_value* is given, random.uniform is pinned to it so
        the jittered sequence is deterministic.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        fail_left = failures
        reconnected = asyncio.Event()

        async def fake_factory() -> Mock:
            nonlocal fail_left
            if fail_left > 0:
                fail_left -= 1
                raise asyncpg.PostgresConnectionError("attempt failed")
            new_conn = _mock_conn()
            new_conn.execute = AsyncMock()
            reconnected.set()
            return new_conn

        deps.notify_conn_factory = fake_factory

        sleep_delays: list[float] = []
        orig_sleep = asyncio.sleep

        async def recording_sleep(delay: float) -> None:
            sleep_delays.append(delay)
            await orig_sleep(0)

        import taskq.worker.notify as notify_mod

        monkeypatch.setattr(notify_mod, "logger", Mock())
        # Patch where the names are looked up - the notify module's own
        # ``asyncio`` / ``random`` bindings - not through to the global
        # modules (tests/_ns_patch.py).
        monkeypatch.setattr(notify_mod, "asyncio", module_ns_proxy(asyncio, sleep=recording_sleep))
        if uniform_value is not None:
            monkeypatch.setattr(
                notify_mod, "random", module_ns_proxy(random, uniform=lambda a, b: uniform_value)
            )

        async def _runner() -> None:
            await _health_check_loop(deps, backend, shutdown, channels)

        task = asyncio.create_task(_runner())
        try:
            await asyncio.wait_for(reconnected.wait(), timeout=5.0)
        finally:
            shutdown.set()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        # Keep only the reconnect backoff sleeps: the health-check interval
        # (0.001) and the zero-sleep scheduling yields sit far below the
        # smallest jittered backoff (0.75 * the 1.0 s initial).
        return [d for d in sleep_delays if d >= 0.5]

    async def test_backoff_jitter_is_multiplicative_after_doubling(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With jitter pinned to its low bound, the sleep sequence is exactly
        initial * u, then min(initial * 2**n, cap) * u - i.e. the jitter is
        applied multiplicatively after the exponential doubling, and the
        doubling itself stays on the pristine (unjittered) base.
        """
        delays = await self._run_reconnects(monkeypatch, failures=6, uniform_value=0.75)
        # Bases at sleep time: 1, 2, 4, 8, 16, then min(32, 30) = 30 (cap).
        assert delays == [0.75, 1.5, 3.0, 6.0, 12.0, 22.5]

    async def test_backoff_jitter_desynchronizes_lockstep_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With real randomness the sleeps stay inside ±25% of the
        deterministic backoff (capped at 30 s → 22.5-37.5 band) and at least
        one sleep leaves the deterministic sequence - a fleet retrying after
        a shared PG failure no longer reconnects in lockstep waves.
        """
        delays = await self._run_reconnects(monkeypatch, failures=6)

        expected = [1.0, 2.0, 4.0, 8.0, 16.0, 30.0]
        assert len(delays) == len(expected)
        eps = 1e-6
        for i, (d, base) in enumerate(zip(delays, expected, strict=True)):
            assert 0.75 * base - eps <= d <= 1.25 * base + eps, (
                f"sleep {i} ({d}) outside ±25% of {base}"
            )
        assert any(abs(d - base) > 1e-3 for d, base in zip(delays, expected, strict=True)), (
            f"no jitter observed: {delays} matches the deterministic sequence {expected}"
        )


# ---- Disconnected listener --------------------------------------------------------------------------


class TestDisconnectedListener:
    async def test_disconnected_listener_cancel_events_never_fire(self) -> None:
        """Construct PostgresBackend without starting
        notify_listener_loop. Open subscribe_cancel_wake(), hold for ~50 ms.
        Assert no exception and the event was not set (fallback to heartbeat).
        """
        backend = _make_backend()

        try:
            async with backend.subscribe_cancel_wake() as event:
                await asyncio.sleep(0.05)
            assert not event.is_set(), "cancel event should not be set when no listener is running"
        except Exception as exc:
            pytest.fail(f"unexpected exception: {exc}")


# ---- Callback does not acquire _wake_lock --------------------------------------------


class TestCallbackLockContract:
    async def test_callback_does_not_acquire_wake_lock(self) -> None:
        """Wake callback does not acquire _wake_lock during invocation."""
        backend = _make_backend()
        cb = _make_callback(backend)

        counter = 0
        original_acquire = backend._wake_lock.acquire  # type: ignore[reportPrivateUsage]

        async def counting_acquire() -> None:
            nonlocal counter
            counter += 1
            await original_acquire()

        backend._wake_lock.acquire = counting_acquire  # type: ignore[reportPrivateUsage]

        try:
            async with backend.subscribe_wake():
                pass

            counter = 0

            mock_conn = _mock_conn()
            cb(mock_conn, 0, "taskq_wake_x", "")
            assert counter == 0, f"_wake_lock acquired {counter} times during callback; expected 0"
        finally:
            backend._wake_lock.acquire = original_acquire  # type: ignore[reportPrivateUsage]


# ---- Gauge-callback registry cleanup ------------------------------------------------------


class TestGaugeCallbackRegistryCleanup:
    async def test_active_listeners_empty_before_and_after_loop(self) -> None:
        """_active_listeners starts empty, is non-empty
        during notify_listener_loop, returns to empty after the loop's
        finally runs.
        """
        assert _active_listeners == set(), "expected empty before test"

        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()

        async def runner() -> None:
            await notify_listener_loop(deps, backend, shutdown, _WORKER_ID)

        task = asyncio.create_task(runner())
        # Bounded poll on the exact observable instead of a timed window:
        # notify_listener_loop registers the backend in _active_listeners
        # on its own task, so a fixed 0.05s can race that under load
        # (flake) or waste time when idle.
        await wait_for_condition(
            lambda: _active_listeners == {backend},
            description="notify_listener_loop never registered the backend in _active_listeners",
        )

        assert _active_listeners == {backend}, "expected backend in active listeners during loop"

        shutdown.set()
        with contextlib.suppress(asyncio.CancelledError, TimeoutError):
            await asyncio.wait_for(task, timeout=2.0)

        assert _active_listeners == set(), "expected empty active listeners after loop exits"

    async def test_two_consecutive_runs_leave_set_empty(self) -> None:
        """two consecutive notify_listener_loop runs leave _active_listeners empty."""
        assert _active_listeners == set()

        for _ in range(2):
            deps = _make_mock_deps()
            backend = _make_backend()
            shutdown = asyncio.Event()
            shutdown.set()

            await asyncio.wait_for(
                notify_listener_loop(deps, backend, shutdown, _WORKER_ID),
                timeout=2.0,
            )
            assert _active_listeners == set(), "_active_listeners must be empty after each run"

    async def test_connected_lookup_cleaned_after_loop(self) -> None:
        """_connected_lookup must not retain stale backend keys."""
        assert _connected_lookup == {}

        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()
        shutdown.set()

        await asyncio.wait_for(
            notify_listener_loop(deps, backend, shutdown, _WORKER_ID),
            timeout=2.0,
        )
        assert backend not in _connected_lookup, (
            "stale backend key in _connected_lookup after cleanup"
        )


# ---- Connected gauge observations ----------------------------------------------------------------------------------


class TestConnectedGaugeObservation:
    def test_open_observation_keeps_the_snapshot_it_started_with(self) -> None:
        """The gauge callback must snapshot the registries, never iterate
        them live.

        The OTel reader can hold the returned generator open while the
        listener loop registers and removes backends. An iterator over the
        live set raises ``RuntimeError: Set changed size during iteration``
        in the reader thread, which drops the ``taskq.notify.connected``
        series exactly when a listener is starting or stopping.
        """
        connected = _make_backend("taskq_connected")
        disconnected = _make_backend("taskq_disconnected")
        _register_listener(connected)
        _set_listener_connected(connected, True)
        _register_listener(disconnected)

        observations = _observe_connected(CallbackOptions())
        first = next(observations)

        # The listener loop keeps running while the reader drains: health
        # changes, two new backends register, and the connected one goes away.
        _set_listener_connected(connected, False)
        _set_listener_connected(disconnected, True)
        _register_listener(_make_backend("taskq_late_one"))
        _register_listener(_make_backend("taskq_late_two"))
        _unregister_listener(connected)

        yielded_by_schema = {
            attribute_str(dict(observation.attributes or {})["schema"]): observation.value
            for observation in [first, *observations]
        }
        assert yielded_by_schema == {
            "taskq_connected": 1,
            "taskq_disconnected": 0,
        }, "the open observation must yield the exact state it saw when it began"


# ---- Connected gauge read from the OTel reader thread ----------------------------------------------------------------


class TestConcurrentGaugeReader:
    async def test_listener_start_stop_cycles_with_an_off_loop_reader_leave_no_residue(
        self,
    ) -> None:
        """An off-loop reader scraping the gauge must never fail while real
        listener loops start and stop, and the last stop must leave both
        registries empty.

        The OTel metric reader calls the gauge callback from its own thread,
        not from the worker's event loop, so the registries are read and
        mutated at the same time.
        """
        scrape_errors: list[Exception] = []
        stop = threading.Event()

        def _scrape_until_stopped() -> None:
            try:
                while not stop.is_set():
                    for _ in _observe_connected(CallbackOptions()):
                        pass
            except Exception as exc:
                # Recorded and asserted on the test thread so a reader crash
                # surfaces as a test failure instead of a silent thread exit.
                scrape_errors.append(exc)

        reader = threading.Thread(target=_scrape_until_stopped, name="notify-gauge-reader")
        reader.start()
        try:
            for _ in range(25):
                shutdown = asyncio.Event()
                shutdown.set()
                await asyncio.wait_for(
                    notify_listener_loop(_make_mock_deps(), _make_backend(), shutdown, _WORKER_ID),
                    timeout=2.0,
                )
        finally:
            stop.set()
            reader.join(timeout=5.0)

        assert not reader.is_alive(), "the gauge reader thread did not stop within its bound"
        assert scrape_errors == [], f"the gauge reader raised: {scrape_errors!r}"
        assert _active_listeners == set(), "a stopped listener leaked into _active_listeners"
        assert _connected_lookup == {}, "a stopped listener leaked into _connected_lookup"


# ---- Teardown race guard --------------------------------------------------------------------------------------------


class TestShutdownTeardownRace:
    @pytest.mark.parametrize(
        "teardown_error",
        [
            asyncpg.InterfaceError("connection interface closed"),
            asyncpg.ConnectionDoesNotExistError("connection lost during unlisten"),
            asyncpg.AdminShutdownError("server shutting down"),
            asyncpg.InternalClientError("protocol desynced"),
            asyncpg.QueryCanceledError("canceling statement due to user request"),
            TimeoutError("unlisten timed out"),
            OSError("socket closed"),
            RuntimeError("concurrent modification"),
            AttributeError("connection closed during reconnect"),
        ],
        ids=[
            "interface",
            "connection_does_not_exist",
            "admin_shutdown",
            "internal_client",
            "query_canceled",
            "timeout",
            "os_error",
            "runtime_error",
            "attribute_error",
        ],
    )
    async def test_dead_connection_unlisten_errors_are_suppressed_and_registries_clear(
        self, teardown_error: BaseException
    ) -> None:
        """An expected teardown failure must not escape the listener's stop.

        The unlisten runs on a conn being dropped, so the driver's
        dead-connection family, a server cancel, a wedged-socket timeout, and
        the closed-connection shapes all mean "this channel is gone". A raise
        here replaces the in-flight shutdown with a listener crash; the
        registries must still be cleared afterwards.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()
        shutdown.set()
        deps.notify_conn.remove_listener = AsyncMock(side_effect=teardown_error)

        await asyncio.wait_for(
            notify_listener_loop(deps, backend, shutdown, _WORKER_ID),
            timeout=2.0,
        )

        assert _active_listeners == set()
        assert _connected_lookup == {}

    async def test_unexpected_unlisten_error_propagates_and_clears_registries(self) -> None:
        """A failure outside the teardown family is a real defect.

        Suppressing every exception would turn a programming bug in the
        teardown into a silent one; the registries still clear through the
        inner finally.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()
        shutdown.set()
        deps.notify_conn.remove_listener = AsyncMock(side_effect=ValueError("teardown bug"))

        with pytest.raises(ValueError, match="teardown bug"):
            await asyncio.wait_for(
                notify_listener_loop(deps, backend, shutdown, _WORKER_ID),
                timeout=2.0,
            )

        assert _active_listeners == set()
        assert _connected_lookup == {}

    async def test_forced_second_cancellation_during_unlisten_clears_registries(self) -> None:
        """A stop cancelled while unlistening must propagate CancelledError
        and still remove the backend from both registries.

        A second cancellation lands while the teardown is already unwinding.
        If the unlisten loop can skip the bookkeeping, the dead backend stays
        in ``_active_listeners`` and ``taskq.notify.connected`` reports a
        listener that no longer exists until the process restarts.
        """
        deps = _make_mock_deps(listener_setup_timeout=2.0)
        backend = _make_backend()
        shutdown = asyncio.Event()

        unlisten_started = asyncio.Event()
        never = asyncio.Event()  # the unlisten round trip never completes

        async def _blocking_remove_listener(channel: str, callback: object) -> None:
            unlisten_started.set()
            await never.wait()

        deps.notify_conn.remove_listener = _blocking_remove_listener

        task = asyncio.create_task(notify_listener_loop(deps, backend, shutdown, _WORKER_ID))
        try:
            await wait_for_condition(
                lambda: _connected_lookup.get(backend) is True,
                description="notify listener became connected",
            )
            task.cancel()
            await asyncio.wait_for(unlisten_started.wait(), timeout=2.0)
            # The first cancellation is unwinding through teardown when the
            # forced second cancellation interrupts the unlisten round trip.
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        assert _active_listeners == set(), (
            "the aborted teardown leaked the backend into _active_listeners"
        )
        assert _connected_lookup == {}, "the aborted teardown leaked the backend's health record"


# ---- reconnect_notify_conn integration ----------------------------------------------------------------------------------------


class TestReconnectInternal:
    async def test_a_rejected_connection_leaves_the_live_connections_lease_in_place(
        self,
    ) -> None:
        """A rebuilt connection whose LISTEN setup fails is closed, never
        published: the lease the factory recorded belongs to the connection
        still serving, so the capped cadence must not follow it."""
        schedule = ReloadSchedule(cap_by_lease=True)
        provider = LeaseProvider(lease_duration=120)
        factory = make_dedicated_conn_factory(
            "postgresql://user@host:5432/db", provider, reload_schedule=schedule
        )
        live = _mock_conn()
        rejected = _mock_conn()
        rejected.execute = AsyncMock(side_effect=RuntimeError("LISTEN failed"))
        deps = _make_mock_deps()
        deps.notify_conn = live
        deps.notify_conn_factory = factory
        backend = _make_backend()

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())
            monkeypatch.setattr(asyncpg, "connect", AsyncMock(return_value=live))
            await factory()
            assert schedule.interval == 60.0

            provider.lease_duration = 7200
            monkeypatch.setattr(asyncpg, "connect", AsyncMock(return_value=rejected))
            with pytest.raises(RuntimeError, match="LISTEN failed"):
                await reconnect_notify_conn(deps, backend, _make_channels(backend))

        assert deps.notify_conn is live
        assert schedule.interval == 60.0

    async def test_reconnect_assigns_new_connection_to_deps(self) -> None:
        """reconnect_notify_conn opens a new connection, assigns it to deps.notify_conn,
        and calls add_listener for each channel.
        """
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()

        async def fake_factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)

            assert deps.notify_conn is new_conn
            assert new_conn.add_listener.call_count == len(channels)

    async def test_reconnect_backfill_flushes_the_queue_state_caches(self) -> None:
        """The queue-control entry's reconnect-backfill hook empties the
        process's queue-state caches.

        A reconnect is exactly the window in which queue-control
        notifications were missed (a pause committed while the listener was
        down fires nothing this process hears), so the simulated wake the
        reconnect offers that entry has to flush the caches or every dispatch
        round keeps acting on the pre-reconnect state for a whole TTL.
        """
        from taskq.backend._dispatch import QueueState, QueueStateCache
        from taskq.constants import queue_control_channel
        from taskq.worker.notify import (  # pyright: ignore[reportPrivateUsage]  # Why: the production callback constructor is what the backfill runs.
            _make_queue_control_callback,
        )

        deps = _make_mock_deps()
        backend = _make_backend()
        cache = QueueStateCache()
        cache.store({"held": QueueState(mode="strict_fifo", paused=True)})
        backend._queue_state_cache = cache  # pyright: ignore[reportPrivateUsage]  # Why: the cache is per-backend private state; the backfill flushes it through the module-level cache registry.
        channels = [
            _NotifyEntry(
                queue_control_channel("taskq_test"),
                _make_queue_control_callback(backend),
                reconnect_backfill=True,
            )
        ]

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)

        assert cache.resolved_states(["held"]) is None, (
            "the reconnect left the queue-state cache populated; a pause committed "
            "while the listener was down keeps being ignored until the TTL expires"
        )
        assert cache.generation > 0


# ---- _health_check_loop shutdown exit ------------------------------------------------------------------


class TestHealthCheckLoopShutdown:
    async def test_health_check_loop_exits_on_shutdown(self) -> None:
        """_health_check_loop exits cleanly when shutdown.is_set()."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        async def _runner() -> None:
            await _health_check_loop(deps, backend, shutdown, channels)

        task = asyncio.create_task(_runner())
        await asyncio.sleep(0.05)
        shutdown.set()
        await asyncio.wait_for(task, timeout=2.0)


# ---- reconnect uses the deps factory ------------------------------------------------------------------------


class TestReconnectUsesDirectDsn:
    async def test_reconnect_uses_pg_dsn_direct_not_pooled(self) -> None:
        """reconnect uses the factory on deps (which encodes the credential source)."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        factory_called: list[None] = []

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()

        async def fake_factory() -> Mock:
            factory_called.append(None)
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)

            # The factory on deps was called - reconnect goes through the
            # credential source (DSN closure or user factory) stored at
            # startup, never a raw pg_dsn_pooled.
            assert len(factory_called) == 1
            assert deps.notify_conn is new_conn


# ---- Reconnect resilience: non-asyncpg factory errors ------------------------------------


class _FakeClientAuthenticationError(RuntimeError):
    """Stands in for azure ClientAuthenticationError / hvac VaultError /
    botocore ClientError - credential-provider errors that are not asyncpg
    exceptions and must still be retried by the reconnect loop."""


class TestReconnectWidenedCatch:
    async def test_reconnect_retries_non_asyncpg_factory_errors(self) -> None:
        """A credential-provider factory raising a non-asyncpg error (e.g.
        ClientAuthenticationError during an IdP outage) inside the reconnect
        retry loop must be caught and retried - never escape
        _health_check_loop and crash the worker."""
        deps = _make_mock_deps(reconnect_backoff_initial=0.001)
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()
        factory_attempts = 0

        async def flaky_factory() -> Mock:
            nonlocal factory_attempts
            factory_attempts += 1
            if factory_attempts <= 2:
                raise _FakeClientAuthenticationError(f"IdP outage, attempt {factory_attempts}")
            return new_conn

        deps.notify_conn_factory = flaky_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            logger_mock = Mock()
            monkeypatch.setattr(notify_mod, "logger", logger_mock)

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            for _ in range(200):
                if deps.notify_conn is new_conn:
                    break
                await asyncio.sleep(0.01)
            shutdown.set()
            # Must not raise - the retry loop survives the IdP outage.
            await asyncio.wait_for(task, timeout=2.0)

        assert factory_attempts == 3, "two failing attempts then a successful reconnect"
        assert deps.notify_conn is new_conn
        warning_kwargs = [c.kwargs for c in logger_mock.warning.call_args_list]
        assert any(
            kw.get("error_type") == "_FakeClientAuthenticationError" for kw in warning_kwargs
        ), f"reconnect warning must log type(exc).__name__; got {warning_kwargs}"


# ---- Reconnect resilience: a hung factory -----------------------------------------
#
# reconnect_notify_conn awaited factory() with no bound, so a hung
# credential provider or TCP connect parked the health-check retry loop
# while holding notify_reconnect_lock - poll-based dispatch kept working,
# but the notify channel stayed down until process restart. The bound is
# settings.reload_factory_timeout: the same setting the SIGHUP reload path
# (deps.reload_credentials factory_timeout) and the bootstrap slot-pool
# open already use, so every factory caller agrees on what a hung factory
# costs; exhaustion is the retry loop's ordinary failure path - logged as
# a reconnect attempt, backoff, retry - never a crash and never a stall.


class TestReconnectFactoryBound:
    async def test_hung_factory_times_out_and_is_retried(self) -> None:
        """A factory that never returns is bounded by reload_factory_timeout:
        the timeout is logged as a reconnect attempt (error_type
        TimeoutError, like any other factory failure), the connection is
        not swapped, the reconnect lock is released, and the loop stays
        responsive to shutdown."""
        deps = _make_mock_deps(reconnect_backoff_initial=0.01, reload_factory_timeout=0.05)
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        factory_entered = asyncio.Event()
        never = asyncio.Event()  # never set: the credential provider hangs

        async def hung_factory() -> Mock:
            factory_entered.set()
            await never.wait()
            raise AssertionError("unreachable: the hang gate is never set")

        deps.notify_conn_factory = hung_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            logger_mock = Mock()
            monkeypatch.setattr(notify_mod, "logger", logger_mock)

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            try:
                await wait_for(factory_entered, timeout=2.0, description="factory entered")

                # Without the factory bound, the loop remains parked inside
                # factory(): no reconnect attempt is logged and this bounded
                # wait fails by name.
                await wait_for_condition(
                    _timeout_attempt_logged_and_lock_released(logger_mock, deps),
                    description="notify-reconnect-attempt logged with error_type=TimeoutError "
                    "and notify_reconnect_lock released",
                    timeout=2.0,
                )

                assert deps.notify_conn is old_conn, (
                    "an exhausted factory must not swap the connection"
                )

                # The loop must stay responsive: shutdown set during the
                # post-timeout cycle ends it on the next while-check - a
                # loop still parked in factory() would hang here.
                shutdown.set()
                await asyncio.wait_for(task, timeout=2.0)
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def test_hung_factory_then_success_swaps_connection(self) -> None:
        """A factory that hangs once then succeeds: the timeout does not
        poison the retry - the second attempt rebuilds through the factory
        and swaps deps.notify_conn (which also proves the reconnect lock
        was released; a held lock would deadlock attempt two)."""
        deps = _make_mock_deps(reconnect_backoff_initial=0.01, reload_factory_timeout=0.05)
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()
        factory_calls = 0
        never = asyncio.Event()  # never set: the first factory call hangs

        async def hang_then_succeed() -> Mock:
            nonlocal factory_calls
            factory_calls += 1
            if factory_calls == 1:
                await never.wait()
                raise AssertionError("unreachable: the hang gate is never set")
            return new_conn

        deps.notify_conn_factory = hang_then_succeed

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            try:
                await wait_for_condition(
                    lambda: deps.notify_conn is new_conn,
                    description="deps.notify_conn swapped to the factory-built connection",
                    timeout=3.0,
                )
                assert factory_calls == 2, (
                    f"expected hang + retry, got {factory_calls} factory calls"
                )
                assert new_conn.add_listener.call_count >= 1
                assert old_conn is not deps.notify_conn
            finally:
                shutdown.set()
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task


# ---- Reconnect resilience: a hung post-factory LISTEN execute ---------------------
#
# The factory bound alone does not close the threat model: a rebuilt
# connection can complete the factory handshake and then black-hole on
# the LISTEN execute - exactly the black-hole shape the health-check
# query bound closes.
# Unguarded, that execute was unbounded while the add_listener beside it
# was bounded, so the reconnect loop parked inside execute() while
# holding notify_reconnect_lock - poll dispatch kept working, but the
# notify channel stayed down until process restart. The bound is the
# same settings.notify_listener_setup_timeout the add_listener beside
# it (and the initial listener setup) already use - not a second
# mechanism; exhaustion is the retry loop's ordinary failure path -
# logged as a reconnect attempt, backoff, retry - never a crash and
# never a stall.


class TestReconnectListenBound:
    async def test_hung_listen_execute_times_out_and_is_retried(self) -> None:
        """A rebuilt conn that completes the factory handshake but
        black-holes on the LISTEN execute is bounded by
        notify_listener_setup_timeout: the timeout is logged as a
        reconnect attempt (error_type TimeoutError), the connection is
        not swapped, the reconnect lock is released, and the loop stays
        responsive to shutdown. reload_factory_timeout is generous here,
        so the bound that fires is provably the LISTEN one."""
        deps = _make_mock_deps(
            reconnect_backoff_initial=0.01,
            reload_factory_timeout=5.0,
            listener_setup_timeout=0.05,
        )
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()
        listen_entered = asyncio.Event()
        never = asyncio.Event()  # never set: the rebuilt conn black-holes on LISTEN

        async def hanging_execute(sql: str, *args: object) -> object:
            if "LISTEN" in sql:
                listen_entered.set()
                await never.wait()
                raise AssertionError("unreachable: the hang gate is never set")
            return None

        new_conn.execute = hanging_execute

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            logger_mock = Mock()
            monkeypatch.setattr(notify_mod, "logger", logger_mock)

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            try:
                await wait_for(listen_entered, timeout=2.0, description="LISTEN execute entered")

                # Without the LISTEN bound, the loop remains parked inside
                # execute(LISTEN): no reconnect attempt is logged and this
                # bounded wait fails by name.
                await wait_for_condition(
                    _timeout_attempt_logged_and_lock_released(logger_mock, deps),
                    description="notify-reconnect-attempt logged with error_type=TimeoutError "
                    "and notify_reconnect_lock released",
                    timeout=2.0,
                )

                assert deps.notify_conn is old_conn, (
                    "an exhausted LISTEN bound must not swap the connection"
                )

                # The loop must stay responsive: shutdown set during the
                # post-timeout cycle ends it on the next while-check - a
                # loop still parked in execute() would hang here.
                shutdown.set()
                await asyncio.wait_for(task, timeout=2.0)
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def test_hung_listen_then_success_swaps_connection(self) -> None:
        """A rebuilt conn that black-holes on LISTEN once then succeeds:
        the timeout does not poison the retry - the second attempt
        re-executes LISTEN, registers the callbacks, and swaps
        deps.notify_conn (which also proves the reconnect lock was
        released; a held lock would deadlock attempt two)."""
        deps = _make_mock_deps(
            reconnect_backoff_initial=0.01,
            reload_factory_timeout=5.0,
            listener_setup_timeout=0.05,
        )
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()
        factory_calls = 0
        listen_hangs = 0
        never = asyncio.Event()  # never set: the first LISTEN execute hangs

        async def factory() -> Mock:
            nonlocal factory_calls
            factory_calls += 1
            return new_conn

        async def execute(sql: str, *args: object) -> object:
            nonlocal listen_hangs
            # Only the first LISTEN execute hangs (the first channel of
            # the first attempt); every later execute answers.
            if "LISTEN" in sql and listen_hangs == 0:
                listen_hangs += 1
                await never.wait()
                raise AssertionError("unreachable: the hang gate is never set")
            return None

        new_conn.execute = execute
        deps.notify_conn_factory = factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            try:
                await wait_for_condition(
                    lambda: deps.notify_conn is new_conn,
                    description="deps.notify_conn swapped to the factory-built connection",
                    timeout=3.0,
                )
                assert factory_calls == 2, (
                    f"expected LISTEN-timeout + retry, got {factory_calls} factory calls"
                )
                assert listen_hangs == 1, (
                    f"exactly one LISTEN execute may hang - the first; got {listen_hangs}"
                )
                assert new_conn.add_listener.call_count == len(channels), (
                    "the successful attempt must register every channel's callback"
                )
                assert old_conn is not deps.notify_conn
            finally:
                shutdown.set()
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task


# ---- Caller-owned notify_conn: disable instead of crash --------------------------------


class TestCallerOwnedConnDisable:
    async def test_caller_owned_conn_drop_disables_listener(self) -> None:
        """With a caller-owned notify_conn (no factory), a dropped connection
        leaves TaskQ nothing to rebuild through - _health_check_loop must log
        the disable warning and RETURN (listener disabled, poll-based dispatch
        remains), not retry forever and not crash the worker."""
        deps = _make_mock_deps()
        deps.notify_conn_factory = None
        deps.owns_notify_conn = False
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        conn = deps.notify_conn
        conn.execute = AsyncMock(side_effect=asyncpg.PostgresConnectionError("dropped"))

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            logger_mock = Mock()
            monkeypatch.setattr(notify_mod, "logger", logger_mock)

            # Returns on its own - no shutdown needed.
            await asyncio.wait_for(
                _health_check_loop(deps, backend, shutdown, channels),
                timeout=2.0,
            )

        warning_events = [c.args[0] for c in logger_mock.warning.call_args_list]
        assert "notify-listener-disabled" in warning_events, (
            f"expected the disable warning; got {warning_events}"
        )


# ---- Targeted QueueWakeSignal delivery across both backend suppliers -------------------


class TestQueueWakeSignalDelivery:
    async def test_postgres_subscribe_wake_and_notify_callback_deliver_targeted_queue(
        self,
    ) -> None:
        from taskq.queue_capacity import QueueWakeSignal

        backend = _make_backend()
        callback = _make_callback(backend)
        conn = _mock_conn()

        async with backend.subscribe_wake(queues=["critical", "default"]) as signal:
            assert isinstance(signal, QueueWakeSignal)
            # Unrelated queue does not wake this subscriber.
            callback(conn, 1, "taskq_test_wake", "other")
            assert not signal.is_set()
            assert signal.consume() == (False, frozenset())

            # Subscribed queue delivers a targeted wake.
            callback(conn, 1, "taskq_test_wake", "critical")
            assert signal.is_set()
            assert signal.consume() == (False, frozenset({"critical"}))

            # Empty payload upgrades to a broadcast wake.
            callback(conn, 1, "taskq_test_wake", "")
            assert signal.is_set()
            assert signal.consume() == (True, frozenset())

    async def test_in_memory_subscribe_wake_delivers_targeted_queue_on_enqueue(self) -> None:
        from datetime import UTC, datetime

        from taskq.queue_capacity import QueueWakeSignal
        from taskq.testing.clock import FakeClock
        from taskq.testing.in_memory import InMemoryBackend
        from taskq.testing.jobs import make_enqueue_args

        now = datetime(2026, 1, 1, tzinfo=UTC)
        backend = InMemoryBackend(FakeClock(now))
        backend.register_actor_config(actor="crit_actor", queue="critical")
        backend.register_actor_config(actor="other_actor", queue="other")

        async with backend.subscribe_wake(queues=["critical", "default"]) as signal:
            assert isinstance(signal, QueueWakeSignal)
            await backend.enqueue(
                make_enqueue_args(actor="other_actor", queue="other", scheduled_at=now)
            )
            assert not signal.is_set()
            assert signal.consume() == (False, frozenset())

            await backend.enqueue(
                make_enqueue_args(actor="crit_actor", queue="critical", scheduled_at=now)
            )
            assert signal.is_set()
            assert signal.consume() == (False, frozenset({"critical"}))


# ---- Reconnect mutual exclusion ----------------------------------------------------------------------------------


class TestReconnectMutualExclusion:
    async def test_concurrent_reconnects_are_serialized(self) -> None:
        """reconnect_notify_conn can be invoked concurrently by the
        health-check loop and by reload via deps.notify_reconnect_fn.
        Both building a new conn means the loser's LISTEN-registered conn
        leaks - calls must serialize on deps.notify_reconnect_lock."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        events: list[str] = []
        conns = [_mock_conn(), _mock_conn()]
        factory_calls = 0

        async def slow_factory() -> Mock:
            nonlocal factory_calls
            factory_calls += 1
            conn = conns[factory_calls - 1]
            events.append(f"factory-enter-{factory_calls}")
            await asyncio.sleep(0.02)
            events.append(f"factory-exit-{factory_calls}")
            return conn

        deps.notify_conn_factory = slow_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await asyncio.gather(
                reconnect_notify_conn(deps, backend, channels),
                reconnect_notify_conn(deps, backend, channels),
            )

        assert events == [
            "factory-enter-1",
            "factory-exit-1",
            "factory-enter-2",
            "factory-exit-2",
        ], f"reconnects must not interleave; got {events}"
        assert factory_calls == 2
        assert deps.notify_conn is conns[1], "last writer wins once serialized"


# ---- Ownership contract: never close caller-owned conns --------------------------------


class TestOwnershipContract:
    async def test_health_check_does_not_close_caller_owned_conn(self) -> None:
        """connections.py documents "TaskQ never closes caller-owned
        resources" - a caller-owned notify_conn that fails the health check
        must not be closed by _health_check_loop. remove_listener is fine
        (needed before a rebuild, harmless on the caller's conn)."""
        deps = _make_mock_deps()
        deps.owns_notify_conn = False
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()

        async def fake_factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            for _ in range(200):
                if deps.notify_conn is new_conn:
                    break
                await asyncio.sleep(0.01)
            shutdown.set()
            await asyncio.wait_for(task, timeout=2.0)

        old_conn.close.assert_not_called()
        assert old_conn.remove_listener.called

    async def test_health_check_closes_taskq_owned_conn(self) -> None:
        """A TaskQ-owned notify_conn (owns_notify_conn=True) is closed on
        health-check failure, as before."""
        deps = _make_mock_deps()
        assert deps.owns_notify_conn is True
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )

        new_conn = _mock_conn()

        async def fake_factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
            for _ in range(200):
                if deps.notify_conn is new_conn:
                    break
                await asyncio.sleep(0.01)
            shutdown.set()
            await asyncio.wait_for(task, timeout=2.0)

        old_conn.close.assert_called_once()


# ---- Keepalive on factory-built reconnects ------------------------------------------------------------


class TestReconnectKeepalive:
    async def test_reconnect_applies_keepalive_to_factory_built_conn(self) -> None:
        """The DSN path gets TCP keepalive via open_dedicated_conn; a conn
        rebuilt through deps.notify_conn_factory must get the same policy -
        the worker owns this policy, not the user's factory."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        new_conn = _mock_conn()

        async def fake_factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = fake_factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            keepalive_mock = Mock(return_value=True)
            monkeypatch.setattr(
                notify_mod,
                "apply_keepalive_to_conn",
                keepalive_mock,
                raising=False,
            )
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)

        keepalive_mock.assert_called_once_with(new_conn, label="notify")


# ---- Bounded closes on reconnect/health-check error paths ------------------
#
# The reconnect LISTEN-setup-failure cleanup, the post-reconnect old-conn
# drain, and the health-check error path all closed conns with a bare
# ``await conn.close()`` - a dead PG can block that indefinitely, stalling
# the listener/reconnect loop. These tests pin the bounded-close discipline
# (asyncio.wait_for + terminate on timeout) applied via
# ``close_conn_bounded``; the shrink seam is the same module-global
# monkeypatch convention as tests/test_worker_deps_teardown.py.


class TestBoundedConnClose:
    async def test_reconnect_close_of_new_conn_on_listener_setup_failure_is_bounded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """LISTEN setup fails on the freshly-built conn and its cleanup
        close() hangs (dead PG): the close is terminated after the bound
        and the original setup error - not a hang - propagates."""
        import taskq.worker.notify as notify_mod

        monkeypatch.setattr(notify_mod, "CLOSE_TIMEOUT_SECS", 0.05)
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        hang = asyncio.Event()  # never set → close() blocks forever
        new_conn = _mock_conn()
        new_conn.add_listener = Mock(side_effect=RuntimeError("listener setup failed"))
        new_conn.close = Mock(side_effect=lambda: hang.wait())

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        # Why the outer timeout: unguarded, the cleanup awaited conn.close()
        # unbounded, so the red state would hang forever instead of failing
        # fast.
        async with asyncio.timeout(5):
            with pytest.raises(RuntimeError, match="listener setup failed"):
                await reconnect_notify_conn(deps, backend, channels)

        new_conn.terminate.assert_called_once()

    async def test_reconnect_close_of_new_conn_on_listener_setup_failure_fast_close(
        self,
    ) -> None:
        """Same path with a healthy close(): the fresh conn is closed once,
        never terminated, and the setup error propagates. A
        no-regression pin."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        new_conn = _mock_conn()
        new_conn.add_listener = Mock(side_effect=RuntimeError("listener setup failed"))

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        with pytest.raises(RuntimeError, match="listener setup failed"):
            await reconnect_notify_conn(deps, backend, channels)

        new_conn.close.assert_called_once()
        new_conn.terminate.assert_not_called()

    async def test_reconnect_close_old_conn_is_bounded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """close_old=True (SIGHUP reload path): the background close of the
        replaced conn hangs - it is terminated after the bound while the
        swap to the new conn still completes."""
        import taskq.worker.notify as notify_mod

        monkeypatch.setattr(notify_mod, "CLOSE_TIMEOUT_SECS", 0.05)
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        old_conn = deps.notify_conn
        hang = asyncio.Event()  # never set → close() blocks forever
        old_conn.close = Mock(side_effect=lambda: hang.wait())

        new_conn = _mock_conn()

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        # Why the outer timeout: unguarded, the background close awaited
        # old_conn.close() unbounded, so terminate is never reached and the
        # poll below would spin forever in the red state.
        async with asyncio.timeout(5):
            await reconnect_notify_conn(deps, backend, channels, close_old=True)
            assert deps.notify_conn is new_conn
            for _ in range(500):
                if old_conn.terminate.called:
                    break
                await asyncio.sleep(0.01)

        old_conn.terminate.assert_called_once()

    async def test_reconnect_close_old_conn_fast_close_not_terminated(self) -> None:
        """close_old=True with a healthy close(): the old conn is closed
        once, never terminated. A no-regression pin."""
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)

        old_conn = deps.notify_conn
        new_conn = _mock_conn()

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        async with asyncio.timeout(5):
            await reconnect_notify_conn(deps, backend, channels, close_old=True)
            for _ in range(500):
                if old_conn.close.called:
                    break
                await asyncio.sleep(0.01)

        old_conn.close.assert_called_once()
        old_conn.terminate.assert_not_called()

    async def test_health_check_error_path_close_is_bounded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Health-check failure on a TaskQ-owned conn whose close() hangs:
        the close is terminated after the bound and the reconnect loop
        proceeds to swap in the factory-built conn."""
        import taskq.worker.notify as notify_mod

        monkeypatch.setattr(notify_mod, "CLOSE_TIMEOUT_SECS", 0.05)
        deps = _make_mock_deps()
        backend = _make_backend()
        channels = _make_channels(backend)
        shutdown = asyncio.Event()

        old_conn = deps.notify_conn
        old_conn.execute = AsyncMock(
            side_effect=asyncpg.PostgresConnectionError("simulated failure")
        )
        hang = asyncio.Event()  # never set → close() blocks forever
        old_conn.close = Mock(side_effect=lambda: hang.wait())

        new_conn = _mock_conn()

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
        try:
            # Why the outer timeout: unguarded, the error path awaited
            # conn.close() unbounded, so the swap never happens and the
            # poll below would spin forever in the red state.
            async with asyncio.timeout(5):
                for _ in range(500):
                    if deps.notify_conn is new_conn:
                        break
                    await asyncio.sleep(0.01)
                shutdown.set()
                await task
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        old_conn.terminate.assert_called_once()
        assert deps.notify_conn is new_conn


# ---- notify_reconnect_fn registration ----------------------------------------------------------------------


class TestReconnectFnRegistration:
    async def test_reconnect_fn_registered_when_factory_present(self) -> None:
        """With a notify_conn_factory, the listener registers
        deps.notify_reconnect_fn so reload_credentials can trigger a
        callback-aware reconnect; cleared when the listener stops."""
        deps = _make_mock_deps()
        backend = _make_backend()
        shutdown = asyncio.Event()

        task = asyncio.create_task(notify_listener_loop(deps, backend, shutdown, _WORKER_ID))
        # Bounded poll on the exact observable instead of a timed window:
        # the loop assigns deps.notify_reconnect_fn on its own task, so a
        # fixed 0.05s can race that under load (flake) or waste time idle.
        await wait_for_condition(
            lambda: deps.notify_reconnect_fn is not None,
            description="notify_listener_loop never registered deps.notify_reconnect_fn",
        )
        assert deps.notify_reconnect_fn is not None

        shutdown.set()
        await asyncio.wait_for(task, timeout=2.0)
        assert deps.notify_reconnect_fn is None

    async def test_reconnect_fn_not_registered_for_caller_owned_conn(self) -> None:
        """With a caller-owned notify_conn (no factory), the closure would
        raise RuntimeError if ever invoked - it must not be registered.
        reload_credentials already skips factory-less notify, so this is not
        a behavior change for reload."""
        deps = _make_mock_deps()
        deps.notify_conn_factory = None
        deps.owns_notify_conn = False
        backend = _make_backend()
        shutdown = asyncio.Event()

        # The double signals the point the negative assert needs a window
        # for: notify_listener_loop makes the register/skip decision
        # before its first add_listener call, so once that call lands the
        # decision point has been reached and passed - no timed window
        # hoping the loop got that far under load.
        listener_started = asyncio.Event()
        deps.notify_conn.add_listener = AsyncMock(
            side_effect=lambda *a, **kw: listener_started.set()
        )

        task = asyncio.create_task(notify_listener_loop(deps, backend, shutdown, _WORKER_ID))
        await wait_for(listener_started, timeout=5.0)
        assert deps.notify_reconnect_fn is None

        shutdown.set()
        await asyncio.wait_for(task, timeout=2.0)
        assert deps.notify_reconnect_fn is None


# ---- Cancel event routing --------------------------------------------------------------------------------------------


class TestCancelEventRouting:
    def _cancel_payload(
        self,
        job_id: str = "job-abc",
        worker_id: uuid.UUID = _WORKER_ID,
    ) -> str:
        return dumps_str({"type": "cancel", "job_id": job_id, "worker_id": str(worker_id)})

    async def test_events_callback_wakes_cancel_subscriber_for_matching_worker(self) -> None:
        """Fleet events callback sets _cancel_subscribers when worker_id matches."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", self._cancel_payload())
            await asyncio.wait_for(event.wait(), timeout=0.1)

    async def test_events_callback_ignores_different_worker_id(self) -> None:
        """Fleet events callback does not wake when worker_id doesn't match."""
        backend = _make_backend()
        other_worker = uuid.UUID("00000000-0000-0000-0000-000000000002")
        cb = _make_events_callback(backend, _WORKER_ID)

        async with backend.subscribe_cancel_wake() as event:
            cb(
                _mock_conn(),
                0,
                "taskq_events_taskq_test",
                self._cancel_payload(worker_id=other_worker),
            )
            await asyncio.sleep(0.02)
            assert not event.is_set(), "event must not fire for different worker_id"

    async def test_events_callback_ignores_unknown_event_type(self) -> None:
        """Fleet events callback ignores payloads with unknown type discriminator."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)

        payload = dumps_str({"type": "reschedule", "worker_id": str(_WORKER_ID)})

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", payload)
            await asyncio.sleep(0.02)
            assert not event.is_set(), "event must not fire for non-cancel type"

    async def test_events_callback_ignores_empty_payload(self) -> None:
        """Fleet events callback silently ignores an empty payload."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", "")
            await asyncio.sleep(0.02)
            assert not event.is_set()

    async def test_events_callback_ignores_invalid_json(self) -> None:
        """Fleet events callback silently ignores unparseable payloads."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", "not-json{{{")
            await asyncio.sleep(0.02)
            assert not event.is_set()

    @pytest.mark.parametrize(
        "callback_name", ["_make_events_callback", "_make_worker_events_callback"]
    )
    @pytest.mark.parametrize("payload", ["null", "42", '"cancel"', '["cancel"]', '{"type":'])
    async def test_non_object_json_payloads_drop_with_one_count(
        self,
        callback_name: str,
        payload: str,
        notify_parse_failed_count: list[int],
    ) -> None:
        """Valid JSON of the wrong shape is a drop, not an AttributeError.

        A foreign writer can put ``null``, a number, a string, or an array
        on the events channels. Reading ``.get`` on that value raised
        AttributeError out of the sync callback asyncpg invokes, so the
        notification killed the channel instead of being discarded. Each
        bad payload must count once and wake nobody.
        """
        backend = _make_backend()
        cb = (
            _make_events_callback(backend, _WORKER_ID)
            if callback_name == "_make_events_callback"
            else _make_worker_events_callback(backend)
        )

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", payload)
            assert not event.is_set(), f"a non-object payload must not wake: {payload!r}"

        assert notify_parse_failed_count[0] == 1

    async def test_parse_failure_logs_the_payload_head_once(
        self, notify_parse_failed_count: list[int]
    ) -> None:
        """The drop's log carries the payload's head, not an unbounded copy."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)
        long_payload = '{"type": ' + "x" * 500

        async with backend.subscribe_cancel_wake() as event:
            with structlog.testing.capture_logs() as logs:
                cb(_mock_conn(), 0, "taskq_events_taskq_test", long_payload)
            assert not event.is_set()

        parse_failed = [e for e in logs if e.get("event") == "notify-payload-parse-failed"]
        assert len(parse_failed) == 1
        assert parse_failed[0]["payload"] == long_payload[:200]
        assert notify_parse_failed_count[0] == 1

    async def test_empty_and_unknown_type_payloads_are_not_parse_failures(
        self, notify_parse_failed_count: list[int]
    ) -> None:
        """Only parse drops count: an empty payload and a valid envelope
        of an unhandled type are ordinary, not failures."""
        backend = _make_backend()
        cb = _make_events_callback(backend, _WORKER_ID)

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, "taskq_events_taskq_test", "")
            cb(
                _mock_conn(),
                0,
                "taskq_events_taskq_test",
                dumps_str({"worker_id": str(_WORKER_ID)}),
            )
            cb(
                _mock_conn(),
                0,
                "taskq_events_taskq_test",
                dumps_str({"type": "reschedule", "worker_id": str(_WORKER_ID)}),
            )
            assert not event.is_set()

        assert notify_parse_failed_count[0] == 0

    async def test_worker_events_callback_wakes_cancel_subscriber(self) -> None:
        """Per-worker callback wakes _cancel_subscribers for any cancel payload."""
        backend = _make_backend()
        cb = _make_worker_events_callback(backend)

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, f"taskq_worker_taskq_test_{_WORKER_ID}", self._cancel_payload())
            await asyncio.wait_for(event.wait(), timeout=0.1)

    async def test_worker_events_callback_ignores_non_cancel_type(self) -> None:
        """Per-worker callback ignores non-cancel event types."""
        backend = _make_backend()
        cb = _make_worker_events_callback(backend)

        payload = dumps_str({"type": "heartbeat_ping", "worker_id": str(_WORKER_ID)})

        async with backend.subscribe_cancel_wake() as event:
            cb(_mock_conn(), 0, f"taskq_worker_taskq_test_{_WORKER_ID}", payload)
            await asyncio.sleep(0.02)
            assert not event.is_set()

    async def test_cancel_subscriber_not_set_by_wake_callback(self) -> None:
        """Wake callback must not fire _cancel_subscribers."""
        backend = _make_backend()
        wake_cb = _make_callback(backend)

        async with backend.subscribe_cancel_wake() as cancel_event:
            wake_cb(_mock_conn(), 0, "taskq_wake_taskq_test", "")
            await asyncio.sleep(0.02)
            assert not cancel_event.is_set(), "wake callback must not set cancel event"

    async def test_cancel_subscriber_fan_out(self) -> None:
        """Two subscribe_cancel_wake() contexts; worker callback fires; both events set."""
        backend = _make_backend()
        cb = _make_worker_events_callback(backend)

        payload = dumps_str({"type": "cancel", "job_id": "x", "worker_id": str(_WORKER_ID)})

        async with (
            backend.subscribe_cancel_wake() as event_a,
            backend.subscribe_cancel_wake() as event_b,
        ):
            cb(_mock_conn(), 0, f"taskq_worker_taskq_test_{_WORKER_ID}", payload)
            await asyncio.wait_for(event_a.wait(), timeout=0.1)
            await asyncio.wait_for(event_b.wait(), timeout=0.1)


# ── Watchdog exemption ─────────────────────────────────────────────────


async def test_health_check_loop_does_not_register_a_liveness_tick() -> None:
    """The notify health-check loop must stay exempt from detector 2.

    Registering a tick here force-exits healthy workers three ways, all of
    them real:

    1. The loop returns early on legitimate paths - a dropped connection,
       and the notify-listener-disabled fallback that deliberately keeps
       the worker running on poll-based dispatch. A registration left
       behind goes stale while the worker is fine.
    2. The reconnect retry loop backs off to 30s between attempts without
       ticking, so a small health-check interval puts the budget at the
       floor and trips during exactly the PG outage the reconnect logic
       exists to survive.
    3. Its cadence tracks IO, not progress.

    Detectors 1, 3 and 4 cover this loop instead.
    """
    from taskq.worker._watchdog import LoopLiveness

    deps = _make_mock_deps()
    deps.liveness = LoopLiveness()
    backend = _make_backend()
    shutdown = asyncio.Event()
    channels: list[tuple[str, Callable[[asyncpg.Connection, int, str, str], None]]] = []

    task = asyncio.create_task(_health_check_loop(deps, backend, shutdown, channels))
    for _ in range(50):
        await asyncio.sleep(0)
    shutdown.set()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert deps.liveness.ages() == {}, (
        f"notify health-check loop registered a staleness budget: {deps.liveness.ages()}"
    )


# -- add_listener timeboxed --------------------------
#
# asyncpg's add_listener is the last unbounded I/O on the notify path. A
# half-open PG connection that accepts TCP but stalls on the LISTEN handshake
# would wedge the notify loop forever. These tests pin the wait_for bound
# applied to every add_listener call site.


class TestAddListenerTimeout:
    async def test_reconnect_add_listener_stall_is_timeboxed_and_conn_closed(self) -> None:
        """A stalling add_listener in reconnect_notify_conn is timeboxed;
        the fresh conn is closed (via the existing except-BaseException
        cleanup) and TimeoutError propagates."""
        deps = _make_mock_deps(listener_setup_timeout=0.05)
        backend = _make_backend()
        channels = _make_channels(backend)

        hang = asyncio.Event()
        new_conn = _mock_conn()
        new_conn.add_listener = Mock(side_effect=lambda *a, **kw: hang.wait())

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        async with asyncio.timeout(5):
            with pytest.raises(TimeoutError):
                await reconnect_notify_conn(deps, backend, channels)

        new_conn.close.assert_called_once()

    async def test_reconnect_add_listener_succeeds_within_timeout(self) -> None:
        """A successful add_listener within the timeout works normally -
        no timeout raised, callbacks registered, deps.notify_conn swapped."""
        deps = _make_mock_deps(listener_setup_timeout=5.0)
        backend = _make_backend()
        channels = _make_channels(backend)

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)

            assert deps.notify_conn is new_conn
            assert new_conn.add_listener.call_count == len(channels)

    async def test_listener_loop_initial_add_listener_stall_is_timeboxed(self) -> None:
        """A stalling add_listener during notify_listener_loop's initial
        setup is timeboxed; the TaskQ-owned conn is closed (bounded) and
        TimeoutError propagates through the finally cleanup."""
        deps = _make_mock_deps(listener_setup_timeout=0.05)
        backend = _make_backend()
        shutdown = asyncio.Event()

        hang = asyncio.Event()
        conn = deps.notify_conn
        conn.add_listener = Mock(side_effect=lambda *a, **kw: hang.wait())

        async with asyncio.timeout(5):
            with pytest.raises(TimeoutError):
                await notify_listener_loop(deps, backend, shutdown, _WORKER_ID)

        conn.close.assert_called_once()

    async def test_listener_loop_initial_add_listener_stall_does_not_close_caller_owned(
        self,
    ) -> None:
        """A caller-owned notify_conn that stalls on add_listener is not
        closed - the ownership contract holds even on the timeout path."""
        deps = _make_mock_deps(listener_setup_timeout=0.05)
        deps.owns_notify_conn = False
        backend = _make_backend()
        shutdown = asyncio.Event()

        hang = asyncio.Event()
        conn = deps.notify_conn
        conn.add_listener = Mock(side_effect=lambda *a, **kw: hang.wait())

        async with asyncio.timeout(5):
            with pytest.raises(TimeoutError):
                await notify_listener_loop(deps, backend, shutdown, _WORKER_ID)

        conn.close.assert_not_called()

    async def test_timeout_setting_respected_different_values(self) -> None:
        """The timeout value from settings is respected - a 0.2s timeout
        allows a 0.1s add_listener to succeed, while a 0.02s timeout
        cancels it."""
        deps = _make_mock_deps(listener_setup_timeout=0.2)
        backend = _make_backend()
        channels = _make_channels(backend)

        new_conn = _mock_conn()
        new_conn.execute = AsyncMock()

        call_count = 0

        async def slow_add_listener(*a: object, **kw: object) -> None:
            nonlocal call_count
            call_count += 1
            await asyncio.sleep(0.1)

        new_conn.add_listener = slow_add_listener

        async def factory() -> Mock:
            return new_conn

        deps.notify_conn_factory = factory

        import taskq.worker.notify as notify_mod

        with pytest.MonkeyPatch().context() as monkeypatch:
            monkeypatch.setattr(notify_mod, "logger", Mock())

            await reconnect_notify_conn(deps, backend, channels)
            assert call_count == len(channels)

        deps2 = _make_mock_deps(listener_setup_timeout=0.02)
        backend2 = _make_backend()
        channels2 = _make_channels(backend2)

        new_conn2 = _mock_conn()
        new_conn2.execute = AsyncMock()

        call_count2 = 0

        async def slow_add_listener2(*a: object, **kw: object) -> None:
            nonlocal call_count2
            call_count2 += 1
            await asyncio.sleep(0.1)

        new_conn2.add_listener = slow_add_listener2

        async def factory2() -> Mock:
            return new_conn2

        deps2.notify_conn_factory = factory2

        with pytest.MonkeyPatch().context() as monkeypatch2:
            monkeypatch2.setattr(notify_mod, "logger", Mock())

            async with asyncio.timeout(5):
                with pytest.raises(TimeoutError):
                    await reconnect_notify_conn(deps2, backend2, channels2)

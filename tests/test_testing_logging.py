"""Behavioural tests for ``taskq.testing.logging``: the logging-state sandbox
and the structlog lazy-proxy pin sweep.

``isolated_logging_state()`` is the public sandbox a test uses to exercise
``setup_logging()``, ``install_events_level_filter()``, or a host structlog
configuration. The tests here prove what a caller can observe: what the block
starts from, what the host gets back on exit (by return, by exception, and
across nesting), and that the state TaskQ's own bootstrap depends on survives
the round trip.
"""

import importlib
import logging
import subprocess
import sys
import types
from pathlib import Path

import pytest
import structlog

import taskq.obs as obs_mod
import taskq.testing
import taskq.testing.logging as testing_logging
from taskq.testing.logging import _unpin_cached_loggers, isolated_logging_state
from tests._migrate_cli_fakes import clean_cli_subprocess_env

_REPO_ROOT = Path(__file__).resolve().parents[1]


def _processor_formatter_handlers() -> list[logging.Handler]:
    return [
        handler
        for handler in logging.root.handlers
        if isinstance(handler, logging.StreamHandler)
        and isinstance(handler.formatter, structlog.stdlib.ProcessorFormatter)
    ]


# ── public surface ────────────────────────────────────────────────────


def test_isolated_logging_state_is_exported_from_the_package_namespace() -> None:
    assert testing_logging.__all__ == ["isolated_logging_state"]
    assert testing_logging.isolated_logging_state is isolated_logging_state
    assert taskq.testing.isolated_logging_state is isolated_logging_state
    assert "isolated_logging_state" in taskq.testing.__all__


# ── entry: the clean sandbox ──────────────────────────────────────────


def test_entering_starts_a_clean_sandbox_and_keeps_capture_handlers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    obs_mod.setup_logging(level="WARNING", events_level="warning")
    structlog.contextvars.bind_contextvars(job_id="host-job")
    assert _processor_formatter_handlers(), (
        "the host must start configured for this test to prove anything"
    )

    with isolated_logging_state():
        assert obs_mod.is_logging_configured() is False
        assert obs_mod.get_events_level() == "info"
        assert structlog.is_configured() is False
        assert _processor_formatter_handlers() == []
        assert caplog.handler in logging.root.handlers
        assert structlog.contextvars.get_contextvars() == {}
        assert logging.getLogger("taskq").level == logging.NOTSET

        obs_mod.setup_logging(level="DEBUG", events_level="off")
        assert obs_mod.is_logging_configured() is True
        assert obs_mod.get_events_level() == "off"


# ── exit: exact restoration ───────────────────────────────────────────


def test_exit_restores_the_hosts_structlog_configuration_and_flags() -> None:
    obs_mod.setup_logging(level="WARNING", events_level="warning")
    host_processors = structlog.get_config()["processors"]
    host_handlers = list(logging.root.handlers)
    host_root_level = logging.root.level

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG", events_level="off")

    assert obs_mod.is_logging_configured() is True
    assert obs_mod.get_events_level() == "warning"
    assert structlog.is_configured() is True
    assert structlog.get_config()["processors"] is host_processors
    assert logging.root.handlers == host_handlers
    assert logging.root.level == host_root_level


def test_exit_restores_root_and_taskq_logger_levels_and_contextvars() -> None:
    taskq_logger = logging.getLogger("taskq")
    logging.root.setLevel(logging.ERROR)
    taskq_logger.setLevel(logging.CRITICAL)
    structlog.contextvars.bind_contextvars(job_id="host-job", actor="host-actor")

    with isolated_logging_state():
        logging.root.setLevel(logging.DEBUG)
        taskq_logger.setLevel(logging.DEBUG)
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(inside="block")

    assert logging.root.level == logging.ERROR
    assert taskq_logger.level == logging.CRITICAL
    assert structlog.contextvars.get_contextvars() == {"job_id": "host-job", "actor": "host-actor"}


def test_exit_restores_host_state_when_the_block_raises() -> None:
    obs_mod.setup_logging(level="WARNING", events_level="warning")
    host_processors = structlog.get_config()["processors"]

    with pytest.raises(RuntimeError, match="block failed"), isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG", events_level="off")
        structlog.contextvars.bind_contextvars(inside="block")
        raise RuntimeError("block failed")

    assert obs_mod.is_logging_configured() is True
    assert obs_mod.get_events_level() == "warning"
    assert structlog.get_config()["processors"] is host_processors
    assert structlog.contextvars.get_contextvars() == {}


def test_nested_blocks_restore_each_outer_state() -> None:
    obs_mod.setup_logging(level="WARNING", events_level="warning")

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG", events_level="debug")
        outer_handlers = list(logging.root.handlers)
        structlog.contextvars.bind_contextvars(scope="outer")

        with isolated_logging_state():
            assert obs_mod.is_logging_configured() is False
            assert structlog.contextvars.get_contextvars() == {}
            obs_mod.setup_logging(level="ERROR", events_level="off")
            structlog.contextvars.bind_contextvars(scope="inner")

        assert obs_mod.is_logging_configured() is True
        assert obs_mod.get_events_level() == "debug"
        assert logging.root.handlers == outer_handlers
        assert structlog.contextvars.get_contextvars() == {"scope": "outer"}

    assert obs_mod.get_events_level() == "warning"


def test_processor_list_mutated_inside_the_block_is_restored() -> None:
    """``install_events_level_filter()`` mutates the active processor list in
    place — the documented host-integration pattern. The saved snapshot must
    not alias that list, and the host's own list object is repaired on exit."""
    host_processors: list[structlog.types.Processor] = [structlog.stdlib.filter_by_level]
    structlog.configure(processors=host_processors, logger_factory=structlog.stdlib.LoggerFactory())
    assert structlog.get_config()["processors"] is host_processors

    with isolated_logging_state():
        # A host-owned chain installed inside the block, then TaskQ's filter
        # added to it in place (``worker_main(configure_logging=False)``).
        structlog.configure(
            processors=host_processors, logger_factory=structlog.stdlib.LoggerFactory()
        )
        assert obs_mod.install_events_level_filter() is True
        assert obs_mod.events_level_filter in structlog.get_config()["processors"]

    assert structlog.get_config()["processors"] is host_processors
    assert host_processors == [structlog.stdlib.filter_by_level]


def test_exit_restores_a_tuple_processor_configuration() -> None:
    """A host may configure structlog with a tuple of processors; the snapshot
    restores that object as-is rather than assuming a mutable list."""
    host_processors = (structlog.stdlib.filter_by_level, structlog.processors.JSONRenderer())
    structlog.configure(processors=host_processors, logger_factory=structlog.stdlib.LoggerFactory())

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG")

    assert structlog.get_config()["processors"] is host_processors


def test_exit_restores_every_structlog_configuration_field() -> None:
    class HostBoundLogger(structlog.stdlib.BoundLogger):
        pass

    class HostContext(dict[str, object]):
        pass

    host_factory = structlog.stdlib.LoggerFactory()
    structlog.configure(
        processors=[structlog.stdlib.filter_by_level],
        wrapper_class=HostBoundLogger,
        context_class=HostContext,
        logger_factory=host_factory,
        cache_logger_on_first_use=False,
    )
    host_config = structlog.get_config()

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG")

    restored_config = structlog.get_config()
    assert restored_config == host_config
    assert restored_config["wrapper_class"] is HostBoundLogger
    assert restored_config["context_class"] is HostContext
    assert restored_config["logger_factory"] is host_factory
    assert restored_config["cache_logger_on_first_use"] is False


def test_exit_restores_an_unconfigured_structlog_host() -> None:
    structlog.reset_defaults()
    host_config = structlog.get_config()

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG")
        assert structlog.is_configured()

    assert not structlog.is_configured()
    assert structlog.get_config() == host_config
    assert not obs_mod.is_logging_configured()


def test_exit_restores_an_unconfigured_host_with_an_in_place_processor_change() -> None:
    """Installing TaskQ's filter does not mark structlog as configured."""
    structlog.reset_defaults()
    host_processors = structlog.get_config()["processors"]
    assert obs_mod.install_events_level_filter() is True
    assert not structlog.is_configured()

    with isolated_logging_state():
        obs_mod.setup_logging(level="DEBUG")

    restored_processors = structlog.get_config()["processors"]
    assert not structlog.is_configured()
    assert restored_processors == host_processors
    assert restored_processors.count(obs_mod.events_level_filter) == 1


def test_import_time_default_chain_identity_survives_the_block() -> None:
    """A process that imported TaskQ and never configured structlog itself
    starts on TaskQ's import-time default chain. After the block, that exact
    chain must still be recognized so the CLI bootstrap configures logging."""
    script = """
import logging

import structlog

import taskq  # installs TaskQ's import-time default chain
import taskq.obs._structlog as structlog_mod
from taskq.obs._structlog import configure_cli_logging_if_unconfigured
from taskq.testing import isolated_logging_state

assert structlog.is_configured()
assert structlog.get_config()["processors"] is structlog_mod._default_chain_processors
assert not logging.root.handlers

with isolated_logging_state():
    assert not structlog.is_configured()

assert structlog.get_config()["processors"] is structlog_mod._default_chain_processors
assert structlog_mod._is_structlog_unconfigured_or_taskq_default()
assert not logging.root.handlers
assert configure_cli_logging_if_unconfigured(level="DEBUG") is True
assert any(
    isinstance(handler, logging.StreamHandler)
    and isinstance(handler.formatter, structlog.stdlib.ProcessorFormatter)
    for handler in logging.root.handlers
)
"""
    result = subprocess.run(  # noqa: S603  # Why: fixed literal script run under the current interpreter, never user input.
        [sys.executable, "-c", script],
        cwd=_REPO_ROOT,
        env=clean_cli_subprocess_env(_REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


# ── cached lazy-proxy pins ────────────────────────────────────────────


def test_unpin_cached_loggers_restores_capture_for_pinned_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proxy pinned under ``cache_logger_on_first_use`` bypasses
    ``capture_logs``; the sweep must return it to lazy rebinding.

    A module-level proxy first bound while the production configuration
    (``cache_logger_on_first_use=True``) is active keeps its frozen processor
    chain on the INSTANCE, so later ``capture_logs`` windows — which swap only
    the CURRENT config's processor list — see none of its events.
    """
    module = types.ModuleType("_taskq_pinned_logger_module")
    pinned_log = structlog.get_logger("taskq.test.pinned-logger")
    vars(module)["pinned_log"] = pinned_log
    monkeypatch.setitem(sys.modules, "_taskq_pinned_logger_module", module)

    structlog.configure(cache_logger_on_first_use=True)
    pinned_log.bind()
    assert "bind" in vars(pinned_log), "the proxy must start pinned for this test to prove anything"

    # The inter-test reset: a fresh processor list orphans the list instance
    # the pinned proxy's assembled logger still holds by reference — which is
    # exactly why a config-only reset cannot restore capture for it.
    structlog.reset_defaults()

    with structlog.testing.capture_logs() as missed:
        pinned_log.info("pinned-proxy-event")
    assert missed == [], (
        "a pinned proxy must bypass capture_logs - otherwise there is no defect to guard against"
    )

    _unpin_cached_loggers()

    assert "bind" not in vars(pinned_log), "the sweep must delete the instance-level bind"
    with structlog.testing.capture_logs() as captured:
        pinned_log.info("unpinned-proxy-event")
    assert [e["event"] for e in captured] == ["unpinned-proxy-event"]


def test_unpin_cached_loggers_scans_equal_length_module_swaps() -> None:
    """One module dropped and another added between sweeps leaves
    ``sys.modules`` the same size; the sweep must still find the new module's
    proxy rather than trusting the module count."""
    first_name = "_taskq_pin_sweep_first"
    second_name = "_taskq_pin_sweep_second"
    first_proxy = structlog.get_logger("taskq.test.pin-sweep-first")
    second_proxy = structlog.get_logger("taskq.test.pin-sweep-second")
    structlog.configure(cache_logger_on_first_use=True)
    try:
        first_module = types.ModuleType(first_name)
        vars(first_module)["pinned_log"] = first_proxy
        sys.modules[first_name] = first_module
        module_count = len(sys.modules)

        first_proxy.bind()
        _unpin_cached_loggers()
        assert "bind" not in vars(first_proxy)

        second_module = types.ModuleType(second_name)
        vars(second_module)["pinned_log"] = second_proxy
        del sys.modules[first_name]
        sys.modules[second_name] = second_module
        assert len(sys.modules) == module_count, (
            "the swap must keep the module count equal for this test to prove anything"
        )
        second_proxy.bind()
        assert "bind" in vars(second_proxy)

        _unpin_cached_loggers()

        assert "bind" not in vars(second_proxy)
        with structlog.testing.capture_logs() as captured:
            second_proxy.info("post-swap-event")
        assert [e["event"] for e in captured] == ["post-swap-event"]
    finally:
        sys.modules.pop(first_name, None)
        sys.modules.pop(second_name, None)


def test_unpin_cached_loggers_scans_a_module_replaced_under_the_same_name() -> None:
    """Removing and re-importing a module reuses its name with a new namespace."""
    module_name = "_taskq_replaced_logger_module"
    first_proxy = structlog.get_logger("taskq.test.replaced-logger-first")
    replacement_proxy = structlog.get_logger("taskq.test.replaced-logger-second")
    structlog.configure(cache_logger_on_first_use=True)
    try:
        first_module = types.ModuleType(module_name)
        vars(first_module)["pinned_log"] = first_proxy
        sys.modules[module_name] = first_module
        first_proxy.bind()
        _unpin_cached_loggers()

        replacement_module = types.ModuleType(module_name)
        vars(replacement_module)["pinned_log"] = replacement_proxy
        sys.modules[module_name] = replacement_module
        replacement_proxy.bind()
        structlog.reset_defaults()
        with structlog.testing.capture_logs() as missed:
            replacement_proxy.info("pinned-replacement-module-event")
        assert missed == []

        _unpin_cached_loggers()

        with structlog.testing.capture_logs() as captured:
            replacement_proxy.info("replacement-module-event")
        assert [entry["event"] for entry in captured] == ["replacement-module-event"]
    finally:
        sys.modules.pop(module_name, None)


@pytest.mark.parametrize(
    "add_companion_module",
    [False, True],
    ids=["same-module-set", "module-set-changed"],
)
def test_unpin_cached_loggers_scans_a_reloaded_module(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    add_companion_module: bool,
) -> None:
    """Reloading replaces proxies whether or not the module set changes."""
    module_name = "_taskq_reloaded_logger_module"
    companion_name = "_taskq_reloaded_logger_companion"
    (tmp_path / f"{module_name}.py").write_text(
        "import structlog\npinned_log = structlog.get_logger('taskq.test.reloaded-logger')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    structlog.configure(cache_logger_on_first_use=True)
    try:
        module = importlib.import_module(module_name)
        first_proxy = vars(module)["pinned_log"]
        first_proxy.bind()
        _unpin_cached_loggers()

        importlib.reload(module)
        replacement_proxy = vars(module)["pinned_log"]
        assert replacement_proxy is not first_proxy
        if add_companion_module:
            # A lazy import selects the registry's full refresh; it must not
            # skip proxies replaced in existing modules.
            sys.modules[companion_name] = types.ModuleType(companion_name)
        replacement_proxy.bind()
        structlog.reset_defaults()
        with structlog.testing.capture_logs() as missed:
            replacement_proxy.info("pinned-reloaded-module-event")
        assert missed == []

        _unpin_cached_loggers()

        with structlog.testing.capture_logs() as captured:
            replacement_proxy.info("reloaded-module-event")
        assert [entry["event"] for entry in captured] == ["reloaded-module-event"]
    finally:
        sys.modules.pop(module_name, None)
        sys.modules.pop(companion_name, None)


def test_entry_unpins_a_host_pinned_proxy_so_capture_logs_works_inside_the_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A module-level proxy pinned under host ``setup_logging()`` before entry
    must be unpinned when entering ``isolated_logging_state()`` so
    ``structlog.testing.capture_logs()`` inside the sandbox observes its events."""
    module = types.ModuleType("_taskq_host_pinned_logger_module")
    pinned_log = structlog.get_logger("taskq.test.host-pinned-logger")
    vars(module)["pinned_log"] = pinned_log
    monkeypatch.setitem(sys.modules, "_taskq_host_pinned_logger_module", module)

    obs_mod.setup_logging(level="INFO")
    pinned_log.bind()
    assert "bind" in vars(pinned_log), "host setup_logging() must pin the proxy before entry"

    with isolated_logging_state():
        assert "bind" not in vars(pinned_log)
        with structlog.testing.capture_logs() as captured:
            pinned_log.info("sandbox-captured-event")

    assert [entry["event"] for entry in captured] == ["sandbox-captured-event"]


def test_exit_unpins_a_proxy_pinned_inside_the_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = types.ModuleType("_taskq_isolated_pinned_logger_module")
    pinned_log = structlog.get_logger("taskq.test.isolated-pinned-logger")
    vars(module)["pinned_log"] = pinned_log
    monkeypatch.setitem(sys.modules, "_taskq_isolated_pinned_logger_module", module)

    with isolated_logging_state():
        structlog.configure(cache_logger_on_first_use=True)
        pinned_log.bind()
        assert "bind" in vars(pinned_log)

    assert "bind" not in vars(pinned_log)


def test_unpin_rediscovers_proxy_after_temporary_monkeypatch_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sweep running while a module's logger attribute is temporarily
    replaced by a non-proxy spy must not evict that module from future sweeps;
    once restored, a later pin on the real proxy is still cleared."""
    module = types.ModuleType("_taskq_monkeypatched_logger_module")
    real_proxy = structlog.get_logger("taskq.test.monkeypatched-logger")
    vars(module)["_log"] = real_proxy
    monkeypatch.setitem(sys.modules, "_taskq_monkeypatched_logger_module", module)

    _unpin_cached_loggers()

    # Sweep while the attribute is replaced by a plain spy (no lazy proxies on module).
    vars(module)["_log"] = object()
    _unpin_cached_loggers()

    # Restore the real proxy, pin it under setup_logging(), and verify the next sweep clears it.
    vars(module)["_log"] = real_proxy
    obs_mod.setup_logging(level="INFO")
    real_proxy.bind()
    assert "bind" in vars(real_proxy)

    with isolated_logging_state():
        assert "bind" not in vars(real_proxy)
        with structlog.testing.capture_logs() as captured:
            real_proxy.info("restored-proxy-event")

    assert [entry["event"] for entry in captured] == ["restored-proxy-event"]

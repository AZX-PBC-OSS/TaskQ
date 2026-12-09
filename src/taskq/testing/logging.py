"""Isolation of TaskQ's and structlog's process-global logging state for tests.

For any test (or library test helper) that exercises ``setup_logging()``,
``install_events_level_filter()``, or a host ``structlog`` configuration:
:func:`isolated_logging_state` runs a block against a clean logging sandbox and
restores the host's exact pre-entry state afterwards.

Importing this module pulls in neither ``pytest`` nor a database, broker, or
OTel SDK, so it is usable from the lightest unit test. The state it protects
belongs to :mod:`taskq.obs._structlog`; the snapshot/reset/restore helpers
live there.
"""

import contextlib
import sys
import weakref
from collections.abc import Generator
from types import ModuleType

from structlog._config import BoundLoggerLazyProxy

from taskq.obs._structlog import (
    _reset_logging_state,
    _restore_logging_state,
    _snapshot_logging_state,
)

__all__ = ["isolated_logging_state"]


@contextlib.contextmanager
def isolated_logging_state() -> Generator[None, None, None]:
    """Run a block against a clean TaskQ/structlog logging sandbox.

    Use it in a test that exercises logging configuration (``setup_logging()``,
    ``install_events_level_filter()``, a worker started with
    ``configure_logging=False``) without leaking process-global state into the
    rest of the suite and without clobbering the host application's logging::

        with isolated_logging_state():
            setup_logging(level="DEBUG")
            # ... exercise the code under test ...

    On entry the block starts from a clean sandbox: structlog is reset to its
    built-in defaults, bound contextvars are cleared, TaskQ's
    ``ProcessorFormatter`` root handler is removed (a ``caplog`` or
    ``LogCaptureHandler`` stays), ``is_logging_configured()`` is ``False``, the
    events level is ``"info"``, and the ``"taskq"`` logger level is ``NOTSET``.

    On exit — by return, by exception, or after nested blocks — the exact
    pre-entry state is restored: structlog's configuration or unconfigured reset
    state (a configured processor sequence keeps its identity, with list contents
    written back so an in-place ``install_events_level_filter()`` cannot stick),
    the exact ``logging.root`` handler list and level, the ``"taskq"`` logger
    level, the bound contextvars, ``is_logging_configured()``, and
    ``get_events_level()``.
    Lazy structlog proxies pinned under ``cache_logger_on_first_use`` are
    unpinned at both ends so neither the block nor the host keeps rendering
    through a frozen chain. The sandbox is process-global; do not enter it
    concurrently from threads or async tasks.
    """
    snapshot = _snapshot_logging_state()
    _unpin_cached_loggers()
    _reset_logging_state()
    try:
        yield
    finally:
        _unpin_cached_loggers()
        _restore_logging_state(snapshot)


# ── structlog lazy-proxy pin sweep ─────────────────────────────────────
#
# ``setup_logging`` configures structlog with ``cache_logger_on_first_use=True``.
# A module-level ``structlog.get_logger(...)`` proxy whose ``bind`` first runs
# while that flag is in force gets an instance-level ``bind`` closure wrapping
# the assembled logger, the production processor chain frozen onto the proxy
# (``structlog._config.BoundLoggerLazyProxy.bind``). ``structlog.reset_defaults()``
# replaces the configuration but cannot reach those closures: the pinned proxy
# keeps rendering through the frozen chain forever, so a later test's
# ``structlog.testing.capture_logs``, which swaps only the current config's
# processor list, captures none of its events. The victim test then fails on
# an empty capture with no hint why, and only when a polluter test happened to
# run earlier in the same process (the event still reaches stdlib handlers,
# which is what makes the failure order-dependent rather than total).
#
# Resetting defaults at both ends of a block therefore cannot isolate a suite
# on its own; the pin must be deleted from the proxy instance. Deleting the
# instance attribute restores the class's lazy ``bind``, so the proxy rebinds
# against whatever configuration the next caller runs under.

# Module-level proxies exist because a module's own import-time statements
# created them, so new or replaced modules need their namespaces scanned, and
# registered proxy lists need refreshing when ``importlib.reload`` replaces the
# proxy objects. Comparing module *names* (never ``len(sys.modules)``) catches an
# equal-length swap; comparing weak module identities also catches removal and
# re-import under the same name without retaining removed modules. Only modules
# that hold a proxy are retained strongly, and removed proxies are dropped.
# Note: this registry discovers proxies created on import, module replacement,
# or reload; a proxy attached dynamically at runtime to an already-scanned,
# unchanged module is outside that scope.
_known_lazy_proxies: dict[str, list[BoundLoggerLazyProxy]] = {}
_scanned_module_names: set[str] = set()
_scanned_module_refs: dict[str, weakref.ReferenceType[ModuleType]] = {}


def _refresh_lazy_proxy_registry() -> None:
    """Index lazy proxies in modules imported, replaced, or reloaded since the last sweep."""
    global _scanned_module_names, _scanned_module_refs
    current_modules = dict(sys.modules)
    current_names = set(current_modules)
    if current_names == _scanned_module_names and all(
        (module_ref := _scanned_module_refs.get(name)) is not None and module_ref() is module
        for name, module in current_modules.items()
    ):
        for name in tuple(_known_lazy_proxies):
            # Keep the module registered even if its proxy list is temporarily
            # empty (for example while a test monkeypatches ``module._log`` to
            # a spy): deleting the entry would hide the restored proxy from
            # every future sweep in this process.
            _known_lazy_proxies[name] = _module_lazy_proxies(current_modules.get(name))
        return
    for name, module in current_modules.items():
        module_ref = _scanned_module_refs.get(name)
        if (
            name in _scanned_module_names
            and module_ref is not None
            and module_ref() is module
            and name not in _known_lazy_proxies
        ):
            continue
        proxies = _module_lazy_proxies(module)
        if proxies or name in _known_lazy_proxies:
            _known_lazy_proxies[name] = proxies
    for name in _scanned_module_names.difference(current_names):
        _known_lazy_proxies.pop(name, None)
    _scanned_module_refs = {}
    for name, module in current_modules.items():
        try:
            _scanned_module_refs[name] = weakref.ref(module)
        except TypeError:
            # ``sys.modules`` can hold None or a non-module test double.
            continue
    _scanned_module_names = current_names


def _module_lazy_proxies(module: object) -> list[BoundLoggerLazyProxy]:
    """Return the lazy proxies bound at module level, if *module* holds any."""
    if module is None:  # pyright: ignore[reportUnnecessaryComparison]  # Why: sys.modules can hold None entries (blocked/stale imports) at runtime; the stubs model it as ModuleType only.
        return []
    try:
        namespace = vars(module)
    except TypeError:
        return []  # a non-module object a test stuffed into sys.modules
    return [value for value in namespace.values() if isinstance(value, BoundLoggerLazyProxy)]


def _unpin_cached_loggers() -> None:
    """Delete instance-pinned ``bind`` closures from every module-level lazy proxy.

    A proxy pinned under ``cache_logger_on_first_use=True`` renders through its
    frozen processor chain regardless of later configuration, bypassing any
    ``capture_logs`` window. Removing the instance attribute restores lazy
    class-level dispatch so the next use rebinds against the current config.
    Proxies not (or no longer) pinned are untouched; rebinding rather than
    deleting would freeze a stale chain onto them instead.
    """
    _refresh_lazy_proxy_registry()
    for proxies in _known_lazy_proxies.values():
        for proxy in proxies:
            if "bind" in vars(proxy):
                del proxy.bind

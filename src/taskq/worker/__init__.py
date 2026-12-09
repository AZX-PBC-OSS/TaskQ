"""Worker subsystem: pool management, deps, heartbeat, and connection budgeting.

All imports are lazy via ``__getattr__`` so that importing any submodule
(e.g. ``taskq.worker.budget``) does not pull in ``asyncpg`` or
concrete backends.  This keeps ``import taskq.testing`` lean.

The names below are also imported under ``TYPE_CHECKING`` so static tools
(pyright, mkdocstrings) can resolve them without triggering the runtime
imports the lazy ``__getattr__`` is designed to avoid, at type-check
time nothing is actually executed, so this costs nothing at runtime.
"""

# pyright: reportUnsupportedDunderAll=false

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from taskq.connections import WorkerConnections
    from taskq.worker._bootstrap import worker_main, worker_main_async
    from taskq.worker.budget import ConnectionBudget, compute_connection_budget
    from taskq.worker.cancel import ActiveJobRegistry, CancelController, make_cancel_controller
    from taskq.worker.deps import WorkerDeps, open_worker_deps, reload_credentials
    from taskq.worker.heartbeat import heartbeat_loop, isolate_self
    from taskq.worker.run import run_worker_to_exit
    from taskq.worker.shutdown import ShutdownPhase, drain_local_queue_to_pending
    from taskq.worker.startup import sync_actor_config


def __getattr__(name: str) -> object:
    _lazy = {
        "ActiveJobRegistry": lambda: _imp("taskq.worker.cancel", "ActiveJobRegistry"),
        "CancelController": lambda: _imp("taskq.worker.cancel", "CancelController"),
        "ConnectionBudget": lambda: _imp("taskq.worker.budget", "ConnectionBudget"),
        "ShutdownPhase": lambda: _imp("taskq.worker.shutdown", "ShutdownPhase"),
        "WorkerConnections": lambda: _imp("taskq.connections", "WorkerConnections"),
        "WorkerDeps": lambda: _imp("taskq.worker.deps", "WorkerDeps"),
        "compute_connection_budget": lambda: _imp(
            "taskq.worker.budget", "compute_connection_budget"
        ),
        "drain_local_queue_to_pending": lambda: _imp(
            "taskq.worker.shutdown", "drain_local_queue_to_pending"
        ),
        "heartbeat_loop": lambda: _imp("taskq.worker.heartbeat", "heartbeat_loop"),
        "isolate_self": lambda: _imp("taskq.worker.heartbeat", "isolate_self"),
        "make_cancel_controller": lambda: _imp("taskq.worker.cancel", "make_cancel_controller"),
        "open_worker_deps": lambda: _imp("taskq.worker.deps", "open_worker_deps"),
        "reload_credentials": lambda: _imp("taskq.worker.deps", "reload_credentials"),
        "run_worker_to_exit": lambda: _imp("taskq.worker.run", "run_worker_to_exit"),
        "sync_actor_config": lambda: _imp("taskq.worker.startup", "sync_actor_config"),
        "worker_main": lambda: _imp("taskq.worker._bootstrap", "worker_main"),
        "worker_main_async": lambda: _imp("taskq.worker._bootstrap", "worker_main_async"),
    }
    if name in _lazy:
        return _lazy[name]()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _imp(module_name: str, attr: str) -> object:
    import importlib

    return getattr(importlib.import_module(module_name), attr)


__all__ = [  # pyright: ignore[reportUnsupportedDunderAll]  # Why: __getattr__ lazily provides all names, avoids pulling asyncpg at import time
    "ActiveJobRegistry",
    "CancelController",
    "ConnectionBudget",
    "ShutdownPhase",
    "WorkerConnections",
    "WorkerDeps",
    "compute_connection_budget",
    "drain_local_queue_to_pending",
    "heartbeat_loop",
    "isolate_self",
    "make_cancel_controller",
    "open_worker_deps",
    "reload_credentials",
    "run_worker_to_exit",
    "sync_actor_config",
    "worker_main",
    "worker_main_async",
]

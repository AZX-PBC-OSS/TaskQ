"""Shared doubles for the bounded operational reads' validation tests.

Every bounded operational read (``queue_summary``, ``list_workers``,
``dead_letter_summary``) owes the same boundary contract: an invalid bound is
refused with :class:`ValueError` before a connection is acquired, identically
on both backends. These doubles keep that contract's tests from re-growing a
pool stub and a deps namespace per read, so a change to what
``PostgresBackend`` needs at construction lands in one place.
"""

from __future__ import annotations

import math
from datetime import timedelta
from types import SimpleNamespace

from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend

__all__ = [
    "INVALID_TIMEOUT_BOUNDS",
    "INVALID_TIMEOUT_BOUND_IDS",
    "RefusingPool",
    "postgres_backend",
]

#: The statement-deadline rules every bounded read shares: a non-finite, zero,
#: or negative deadline would leave the statement unbounded, and ``True`` is
#: an ``int`` (a 1-second deadline) rather than the flag the caller meant.
INVALID_TIMEOUT_BOUNDS: list[dict[str, object]] = [
    {"timeout": 0},
    {"timeout": -1},
    {"timeout": math.inf},
    {"timeout": math.nan},
    {"timeout": True},
]
INVALID_TIMEOUT_BOUND_IDS = [
    "timeout_zero",
    "timeout_negative",
    "timeout_inf",
    "timeout_nan",
    "timeout_bool",
]


class RefusingPool:
    """Pool double that fails loudly if the read touches it at all."""

    def __init__(self, read: str) -> None:
        self._read = read

    def acquire(self, *_: object, **__: object) -> object:
        raise AssertionError(f"{self._read} acquired a connection before validating its bounds")

    async def close(self) -> None:
        raise AssertionError(f"{self._read} closed the pool")


class _BackendDeps:
    """The minimal deps surface ``PostgresBackend`` reads at construction."""

    def __init__(self, pool: object) -> None:
        self.settings = SimpleNamespace(schema_name="taskq")
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.dispatcher_pool = None


def postgres_backend(pool: object) -> PostgresBackend:
    """A ``PostgresBackend`` over *pool*, with no real connection behind it."""
    return PostgresBackend(
        _BackendDeps(pool),  # pyright: ignore[reportArgumentType]  # Why: the protocol double declares exactly the fields this constructor reads.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=5),
        cleanup_grace_period=timedelta(seconds=5),
    )

"""Shared doubles and helpers for the bounded operational reads' tests.

Every bounded operational read (``queue_summary``, ``list_workers``,
``dead_letter_summary``) owes the same boundary contract: an invalid bound is
refused with :class:`ValueError` before a connection is acquired, identically
on both backends. These doubles keep that contract's tests from re-growing a
pool stub and a deps namespace per read, so a change to what
``PostgresBackend`` needs at construction lands in one place. The plan, seed,
and projection helpers below are likewise shared rather than copied between
their owning behavioural modules.
"""

from __future__ import annotations

import math
from datetime import timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import DEFAULT_DISPATCHER_COMMAND_TIMEOUT, require_schema

if TYPE_CHECKING:
    import asyncpg

    from taskq.backend._protocol import QueueSummary, WorkerFleetSummary

__all__ = [
    "INVALID_TIMEOUT_BOUNDS",
    "INVALID_TIMEOUT_BOUND_IDS",
    "AcquireTimeoutPool",
    "RefusingPool",
    "assert_selective_jobs_access",
    "plan_index_usage",
    "postgres_backend",
    "queue_summary_projection",
    "seed_terminal_jobs",
    "worker_fleet_projection",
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


class AcquireTimeoutPool:
    """Pool double that records its acquisition budget before refusing checkout."""

    def __init__(self) -> None:
        self.seen_timeout: float | None = None

    async def acquire(self, *, timeout: float | None = None) -> None:  # noqa: ASYNC109  # Why: mirrors asyncpg's pool-acquisition boundary.
        self.seen_timeout = timeout
        raise TimeoutError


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

    def __init__(self, pool: object, *, dispatcher_command_timeout: float) -> None:
        self.settings = SimpleNamespace(
            schema_name="taskq",
            dispatcher_command_timeout=dispatcher_command_timeout,
        )
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.dispatcher_pool = None


def postgres_backend(
    pool: object,
    *,
    dispatcher_command_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> PostgresBackend:
    """A ``PostgresBackend`` over *pool*, with no real connection behind it."""
    return PostgresBackend(
        _BackendDeps(  # pyright: ignore[reportArgumentType]  # Why: the protocol double declares exactly the fields this constructor reads.
            pool, dispatcher_command_timeout=dispatcher_command_timeout
        ),
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=5),
        cleanup_grace_period=timedelta(seconds=5),
    )


def queue_summary_projection(summary: QueueSummary) -> tuple[object, ...]:
    """Every queue-summary field except the two clock-derived ones."""
    return (
        summary.pending_jobs,
        summary.scheduled_jobs,
        summary.running_jobs,
        summary.expired_lease_jobs,
        summary.truncated,
        tuple(
            (row.queue, row.pending, row.scheduled, row.running, row.paused, row.max_concurrent)
            for row in summary.queues
        ),
    )


def worker_fleet_projection(summary: WorkerFleetSummary) -> tuple[tuple[object, ...], ...]:
    """Every worker field except the read's own clock arithmetic."""
    return tuple(
        (
            worker.worker_id,
            worker.hostname,
            worker.pid,
            worker.queues,
            worker.started_at,
            worker.last_seen_at,
            worker.is_alive,
            worker.is_leader,
            worker.running_jobs,
            worker.worker_label,
        )
        for worker in summary.workers
    )


def plan_index_usage(plan: dict[str, Any]) -> list[tuple[str, str | None, str | None, str]]:
    """(node type, relation, index name, index condition) per plan node."""
    out: list[tuple[str, str | None, str | None, str]] = []
    stack: list[dict[str, Any]] = [plan]
    while stack:
        node = stack.pop()
        out.append(
            (
                str(node.get("Node Type")),
                node.get("Relation Name"),
                node.get("Index Name"),
                str(node.get("Index Cond") or ""),
            )
        )
        stack.extend(node.get("Plans") or [])
    return out


def assert_selective_jobs_access(plan: dict[str, Any], *, allow_running_only: bool = False) -> None:
    """Reject jobs access paths that walk an unbounded live population.

    A bitmap heap carries its condition on the bitmap index child rather
    than on itself. Running-only indexes may optionally walk their whole
    population because fleet concurrency, not backlog or terminal history,
    bounds that status.
    """
    usage = plan_index_usage(plan)

    def visit(node: dict[str, Any]) -> None:
        children = node.get("Plans") or []
        if node.get("Relation Name") == "jobs" and not node.get("Index Cond"):
            index_names = {
                str(candidate.get("Index Name"))
                for candidate in (node, *children)
                if candidate.get("Index Name") is not None
            }
            running_only = (
                allow_running_only
                and bool(index_names)
                and index_names
                <= {
                    "jobs_actor_running_idx",
                    "jobs_locked_by_worker_running_idx",
                    "jobs_queue_running_idx",
                    "jobs_running_lock_expires_idx",
                }
            )
            assert running_only or any(child.get("Index Cond") for child in children), (
                f"unselective jobs access in {node}; full plan usage: {usage}"
            )
        for child in children:
            visit(child)

    visit(plan)


async def seed_terminal_jobs(conn: asyncpg.Connection, schema: str, count: int) -> None:
    """Seed unattached terminal history in one statement (no round trips).

    Distributes rows across all three terminal statuses so ``VACUUM (ANALYZE)``
    never collapses ``status`` to ``n_distinct = 1.0`` when only a handful of
    live rows exist; under ``RowVisitCounter``'s non-owner RLS policy PostgreSQL
    withholds ``most_common_vals`` and falls back to ``1 / n_distinct``, which
    at ``1.0`` estimates a full-table match and flips an index scan to a seq
    scan only under the test RLS role.
    """
    require_schema(schema)
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('  # noqa: S608  # Why: the fixture-owned schema identifier is validated above; every value is a $N bind.
        "id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, finished_at) "
        "SELECT uuidv7(), 'terminal_actor', 'terminal_queue', '{}'::jsonb, "
        "(CASE g % 3 WHEN 0 THEN 'succeeded' WHEN 1 THEN 'failed' ELSE 'cancelled' END)"
        f"::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day' "
        "FROM generate_series(1, $1) AS g",
        count,
    )

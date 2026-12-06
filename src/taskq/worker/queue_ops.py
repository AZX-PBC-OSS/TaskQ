"""Operator surface for reading and configuring `{schema}.queues` rows.

The `queues` table drives three features that are otherwise unreachable:

* ``mode`` selects the dispatch ordering. It defaults to ``strict_fifo``,
  and round-robin fairness engages only when it is ``round_robin`` -- so
  a job's ``fairness_key`` is carried through the dispatch CTE and then
  discarded unless a row here says otherwise.
* ``max_concurrent`` is the per-queue leased-slot concurrency cap, read
  once at worker startup.
* ``paused_at`` stops new claims on the queue without touching the jobs
  already running (``NULL`` = running, non-``NULL`` = paused since that
  instant). The dispatch statement reads the column itself, so a pause is
  honoured by the next round in every worker whether or not its listener
  heard the queue-control notification.

Pause scope, stated honestly: it gates the **fleet dispatch path**. Work
claimed through :meth:`Backend.dispatch_batch` -- an ordinary worker's
round, and a workflow node executed by the fleet
(``taskq.workflows.run(..., execute=False)``) -- honours it. The default
in-process workflow driver (``taskq.workflows.run(..., execute=True)``)
claims its nodes directly in-process and does **not** read
``queues.paused_at``, so a DAG run on the in-process driver keeps
advancing while its queue is paused. Gating that path is a product
decision about mid-DAG pause semantics, not an oversight.

No migration seeds this table and no bootstrap step creates rows; the actor
queue move separately carries an existing row to its target, and actor
deregistration can purge an orphaned row. Before this module the only
documented remedy was raw SQL, and the form the docs gave --
``UPDATE "taskq".queues SET mode = 'round_robin' WHERE name = 'x'`` --
silently affects **zero rows** when the row does not exist, which it
never does by default. That is why configuring fairness appeared to
succeed and then did nothing.

:func:`set_queue_mode`, :func:`set_queue_max_concurrent` and
:func:`set_queue_paused` therefore UPSERT rather than UPDATE, so configuring
a queue works on a fresh deployment.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, cast

from taskq.backend._dispatch import (
    invalidate_queue_state_caches,
)
from taskq.backend._dispatch import (
    set_queue_paused as _set_queue_paused_sql,
)
from taskq.backend._protocol import (
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy here would drift from the reservation-namespace ban it encodes
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it
)

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "QUEUE_MODES",
    "QueueRow",
    "get_queue",
    "list_queues",
    "set_queue_max_concurrent",
    "set_queue_mode",
    "set_queue_paused",
]

#: The values the table's check constraint admits.
QUEUE_MODES: Final = ("strict_fifo", "round_robin")

#: The mode a queue has when it has no row at all. Must match the column
#: default in 01.00.00_01_pre_initial.sql and the fallback in
#: taskq.backend._dispatch._resolve_queue_modes.
DEFAULT_QUEUE_MODE: Final = "strict_fifo"


@dataclass(frozen=True, slots=True)
class QueueRow:
    """One stored `{schema}.queues` row."""

    name: str
    mode: str
    max_concurrent: int | None
    paused_at: datetime | None


_QUEUE_SELECT_COLS = "name, mode, max_concurrent, paused_at"


def _row_view(record: "asyncpg.Record") -> QueueRow:
    """Build a :class:`QueueRow` from a fetched record (never aliased)."""
    return QueueRow(
        name=cast("str", record["name"]),
        mode=cast("str", record["mode"]),
        max_concurrent=cast("int | None", record["max_concurrent"]),
        paused_at=cast("datetime | None", record["paused_at"]),
    )


def _check_schema(schema: str) -> None:
    if not _IDENT_RE.match(schema):
        msg = f"invalid schema name: {schema!r}"
        raise ValueError(msg)


def _check_queue_name(name: str) -> None:
    """Reject a name the rest of TaskQ would reject, before the UPSERT.

    These upserts are the only write path in TaskQ that can put an
    arbitrary operator-supplied string into ``queues.name``; every other
    producer of a queue name goes through :data:`QueueName`. An
    unvalidated ":" name is inert rather than exploitable today -- the
    cap bootstrap matches ``WHERE name = any($1)`` against the validated
    ``settings.queues`` -- but it stores a row that can never match
    anything, which is a trap for whoever finds it later.
    """
    _validate_queue_name(name)


async def list_queues(conn: ConnLike, *, schema: str = "taskq") -> list[QueueRow]:
    """Every stored queue row, ordered by name."""
    _check_schema(schema)
    rows = await conn.fetch(
        f'SELECT {_QUEUE_SELECT_COLS} FROM "{schema}".queues ORDER BY name'  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; no user values interpolated.
    )
    return [_row_view(r) for r in rows]


async def get_queue(conn: ConnLike, name: str, *, schema: str = "taskq") -> QueueRow | None:
    """One stored queue row, or ``None`` when the queue has never been configured.

    ``None`` is not "the queue does not exist" -- queues are implicit, created
    by enqueueing onto them. It means the queue runs on the defaults
    (``strict_fifo``, no concurrency cap, not paused).
    """
    _check_schema(schema)
    row = await conn.fetchrow(
        f'SELECT {_QUEUE_SELECT_COLS} FROM "{schema}".queues WHERE name = $1',  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; name is $1-bound.
        name,
    )
    if row is None:
        return None
    return _row_view(row)


async def set_queue_mode(
    conn: ConnLike, name: str, mode: str, *, schema: str = "taskq"
) -> QueueRow:
    """Set a queue's dispatch ordering mode, creating the row if absent.

    UPSERT, not UPDATE: a plain UPDATE is a silent no-op on a fresh
    deployment, because nothing in TaskQ ever inserts a `queues` row.
    """
    _check_schema(schema)
    _check_queue_name(name)
    if mode not in QUEUE_MODES:
        msg = f"invalid queue mode {mode!r}; must be one of {', '.join(QUEUE_MODES)}"
        raise ValueError(msg)
    row = await conn.fetchrow(
        f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; values are $n-bound.
        "ON CONFLICT (name) DO UPDATE SET mode = EXCLUDED.mode, updated_at = clock_timestamp() "
        f"RETURNING {_QUEUE_SELECT_COLS}",
        name,
        mode,
    )
    assert row is not None  # RETURNING on an upsert always yields a row
    # The worker's dispatch path caches resolved queue state
    # (taskq.backend._dispatch.QueueStateCache); the process that changed
    # a mode must not keep dispatching on the stale one for a TTL.
    invalidate_queue_state_caches()
    return _row_view(row)


async def set_queue_max_concurrent(
    conn: ConnLike, name: str, max_concurrent: int | None, *, schema: str = "taskq"
) -> QueueRow:
    """Set (or clear, with ``None``) a queue's leased-slot concurrency cap.

    Unlike ``actor_config.max_concurrent``, this is read once at worker
    startup, so a change needs a worker restart to take effect.

    ``max_concurrent`` must be ``>= 1`` or ``None``, the table's CHECK
    constraint (``max_concurrent IS NULL or max_concurrent >= 1``)
    enforces the same, but rejecting here saves the operator from a raw
    asyncpg ``CheckViolationError`` traceback. ``None`` is the uncapped
    state; a 0 "emergency drain" belongs to
    ``actor_config.max_concurrent`` (per-actor), which legitimately
    allows it.
    """
    _check_schema(schema)
    _check_queue_name(name)
    if max_concurrent is not None and max_concurrent < 1:
        msg = (
            f"max_concurrent must be >= 1 or None (NULL = uncapped), got {max_concurrent!r}; "
            "an emergency drain to 0 belongs to actor_config.max_concurrent"
        )
        raise ValueError(msg)
    row = await conn.fetchrow(
        f'INSERT INTO "{schema}".queues (name, max_concurrent) VALUES ($1, $2) '  # noqa: S608  # Why: schema validated against _IDENT_RE above and double-quoted; values are $n-bound.
        "ON CONFLICT (name) DO UPDATE SET max_concurrent = EXCLUDED.max_concurrent, "
        f"updated_at = clock_timestamp() RETURNING {_QUEUE_SELECT_COLS}",
        name,
        max_concurrent,
    )
    assert row is not None
    # Clearing the queue-state caches here is not strictly required (this
    # upsert never touches `mode` or `paused_at`, and a fresh row's
    # defaults equal the resolver's miss fallback), but every queues-table
    # write in this module invalidates, and that keeps the cache correct
    # without assuming those facts stay coupled as more setters arrive.
    invalidate_queue_state_caches()
    return _row_view(row)


async def set_queue_paused(
    conn: ConnLike, name: str, paused: bool, *, schema: str = "taskq"
) -> QueueRow:
    """Pause (or resume) a queue, creating the row if absent.

    Pause stops **new claims** only: jobs already running keep their lease,
    finish normally, and record their outcomes. Cron keeps firing and
    advancing schedules onto a paused queue (the fire path is a producer, not
    a claim), so a paused queue's backlog can still grow while it is paused --
    deliberately, an operator pausing a queue to protect a downstream system
    wants the upstream work preserved, not dropped.

    "New claims" means the fleet dispatch path: an ordinary worker round and
    a workflow node the fleet executes (``execute=False``) both claim through
    ``dispatch_batch`` and both honour this. The default in-process workflow
    driver (``execute=True``) claims its nodes itself and does not read the
    column - see the module docstring.

    A repeated pause keeps the original instant, so the pause age the admin UI
    and ``taskq.queue.paused_age_seconds`` report never resets under a
    controller that re-asserts the state; a resume clears it. A pause is
    honoured on the next dispatch round even without a notification, because
    the claim statement reads the column. A resume wakes listening workers
    immediately; if that notification is missed, a warm all-paused cache can
    withhold the queue until its 30-second TTL forces an authoritative re-read.
    """
    _check_schema(schema)
    _check_queue_name(name)
    # The backend helper owns the UPSERT, the name rule and the process cache
    # invalidation (taskq.backend._dispatch.set_queue_paused), so the CLI,
    # the admin UI and the protocol seam all write one shape of row and none
    # of them can forget to empty its own dispatch loop's cache.
    row = await _set_queue_paused_sql(conn, name, paused, schema=schema)
    return _row_view(row)

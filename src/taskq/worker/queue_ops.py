"""Operator surface for reading and configuring `{schema}.queues` rows.

The `queues` table drives five features that are otherwise unreachable:

* ``mode`` selects the dispatch ordering. It defaults to ``strict_fifo``,
  and round-robin fairness engages only when it is ``round_robin`` -- so
  a job's ``fairness_key`` is carried through the dispatch CTE and then
  discarded unless a row here says otherwise.
* ``max_concurrent`` is the per-queue leased-slot concurrency cap, read by
  every worker at startup and re-read live on each queue-control
  notification (see ``taskq.worker.queue_caps``), so setting or clearing it
  reaches a running fleet without a restart.
* ``max_concurrent_per_key`` is the per-partition budget of a round-robin
  queue: how many leased slots one fairness-key partition (tenant) may hold
  at once. It is only representable together with ``mode = 'round_robin'``
  (the table's ``queues_partition_cap_requires_round_robin`` check and this
  module's mode switch enforce the pair), and it is read by admission, never
  by a per-job write.
* ``paused_at`` stops new claims on the queue without touching the jobs
  already running (``NULL`` = running, non-``NULL`` = paused since that
  instant). The dispatch statement reads the column itself, so a pause is
  honoured by the next round in every worker whether or not its listener
  heard the queue-control notification.
* ``retiring_at`` fences new job placements into the queue while existing
  rows drain (``NULL`` = accepting placements, non-``NULL`` = retiring since
  that instant). The database placement fence trigger reads the column itself,
  so retirement holds for raw SQL and rolling-deploy writers too.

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

:func:`set_queue_mode`, :func:`set_queue_max_concurrent`,
:func:`set_queue_paused` and :func:`set_queue_retiring` therefore UPSERT
rather than UPDATE, so configuring a queue works on a fresh deployment.

:func:`set_queue_max_concurrent_per_key` is the deliberate exception: a
per-partition budget only means anything on a queue that already exists in
``round_robin`` mode, so it updates that row and never invents one. A queue
with no row runs strict FIFO with no cap, which is exactly the state a
clear-on-absent call asks for.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, cast

from taskq.backend._dispatch import (
    set_queue_max_concurrent as _set_queue_max_concurrent_sql,
)
from taskq.backend._dispatch import (
    set_queue_max_concurrent_per_key as _set_queue_max_concurrent_per_key_sql,
)
from taskq.backend._dispatch import (
    set_queue_mode as _set_queue_mode_sql,
)
from taskq.backend._dispatch import (
    set_queue_paused as _set_queue_paused_sql,
)
from taskq.backend._dispatch import (
    set_queue_retiring as _set_queue_retiring_sql,
)
from taskq.backend._protocol import (
    DEFAULT_QUEUE_MODE,
    QUEUE_MODES,
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name rule lives with QueueName; a second copy here would drift from the reservation-namespace ban it encodes
)
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it
)

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "DEFAULT_QUEUE_MODE",
    "QUEUE_MODES",
    "QueueRow",
    "get_queue",
    "list_queues",
    "set_queue_max_concurrent",
    "set_queue_max_concurrent_per_key",
    "set_queue_mode",
    "set_queue_paused",
    "set_queue_retiring",
]

# ``DEFAULT_QUEUE_MODE`` and ``QUEUE_MODES`` are re-exported from
# taskq.backend._protocol, where the QueueMode Literal lives, so the write
# validation, the CLI's mode help and the type cannot drift apart.


@dataclass(frozen=True, slots=True)
class QueueRow:
    """One stored `{schema}.queues` row.

    ``max_concurrent_per_key`` is the queue's per-partition budget (NULL when
    the queue has none); ``retiring_at`` is the retirement instant (NULL when
    the queue still accepts placements). Both are trailing defaulted fields so
    positional constructions written against the earlier row keep compiling.
    """

    name: str
    mode: str
    max_concurrent: int | None
    paused_at: datetime | None
    max_concurrent_per_key: int | None = None
    retiring_at: datetime | None = None


_QUEUE_SELECT_COLS = "name, mode, max_concurrent, paused_at, max_concurrent_per_key, retiring_at"


def _absent_queue_view(name: str) -> QueueRow:
    """The view of a queue that has no stored row: the table's defaults."""
    return QueueRow(
        name=name,
        mode=DEFAULT_QUEUE_MODE,
        max_concurrent=None,
        paused_at=None,
        max_concurrent_per_key=None,
        retiring_at=None,
    )


def _row_view(record: "asyncpg.Record") -> QueueRow:
    """Build a :class:`QueueRow` from a fetched record (never aliased)."""
    return QueueRow(
        name=cast("str", record["name"]),
        mode=cast("str", record["mode"]),
        max_concurrent=cast("int | None", record["max_concurrent"]),
        paused_at=cast("datetime | None", record["paused_at"]),
        max_concurrent_per_key=cast("int | None", record["max_concurrent_per_key"]),
        retiring_at=cast("datetime | None", record["retiring_at"]),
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
    (``strict_fifo``, no concurrency cap, neither paused nor retiring).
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

    Raises :class:`ValueError` when the queue still carries a
    ``max_concurrent_per_key`` cap and the requested mode is ``strict_fifo``:
    a per-partition budget only binds under round-robin dispatch, so the cap
    must be cleared first. The cap is never cleared on the caller's behalf.
    """
    row = await _set_queue_mode_sql(conn, name, mode, schema=schema)
    return _row_view(row)


async def set_queue_max_concurrent(
    conn: ConnLike,
    name: str,
    max_concurrent: int | None,
    *,
    schema: str = "taskq",
    if_unset: bool = False,
) -> QueueRow:
    """Set (or clear, with ``None``) a queue's leased-slot concurrency cap.

    ``None`` is the uncapped state; a 0 "emergency drain" belongs to
    ``actor_config.max_concurrent`` (per-actor), which legitimately allows
    it, so the backend helper rejects ``0`` before the table's CHECK would
    answer with a raw asyncpg ``CheckViolationError``.

    Pass ``if_unset=True`` for race-free seeding when absent or currently
    ``NULL``: inserts or populates ``max_concurrent`` whenever the row is
    absent or currently ``NULL`` (including a previously cleared unlimited
    row), while preserving any existing non-``NULL`` cap. Syncs slots against
    the actual stored cap when seeded and warns on drift when an existing
    non-``NULL`` cap differs. ``if_unset=True`` with ``max_concurrent=None``
    raises :class:`ValueError`.

    The backend helper owns the whole write
    (``taskq.backend._dispatch.set_queue_max_concurrent``): the ``queues``
    row and the queue's slot bucket in one transaction, the name rule, the
    cap guard, and the process cache invalidation. The cap is enforced from
    the slot rows themselves, so it also binds a worker whose registered
    reservation still carries the old slot count.
    """
    row = await _set_queue_max_concurrent_sql(
        conn, name, max_concurrent, schema=schema, if_unset=if_unset
    )
    return _row_view(row)


async def set_queue_max_concurrent_per_key(
    conn: ConnLike,
    name: str,
    max_concurrent_per_key: int | None,
    *,
    schema: str = "taskq",
) -> QueueRow:
    """Set (or clear, with ``None``) a queue's per-partition concurrency cap.

    The cap bounds how many leased slots one fairness-key partition (tenant)
    of a round-robin queue may hold at once; ``None`` removes the bound. It is
    not a queue-wide cap: ``max_concurrent`` stays the row's own budget, and a
    partition cap above it simply never binds.

    A non-``None`` cap is only admissible on a queue that already has a
    ``queues`` row in ``round_robin`` mode; an absent queue runs strict FIFO by
    default, where fairness keys are inert. Raises :class:`ValueError` for
    that case, for a value outside ``1..MAX_QUEUE_MAX_CONCURRENT``, and for a
    ``bool`` (which would otherwise pass an ``isinstance(..., int)`` check).

    Clearing on a queue with no row is an idempotent no-op that creates
    nothing: the queue already runs on the defaults, and a fabricated row
    would report a configuration nobody made. The returned row is then the
    default view (``strict_fifo``, no caps, not paused).

    The backend helper owns the write
    (``taskq.backend._dispatch.set_queue_max_concurrent_per_key``): the name
    rule, the cap domain, the round-robin requirement enforced by the write
    itself, and the process cache invalidation. A cap change owns no slot
    bucket here; partition buckets are materialised lazily by admission.
    """
    row = await _set_queue_max_concurrent_per_key_sql(
        conn, name, max_concurrent_per_key, schema=schema
    )
    return _absent_queue_view(name) if row is None else _row_view(row)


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


async def set_queue_retiring(
    conn: ConnLike, name: str, retiring: bool, *, schema: str = "taskq"
) -> QueueRow:
    """Mark a queue retiring (or clear its retirement), creating the row if absent.

    Retirement closes new placements into the queue while existing rows drain.
    The database placement fence trigger enforces it for every insert and
    queue/queue_override update, including raw SQL; re-pend updates that do not
    touch those columns keep succeeding. A repeated retirement preserves the
    original instant; unretiring clears it.
    """
    _check_schema(schema)
    _check_queue_name(name)
    row = await _set_queue_retiring_sql(conn, name, retiring, schema=schema)
    return _row_view(row)

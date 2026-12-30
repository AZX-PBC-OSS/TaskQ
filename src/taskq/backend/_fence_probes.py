"""Committed-state probes over the fence marker tables.

A snapshot-isolated caller (``REPEATABLE READ`` or ``SERIALIZABLE``) cannot
see a retirement or assignment committed after its transaction snapshot
began, and no locking read can change that. A unique-index conflict,
however, is checked against committed index entries rather than the
caller's MVCC snapshot (the ``01.00.61`` marker-table doctrine): attempting
to insert the queue's marker row inside a savepoint answers "does a
committed marker exist?" at every isolation level, and rolling the
savepoint back leaves no probe row behind. The operator and startup guards
use the same probe the database triggers use, so they refuse on committed
state rather than on a snapshot that may predate it.

A deciding guard must hold the queue's lifecycle advisory lock at its own
write's level: exclusive for lifecycle/assignment decisions, shared for job
placements (or be the retirement writer, whose queue sync trigger takes the
exclusive lock). That keeps marker maintenance from beginning after the proof
and before the write. An unlocked
preflight may also probe to avoid stale-snapshot refusals or partial progress,
but it is only an optimization: the final flip or each jobs-placement trigger
must repeat the proof under the lock. The one bounded wait is an in-flight
unretire's marker delete, which takes no advisory lock; the probe resolves
when that transaction commits or aborts.

Like the other backend helpers the lean-import surfaces (``taskq.worker``,
``taskq.testing``) reach, this module keeps asyncpg out of its import time:
the driver's exception classes are imported inside the probe, where a real
connection is already in hand.

The per-actor marker table (``01.00.61_13``) extends the same doctrine from
queue-keyed facts to the actor's committed current queue. Its unique twin
proves "the committed assignment is exactly this queue" the way every
marker probe does; its exclusion twin is the one channel PostgreSQL offers
for committed-invisible *values*: probing ``(actor, candidate)`` against
``EXCLUDE (actor WITH =, queue WITH <>)`` raises with a detail naming the
existing committed pair, so a guard can *discover* the moved-to queue's
name under a fixed snapshot, where no read and no unique-index conflict
can report which different key holds. The jobs fence repeats that proof at
the write itself: it resolves lock-free, then holds the resolved queue's
shared lifecycle lock *and* the actor-scoped shared assignment lock across
its re-proof and the row write, so neither the selected queue's retirement
nor the selection itself — an assignment created or moved after the proof,
including a proved *absence*, which no queue-keyed lock can freeze — can
change between the proof and the commit. ``stable_current_assignment`` is
that proof's advisory preflight twin. Redrive also repeats it after the
insert, under the trigger's held actor lock, to select the wake for the
accepted assignment; the helper itself takes no actor-scoped lock precisely
so its preflight cannot hold every assignment writer off across the redrive's
whole window.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from taskq.backend._protocol import ConnLike
from taskq.queue_retirement import (
    QUEUE_RETIREMENT_SHARED_LOCK_SQL,
    queue_retirement_lock_key,
)

__all__ = [
    "committed_assignment_exists",
    "committed_current_assignment",
    "committed_retiring_queue",
    "snapshot_isolated",
    "stable_current_assignment",
]

_PROBE_RETIREMENT_FENCE_SQL = """\
INSERT INTO "{schema}".queue_retirement_fences (queue)
SELECT unnest($1::text[])
""".strip()

_PROBE_ASSIGNMENT_FENCE_SQL = """\
INSERT INTO "{schema}".queue_assignment_fences (queue)
SELECT unnest($1::text[])
""".strip()

_PROBE_ACTOR_FENCE_SQL = """\
INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
VALUES ($1, $2)
""".strip()

_SELECT_ISOLATION_SQL = "SELECT current_setting('transaction_isolation')"
"""The one statement the guards use to learn the caller's isolation level."""

_SELECT_ACTOR_QUEUE_SQL = """\
SELECT ac.queue FROM "{schema}".actor_config AS ac WHERE ac.actor = $1
""".strip()

_EXISTING_QUEUE_FROM_EXCLUSION_DETAIL_RE: re.Pattern[str] = re.compile(
    r"conflicts with existing key \(actor, queue\)=\(.*,\s*([A-Za-z0-9_][A-Za-z0-9_.-]*)\)\.\Z"
)
"""Right-anchored extraction of the existing queue from an exclusion detail.

The greedy prefix absorbs even an actor name containing the separator, and
the queue token accepts exactly the charset every enqueue path validates, so
an exotic raw-SQL queue name fails the match instead of attributing the
wrong queue; the caller then refuses fail-closed.
"""

_CURRENCY_ATTEMPTS: int = 3
"""Bounded re-resolution: a move can commit between one resolution and its lock."""


class _ProbeRollbackError(Exception):
    """Sentinel that exits the savepoint so the probe row never persists.

    Returning out of the transaction context would RELEASE the savepoint
    and commit the probe row; raising is the only context-manager exit that
    rolls back to it.
    """


class AssignmentCurrencyUnattributableError(Exception):
    """The committed assignment moved but its queue name could not be read.

    The exclusion violation's detail did not match the queue-name charset
    (a raw-SQL assignment to an exotic queue name), so the only honest
    answer is the refusal the caller must make: fail closed and let the
    operator retry under READ COMMITTED, where the fresh read names it.
    """


async def _committed_marker_exists(conn: ConnLike, probe_sql: str, queues: Sequence[str]) -> bool:
    """Whether a committed marker row holds any of *queues*; never persists one.

    The insert runs inside its own savepoint, so a clean probe (no
    committed marker) rolls back and leaves the marker table untouched,
    exactly the subtransaction discipline the fence triggers use for their
    probes. A unique violation means at least one probed queue holds a
    committed marker; the transaction context's rollback cleans the failed
    statement either way.
    """
    # Why: imported here rather than at module level so the lean-import
    # surfaces that reach this module (taskq.worker, taskq.testing) stay
    # asyncpg-free at import time, the _txn_gucs/_sql house discipline.
    from asyncpg.exceptions import UniqueViolationError

    if not queues:
        return False
    try:
        async with conn.transaction():
            await conn.execute(probe_sql, list(queues))
            raise _ProbeRollbackError
    except _ProbeRollbackError:
        return False
    except UniqueViolationError:
        return True


async def snapshot_isolated(conn: ConnLike) -> bool:
    """Whether the caller's transaction reads a fixed MVCC snapshot.

    ``REPEATABLE READ`` and ``SERIALIZABLE`` transactions keep the snapshot
    they took when they began, so a retirement or assignment committed
    after that is invisible to every plain read for the rest of the
    transaction; ``READ COMMITTED`` takes a fresh statement snapshot, which
    is authoritative under the advisory locks the guards already hold. The
    guards mirror the database fence trigger's own split: the fresh read
    decides for ``READ COMMITTED`` callers, the committed-marker probe
    decides for snapshot-isolated ones.
    """
    isolation = await conn.fetchval(_SELECT_ISOLATION_SQL)
    return isolation in ("repeatable read", "serializable")


async def committed_retiring_queue(
    conn: ConnLike, queues: Sequence[str], *, schema: str
) -> str | None:
    """The first queue in *queues* whose retirement is committed, else ``None``.

    One bulk probe answers "none of them" in a single statement; only when
    some queue conflicts does the attribution loop probe per queue, so a
    healthy boot pays one probe for its whole queue set. Pass the queues in
    the order the refusal should name (the callers' sorted order) so the
    raised queue is deterministic. A bulk conflict whose every per-queue
    probe comes back clean is not an error: an unretire committed between
    the two probes, so the queue is open after all.
    """
    if not queues:
        return None
    sql = _PROBE_RETIREMENT_FENCE_SQL.format(schema=schema)
    if not await _committed_marker_exists(conn, sql, queues):
        return None
    for queue in queues:
        if await _committed_marker_exists(conn, sql, [queue]):
            return queue
    return None


async def committed_assignment_exists(conn: ConnLike, queue: str, *, schema: str) -> bool:
    """Whether a committed ``actor_config`` row still assigns an actor to *queue*.

    The assignment fence marker is maintained transactionally by the
    ``actor_config`` trigger, so its committed presence is the committed
    existence of an assignment, the fact a snapshot-isolated
    ``retire_queue`` caller cannot read from ``actor_config`` directly.
    """
    return await _committed_marker_exists(
        conn, _PROBE_ASSIGNMENT_FENCE_SQL.format(schema=schema), [queue]
    )


async def committed_current_assignment(
    conn: ConnLike, actor: str, *, candidate: str, schema: str
) -> str | None:
    """The actor's committed current queue, probed three ways in one statement.

    The per-actor marker table's two indexes are mutually exclusive by
    value, so the probe's violation (or absence) answers without any
    index-order ambiguity:

    * a unique violation on ``(actor, queue)`` — the committed assignment
      is exactly *candidate*;
    * an exclusion violation on ``actor WITH =, queue WITH <>`` — the
      committed assignment is a different queue, and the violation's
      detail names it (the one channel PostgreSQL offers for
      committed-invisible *values*; a unique index can only prove a probed
      key exists, never report which different key holds);
    * a clean insert — no committed marker row for the actor at all
      (deregistered), which the sentinel rollback discards.

    Raises :class:`AssignmentCurrencyUnattributableError` when the exclusion
    detail does not match the queue-name charset: the caller must refuse
    fail-closed rather than attribute the wrong queue.
    """
    from asyncpg.exceptions import ExclusionViolationError, UniqueViolationError

    try:
        async with conn.transaction():
            await conn.execute(_PROBE_ACTOR_FENCE_SQL.format(schema=schema), actor, candidate)
            raise _ProbeRollbackError
    except _ProbeRollbackError:
        return None
    except UniqueViolationError:
        return candidate
    except ExclusionViolationError as exc:
        # Why: getattr because every probe site keeps asyncpg out of this
        # module's import time; the detail is the driver's field or absent.
        detail = str(getattr(exc, "detail", "") or "")
        matched = _EXISTING_QUEUE_FROM_EXCLUSION_DETAIL_RE.search(detail)
        if matched is None:
            raise AssignmentCurrencyUnattributableError(
                f"actor {actor!r} changed assignment but its committed queue "
                "could not be attributed from the exclusion violation detail"
            ) from exc
        return matched.group(1)


async def stable_current_assignment(
    conn: ConnLike, actor: str, visible: str | None, *, fallback: str, schema: str
) -> str | None:
    """The actor's committed current queue, frozen under its lifecycle lock.

    A guard whose effective target follows an actor's assignment must prove
    the *selection itself*, not only the selected queue's retirement: a move
    committed after the caller's snapshot began leaves a snapshot-visible
    selection naming the wrong queue. Each iteration resolves first
    *without* any advisory lock — a fresh read for ``READ COMMITTED``
    callers, the committed three-way probe (which also *discovers* the
    moved-to queue's name) for snapshot-isolated ones — and only then takes
    the resolved queue's shared lifecycle advisory lock (the placement
    level) and re-proves under it, so every move or removal naming that
    queue, which needs the exclusive lock, cannot commit between the proof
    and the caller's placement write.

    Resolving before locking is also the deadlock discipline: the resolver
    never holds a lock while requesting the next one it can be denied, the
    unsorted two-lock accumulation a ping-pong pair of opposite moves could
    otherwise close into a cycle. A move that commits between the
    lock-free resolution and its lock is caught by the re-proof and
    re-resolved on the next iteration (the one bounded accumulation path),
    capped by ``_CURRENCY_ATTEMPTS``; beyond the bound the resolution
    refuses fail-closed with the typed placement error, because an
    unprovable target must not be written to. ``None`` means the actor has
    no committed row, so the caller uses the row's own placement label. That
    label is also the initial candidate when no assignment is visible: an
    actor created after the snapshot changes the effective target just as a
    move does. A clean probe falls back to that candidate and is re-proved
    under its lock rather than returning before the lock protocol runs.

    The answer is advisory, not held: this resolver takes no actor-scoped
    lock — holding one would keep every assignment writer off across the
    redrive's whole window — so an assignment created after it returns is
    invisible to it by design. The jobs fence's insert-side arm repeats
    the proof under the queue and actor-scoped shared locks at the write
    itself and holds them through the commit; that re-proof, not this
    resolution, is the placement's final authority. Redrive repeats this
    helper after that insert to choose the wake for the assignment the fence
    accepted; the trigger's held actor lock makes that post-insert answer
    stable even though this helper never takes the actor lock itself.

    Raises :class:`taskq.exceptions.QueueRetiringError` when the assignment
    cannot be attributed or keeps moving; pre-``01.00.61_13`` schemas keep
    the visible/fresh resolution (the shipped proof that schema offers).
    """
    from asyncpg.exceptions import UndefinedTableError

    from taskq.exceptions import QueueRetiringError

    def _refuse_unattributable() -> QueueRetiringError:
        return QueueRetiringError(
            message=(
                f"actor {actor!r} changed assignment after this "
                "transaction's snapshot and its committed queue could "
                "not be attributed; retry under READ COMMITTED"
            )
        )

    async def _resolve(candidate: str) -> str | None:
        """One lock-free resolution: the committed current queue, or None."""
        if not snapshot:
            return await conn.fetchval(_SELECT_ACTOR_QUEUE_SQL.format(schema=schema), actor)
        try:
            return await committed_current_assignment(
                conn, actor, candidate=candidate, schema=schema
            )
        except UndefinedTableError:
            # Pre-01.00.61_13 schema: no per-actor marker to probe; the
            # visible assignment is the best proof that schema offers.
            return candidate
        except AssignmentCurrencyUnattributableError as exc:
            raise _refuse_unattributable() from exc

    resolved = visible if visible is not None else fallback
    snapshot = await snapshot_isolated(conn)
    for _ in range(_CURRENCY_ATTEMPTS):
        resolved = await _resolve(resolved) or fallback
        await conn.execute(
            QUEUE_RETIREMENT_SHARED_LOCK_SQL,
            queue_retirement_lock_key(schema, resolved),
        )
        current = await _resolve(resolved)
        if current is None:
            return None
        if current == resolved:
            return resolved
        resolved = current
    raise QueueRetiringError(
        message=(
            f"actor {actor!r} kept changing assignment while its effective "
            "target was being proved; retry under READ COMMITTED"
        )
    )

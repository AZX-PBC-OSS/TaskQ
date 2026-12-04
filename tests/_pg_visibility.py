"""Deterministic visibility-map completion for plan-pin fixtures.

A fixture that pins ``Index Only Scan`` nodes, skip scans, JIT cost
thresholds or buffer counts seeds a bulk load and then needs
``pg_class.relallvisible`` complete: on a part-covered map the planner
prices heap fetches and the pin measures the wrong shape. One ``VACUUM``
does not guarantee that, for two reasons that both have to be handled by
the fixture author:

* **Durability.** The shared test cluster runs ``synchronous_commit =
  off`` (``taskq.testing._shared_containers``), and a page's rows can only
  get their ``HEAP_XMIN_COMMITTED`` hint bits once their commit record is
  WAL-flushed. A seeding connection therefore runs ``SET
  synchronous_commit = on`` before its bulk loads; without it an
  immediate ``VACUUM`` reports ``0`` all-visible pages.
* **``OldestXmin``.** ``VACUUM`` marks a page all-visible only if its rows
  precede the database's ``OldestXmin``, and any backend holding a
  snapshot in the same database pins that horizon - including PostgreSQL's
  own ``autoanalyze`` worker, whose normal MVCC snapshot (unlike a
  ``VACUUM`` worker's ``PROC_IN_VACUUM``) counts. ``apply_pending``
  dirties the system catalogs, so a freshly migrated test database
  routinely has one running.

``vacuum_until_all_visible`` owns the second half: it runs ``VACUUM``,
reads the map back, and when the map is short of complete waits (bounded)
for the competing same-database snapshots to clear before re-running.

Belongs to this class: any pin whose outcome reads the visibility map.
Does not: pins that read heap tuples regardless - ``FOR UPDATE SKIP
LOCKED`` dispatch plans, RLS row-visit counters, plain ``Index Scan``
seeks. Audit the class with
``rg -n 'VACUUM|relallvisible|synchronous_commit' tests/``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final

import asyncpg

from taskq.constants import _IDENT_RE  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining a second copy.

#: Ceiling on the wait for competing snapshots. An uncontested ``VACUUM`` of
#: the largest heap these fixtures seed takes well under a second locally
#: (~1-2s under xdist contention) and a catalog ``autoanalyze`` clears in
#: seconds even with its cost delay, so 15s outlasts the real contention
#: while staying far inside ``pyproject.toml``'s ``--timeout=300``.
DEFAULT_MAX_WAIT_S: Final = 15.0
#: Poll cadence while waiting: tight enough to re-``VACUUM`` promptly once
#: the pin clears, coarse enough to never busy-spin.
DEFAULT_POLL_INTERVAL_S: Final = 0.05


async def vacuum_until_all_visible(
    conn: asyncpg.Connection,
    schema: str,
    table: str,
    *,
    max_wait_s: float = DEFAULT_MAX_WAIT_S,
    poll_interval_s: float = DEFAULT_POLL_INTERVAL_S,
) -> tuple[int, int]:
    """``VACUUM (ANALYZE)`` *schema*.*table* until every page holding tuples
    is all-visible.

    Returns the completed ``(relpages, relallvisible)``. Raises
    ``AssertionError`` rather than returning a part-covered map when the
    ceiling expires, naming the shortfall, the attempt count and the
    backends that kept ``OldestXmin`` pinned.

    ``INDEX_CLEANUP ON`` because PostgreSQL 18's default ``AUTO`` cleanup
    bypasses the index-vacuum phase for a small dead population, leaving
    the dead item identifiers behind - and a page carrying them is never
    all-visible. Fixtures that update rows (a status flip, a heartbeat
    stamp) hit this on every run.
    """
    relation = _qualified(schema, table)
    statement = f"VACUUM (ANALYZE, INDEX_CLEANUP ON) {relation}"
    started = time.monotonic()
    deadline = started + max_wait_s
    attempts = 0
    tuple_pages: int | None = None
    while True:
        attempts += 1
        await conn.execute(statement)
        relpages, relallvisible = await _visibility_map(conn, schema, table)
        if relallvisible >= relpages:
            return relpages, relallvisible
        # A bulk load can leave the relation extended by pages it never
        # filled, and VACUUM never marks an empty page all-visible, so
        # ``relallvisible`` cannot reach ``relpages`` for such a heap. The
        # pages holding tuples are the target that matters: no index entry
        # points at an empty one, so the planner never heap-fetches for it.
        if tuple_pages is None:
            tuple_pages = await pages_holding_tuples(conn, schema, table)
        if relallvisible >= tuple_pages:
            return relpages, relallvisible

        remaining = deadline - time.monotonic()
        blockers = await _competing_snapshots(conn)
        if remaining > 0:
            if blockers:
                # Wait for the pinning snapshots to clear rather than re-VACUUM
                # a multi-thousand-page heap while they hold the horizon.
                if await _wait_until_cleared(conn, blockers, deadline, poll_interval_s):
                    continue
            else:
                # Nothing pins OldestXmin any more: the blocker exited between
                # the VACUUM and this read, or rows committed asynchronously are
                # still inside wal_writer_delay. Polling gives the wal writer
                # time to flush without busy-spinning the heap.
                await asyncio.sleep(min(poll_interval_s, remaining))
                continue
        raise AssertionError(
            _shortfall(
                schema, table, relallvisible, tuple_pages, relpages, attempts, started, blockers
            )
        )


def _qualified(schema: str, table: str) -> str:
    """The quoted, identifier-validated ``"schema"."table"`` relation name."""
    for identifier in (schema, table):
        if _IDENT_RE.match(identifier) is None:
            raise AssertionError(
                f"refusing to VACUUM a non-identifier relation part: {identifier!r}"
            )
    return f'"{schema}"."{table}"'


async def _visibility_map(conn: asyncpg.Connection, schema: str, table: str) -> tuple[int, int]:
    row = await conn.fetchrow(
        "SELECT c.relpages, c.relallvisible FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2",
        schema,
        table,
    )
    if row is None:
        raise AssertionError(
            f"{schema}.{table} does not exist: its visibility map cannot be verified"
        )
    return int(row["relpages"]), int(row["relallvisible"])


async def pages_holding_tuples(conn: asyncpg.Connection, schema: str, table: str) -> int:
    """How many heap pages of *schema*.*table* hold at least one tuple.

    The target ``relallvisible`` has to reach for the map to be complete for
    the planner.
    """
    return int(
        await conn.fetchval(
            f"SELECT count(DISTINCT (ctid::text::point)[0]) FROM {_qualified(schema, table)}"  # noqa: S608  # Why: _qualified validates both identifiers against _IDENT_RE; no caller value is interpolated.
        )
    )


async def _competing_snapshots(conn: asyncpg.Connection) -> list[asyncpg.Record]:
    """Snapshot holders that can pin this database's ``OldestXmin``.

    An active VACUUM phase exposes ``backend_xmin`` but sets
    ``PROC_IN_VACUUM``, so the progress view excludes it. A following ANALYZE
    has no progress-vacuum row and its ordinary snapshot correctly remains.
    """
    return await conn.fetch(
        "SELECT a.pid, a.backend_type, a.state, a.backend_xmin::text AS backend_xmin, "
        "left(a.query, 120) AS query FROM pg_stat_activity a "
        "WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() "
        "AND a.backend_xmin IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_vacuum v "
        "WHERE v.pid = a.pid AND v.datid = a.datid)"
    )


async def _wait_until_cleared(
    conn: asyncpg.Connection,
    observed: list[asyncpg.Record],
    deadline: float,
    poll_interval_s: float,
) -> bool:
    """Poll until any snapshot in *observed* is gone or has advanced.

    Only the ``(pid, backend_xmin)`` pairs observed on entry extend the
    wait: a backend that takes a *new* snapshot mid-wait belongs to the next
    ``VACUUM`` attempt, so a steady stream of them cannot extend this wait
    past the ceiling. Retrying when any pair changes lets the map read decide
    whether more waiting is needed. Returns whether a pair changed in time.
    """
    observed_xmins = {int(row["pid"]): str(row["backend_xmin"]) for row in observed}
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(poll_interval_s, remaining))
        current = {
            int(row["pid"]): str(row["backend_xmin"]) for row in await _competing_snapshots(conn)
        }
        if any(current.get(pid) != xmin for pid, xmin in observed_xmins.items()):
            return True


def _shortfall(
    schema: str,
    table: str,
    relallvisible: int,
    tuple_pages: int,
    relpages: int,
    attempts: int,
    started: float,
    blockers: list[asyncpg.Record],
) -> str:
    lines = [
        f"{schema}.{table} never reached an all-visible heap: {relallvisible}/"
        f"{tuple_pages} pages holding tuples ({relpages} blocks) after {attempts} VACUUM "
        f"attempts in {time.monotonic() - started:.1f}s. The pins that need the visibility "
        "map would be priced as heap fetches.",
    ]
    if blockers:
        lines.append("backends pinning OldestXmin in this database:")
        lines.extend(
            f"  pid {row['pid']} {row['backend_type']} {row['state']} "
            f"xmin={row['backend_xmin']} {row['query']}"
            for row in blockers
        )
    else:
        lines.append(
            "no competing snapshot was visible: check the seeding connection ran "
            "SET synchronous_commit = on before its bulk load."
        )
    return "\n".join(lines)

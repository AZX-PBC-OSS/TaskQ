"""PostgreSQL engine health, scoped to what TaskQ's own tables and sessions
make an operator act on.

Every function here is pure analysis: a snapshot of catalog numbers in,
report lines out. The reads that build the snapshot live in
:mod:`taskq.doctor.fetchers`, and nothing in this module touches a
connection, Typer, or any CLI state.

Scope is deliberate. Cluster-wide I/O and checkpointer byte counters belong
in a monitoring agent (pgmetrics, pgwatch) — they drift across PostgreSQL
majors, they mean nothing without the deployment's own baseline, and a job
queue's operator cannot act on them. What an operator CAN act on, and what
this module judges, is the state of the three things TaskQ itself runs on:

* the hot tables (``jobs`` and ``job_events``): whether in-place updates
  still find room on their own page and whether dead tuples are piling up
  faster than autovacuum clears them;
* the MVCC horizon: which session is holding the oldest snapshot open, and
  — when the role is not allowed to see that — how close the database is to
  the forced anti-wraparound vacuum;
* the three server settings whose TaskQ-specific consequence is measured
  (``transaction_timeout``, ``jit``, ``io_method``).

Every threshold below carries its derivation in place: what the metric
honestly measures, what the confound is, and why the number sits past it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from taskq.constants import quote_ident

#: The new-page share of in-place updates above which ``jobs`` reads as
#: having lost its free-space headroom. ``n_tup_newpage_upd`` counts the
#: updates whose successor version went to a NEW page, which is the subset
#: of non-HOT updates that actually costs page churn: a same-page non-HOT
#: update (an indexed column changed but the page had room) keeps the row
#: local, while a new-page update also moves the row away from its tuple
#: identifier, so every index entry is rewritten and the heap grows at its
#: edge. The ratio is taken against ``n_tup_upd`` rather than against the
#: non-HOT family because ``jobs``' indexed ``status``/``queue`` columns
#: change on nearly every update, so a low HOT ratio is normal there and a
#: HOT-ratio threshold would fire on every healthy queue. 0.5 means more
#: than half of all in-place updates had to leave their page: the shipped
#: ``fillfactor = 80`` (migration ``01.00.44_01``) is either overridden or
#: the freed space is not being reclaimed, and the update path is paying
#: index churn plus heap growth for every write.
_NEWPAGE_UPDATE_RATIO_HIGH: Final[float] = 0.5

#: The dead-tuple share (``dead / (live + dead)``) above which a hot table
#: reads as vacuum-starved. 0.2 is one dead row per four live ones: past
#: that, every sequential read pays for over 25% more tuples than it emits, and
#: index-only scans lose the all-visible pages the visibility map stopped
#: maintaining. Below it, a busy queue's steady-state churn is normal.
_DEAD_TUPLE_RATIO_HIGH: Final[float] = 0.2

#: The smallest sample either ratio is judged on. A freshly reset statistics
#: snapshot (a server restart, a ``pg_stat_reset``) reports a handful of
#: updates whose ratio is noise: 500 updates and 500 tuples are the point
#: where a ratio describes the table rather than one transaction.
_MIN_UPDATE_SAMPLE: Final[int] = 500
_MIN_TUPLE_SAMPLE: Final[int] = 500

#: The ``backend_xmin`` age, as a fraction of ``autovacuum_freeze_max_age``,
#: at which the horizon reads as pinned. PostgreSQL forces an
#: anti-wraparound autovacuum once ``age(datfrozenxid)`` reaches
#: ``autovacuum_freeze_max_age`` and refuses new transactions at
#: wraparound; a session whose snapshot sits half of that distance behind
#: the current transaction id makes every vacuum in between unable to
#: remove anything that snapshot can still see. Half the ceiling is the
#: last point where the remedy (end the transaction and let vacuum catch
#: up inside a maintenance window) is a maintenance action rather than an
#: incident: at the ceiling the server starts its own forced vacuum, which
#: is exactly the moment the operator can no longer choose the window.
_MVCC_HORIZON_ALERT_FRACTION: Final[float] = 0.5

#: The ``age(datfrozenxid)`` fraction of ``autovacuum_freeze_max_age`` at
#: which the DATABASE reads as approaching that forced vacuum. The
#: fallback arm's threshold is higher than the session arm's because it
#: measures a coarser quantity: the whole database's frozen-xid age, not one
#: snapshot's, and it is the number the server acts on. Three quarters
#: leaves one quarter of the ceiling — 50M transactions at the 200M default
#: — to find and end whatever is holding the horizon before the forced
#: vacuum takes the decision away. Raising the ceiling only postpones that
#: vacuum; it does not release the pin, so it is not the remedy.
_DATFROZENXID_ALERT_FRACTION: Final[float] = 0.75


@dataclass(frozen=True, slots=True)
class RelationHealth:
    """One TaskQ hot table's write and vacuum state, as the catalog reports it.

    ``hypertable`` records that the numbers were aggregated across the
    table's chunks, because a TimescaleDB parent relation's own statistics
    stay at zero: rendering the parent's row as-is would tell an operator a
    busy hypertable is idle. ``newpage_updates`` is ``n_tup_newpage_upd`` —
    the updates whose successor version went to a NEW page — which is a
    subset of the non-HOT family, not the whole of it.
    """

    relname: str
    live_tuples: int
    dead_tuples: int
    updates: int
    newpage_updates: int
    autovacuum_ms: float
    hypertable: bool

    @property
    def newpage_ratio(self) -> float | None:
        """New-page updates per in-place update, or ``None`` under the sample floor."""
        if self.updates < _MIN_UPDATE_SAMPLE:
            return None
        return self.newpage_updates / self.updates

    @property
    def dead_ratio(self) -> float | None:
        """Dead tuples per (live + dead) tuple, or ``None`` under the sample floor."""
        total = self.live_tuples + self.dead_tuples
        if total < _MIN_TUPLE_SAMPLE:
            return None
        return self.dead_tuples / total


@dataclass(frozen=True, slots=True)
class PgEngineSnapshot:
    """One read of the connected server's TaskQ-relevant engine state.

    ``role`` is the role the report connected as (the queue role): the
    remedies for the settings are copy-pasteable ``ALTER ROLE`` statements
    against it. ``stats_visible`` says whether that role holds
    ``pg_read_all_stats`` or ``pg_monitor``: it is what separates "no
    session is pinning the horizon" from "this server withholds other
    sessions' statistics from me" when no snapshot is visible.
    """

    role: str
    schema: str
    server_version_num: int
    version_text: str
    on_conflict_do_select: bool
    tables: tuple[RelationHealth, ...]
    #: Why the TimescaleDB chunk aggregate could not be read, when it could
    #: not: the ``tables`` numbers are then each parent relation's own, which
    #: stay at zero for a hypertable. ``None`` when the aggregate was read or
    #: never needed (vanilla). The engine states this rather than letting the
    #: zeros pass as an idle table.
    chunk_stats_error: str | None
    autovacuum_freeze_max_age: int
    other_sessions: int
    oldest_xmin_age: int | None
    datfrozenxid_age: int
    stats_visible: bool
    transaction_timeout_ms: int
    jit_enabled: bool
    io_method: str | None


def _capability_summary(snapshot: PgEngineSnapshot) -> str:
    """The detected version and the idempotency path it selects.

    The flag is ``PgCapabilities``' own, which is what the backend's statement
    selector keys on, and the sentence names the statements that vary on it
    (single and batch enqueue, the workflow run-key claim, the emit-capacity
    stamp): a report that named a capability no shipped statement used would
    tell an operator a code path was running that does not exist. It also keeps
    the pooler recovery distinctions: a workflow statement inside a caller-owned
    transaction verifies before it writes, while a caller-owned enqueue
    transaction arms a savepoint, because either rejected render would
    otherwise abort a transaction TaskQ does not own.
    """
    if snapshot.on_conflict_do_select:
        capability = (
            "INSERT ... ON CONFLICT DO SELECT is available: idempotent enqueue returns an "
            "existing row in one round trip with no heap update, and the workflow run-key "
            "claim and emit-capacity stamp do the same (on a pool declared to reach a "
            "transaction-mode pooler they verify the connection's server first, so a stale "
            "answer cannot abort a caller-owned transaction); a caller-owned enqueue "
            "transaction arms a savepoint for the same reason"
        )
    else:
        capability = (
            "INSERT ... ON CONFLICT DO SELECT requires PostgreSQL 19, so idempotent enqueue "
            "and workflow run creation read an existing row back in a second round trip "
            "(ON CONFLICT DO NOTHING + SELECT)"
        )
    return (
        f"database engine: PostgreSQL {snapshot.version_text} "
        f"(server_version_num {snapshot.server_version_num}); {capability}"
    )


def _relation_line(table: RelationHealth) -> str:
    """One hot table's numbers, with the hypertable caveat when it applies."""
    dead_total = table.live_tuples + table.dead_tuples
    dead_pct = f"{100.0 * table.dead_tuples / dead_total:.0f}%" if dead_total else "n/a"
    newpage_pct = (
        f"{100.0 * table.newpage_updates / table.updates:.0f}%" if table.updates else "n/a"
    )
    source = (
        " aggregated across its chunks (a hypertable's parent relation reports zeros)"
        if table.hypertable
        else ""
    )
    return (
        f"{table.relname}: hot-table health{source} - {table.live_tuples} live / "
        f"{table.dead_tuples} dead tuple(s) ({dead_pct} dead), {table.newpage_updates} of "
        f"{table.updates} in-place update(s) landed on a new page ({newpage_pct}), "
        f"autovacuum has spent {table.autovacuum_ms / 1000.0:.1f}s on it"
    )


def _relation_findings(table: RelationHealth, *, schema: str) -> list[str]:
    """The remedy lines for a hot table whose ratios cross their thresholds."""
    qualified_name = f"{quote_ident(schema)}.{quote_ident(table.relname)}"
    findings: list[str] = []
    newpage = table.newpage_ratio
    if newpage is not None and newpage > _NEWPAGE_UPDATE_RATIO_HIGH:
        findings.append(
            f"{table.relname}: {100.0 * newpage:.0f}% of {table.updates} in-place update(s) "
            "landed on a NEW page instead of reusing free space on theirs — past "
            f"{100.0 * _NEWPAGE_UPDATE_RATIO_HIGH:.0f}%, the table has lost the fillfactor "
            "headroom it was tuned for, so every write rewrites its index entries and grows "
            "the heap at its edge. Check the table's fillfactor has not been overridden "
            f"(migration 01.00.44_01 ships it; `\\d+ {qualified_name}` shows the live value) "
            f"and let autovacuum reclaim the pages (VACUUM (ANALYZE) {qualified_name})."
        )
    dead = table.dead_ratio
    if dead is not None and dead > _DEAD_TUPLE_RATIO_HIGH:
        findings.append(
            f"{table.relname}: {table.dead_tuples} dead tuple(s) against "
            f"{table.live_tuples} live ({100.0 * dead:.0f}% dead) — past "
            f"{100.0 * _DEAD_TUPLE_RATIO_HIGH:.0f}% dead, autovacuum is not keeping up with "
            "the table's churn, so every read walks tuples it will discard and index-only "
            "scans lose their all-visible pages. Check for a long-running transaction or "
            "replication slot holding the horizon back (the mvcc horizon line below is the "
            f"same question), then VACUUM (ANALYZE) {qualified_name}."
        )
    return findings


def _mvcc_lines(snapshot: PgEngineSnapshot) -> tuple[list[str], list[str]]:
    """The MVCC horizon's information line and its finding lines.

    Two arms, both read off the same snapshot:

    * the PINNED-SNAPSHOT arm, when the read observed an ``oldest_xmin_age``:
      one session's snapshot is holding every vacuum back, and the finding
      fires when it has sat past half of ``autovacuum_freeze_max_age``.
    * the DATABASE-AGE arm, ``age(datfrozenxid)``, the quantity the server's
      own forced anti-wraparound vacuum is keyed on. It is evaluated on
      every snapshot, so a server close to that vacuum is reported even when
      no single snapshot looks old.

    Visibility: ``pg_stat_activity.backend_xmin`` IS reported for other
    sessions in the same database on PostgreSQL 18, even to a role with
    neither ``pg_monitor`` nor ``pg_read_all_stats`` (measured on 18.6: the
    withheld columns are ``state``, ``query`` and ``backend_xid``, not
    ``backend_xmin``). Where a server does withhold it, the read cannot tell
    "nothing is pinned" from "not permitted", so with other sessions
    present and no visible snapshot the line says exactly that and falls
    back to the database age instead of asserting a healthy horizon.
    """
    ceiling = f"autovacuum_freeze_max_age {snapshot.autovacuum_freeze_max_age}"
    quoted_role = snapshot.role.replace('"', '""')
    findings: list[str] = []
    oldest = snapshot.oldest_xmin_age
    if oldest is not None:
        info = (
            f"mvcc horizon: the oldest pinned snapshot is {oldest} transaction(s) old "
            f"(age(datfrozenxid) = {snapshot.datfrozenxid_age}; forced anti-wraparound "
            f"vacuum at {ceiling})"
        )
        if oldest > _MVCC_HORIZON_ALERT_FRACTION * snapshot.autovacuum_freeze_max_age:
            findings.append(
                f"mvcc horizon: a session has held its snapshot open for {oldest} "
                "transaction(s), past half of autovacuum_freeze_max_age "
                f"({snapshot.autovacuum_freeze_max_age}) — every vacuum it outlives can "
                "reclaim nothing that snapshot can still see, and the server will start a "
                "forced anti-wraparound vacuum at the ceiling, in whatever window it lands. "
                "Find and end the transaction (pg_stat_activity's xact_start / state), then "
                "let vacuum catch up. Raising autovacuum_freeze_max_age only postpones the "
                "forced vacuum; it does not release this snapshot's hold on the horizon."
            )
    elif snapshot.other_sessions > 0 and not snapshot.stats_visible:
        info = (
            f"mvcc horizon: no other session's backend_xmin is visible ({snapshot.other_sessions} "
            f"other session(s) in this database) and role {snapshot.role!r} has neither "
            "pg_read_all_stats nor pg_monitor — on a server that withholds other sessions' "
            "statistics this read cannot tell 'no snapshot is pinned' from 'not permitted for "
            "the current role', so it reports the database-level fallback: "
            f"age(datfrozenxid) = {snapshot.datfrozenxid_age} (forced anti-wraparound vacuum "
            f"at {ceiling})"
        )
    else:
        info = (
            "mvcc horizon: no other session holds a snapshot "
            f"(age(datfrozenxid) = {snapshot.datfrozenxid_age}; forced anti-wraparound "
            f"vacuum at {ceiling})"
        )
    if (
        snapshot.datfrozenxid_age
        > _DATFROZENXID_ALERT_FRACTION * snapshot.autovacuum_freeze_max_age
    ):
        findings.append(
            f"mvcc horizon: age(datfrozenxid) is {snapshot.datfrozenxid_age}, past three "
            f"quarters of autovacuum_freeze_max_age ({snapshot.autovacuum_freeze_max_age}) — "
            "the server's forced anti-wraparound vacuum is close, and it fires on its own "
            "schedule rather than a maintenance window's. End the oldest transaction still "
            "holding a snapshot (pg_stat_activity's xact_start; grant the doctor role "
            f'pg_read_all_stats with GRANT pg_read_all_stats TO "{quoted_role}" if this '
            "role cannot see it), then let the anti-wraparound vacuum proceed. Raising "
            "autovacuum_freeze_max_age only postpones that vacuum; it does not unblock "
            "reclamation."
        )
    return [info], findings


def _settings_lines(snapshot: PgEngineSnapshot) -> tuple[list[str], list[str]]:
    """The three TaskQ-relevant server settings: one state line, then remedies."""
    transaction_timeout = (
        "off"
        if snapshot.transaction_timeout_ms == 0
        else f"{snapshot.transaction_timeout_ms / 1000.0:g}s"
    )
    jit = "on" if snapshot.jit_enabled else "off"
    io_method = snapshot.io_method if snapshot.io_method is not None else "not reported"
    info = (
        f"engine settings: transaction_timeout={transaction_timeout} (TaskQ derives its own "
        f"per-batch bound when this is off), jit={jit}, io_method={io_method}"
    )
    quoted_role = snapshot.role.replace('"', '""')
    findings: list[str] = []
    if snapshot.transaction_timeout_ms > 0:
        findings.append(
            "server transaction_timeout is "
            f"{snapshot.transaction_timeout_ms / 1000.0:g}s: it arms a cumulative timer on "
            "every transaction, so TaskQ's bounded maintenance batches cannot arm their own "
            "derived bound and log batch-transaction-timeout-already-armed — this server's "
            "value governs them, and it FATAL-terminates the backend (not a statement "
            "cancel) when it fires. Set it to 0 and let TaskQ bound each batch per "
            "transaction, or keep it above the longest batch you run "
            "(docs/guides/ops.md, 'Database performance knobs')."
        )
    if snapshot.jit_enabled:
        findings.append(
            "jit is on: PostgreSQL compiles a query once its estimated cost crosses "
            "jit_above_cost, and TaskQ measured dispatch 45x slower once enqueue/dispatch "
            "churn pushed the jobs claim past it. Disable it for the queue role: "
            f'ALTER ROLE "{quoted_role}" SET jit = off; — or per pool, with no role-level '
            "access, by appending ?options=-c%20jit%3Doff to the DSN "
            "(docs/guides/ops.md, 'Database performance knobs')."
        )
    if snapshot.io_method is not None and snapshot.io_method != "worker":
        findings.append(
            f"io_method is {snapshot.io_method!r}: TaskQ's portable baseline is 'worker'. "
            "PostgreSQL 18's io_uring method is refused by Azure Flexible Server, by AWS RDS, "
            "and by Docker's default seccomp profile, so a cluster that starts with it on one "
            "host fails to start on the platform it deploys to; sync disables asynchronous "
            "I/O rather than using worker threads. Set io_method = worker (ALTER SYSTEM SET "
            "io_method = 'worker'; then restart PostgreSQL — this is a postmaster-start "
            "setting, so pg_reload_conf() cannot apply it) — the portable default every CI "
            "container runs (docs/guides/ops.md)."
        )
    return [info], findings


def _chunk_stats_caveat(snapshot: PgEngineSnapshot) -> list[str]:
    """The line that keeps a failed chunk aggregate from reading as health."""
    if snapshot.chunk_stats_error is None:
        return []
    return [
        "hot-table health: the TimescaleDB chunk aggregate could not be read "
        f"({snapshot.chunk_stats_error}), so the numbers below are each parent relation's "
        "own — on a hypertable those stay at zero and say nothing about the table's "
        "churn. Restore a missing timescaledb_information catalog, or grant the doctor "
        "role SELECT on its views when the named cause is permissions, then re-run doctor "
        "to get the aggregated numbers."
    ]


def pg_engine_findings(snapshot: PgEngineSnapshot) -> list[str]:
    """Every TaskQ-relevant engine condition, as report lines.

    The order is the order an operator reads the engine in: the version and
    the capability it selects, why the chunk aggregate is missing when it is,
    each hot table's numbers followed by the remedy for any threshold it
    crossed, then the MVCC horizon, then the settings. Information and remedy
    are separate lines so a threshold breach never overwrites the numbers that
    justify it.
    """
    findings = [_capability_summary(snapshot)]
    findings.extend(_chunk_stats_caveat(snapshot))
    for table in snapshot.tables:
        findings.append(_relation_line(table))
        findings.extend(_relation_findings(table, schema=snapshot.schema))
    horizon_info, horizon_findings = _mvcc_lines(snapshot)
    findings.extend(horizon_info)
    findings.extend(horizon_findings)
    settings_info, settings_findings = _settings_lines(snapshot)
    findings.extend(settings_info)
    findings.extend(settings_findings)
    return findings

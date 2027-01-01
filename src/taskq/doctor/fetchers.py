"""The database reads behind one ``taskq doctor`` report, and their budget.

``doctor`` is the command an operator runs mid-incident, so its reads are
bounded twice over rather than trusted to finish:

* ``command_timeout`` on the connection — every individual statement is
  abandoned by the driver after :data:`DOCTOR_COMMAND_TIMEOUT_S`, so a
  catalog read parked behind a lock cannot hold the report;
* a total wall-clock :func:`asyncio.timeout` around the whole read set —
  :data:`DOCTOR_TOTAL_TIMEOUT_S`, so a dozen statements each inside their
  own budget still cannot add up to a hung CLI.

A budget that trips raises :class:`TimeoutError` naming the budget, which
the command renders as ``doctor failed: <cause>`` (the same two-line
failure contract every other ``taskq`` command has): a wedged catalog is
reported as a timeout, never as a report with silently missing families.

Every statement here is a SELECT — the read-only contract is the whole
reason the command is safe to run against production during an incident.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import cast

import asyncpg
import structlog

from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded
from taskq._json import loads as json_loads
from taskq.actor_config_ops import list_actor_configs
from taskq.auth import PgCredentialProvider, make_dedicated_conn_factory
from taskq.backend._pg_capabilities import (
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.connections import direct_tls_kwargs, role_reaches_pooler, statement_cache_kwargs
from taskq.constants import require_schema
from taskq.doctor.engine import DOCTOR_INSIGHTS_WINDOW, DoctorReads
from taskq.doctor.pg_engine import PgEngineSnapshot, RelationHealth
from taskq.insights import (
    fetch_cron_ledger,
    fetch_drain_estimates,
    fetch_overprovisioning,
    fetch_queue_imbalance,
    fetch_stranded_jobs,
    fetch_wait_distribution,
)
from taskq.obs import get_logger
from taskq.queue_retirement import queue_retirement_statuses
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.timescale import (
    StorageMode,
    _read_registered_policy_jobs,  # pyright: ignore[reportPrivateUsage]  # Why: doctor must preserve the policy catalog's error for its visibility caveat; the public wrapper intentionally erases it.
    detect_storage_mode,
)
from taskq.worker.queue_ops import list_queues

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The driver's per-statement budget. Five seconds is generous for the
#: catalog and aggregate reads a healthy server answers in milliseconds,
#: and short enough that a read parked behind a lock surfaces as a timeout
#: while the operator is still watching the terminal.
DOCTOR_COMMAND_TIMEOUT_S: float = 5.0

#: The whole read set's wall-clock budget. The reads are sequential and
#: each is individually bounded, so this is the net that catches an
#: accumulation: at the shipped cadence a dozens-of-statements report on a
#: healthy server finishes in well under a second, and ten seconds is the
#: point where "still running" has stopped being an answer.
DOCTOR_TOTAL_TIMEOUT_S: float = 10.0

#: The two tables whose write and vacuum behaviour TaskQ's storage tuning
#: (`01.00.44_01` / `_04`) and dispatch path depend on, in report order.
_HOT_TABLES: tuple[str, ...] = ("jobs", "job_events")

#: The hot tables' live statistics — counted for the two relations TaskQ
#: ships, never a schema-wide table walk. ``pg_stat_all_tables`` keeps no
#: row for a relation that has never been scanned or written since the
#: statistics were reset, so the LEFT JOIN from ``pg_class`` reports zeros
#: instead of dropping the table from the report.
_HOT_TABLE_STATS_SQL = """\
SELECT c.relname::text AS relname,
       coalesce(st.n_live_tup, 0)::bigint AS live_tuples,
       coalesce(st.n_dead_tup, 0)::bigint AS dead_tuples,
       coalesce(st.n_tup_upd, 0)::bigint AS updates,
       coalesce(st.n_tup_newpage_upd, 0)::bigint AS newpage_updates,
       coalesce(st.total_autovacuum_time, 0)::double precision AS autovacuum_ms
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_stat_all_tables st ON st.relid = c.oid
WHERE n.nspname = $1::text
  AND c.relname = ANY($2::text[])
ORDER BY c.relname"""

#: The same numbers for a TimescaleDB hypertable, summed over its chunks.
#: A hypertable's parent relation is a catalog entry that holds no rows, so
#: ``pg_stat_all_tables`` on it reports zeros forever — rendering that as
#: "idle table" would be a lie about the busiest table in the deployment.
#: The join starts from ``timescaledb_information.hypertables`` so a
#: hypertable with no chunks yet still reports a (zeroed) row, and a table
#: that is NOT a hypertable simply does not appear.
_HYPERTABLE_STATS_SQL = """\
SELECT h.hypertable_name::text AS relname,
       coalesce(sum(st.n_live_tup), 0)::bigint AS live_tuples,
       coalesce(sum(st.n_dead_tup), 0)::bigint AS dead_tuples,
       coalesce(sum(st.n_tup_upd), 0)::bigint AS updates,
       coalesce(sum(st.n_tup_newpage_upd), 0)::bigint AS newpage_updates,
       coalesce(sum(st.total_autovacuum_time), 0)::double precision AS autovacuum_ms
FROM timescaledb_information.hypertables h
LEFT JOIN timescaledb_information.chunks ch
       ON ch.hypertable_schema = h.hypertable_schema
      AND ch.hypertable_name = h.hypertable_name
LEFT JOIN pg_namespace n ON n.nspname = ch.chunk_schema
LEFT JOIN pg_class c ON c.relname = ch.chunk_name AND c.relnamespace = n.oid
LEFT JOIN pg_stat_all_tables st ON st.relid = c.oid
WHERE h.hypertable_schema = $1::text
  AND h.hypertable_name = ANY($2::text[])
GROUP BY h.hypertable_name
ORDER BY h.hypertable_name"""

#: The MVCC horizon in one round trip. ``stats_visible`` is the privileges
#: question (``pg_has_role`` answers TRUE for a superuser, who is a member of
#: every role) and rides along because it is what separates "no session is
#: pinning the horizon" from "this server withholds other sessions'
#: statistics from me" when no snapshot is visible. The database-level
#: ``age(datfrozenxid)`` is always read: it is both the fallback and the
#: quantity the server's forced anti-wraparound vacuum is keyed on.
_MVCC_HORIZON_SQL = """\
SELECT (SELECT count(*) FROM pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid())
         ::int AS other_sessions,
       (SELECT max(age(backend_xmin)) FROM pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid())
         ::bigint AS oldest_xmin_age,
       (SELECT age(datfrozenxid) FROM pg_database
         WHERE datname = current_database())::bigint AS datfrozenxid_age,
       (pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
        OR pg_has_role(current_user, 'pg_monitor', 'MEMBER')) AS stats_visible"""

#: The four settings the report judges, plus the role they would be applied
#: to (so the remedies are copy-pasteable ``ALTER ROLE`` statements against
#: the role the report connected as). ``pg_settings.setting`` normalises
#: every value to its base unit, so ``transaction_timeout`` arrives in
#: milliseconds regardless of how the operator spelled it (``5s``/``5000ms``),
#: and a setting this server does not have (``io_method`` below PG 18)
#: answers NULL rather than failing the read.
_ENGINE_SETTINGS_SQL = """\
SELECT current_user::text AS role,
       (SELECT setting FROM pg_settings WHERE name = 'transaction_timeout')
         ::bigint AS transaction_timeout_ms,
       (SELECT setting FROM pg_settings WHERE name = 'jit') AS jit,
       (SELECT setting FROM pg_settings WHERE name = 'io_method') AS io_method,
       (SELECT setting FROM pg_settings WHERE name = 'autovacuum_freeze_max_age')
         ::bigint AS autovacuum_freeze_max_age"""


def _doctor_dsn(settings: TaskQSettings) -> object:
    """The endpoint doctor dials: always the resolved direct role.

    Doctor targets the Postgres server via ``resolved_pg_dsn_direct`` on
    :class:`TaskQSettings` (inherited by :class:`WorkerSettings`). On a
    same-endpoint pooler topology or a base-only pooled configuration, the
    resolved direct role can itself be pooler-facing, so :func:`collect`
    derives both statement-cache and capability-probe policy through
    :func:`taskq.connections.statement_cache_kwargs` and
    :func:`taskq.connections.role_reaches_pooler`.
    """
    return settings.resolved_pg_dsn_direct


async def collect(
    settings: TaskQSettings, *, pg_provider: PgCredentialProvider | None = None
) -> DoctorReads:
    """Every read one report needs, on one bounded connection.

    The endpoint is the one doctor's role actually dials
    (:func:`_doctor_dsn`): the worker's direct DSN when the settings model has
    one, because doctor reports on the server the pools connect to, and a
    split topology's pooled endpoint is a pooler, not the server whose engine
    state the report describes.

    *pg_provider* supplies the credential when the deployment authenticates
    through one (``--pg-credential-provider`` /
    ``TASKQ_PG_CREDENTIAL_PROVIDER``); ``None`` keeps the DSN path. The
    factory is built here, with this module's per-statement budget, so a
    provider-backed report carries exactly the same statement bound as a
    DSN-backed one.

    Both paths are bounded: the open by ``TASKQ_PG_CONNECT_TIMEOUT`` (the
    operator's own bound, also covering a provider's token round trip), each
    statement by :data:`DOCTOR_COMMAND_TIMEOUT_S`, and the whole read set by
    :data:`DOCTOR_TOTAL_TIMEOUT_S`.
    """
    target = str(_doctor_dsn(settings))
    connect_budget = settings.pg_connect_timeout
    stmt_cache = statement_cache_kwargs(settings, direct_role=True)
    try:
        if pg_provider is not None:
            conn = await asyncio.wait_for(
                make_dedicated_conn_factory(
                    target,
                    pg_provider,
                    command_timeout=DOCTOR_COMMAND_TIMEOUT_S,
                    connect_timeout=connect_budget,
                    statement_cache_size=stmt_cache["statement_cache_size"],
                    max_cached_statement_lifetime=stmt_cache["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=stmt_cache["max_cacheable_statement_size"],
                    direct_tls=settings.pg_direct_tls,
                )(),
                timeout=connect_budget,
            )
        else:
            conn = await asyncpg.connect(
                target,
                timeout=connect_budget,
                command_timeout=DOCTOR_COMMAND_TIMEOUT_S,
                statement_cache_size=stmt_cache["statement_cache_size"],
                max_cached_statement_lifetime=stmt_cache["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_cache["max_cacheable_statement_size"],
                **direct_tls_kwargs(settings.pg_direct_tls, dsn=target),
            )
    except TimeoutError as exc:
        raise TimeoutError(
            f"connection did not finish inside doctor's "
            f"{connect_budget:g}s connect budget (TASKQ_PG_CONNECT_TIMEOUT)"
        ) from exc
    try:
        async with asyncio.timeout(DOCTOR_TOTAL_TIMEOUT_S):
            return await _collect_reads(conn, settings)
    except TimeoutError as exc:
        # Both budgets surface as TimeoutError, and a state the driver abandons
        # at the per-statement edge (5s) must not be reported as the total one
        # (10s): the message names both, so the number the operator reads is a
        # budget that exists.
        raise TimeoutError(
            f"catalog reads did not finish inside doctor's budget "
            f"({DOCTOR_COMMAND_TIMEOUT_S:g}s per statement, {DOCTOR_TOTAL_TIMEOUT_S:g}s in "
            "total — a statement parked behind a lock, or a saturated server)"
        ) from exc
    finally:
        await close_conn_bounded(conn, "doctor", CLOSE_TIMEOUT_SECS)


async def _collect_reads(conn: asyncpg.Connection, settings: TaskQSettings) -> DoctorReads:
    """The report's read set, behind the PostgreSQL floor check.

    The capability probe and floor refusal come FIRST, before any catalog or
    insight statement: below the floor those reads cannot be answered at all
    (``total_autovacuum_time`` does not exist before 18, ``io_method`` before
    18), so a mid-incident operator gets the named refusal - the detected
    version, the floor, and the upgrade remedy - instead of a raw
    ``UndefinedColumn`` ten statements in. ``prefer_sql`` is the deployment
    declaration's: a direct role that bypasses a declared pooler may trust the
    startup version answer, and one that terminates at a pooler must ask the
    server (see :func:`taskq.connections.role_reaches_pooler`).
    """
    capabilities = await probe_pg_capabilities(
        conn, prefer_sql=role_reaches_pooler(settings, direct_role=True)
    )
    require_supported_pg(capabilities)
    schema = settings.schema_name
    # Doctor loads WorkerSettings, but callers passing TaskQSettings or test
    # doubles may not expose workflows_enabled, and a least-privilege role with
    # workflows disabled must not run fetch_stranded_jobs' wf_signals join (it
    # defaults to workflows_enabled=True and would fail on a role with no wf_*
    # grants).
    workflows_enabled = settings.workflows_enabled if isinstance(settings, WorkerSettings) else True
    actor_rows = await list_actor_configs(conn, schema=schema)
    queues = await list_queues(conn, schema=schema)
    # One bounded grouped read over every retiring queue: the same SQL core
    # and cap semantics as `queue_retirement_status`, in constant query count
    # regardless of how many queues are retiring.
    retirement_statuses = await queue_retirement_statuses(conn, schema=schema)
    stranded = await fetch_stranded_jobs(
        conn,
        schema=schema,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
        workflows_enabled=workflows_enabled,
    )
    worker_stalls = await list_worker_stall_tallies(
        conn,
        schema=schema,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
    )
    # The insight families over the doctor's 24h window (the derivation sits
    # on DOCTOR_INSIGHTS_WINDOW): every one a pure-read statement from
    # taskq/insights.py.
    imbalance_rows = await fetch_queue_imbalance(
        conn,
        schema=schema,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
    )
    wait_rows = await fetch_wait_distribution(conn, schema=schema, window=DOCTOR_INSIGHTS_WINDOW)
    overprovisioning_rows = await fetch_overprovisioning(
        conn,
        schema=schema,
        window=DOCTOR_INSIGHTS_WINDOW,
        worker_liveness_seconds=settings.admin_worker_liveness_seconds,
    )
    drain_rows = await fetch_drain_estimates(conn, schema=schema, window=DOCTOR_INSIGHTS_WINDOW)
    cron_rows = await fetch_cron_ledger(conn, schema=schema, window=DOCTOR_INSIGHTS_WINDOW)
    # The detected storage mode, read on the report's own connection while it
    # is open. On a server detected apache the same connection also probes for
    # conversion-era policy jobs a license downgrade strands (the healthy
    # apache mode registers none, so any answer is debris). A failed probe is
    # unknown, never that healthy empty answer: its cause reaches the report.
    storage_mode = await detect_storage_mode(conn)
    downgraded_policies: tuple[str, ...] = ()
    downgraded_policies_error: str | None = None
    if storage_mode is StorageMode.TIMESCALE_APACHE:
        try:
            downgraded_policies = await _read_registered_policy_jobs(conn, schema)
        except (
            asyncpg.InsufficientPrivilegeError,
            asyncpg.InvalidSchemaNameError,
            asyncpg.UndefinedTableError,
        ) as exc:
            logger.warning(
                "doctor-policy-jobs-skipped",
                schema=schema,
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
            headline = str(exc).splitlines()[0] if str(exc) else "no server message"
            downgraded_policies_error = f"{type(exc).__name__}: {headline}"
    engine = await _read_pg_engine(
        conn,
        capabilities=capabilities,
        schema=schema,
        storage_mode=storage_mode,
    )
    return DoctorReads(
        actor_rows=actor_rows,
        queues=queues,
        retirement_statuses=tuple(
            retirement_statuses[name] for name in sorted(retirement_statuses)
        ),
        stranded=stranded,
        worker_stalls=worker_stalls,
        imbalance_rows=imbalance_rows,
        wait_rows=wait_rows,
        overprovisioning_rows=overprovisioning_rows,
        drain_rows=drain_rows,
        cron_rows=cron_rows,
        storage_mode=storage_mode,
        downgraded_policies=downgraded_policies,
        downgraded_policies_error=downgraded_policies_error,
        engine=engine,
    )


async def _read_pg_engine(
    conn: asyncpg.Connection,
    *,
    capabilities: PgCapabilities,
    schema: str,
    storage_mode: StorageMode,
) -> PgEngineSnapshot:
    """The connected server's TaskQ-relevant engine state.

    *capabilities* is the backend's own probe, taken once at the head of the
    read set (so the floor is enforced before any statement that needs it),
    and carries the version and the PG 19 flag the report prints - the same
    answers this deployment's pools branch on, not a second derivation that
    could disagree with them.
    """
    settings_row = await conn.fetchrow(_ENGINE_SETTINGS_SQL)
    if settings_row is None:  # pragma: no cover - the statement always answers one row
        raise RuntimeError("doctor's engine-settings read returned no row")
    tables, chunk_stats_error = await _read_hot_tables(
        conn, schema=schema, storage_mode=storage_mode
    )
    horizon = await conn.fetchrow(_MVCC_HORIZON_SQL)
    if horizon is None:  # pragma: no cover - the statement always answers one row
        raise RuntimeError("doctor's mvcc-horizon read returned no row")
    jit = settings_row["jit"]
    io_method = settings_row["io_method"]
    oldest_xmin_age = horizon["oldest_xmin_age"]
    return PgEngineSnapshot(
        role=str(settings_row["role"]),
        schema=schema,
        server_version_num=capabilities.server_version_num,
        version_text=capabilities.version_text,
        on_conflict_do_select=capabilities.supports_on_conflict_do_select,
        tables=tables,
        chunk_stats_error=chunk_stats_error,
        autovacuum_freeze_max_age=int(settings_row["autovacuum_freeze_max_age"]),
        other_sessions=int(horizon["other_sessions"]),
        oldest_xmin_age=None if oldest_xmin_age is None else int(oldest_xmin_age),
        datfrozenxid_age=int(horizon["datfrozenxid_age"]),
        stats_visible=bool(horizon["stats_visible"]),
        transaction_timeout_ms=int(settings_row["transaction_timeout_ms"]),
        jit_enabled=bool(jit == "on"),
        io_method=None if io_method is None else str(io_method),
    )


async def _read_hot_tables(
    conn: asyncpg.Connection,
    *,
    schema: str,
    storage_mode: StorageMode,
) -> tuple[tuple[RelationHealth, ...], str | None]:
    """The hot tables' statistics, hypertable-aware.

    On a storage mode with the extension present the hypertable aggregate
    replaces the parent relation's own row for whichever of the two tables
    is a hypertable; on vanilla there is no extension catalog to ask, which
    is also why the aggregate statement never runs there (it would raise on
    the missing ``timescaledb_information`` schema, and there is nothing to
    ask it about).

    The second element is why the aggregate could not be read when it could
    not, or ``None``. A failed aggregate keeps the parent relations' rows and
    reports the cause there: the numbers are then each parent's own, which
    stay at zero for a hypertable, and the engine states that rather than
    letting the zeros read as an idle table.
    """
    require_schema(schema)
    names = list(_HOT_TABLES)
    by_name: dict[str, RelationHealth] = {
        str(row["relname"]): RelationHealth(
            relname=str(row["relname"]),
            live_tuples=int(row["live_tuples"]),
            dead_tuples=int(row["dead_tuples"]),
            updates=int(row["updates"]),
            newpage_updates=int(row["newpage_updates"]),
            autovacuum_ms=float(row["autovacuum_ms"]),
            hypertable=False,
        )
        for row in await conn.fetch(_HOT_TABLE_STATS_SQL, schema, names)
    }
    chunk_stats_error: str | None = None
    if storage_mode is not StorageMode.VANILLA:
        try:
            chunks = await conn.fetch(_HYPERTABLE_STATS_SQL, schema, names)
        except (
            asyncpg.InsufficientPrivilegeError,
            asyncpg.InvalidSchemaNameError,
            asyncpg.UndefinedTableError,
        ) as exc:
            # Two mid-incident shapes the mode cannot distinguish: the
            # extension catalog was dropped under it, or this role cannot read
            # it (a documented non-superuser reality, see
            # taskq.backend._retention_floor's probe). Neither may take the
            # whole report down, and the parent relations' zeros must not pass
            # as health, so the cause travels to the report with the numbers.
            logger.warning(
                "doctor-hypertable-stats-skipped",
                schema=schema,
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
            chunks = []
            headline = str(exc).splitlines()[0] if str(exc) else "no server message"
            chunk_stats_error = f"{type(exc).__name__}: {headline}"
        for row in chunks:
            by_name[str(row["relname"])] = RelationHealth(
                relname=str(row["relname"]),
                live_tuples=int(row["live_tuples"]),
                dead_tuples=int(row["dead_tuples"]),
                updates=int(row["updates"]),
                newpage_updates=int(row["newpage_updates"]),
                autovacuum_ms=float(row["autovacuum_ms"]),
                hypertable=True,
            )
    return tuple(by_name[name] for name in _HOT_TABLES if name in by_name), chunk_stats_error


async def list_worker_stall_tallies(
    conn: asyncpg.Connection,
    *,
    schema: str,
    worker_liveness_seconds: float,
) -> list[tuple[str, Mapping[str, object]]]:
    """Read attributed-stall tallies only from workers inside the live window.

    The heartbeat merges the tally (``loop_stalls``: actor -> kind ->
    count) into the metadata the worker registered with; a worker that
    has attributed nothing carries no key and contributes nothing here.
    ``last_seen_at`` uses the same configured liveness window as the other
    doctor worker reads, so a row left behind after a crash cannot appear as
    a current stall finding.
    Malformed metadata (a non-dict tally, or non-dict kind counts) is
    skipped rather than raised: a hand-edited or stale row must not stop
    the whole report. Read-only, like every doctor read.
    """
    require_schema(schema)
    query = (
        f'SELECT id, metadata FROM "{schema}".workers '  # noqa: S608  # Why: schema is identifier-validated above and double-quoted; no user values are interpolated.
        "WHERE last_seen_at > statement_timestamp() - make_interval(secs => $1)"
    )
    rows = await conn.fetch(query, worker_liveness_seconds)
    tallies: list[tuple[str, Mapping[str, object]]] = []
    for row in rows:
        metadata: object = row["metadata"]
        if isinstance(metadata, str):
            # A plain asyncpg.connect returns jsonb as text: the doctor's
            # reporting connection registers no codec, so the heartbeat's
            # tally arrives as a JSON string here (measured: the dict
            # check alone silently dropped every live tally).
            try:
                # orjson raises JSONDecodeError, a ValueError subclass, so
                # the except below catches it unchanged. via _json per the
                # library's orjson-only doctrine (taskq/_json.py).
                metadata = json_loads(metadata)
            except ValueError:
                logger.warning(
                    "doctor-worker-metadata-unreadable",
                    schema=schema,
                    worker_id=str(row["id"]),
                    reason="invalid-json",
                )
                continue
        if not isinstance(metadata, dict):
            logger.warning(
                "doctor-worker-metadata-unreadable",
                schema=schema,
                worker_id=str(row["id"]),
                reason="non-dict",
            )
            continue
        metadata_map: dict[str, object] = cast("dict[str, object]", metadata)
        tally = metadata_map.get("loop_stalls")
        if isinstance(tally, dict) and tally:
            tallies.append((str(row["id"]), cast("dict[str, object]", tally)))
    return tallies

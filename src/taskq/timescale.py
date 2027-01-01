"""Optional TimescaleDB hypertable support for retention and metrics.

Opt-in via ``TASKQ_TIMESCALEDB_HYPERTABLES=true``. When the flag is false
(the default) this module's setup path is a pure no-op gate: it issues
ZERO statements against the server and the library behaves exactly as it
does on vanilla Postgres, which remains fully supported.

Why a setup-time DDL path and not a migration
---------------------------------------------

The migration ledger (``taskq.migrate``) is checksummed and each file
applies exactly once per schema. A hypertable conversion cannot live
there:

* Opt-in happens at an arbitrary point in a database's life. A migration
  that already applied never re-runs, so an operator who flips the flag
  on a schema migrated without it could never convert the tables.
* The ledger's checksum is fail-closed: the same file must apply
  identically on vanilla Postgres and TimescaleDB. A file whose body
  silently no-ops on vanilla servers would hide exactly the
  misconfiguration this feature refuses to hide.

So the conversion is idempotent DDL run by :func:`enable_hypertables`
from the ``taskq migrate up`` deploy step (inside the migration advisory
lock, after pending migrations apply). It re-runs on every deploy and
converges the schema to the flag's current value.

What converts, and what the SQL guarantees
------------------------------------------

Three tables, each partitioned on its own time column:

* ``job_events`` on ``occurred_at``: the metrics/audit log, the highest
  write volume and the table chunk pruning helps most. Its primary key
  becomes ``UNIQUE (id, occurred_at)`` (a hypertable requires the
  partition column in every unique constraint; nothing references
  ``job_events.id``). The foreign key to ``jobs(id) ON DELETE CASCADE``
  is kept: foreign keys FROM a hypertable to a regular table are
  supported.
* ``jobs_archive`` on ``finished_at``: its primary key on ``id`` alone
  cannot survive (same hypertable rule), so it becomes
  ``UNIQUE (id, finished_at)``. The re-archive guarantee the old primary
  key enforced by accident of uniqueness ("a job id is archived at most
  once") is enforced instead by an explicit ``not EXISTS`` guard in the
  archive write itself (:mod:`taskq.worker._leader_shared`), which is
  what keeps the prune's ghost semantics identical in both modes.
* ``job_attempts_archive`` on ``started_at``, primary key widened to
  ``UNIQUE (job_id, attempt, started_at)`` for the same reason.

The one structural loss, stated loudly: ``job_attempts_archive``'s
foreign key to ``jobs_archive(id) ON DELETE CASCADE`` must drop, because
no table (regular or hypertable) may reference a hypertable. The expiry
sweep therefore deletes each expired parent's attempts explicitly and
runs a bounded orphan-attempt cleanup. On TSL, both tables also convert
with retention policies derived from the same
``archive_retention_period`` setting, so their aged chunks drop on related
clocks. The policy alignment is by chunk, not by row: an attempt whose
``started_at`` precedes its job's ``finished_at`` can outlive the parent's
chunk by up to one chunk interval.

Retention policies and the sweeps compose
-----------------------------------------

``add_retention_policy`` is registered per table from the existing
settings (``archive_retention_period`` for the two archive tables,
``event_retention_period`` for ``job_events`` when it is not the 0
disable sentinel; a 0 event retention means keep everything, which a
hypertable expresses by having no policy). The row-level sweeps keep
running unchanged: the event TTL sweep and the archive expiry sweep
still delete eligible rows inside young chunks, and the expiry sweep
remains the only mechanism that honors ``expire_at`` exactly (a chunk
drops on the newest ``finished_at`` it contains, so a row can pass its
``expire_at`` while its chunk is still present). The sweep discovers the
archive foreign-key shape from the catalog rather than consulting the
deploy-time hypertables flag.

Columnstore (compression) is adopted for the archive tables only
----------------------------------------------------------------

After each archive conversion the deploy step arms the columnstore: the
segmentby/orderby settings are set per table and a compression policy is
registered at one chunk interval (a chunk compresses once it has stopped
receiving rows). ``jobs_archive`` segments by ``(actor, queue)`` ordered
by ``finished_at DESC`` — the admin archive tab's newest-first read, and
low-cardinality filter columns, never the per-row-unique ``id`` (a
unique segmentby key collapses every compressed batch to one row, the
docs' documented anti-pattern); ``job_attempts_archive`` segments by
``job_id`` ordered by ``started_at DESC``. ``job_events`` deliberately
stays rowstore: measured (``benchmarks/results/timescale-compression.json``
via ``benchmarks/timescale_compression.py``), the events table's writes
dominate and its reads are windowed — there was nothing to gain.

One server prerequisite is probed and WARNED about loudly:
``timescaledb.max_tuples_decompressed_per_dml_transaction`` defaults to
100000, and at that default the archive-expiry sweep hard-errors on
compressed chunks with ``ConfigurationLimitExceededError`` (a single
10k-row expiry batch decompressed 356633 tuples at the default; the exact
run is recorded in ``benchmarks/results/timescale-compression.json``'s
``expiry_drain.default_decompression_limit_probe``, whose ``meta.image``
names the image it ran on). Raise it
(or set 0 = unlimited) server-wide before relying on the columnstore;
the report and the log name the setting when the probe sees the default.

Disabling: the mirror conversion
--------------------------------

:func:`disable_hypertables` is the inverse operation, for an operator
who wants the vanilla schema back (flip the flag off first — the same
mirror gate enable applies). It removes the registered policies, then
per hypertable copies every row into a byte-exact vanilla table and
swaps: the vanilla shape is never re-typed by hand, it is cloned from a
scratch schema the bundled migrations themselves build (applied fresh
into ``{schema}__vanilla`` and moved table-by-table into place after the
hypertable drops), so the restored pkeys, indexes, foreign keys, and
column defaults are the migrations' own output — byte-equal to a schema
that never converted. The behaviors the conversion traded away come back
with the shape: the bare primary keys reject duplicates, the
``job_attempts_archive → jobs_archive`` foreign key cascades again, and
the event id sequence continues past the restored rows and every previously
allocated ID. A caller-owned
transaction must be READ COMMITTED: stable-snapshot transactions cannot
reconcile rows committed during the unlocked copy and are refused before
any writes.

The orphan archive attempts (the disable's pre-flight refusal)
--------------------------------------------------------------

A converted schema has no ``job_attempts_archive → jobs_archive``
foreign key (no table may reference a hypertable). The archive expiry
sweep now deletes every attempt of each expired parent explicitly in the
same bounded batch and runs a bounded orphan-attempt cleanup pass, but an
older release or direct SQL can still leave parentless attempt rows.
Restoring the foreign key over such rows raises ForeignKeyViolationError
*after* the swaps have committed, stranding plain tables without the
constraint on every re-run.

So the disable censuses first and refuses loudly, before removing a
policy or moving a table name. The census spans the live tables AND the
``__hypertable_trash`` / ``__restore`` copies a crashed run can leave
behind, because those copies are part of the population the foreign key
will govern once crash convergence absorbs them; a live-only census
would refuse a recoverable crash state and miss an orphan sitting in a
copy. When the key is missing or ``NOT VALID``, a final live-only census
runs inside the restoration transaction, under a ``SHARE ROW EXCLUSIVE``
lock on both archive tables, so a concurrent archive writer cannot slip a
parentless attempt in between that census and the constraint; the sweep's
own orphan window is closed by running
the disable in a maintenance window (see ``docs/guides/timescaledb.md``).

The NULL finished_at tail (the pre-flight refusal)
--------------------------------------------------

``jobs_archive.finished_at`` is nullable (the archive mirrors ``jobs``,
where the column is NULL until a terminal transition stamps it), so a
legacy archive can hold rows whose ``finished_at`` is NULL — version
skew (an older reclaim sweep terminalised cancelled rows without
stamping; those rows are the un-draining NULL tail of the prune's
cursor walk) or direct SQL carries the shape in. No production write
produces one (every terminal arm stamps ``finished_at``, and the prune's
archive COPY requires it non-NULL in both its candidate and lock-time
predicates), and TimescaleDB cannot convert the table while they exist:
the partition column must be not NULL, and ``create_hypertable`` with
``migrate_data => TRUE`` aborts on them with NotNullViolationError —
mid-conversion, after the primary-key drops and the foreign-key drop
have already committed (the conversion's statements run one per
transaction on the deploy connection's autocommit), stranding a
half-converted schema whose archive has no primary key.

So the enable path runs a pre-flight census before any DDL and refuses
loudly with the row count and both remediations (complete the rows —
``finished_at = archived_at`` — or discard them), leaving the schema
byte-identical. The rows are debris, never converted silently: the
operator decides, and a re-run after the backfill converts cleanly.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Final

import asyncpg
import structlog

from taskq._advisory import (
    ADVISORY_XACT_LOCK_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the one transaction-scoped advisory-acquire statement on the shared hashtextextended key convention; a local copy would drift from the lock machinery that already owns the convention.
)
from taskq._humantime import split_seconds
from taskq.backend._retention_floor import (
    clear_timescaledb_availability_cache,
    retention_policy_floor,
)
from taskq.backend._txn_gucs import deadlock_backoff_seconds
from taskq.connections import role_reaches_pooler
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining it.
    _RESTORE_SUFFIX,  # pyright: ignore[reportPrivateUsage]  # Why: the crashed-swap relation-name contract the census and the maintenance orphan cleanup share; one definition in the shared constants home.
    _TRASH_SUFFIX,  # pyright: ignore[reportPrivateUsage]  # Why: as _RESTORE_SUFFIX.
    ARCHIVE_COPY_WINDOW_LOCK_PURPOSE,
    schema_lock_name,
)
from taskq.migrate import apply_pending

if TYPE_CHECKING:
    from taskq.backend._pg_capabilities import PgCapabilities
    from taskq.settings import WorkerSettings

__all__ = [
    "STORAGE_MODE_SUMMARY",
    "HypertableReport",
    "StorageMode",
    "TimescaleCapability",
    "TimescaleDBUnavailableError",
    "clear_timescaledb_availability_cache",
    "detect_storage_mode",
    "disable_hypertables",
    "enable_hypertables",
    "probe_registered_policy_jobs",
    "probe_timescale_capability",
    "retention_policy_floor",
]

logger = structlog.get_logger("taskq.timescale")

#: The extension's name, checked against ``pg_available_extensions`` /
#: ``pg_extension`` / ``shared_preload_libraries``.
_TIMESCALE_EXTENSION_NAME = "timescaledb"

# Chunk sizing: retention / 4, clamped. A retention window should span a
# handful of chunks (chunk drops replace the row-level sweeps' long-window
# DELETEs, so chunks must be small enough that a drop is bounded work) but
# not so small that chunk catalog overhead dominates. /4 keeps 4-13 chunks
# alive at any instant for windows inside the clamp; the clamp bounds both
# ends (a 1-hour retention still gets a 1-day chunk, a 1-year retention
# does not get thousands of 6-hour chunks).
_MIN_CHUNK_INTERVAL = timedelta(days=1)
_MAX_CHUNK_INTERVAL = timedelta(days=30)

# The decompression budget the extension ships as its default. At this
# budget the archive-expiry sweep's first batch on compressed chunks
# hard-errors (one 10k-row expiry batch decompressed 356633 tuples ->
# ConfigurationLimitExceededError at the 100000 default; the recorded run is
# ``benchmarks/results/timescale-compression.json``'s
# ``expiry_drain.default_decompression_limit_probe``), so a deployment
# adopting the columnstore must raise the GUC — the probe below turns the
# default into a loud warning, never a silent trap.
_DECOMPRESSION_GUC = "timescaledb.max_tuples_decompressed_per_dml_transaction"
_DEFAULT_DECOMPRESSION_BUDGET = 100_000

# Columnstore adoption per archive table, measured by
# benchmarks/timescale_compression.py (6.18x storage reduction on the
# 400k-row archive corpus). segmentby is deliberately never the
# per-row-unique id: a unique segmentby key makes every compressed batch
# one row and collapses the ratio (the docs' documented anti-pattern).
# orderby serves each table's real newest-first read.
_COMPRESSION_SETTINGS: dict[str, tuple[str, str]] = {
    "jobs_archive": ("actor, queue", "finished_at DESC"),
    "job_attempts_archive": ("job_id", "started_at DESC"),
}


class StorageMode(StrEnum):
    """The three first-class storage modes a connected server can present.

    Detected — never guessed from settings — by :func:`detect_storage_mode`;
    ``taskq doctor`` reports the detected mode as its first finding family,
    and the mode x capability matrix in ``docs/guides/timescaledb.md`` is
    the prose form of this enum plus the branches :func:`enable_hypertables`
    takes on it.

    * ``vanilla``: no ``timescaledb`` extension installed. Plain tables;
      retention is TaskQ's row-level sweeps alone. The default mode, and
      fully supported.
    * ``timescale-tsl``: the extension installed and the server's
      ``timescaledb.license`` grants the Timescale-license features. The
      full mode: hypertables, the archive tables' columnstore, and the
      policy-driven chunk-drop retention.
    * ``timescale-apache``: the extension installed but the license GUC is
      ``apache`` (either an Apache-2-edition build, or a TSL-capable build
      configured down to Apache features). Hypertables convert, but both
      the chunk-drop policies and the columnstore are Timescale-license
      features and are refused by the server — measured on the pinned
      ``timescale/timescaledb:2.32.1-pg18`` image: ``add_retention_policy``,
      ``add_columnstore_policy`` and the columnstore ``ALTER TABLE ... SET``
      options all raise under this license. Retention stays with the
      row-level sweeps; :func:`enable_hypertables` skips the policy arms and
      says so loudly.
    """

    VANILLA = "vanilla"
    TIMESCALE_APACHE = "timescale-apache"
    TIMESCALE_TSL = "timescale-tsl"


STORAGE_MODE_SUMMARY: dict[StorageMode, str] = {
    StorageMode.TIMESCALE_TSL: (
        "hypertables + columnstore on the archive tables + policy-driven "
        "chunk-drop retention; the row-level sweeps still expire inside young "
        "chunks and remain the only expire_at-exact mechanism"
    ),
    StorageMode.TIMESCALE_APACHE: (
        "hypertables, rowstore - the chunk-drop policies AND the columnstore "
        "are Timescale-license features this server's license disables, so "
        "retention is the row-level sweeps (bounded batch deletes)"
    ),
    StorageMode.VANILLA: (
        "plain tables - no hypertables, no columnstore; retention is the "
        "row-level sweeps (bounded batch deletes)"
    ),
}
"""One-line capability consequence per storage mode.

``taskq doctor`` renders the same text as its first finding family, and the
support matrix in the TimescaleDB guide is derived from it, so the doctor
line, the docs, and the implemented capability change together.
"""


class TimescaleDBUnavailableError(Exception):
    """A TimescaleDB conversion cannot complete safely.

    Never a silent degrade: the enable or disable path refuses loudly and
    ``reason`` carries the operator-facing cause and remediation. The refusal
    covers an unavailable or unloadable extension, archive rows that cannot
    move into a hypertable, and parentless archive attempts that prevent the
    vanilla foreign key from being validated.

    Unset ``TASKQ_TIMESCALEDB_HYPERTABLES`` (or leave it false) to run without
    enabling hypertables. Disabling requires the flag to be false first.
    """

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True, slots=True)
class TimescaleCapability:
    """What the connected server offers, probed at setup."""

    available: bool
    """``timescaledb`` appears in ``pg_available_extensions``."""

    installed: bool
    """``timescaledb`` appears in ``pg_extension``."""

    preloaded: bool
    """``timescaledb`` appears in ``shared_preload_libraries``."""

    license: str | None = None
    """The server's ``timescaledb.license`` setting, read with
    ``current_setting(..., missing_ok)``: ``'timescale'`` (the TSL build's
    default; older builds spell it ``'tsl'``), ``'apache'`` (the Apache-2
    feature set — the build itself, or a TSL build configured down), or
    ``None`` when the server defines no such GUC at all (vanilla Postgres,
    or a build old enough to predate the GUC — :func:`detect_storage_mode`
    falls back to a compression-machinery probe for that corner)."""


@dataclass(frozen=True, slots=True)
class HypertableReport:
    """What one :func:`enable_hypertables` run did, for logs and tests.

    :meth:`disable_hypertables` returns the same dataclass with the
    mirrored reading documented on it.
    """

    converted: tuple[str, ...] = ()
    """Table names converted to hypertables by this run (already-hypertable
    tables are skipped, so this is empty on a re-run)."""

    retention_policies: tuple[str, ...] = ()
    """``table:interval`` strings for every retention policy this run
    registered (or re-registered after a setting change)."""

    compression_policies: tuple[str, ...] = ()
    """``table:interval`` strings for every compression policy this run
    registered (or re-registered; ``compress_after`` is the interval).
    The two archive tables only — ``job_events`` stays rowstore."""

    decompression_guc_warning: str | None = None
    """Loud warning text when the server's
    ``timescaledb.max_tuples_decompressed_per_dml_transaction`` is at or
    under its 100000 default: the archive-expiry sweep hard-errors on
    compressed chunks at that budget (measured
    ``ConfigurationLimitExceededError``). None when the budget is raised
    (or unlimited), the probe could not read it — or the mode is not
    ``timescale-tsl`` (no columnstore was adopted, nothing to warn)."""

    mode: StorageMode | None = None
    """The detected storage mode this run converged to, or None when the
    run was a flag-gate no-op (nothing was probed). The doctor surfaces
    the same classification."""

    policies_skipped: str | None = None
    """Loud reason text when NO policies were registered despite the flag
    being on: the ``timescale-apache`` mode refuses both the retention
    policies and the columnstore under its license, so the hypertables
    convert bare and retention stays with the row-level sweeps. None in
    the ``timescale-tsl`` mode (everything registered) and on every
    no-op run."""

    archive_foreign_key_restored: bool = False
    """True when :func:`disable_hypertables` added or validated the vanilla
    ``job_attempts_archive -> jobs_archive`` foreign key during this run.
    False on :func:`enable_hypertables` runs and on disable re-runs where
    the validated foreign key was already in place."""


async def probe_timescale_capability(conn: asyncpg.Connection) -> TimescaleCapability:
    """Probe the connected server for TimescaleDB support.

    Three independent facts: offered by the server, created in this
    database, and loaded into ``shared_preload_libraries`` (TimescaleDB
    needs the preload; without it ``create_hypertable`` fails at call time
    with a message that names nothing an operator can act on, so the probe
    reports it instead).
    """
    available = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = $1)",
        _TIMESCALE_EXTENSION_NAME,
    )
    installed = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = $1)",
        _TIMESCALE_EXTENSION_NAME,
    )
    try:
        preload = await conn.fetchval("SELECT current_setting('shared_preload_libraries', true)")
    except asyncpg.InsufficientPrivilegeError:
        # Measured on PG 18: examining this GUC is
        # restricted to the pg_read_all_settings role - a restricted
        # role's read raises, missing_ok or not, because the setting
        # EXISTS. The preload fact is then unknown, and the guard it
        # feeds is advisory: it exists to convert create_hypertable's
        # confusing error into a named one, and the DDL's own error is
        # the loud backstop when the preload really is missing. Reading
        # the unknown as "loaded" keeps the doctor's mode detection (the
        # mode needs only installed + license - both public reads,
        # measured) working for unprivileged operators, and never blocks
        # a deployment on a privilege gap the DDL would name anyway.
        preload = _TIMESCALE_EXTENSION_NAME
    preloaded = preload is not None and _TIMESCALE_EXTENSION_NAME in preload.split(",")
    license_value = await conn.fetchval("SELECT current_setting('timescaledb.license', true)")
    return TimescaleCapability(
        available=bool(available),
        installed=bool(installed),
        preloaded=preloaded,
        license=license_value,
    )


async def detect_storage_mode(conn: asyncpg.Connection) -> StorageMode:
    """Classify the connected server into one of the three first-class
    storage modes (:class:`StorageMode`).

    The detection the doctor's first finding family and the docs' support
    matrix both cite, in order:

    1. The extension is not installed in this database — ``vanilla``.
       (Availability is deliberately not consulted: a server that offers
       the extension but has not created it IS a vanilla server to every
       runtime path.)
    2. ``timescaledb.license`` = ``'apache'`` — ``timescale-apache``. This
       is the authoritative signal: the GUC is the extension's own
       statement of which feature set is in force, and it covers both
       Apache-edition builds and TSL-capable builds configured down to
       Apache features (``ALTER SYSTEM SET timescaledb.license =
       'apache'``; the GUC cannot be changed inside a running session).
    3. ``timescaledb.license`` = ``'timescale'`` (older builds spell it
       ``'tsl'``) — ``timescale-tsl``.
    4. The GUC is absent entirely (a build old enough to predate it):
       fall back to the compression machinery's presence
       (``to_regproc('compress_chunk')`` — defined by TSL-capable builds,
       absent from Apache-edition ones), which is the only capability the
       mode classification exists to distinguish at those ages.
    """
    capability = await probe_timescale_capability(conn)
    return await _classify_storage_mode(conn, capability)


async def _classify_storage_mode(
    conn: asyncpg.Connection, capability: TimescaleCapability
) -> StorageMode:
    """The classification steps of :func:`detect_storage_mode`, shared with
    :func:`enable_hypertables` (which has already probed the capability and
    must not probe twice)."""
    if not capability.installed:
        return StorageMode.VANILLA
    if capability.license == "apache":
        return StorageMode.TIMESCALE_APACHE
    if capability.license in ("timescale", "tsl"):
        return StorageMode.TIMESCALE_TSL
    compress = await conn.fetchval("SELECT to_regproc('compress_chunk')")
    return StorageMode.TIMESCALE_TSL if compress is not None else StorageMode.TIMESCALE_APACHE


async def _read_registered_policy_jobs(conn: asyncpg.Connection, schema: str) -> tuple[str, ...]:
    """Read the conversion-era policy jobs, preserving any catalog error.

    ``taskq doctor`` uses this strict arm so a permission or missing-catalog
    failure becomes an explicit visibility caveat rather than a healthy empty
    answer. The public fail-open wrapper below retains its existing contract
    for other callers.
    """
    rows = await conn.fetch(
        """
        SELECT proc_name, hypertable_name FROM timescaledb_information.jobs
        WHERE hypertable_schema = $1
          AND proc_name IN ('policy_retention', 'policy_compression', 'policy_columnstore')
        """,
        schema,
    )
    return tuple(sorted(f"{r['proc_name']}:{r['hypertable_name']}" for r in rows))


async def probe_registered_policy_jobs(conn: asyncpg.Connection, schema: str) -> tuple[str, ...]:
    """The ``"proc:table"`` strings of registered policy jobs, fail-open to ``()``.

    On a server whose ``timescaledb.license`` was downgraded to apache after
    an earlier timescale-license deployment, the conversion-era policies are
    still registered and fail on every background run, while the row-level
    sweeps defer the aged end to them. The healthy apache mode registers
    nothing. This compatibility wrapper maps a probe or permission failure to
    an empty tuple; doctor instead uses ``_read_registered_policy_jobs`` and
    reports the error explicitly, because an unreadable catalog is not proof
    that no downgrade debris exists.
    """
    try:
        return await _read_registered_policy_jobs(conn, schema)
    except Exception as exc:  # Why: preserve this public probe's fail-open contract; doctor uses the strict read above so its report cannot confuse an error with a healthy empty answer.
        logger.debug("registered-policy-jobs-probe-failed", schema=schema, error=repr(exc))
        return ()


def _chunk_interval(retention: timedelta) -> timedelta:
    """Retention / 4, clamped to :data:`_MIN_CHUNK_INTERVAL` /
    :data:`_MAX_CHUNK_INTERVAL` (see the sizing rationale above)."""
    quarter = retention / 4
    if quarter < _MIN_CHUNK_INTERVAL:
        return _MIN_CHUNK_INTERVAL
    if quarter > _MAX_CHUNK_INTERVAL:
        return _MAX_CHUNK_INTERVAL
    return quarter


def _add_unique_constraint_sql(schema: str, table: str, name: str, columns: str) -> str:
    """Idempotent ``ADD CONSTRAINT ... UNIQUE``: no transaction wrapper, so
    every statement of the conversion is independently re-runnable, and
    Postgres has no ``ADD CONSTRAINT IF not EXISTS``."""
    return (
        # Why: schema is _IDENT_RE-validated in enable_hypertables; the table,
        # constraint and column names are module-owned constants, never input.
        f"DO $$ BEGIN "  # noqa: S608
        f"IF NOT EXISTS (SELECT 1 FROM pg_constraint c "
        f"JOIN pg_class t ON t.oid = c.conrelid "
        f"JOIN pg_namespace n ON n.oid = t.relnamespace "
        f"WHERE c.conname = '{name}' AND n.nspname = '{schema}' AND t.relname = '{table}') "
        f'THEN ALTER TABLE "{schema}"."{table}" ADD CONSTRAINT {name} UNIQUE ({columns}); '
        f"END IF; END $$"
    )


async def enable_hypertables(
    conn: asyncpg.Connection,
    *,
    schema: str,
    settings: WorkerSettings,
) -> HypertableReport:
    """Convert the retention tables to hypertables when the flag is on.

    Called from the ``taskq migrate up`` deploy step (inside the migration
    advisory lock) after pending migrations apply. With
    ``TASKQ_TIMESCALEDB_HYPERTABLES`` false this returns immediately having
    issued ZERO statements: vanilla deployments see no probe, no DDL, no
    extension query, nothing.

    With the flag true the path is loud in both directions: it refuses
    with :class:`TimescaleDBUnavailableError` on a server that cannot
    support the feature, and it converges the schema to the current
    settings when it can (idempotent DDL, re-run on every deploy: chunk
    intervals re-asserted from the current retention settings, retention
    policies re-registered, already-hypertable tables skipped). A
    re-asserted interval shapes future chunks only: existing chunks keep
    the interval they were created with.

    One data-state refusal runs before any DDL (see
    :func:`_refuse_null_archive_tail`): an archive holding rows whose
    ``finished_at`` is NULL — legacy debris no production write produces —
    is refused loudly with the row count and the remediation, because
    ``create_hypertable(migrate_data => TRUE)`` would otherwise abort on
    it mid-conversion and strand a half-converted schema (the constraint
    surgery before it commits statement-by-statement on the deploy
    connection's autocommit). The refusal leaves the schema untouched.

    The two archive tables also adopt the columnstore: per-table
    segmentby/orderby settings plus a compression policy registered at
    one chunk interval (a chunk compresses once it has stopped receiving
    rows). ``job_events`` stays rowstore — measured, nothing to gain.
    A compression policy is remove-then-add registered like its
    retention sibling, so a settings change takes effect on the next
    deploy; a segmentby/orderby CHANGE with compressed chunks already on
    disk is ACCEPTED by the server with a NOTICE (the new shape applies to
    future compressions, the already-compressed chunks keep their old
    segmentation until decompressed and recompressed by hand), matching
    :func:`_register_compression_policies`. Because compression puts chunks in the
    expiry sweep's DML path, this function probes
    ``timescaledb.max_tuples_decompressed_per_dml_transaction`` and —
    when it is at or under its 100000 default — logs a loud WARNING and
    returns it in the report's ``decompression_guc_warning``: at that
    budget the archive-expiry sweep hard-errors on compressed chunks
    (measured ``ConfigurationLimitExceededError``). Raise the GUC (or
    set 0 = unlimited) server-wide before relying on the columnstore.

    ``settings`` is the :class:`~taskq.settings.WorkerSettings` model
    because the retention intervals the policies derive from
    (``archive_retention_period``, ``event_retention_period``) are
    worker-scoped fields; ``taskq migrate up`` loads the worker model for
    this step so the deploy env and the workers' env cannot disagree.

    :param schema: the TaskQ schema (validated like every identifier).
    :param settings: retention settings are read off this model; the
        ``timescaledb_hypertables`` flag must already be true (callers
        gate on it, and this function asserts it).
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    if not settings.timescaledb_hypertables:
        # The flag gate is the zero-sql contract: a vanilla deployment
        # never reaches the probe below.
        return HypertableReport(converted=(), retention_policies=())

    capability = await probe_timescale_capability(conn)
    if not capability.installed:
        if not capability.available:
            raise TimescaleDBUnavailableError(
                "TASKQ_TIMESCALEDB_HYPERTABLES=true requires the TimescaleDB "
                "extension, but this server does not offer it: there is no "
                "'timescaledb' row in pg_available_extensions. On Azure Database "
                "for PostgreSQL Flexible Server, allow the extension (add "
                "'timescaledb' to the azure.extensions server parameter) and "
                "create it with an administrative role before opting in. To run "
                "this server as-is, unset TASKQ_TIMESCALEDB_HYPERTABLES: vanilla "
                "Postgres is fully supported and this flag off is the default."
            )
        try:
            await conn.execute(f"CREATE EXTENSION IF NOT EXISTS {_TIMESCALE_EXTENSION_NAME}")
        except asyncpg.InsufficientPrivilegeError as exc:
            raise TimescaleDBUnavailableError(
                "TASKQ_TIMESCALEDB_HYPERTABLES=true requires the TimescaleDB "
                "extension: the server offers it (pg_available_extensions) but "
                "the connecting role lacks the privilege to create it. Create "
                "the extension once with an administrative role "
                f"('CREATE EXTENSION {_TIMESCALE_EXTENSION_NAME};') and re-run "
                "`taskq migrate up`. To run this server as-is, unset "
                "TASKQ_TIMESCALEDB_HYPERTABLES."
            ) from exc
        capability = await probe_timescale_capability(conn)
        if not capability.installed:
            raise TimescaleDBUnavailableError(
                "TASKQ_TIMESCALEDB_HYPERTABLES=true: CREATE EXTENSION did not "
                "error but 'timescaledb' is still absent from pg_extension; "
                "refusing to guess what happened. Check the server logs."
            )
    if not capability.preloaded:
        raise TimescaleDBUnavailableError(
            "TASKQ_TIMESCALEDB_HYPERTABLES=true: the timescaledb extension is "
            "installed but TimescaleDB is not in shared_preload_libraries, so "
            "hypertable DDL cannot run. Set shared_preload_libraries to include "
            "'timescaledb' in the server parameters (on Azure Database for "
            "PostgreSQL Flexible Server this is set when the extension is "
            "enabled; a restart applies it). To run this server as-is, unset "
            "TASKQ_TIMESCALEDB_HYPERTABLES."
        )

    # The extension is confirmed present and usable on this server: any
    # connection in this process that cached the floor probe's negative
    # (a vanilla answer from before the install) must re-ask, or its
    # sweeps would run full-range over rows the policies armed below
    # own.
    clear_timescaledb_availability_cache()

    await _refuse_null_archive_tail(conn, schema)

    converted: list[str] = []
    await _convert_job_events(conn, schema, settings, converted)
    await _convert_archive_tables(conn, schema, settings, converted)

    # The mode decides the policy arms, not the other way round. The
    # full tsl mode adopts the chunk-drop retention and the columnstore;
    # the apache mode cannot adopt either (the server refuses every
    # policy/compression API under its license — measured on the pinned
    # `timescale/timescaledb:2.32.1-pg18` image),
    # so its hypertables convert bare and retention stays with the
    # row-level sweeps. Skipped, not failed: the conversion itself is
    # Apache-licensed and succeeds, and the skip is a documented mode
    # consequence (the report carries the reason; the doctor line and
    # the docs matrix state it).
    mode = await _classify_storage_mode(conn, capability)
    policies_skipped: str | None = None
    if mode is StorageMode.TIMESCALE_TSL:
        policies = await _register_retention_policies(conn, schema, settings)
        compression = await _register_compression_policies(conn, schema, settings)
        guc_warning = await _probe_decompression_budget(conn)
    else:
        policies, compression, guc_warning = (), (), None
        policies_skipped = (
            f"this server's timescaledb.license is {capability.license!r}: the "
            "chunk-drop retention policies and the columnstore are "
            "Timescale-license features the server refuses under it, so NONE "
            "were registered - retention stays with the row-level sweeps "
            "(bounded batch deletes), and expire_at stays exact everywhere"
        )
    report = HypertableReport(
        converted=tuple(converted),
        retention_policies=policies,
        compression_policies=compression,
        decompression_guc_warning=guc_warning,
        mode=mode,
        policies_skipped=policies_skipped,
    )
    if converted:
        logger.info(
            "hypertables-enabled",
            schema=schema,
            converted=list(converted),
            mode=mode.value,
            retention_policies=list(policies),
            compression_policies=list(compression),
        )
    if policies_skipped is not None:
        logger.warning(
            "hypertable-policy-registration-skipped",
            schema=schema,
            mode=mode.value,
            reason=policies_skipped,
        )
    if guc_warning is not None:
        logger.warning("hypertable-decompression-budget-at-default", schema=schema)
    return report


async def _to_hypertable(
    conn: asyncpg.Connection,
    schema: str,
    table: str,
    partition_column: str,
    chunk_interval: timedelta,
) -> bool:
    """Convert one table if it is not already a hypertable.

    Returns True when this call did the conversion. The table's existing
    indexes (including partial and GIN) carry over as chunk indexes; the
    caller must already have replaced any unique constraint that omits the
    partition column.
    """
    is_hypertable = await conn.fetchval(
        """
        SELECT EXISTS (
            SELECT 1 FROM _timescaledb_catalog.hypertable
            WHERE schema_name = $1 AND table_name = $2
        )
        """,
        schema,
        table,
    )
    if is_hypertable:
        # Convergence, not a rewrite: this re-asserts the interval from the
        # current settings and returns. The interval shapes future chunks
        # only - existing chunks keep the interval they were created with.
        await _run_ddl_with_deadlock_retry(
            conn,
            operation="set_chunk_time_interval",
            schema=schema,
            table=table,
            body=lambda: conn.execute(
                "SELECT set_chunk_time_interval($1::regclass, $2::interval)",
                f'"{schema}"."{table}"',
                chunk_interval,
            ),
        )
        return False
    await _run_ddl_with_deadlock_retry(
        conn,
        operation="create_hypertable",
        schema=schema,
        table=table,
        body=lambda: conn.execute(
            "SELECT create_hypertable($1::regclass, $2::text, "
            "chunk_time_interval => $3::interval, if_not_exists => TRUE, "
            "migrate_data => TRUE)",
            f'"{schema}"."{table}"',
            partition_column,
            chunk_interval,
        ),
    )
    return True


async def _refuse_null_archive_tail(conn: asyncpg.Connection, schema: str) -> None:
    """The pre-flight census: refuse the conversion before any DDL when
    ``jobs_archive`` holds rows whose ``finished_at`` is NULL.

    Why this census exists (the NULL tail): ``jobs_archive.finished_at``
    is nullable — the archive mirrors every ``jobs`` column, and a job's
    ``finished_at`` is NULL through its whole non-terminal life (dispatch
    stamps ``finished_at = NULL`` on claim). No production write can land
    one in the archive — every terminal transition stamps
    ``finished_at = clock_timestamp()`` (all ten terminal arms in
    :mod:`taskq.backend._sql_templates`), and the prune's archive COPY
    could not pick a NULL row up anyway: both the candidate window
    (``_ARCHIVE_CANDIDATE_SQL``) and the lock-time re-read in
    ``_ARCHIVE_CTE_SQL`` require ``finished_at < statement_timestamp() -
    retention``, and ``NULL < x`` is NULL. But version skew can: an older
    reclaim sweep's pre-reorder shape terminalised budget-carrying
    cancelled rows without stamping (the shape named in the
    ``finished_at`` CASE comment in ``backend/_sweeps.py``), those rows
    are the un-draining NULL tail of the prune's cursor walk (invisible
    to the age predicate forever), and any hand-run backfill that moves
    them into the archive by hand carries the NULLs along. The archive's
    own data model (nullable column, no status/finished_at CHECK) admits
    exactly that shape.

    Verdict: debris, not legitimate data — nothing reads them (the admin
    history seam's ``__NULL__`` sentinel range exists for the LIVE walk,
    and is dead on arrival on a converted schema), and "converting" them
    would mean inventing a finish timestamp, a silent data-semantics
    rewrite. The house doctrine is a loud refusal: the operator decides
    whether to complete or discard the rows, and the message names the
    count and both remediations. The census runs before any statement of
    the conversion (see the stranded-state rationale on the raise below)
    so the refusal leaves the schema byte-identical to what the operator
    arrived with. The other two partition columns need no census: both
    are not NULL in the bundled schema, so the NULL shape is
    structurally impossible there.

    The stranded-state rationale: the conversion's statements run one per
    transaction on the deploy connection's autocommit. Without this
    census, the failure surfaced mid-``create_hypertable`` — after the
    foreign-key drop, both primary-key drops, and both unique-constraint
    adds had committed, and after ``job_events`` had converted whole.
    A NotNullViolationError from ``migrate_data`` therefore stranded a
    half-converted schema: an archive with no primary key (a duplicate-id
    insert succeeds), no attempts FK, and ``job_events`` already a
    hypertable — degraded until an operator diagnosed it, while every
    re-run failed at the same spot. Refusing first is what makes the
    failure atomic.
    """
    if not await _table_exists(conn, schema, "jobs_archive"):
        return
    if await _is_hypertable(conn, schema, "jobs_archive"):
        # Already converted: the partition column is not NULL now, so the
        # NULL shape cannot exist and the count query would only scan the
        # archive on every converging re-run. Skip it.
        return
    null_count = int(
        await conn.fetchval(
            # Why noqa S608: schema is _IDENT_RE-validated in enable_hypertables;
            # the table and column names are module-owned constants, never input.
            f'SELECT count(*) FROM "{schema}".jobs_archive WHERE finished_at IS NULL'  # noqa: S608
        )
    )
    if not null_count:
        return
    raise TimescaleDBUnavailableError(
        # Why noqa S608: the schema inside the remediation SQL is
        # _IDENT_RE-validated in enable_hypertables; the table and column
        # names are module-owned constants, never input.
        f"TASKQ_TIMESCALEDB_HYPERTABLES=true: the conversion refuses to run — "  # noqa: S608
        f'"{schema}".jobs_archive holds {null_count} row(s) whose finished_at is '
        "NULL, and TimescaleDB requires the partition column to be NOT NULL: "
        "create_hypertable would abort on them mid-conversion and strand the "
        "schema half-converted (the primary keys and the attempts foreign key "
        "drop in statements that have already committed by then). No archive "
        "write can produce such a row — every terminal transition stamps "
        "finished_at and the prune's archive COPY requires it non-NULL — so "
        "these are legacy debris (an older version's writers, or direct SQL). "
        "Complete or discard them explicitly, then re-run `taskq migrate up`:  "
        f'UPDATE "{schema}".jobs_archive SET finished_at = archived_at WHERE '
        "finished_at IS NULL;  -- complete: stamp the archive time  |  "
        f'DELETE FROM "{schema}".jobs_archive WHERE finished_at IS NULL;  -- discard'
    )


async def _convert_job_events(
    conn: asyncpg.Connection,
    schema: str,
    settings: WorkerSettings,
    converted: list[str],
) -> None:
    """``job_events`` on ``occurred_at``: PK widened to include the
    partition column, the ``jobs`` FK kept (hypertable-to-regular-table
    foreign keys are supported).

    Lock windows to size a deploy by: the pkey drop takes ACCESS
    EXCLUSIVE (catalog-only, fast), and the unique add below takes ACCESS
    EXCLUSIVE and full-scans the table to validate the uniqueness before
    ``create_hypertable`` runs. On a populated table that scan is part of
    the deploy window, not a footnote to it.
    """
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_job_events_drop_primary_key",
        schema=schema,
        table="job_events",
        statement=f'ALTER TABLE "{schema}".job_events DROP CONSTRAINT IF EXISTS job_events_pkey',
    )
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_job_events_add_unique",
        schema=schema,
        table="job_events",
        statement=_add_unique_constraint_sql(
            schema, "job_events", "job_events_id_occurred_at_uniq", "id, occurred_at"
        ),
    )
    did = await _to_hypertable(
        conn,
        schema,
        "job_events",
        "occurred_at",
        _chunk_interval(settings.event_retention_period),
    )
    if did:
        converted.append("job_events")


async def _convert_archive_tables(
    conn: asyncpg.Connection,
    schema: str,
    settings: WorkerSettings,
    converted: list[str],
) -> None:
    """``jobs_archive`` on ``finished_at`` and ``job_attempts_archive`` on
    ``started_at``.

    The FK from ``job_attempts_archive`` to ``jobs_archive(id)`` drops
    first (no table may reference a hypertable). The expiry sweep's explicit
    parent-linked attempt deleter replaces the cascade; TSL chunk retention
    additionally owns the aged end below its policy floor. ``jobs_archive``'s
    PK on ``id`` widens to ``UNIQUE (id, finished_at)``; the re-archive guarantee the
    bare PK enforced is re-implemented as the archive write's explicit
    ``not EXISTS`` guard, so the prune's ghost semantics do not change.

    Lock windows and one honest gap, same shape as
    :func:`_convert_job_events`: the FK drop and the two pkey drops take
    ACCESS EXCLUSIVE (catalog-only), and each unique add takes ACCESS
    EXCLUSIVE and full-scans its table to validate - size a deploy window
    for those scans plus the ``migrate_data`` copy together. The gap: the
    statements run one per transaction on the deploy connection's
    autocommit, and the migration advisory lock serializes migrators only
    (workers never take it), so between a pkey drop and its unique add the
    table carries no unique constraint on its id columns while workers
    keep running. A duplicate insert landing in that window makes every
    subsequent deploy fail on the unique add until the duplicates are
    removed by hand; the deploy wants a maintenance window with no worker
    archiving, or an operator who accepts the two-statement window.
    """
    chunk = _chunk_interval(settings.archive_retention_period)
    if (
        await _foreign_key_validation(
            conn, schema, "job_attempts_archive", _ARCHIVE_ATTEMPTS_FOREIGN_KEY
        )
        is not None
    ):
        await _run_locked_ddl_with_deadlock_retry(
            conn,
            operation="drop_archive_attempts_foreign_key",
            schema=schema,
            table="job_attempts_archive",
            lock_schema=schema,
            lock_table="job_attempts_archive",
            statement=(
                f'ALTER TABLE "{schema}".job_attempts_archive '
                f"DROP CONSTRAINT IF EXISTS {_ARCHIVE_ATTEMPTS_FOREIGN_KEY}"
            ),
        )
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_jobs_archive_drop_primary_key",
        schema=schema,
        table="jobs_archive",
        statement=(
            f'ALTER TABLE "{schema}".jobs_archive DROP CONSTRAINT IF EXISTS jobs_archive_pkey'
        ),
    )
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_jobs_archive_add_unique",
        schema=schema,
        table="jobs_archive",
        statement=_add_unique_constraint_sql(
            schema,
            "jobs_archive",
            "jobs_archive_id_finished_at_uniq",
            "id, finished_at",
        ),
    )
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_job_attempts_archive_drop_primary_key",
        schema=schema,
        table="job_attempts_archive",
        statement=(
            f'ALTER TABLE "{schema}".job_attempts_archive '
            "DROP CONSTRAINT IF EXISTS job_attempts_archive_pkey"
        ),
    )
    await _run_ddl_statement_with_deadlock_retry(
        conn,
        operation="convert_job_attempts_archive_add_unique",
        schema=schema,
        table="job_attempts_archive",
        statement=_add_unique_constraint_sql(
            schema,
            "job_attempts_archive",
            "job_attempts_archive_job_attempt_started_at_uniq",
            "job_id, attempt, started_at",
        ),
    )
    if await _to_hypertable(conn, schema, "jobs_archive", "finished_at", chunk):
        converted.append("jobs_archive")
    if await _to_hypertable(conn, schema, "job_attempts_archive", "started_at", chunk):
        converted.append("job_attempts_archive")


async def _register_retention_policies(
    conn: asyncpg.Connection,
    schema: str,
    settings: WorkerSettings,
) -> tuple[str, ...]:
    """Re-register ``add_retention_policy`` per table from the retention
    settings.

    Remove-then-add (not ``if_not_exists`` alone) so a changed
    ``archive_retention_period`` / ``event_retention_period`` is honored on
    the next deploy instead of leaving the first-registered interval in
    force. ``event_retention_period = timedelta(0)`` is that setting's
    disable sentinel: keep every event, expressed as no policy, so the
    sweep family's zero-means-off polarity carries over.

    Two boundaries worth stating where the registration happens:

    * The first registration arms the mid-life backlog: every chunk older
      than the retention interval is drop-eligible immediately, so the
      first background policy run drops the whole aged tail in one sweep
      (potentially GBs of IO) where vanilla mode would have expired it row
      by row, in bounded batch deletes.
    * On ``job_events`` the policy is a THIRD deleter the fail-visible gap
      signal does not cover: migration 01.00.20_02's watermark contract
      (``job_events_prune_state.pruned_through_id``, advanced by the two
      sweep deleters in the same statement that deletes) is not kept here -
      a chunk drop removes event ids without advancing the watermark, so a
      consumer cursor below the dropped ids reads as safe and loses them
      silently. No watermark advance exists on this path; keep
      ``watch_reclaims`` cursors strictly inside ``event_retention_period``
      on hypertables.
    """
    registered: list[str] = []
    archive_retention = settings.archive_retention_period
    for table in ("jobs_archive", "job_attempts_archive"):
        await conn.execute(
            "SELECT remove_retention_policy($1::regclass, if_exists => TRUE)",
            f'"{schema}"."{table}"',
        )
        await conn.execute(
            "SELECT add_retention_policy($1::regclass, $2::interval, if_not_exists => TRUE)",
            f'"{schema}"."{table}"',
            archive_retention,
        )
        registered.append(f"{table}:{_format_interval(archive_retention)}")
    await conn.execute(
        "SELECT remove_retention_policy($1::regclass, if_exists => TRUE)",
        f'"{schema}"."job_events"',
    )
    if settings.event_retention_period > timedelta(0):
        event_retention = settings.event_retention_period
        await conn.execute(
            "SELECT add_retention_policy($1::regclass, $2::interval, if_not_exists => TRUE)",
            f'"{schema}"."job_events"',
            event_retention,
        )
        registered.append(f"job_events:{_format_interval(event_retention)}")
    return tuple(registered)


async def _register_compression_policies(
    conn: asyncpg.Connection,
    schema: str,
    settings: WorkerSettings,
) -> tuple[str, ...]:
    """Arm the columnstore on the two archive tables; ``job_events``
    deliberately stays rowstore (measured: nothing to gain — its writes
    dominate and its reads are windowed; see the module docstring).

    Per table, mirroring :func:`_register_retention_policies`'s
    remove-then-add convergence: the old policy is removed first (either
    removal API the server offers — the columnstore name is a procedure,
    the legacy compression name a function — so both are probed and at
    least one lands), then the segmentby/orderby settings are set
    (new-style columnstore options, legacy compress aliases as the
    fallback — the house probe pattern), then the compression policy is
    registered at one chunk interval — a chunk compresses once it has
    stopped receiving rows.
    Remove-then-add means a changed ``archive_retention_period`` moves
    the compress_after on the next deploy. A segmentby/orderby CHANGE
    with compressed chunks already on disk is ACCEPTED by the server —
    with a NOTICE ("updated compression settings will only apply to
    future compressions; existing compressed chunks will not be
    recompressed"), not an error: the new shape is
    the future chunks' shape and the compressed ones keep their old
    segmentation until decompressed and recompressed by hand. The
    deploy-side convergence is therefore silent by design; the docs (and
    the compression_settings view) name the gap.
    """
    compress_after = _chunk_interval(settings.archive_retention_period)
    registered: list[str] = []
    for table, (segmentby, orderby) in _COMPRESSION_SETTINGS.items():
        target = f'"{schema}"."{table}"'
        # Remove-then-add (the retention discipline): either removal API
        # landing is enough; a failed removal surfaces loudly at the add.
        for remover in (
            "CALL remove_columnstore_policy($1::regclass, if_exists => TRUE)",
            "SELECT remove_compression_policy($1::regclass, if_exists => TRUE)",
        ):
            try:
                await conn.execute(remover, target)
                break
            except Exception:  # noqa: S112  # Why: the house probe pattern across extension versions; a real failure resurfaces at the add below.
                continue
        # The settings probe mirrors benchmarks/timescale_compression.py's
        # measured setup: columnstore-style options first, legacy
        # compress aliases as the fallback. The option VALUES are
        # module-owned constants (never input), like every identifier here.
        columnstore = (
            "timescaledb.enable_columnstore = true, "
            f"timescaledb.segmentby = '{segmentby}', "
            f"timescaledb.orderby = '{orderby}'"
        )
        legacy = (
            "timescaledb.compress, "
            f"timescaledb.compress_segmentby = '{segmentby}', "
            f"timescaledb.compress_orderby = '{orderby}'"
        )
        last_error: Exception | None = None
        for style in (columnstore, legacy):
            try:
                await conn.execute(f"ALTER TABLE {target} SET ({style})")
                last_error = None
                break
            except (
                Exception
            ) as exc:  # Why: probe across extension versions; both failing raises below.
                last_error = exc
        if last_error is not None:
            raise RuntimeError(
                f"could not set columnstore settings on {schema}.{table}: "
                "neither the columnstore nor the legacy compression options "
                "were accepted by this server"
            ) from last_error
        # The policy: the columnstore name is a PROCEDURE and the legacy
        # compression name a function, hence the CALL/SELECT split — a SELECT
        # spelling of the procedure never parses on any release. Try the
        # columnstore path first (it is the name TimescaleDB documents for
        # this policy) and fall back to the legacy function, the same
        # probe-and-fallback pattern as the settings above.
        for adder in (
            "CALL add_columnstore_policy($1::regclass, $2::interval)",
            "SELECT add_compression_policy($1::regclass, $2::interval)",
        ):
            try:
                await conn.execute(adder, target, compress_after)
                break
            except (
                Exception
            ) as exc:  # Why: probe across extension versions; both failing raises below.
                last_error = exc
        else:
            raise RuntimeError(
                f"could not register the compression policy on "
                f"{schema}.{table}: neither add_columnstore_policy nor "
                "add_compression_policy was accepted by this server"
            ) from last_error
        registered.append(f"{table}:{_format_interval(compress_after)}")
    return tuple(registered)


async def _probe_decompression_budget(conn: asyncpg.Connection) -> str | None:
    """The loud GUC-prerequisite warning, or None when the server is fine.

    Reads ``timescaledb.max_tuples_decompressed_per_dml_transaction`` off
    the connected server; at or under the 100000 default the archive-
    expiry sweep hard-errors on compressed chunks
    (``ConfigurationLimitExceededError``; one 10k-row batch decompressed
    356633 tuples in the recorded run
    ``benchmarks/results/timescale-compression.json``'s
    ``expiry_drain.default_decompression_limit_probe``), so the default is
    never allowed to pass silently:
    the warning names the setting, the number, and the fix, and rides
    both the report and the log. A probe failure (the GUC missing from
    an unexpected server, a permission gap) fails OPEN to None — the
    sweep's own hard error, if it comes, is the loud backstop.
    """
    try:
        raw = await conn.fetchval("SELECT current_setting($1, true)", _DECOMPRESSION_GUC)
    except Exception as exc:  # Why: fail-open — the expiry sweep's own hard error is the backstop, and no probe failure may break a deploy.
        logger.debug("decompression-budget-probe-failed", error=repr(exc))
        return None
    if raw is None:
        return None
    try:
        budget = int(raw)
    except (TypeError, ValueError):
        return None
    if budget == 0 or budget > _DEFAULT_DECOMPRESSION_BUDGET:
        # 0 is the unlimited setting; anything above the default clears it.
        return None
    warning = (
        f"timescaledb.max_tuples_decompressed_per_dml_transaction is {raw} (at or under "
        f"the {_DEFAULT_DECOMPRESSION_BUDGET} default): the archive-expiry sweep will "
        "hard-error on compressed chunks with ConfigurationLimitExceededError once the "
        "columnstore policy ages chunks in. Raise the budget server-wide before "
        "relying on compression, e.g. ALTER SYSTEM SET "
        "timescaledb.max_tuples_decompressed_per_dml_transaction = '0' (unlimited) and "
        "reload, or set it on the workers' sessions; see docs/guides/timescaledb.md."
    )
    logger.warning("hypertable-decompression-budget-at-default", budget=raw)
    return warning


def _format_interval(td: timedelta) -> str:
    """Human form for the report only ('30 days', '7 days'), never SQL.

    The report's presentation contract over the shared
    :func:`taskq._humantime.split_seconds` cascade — one split, this
    surface's whole-unit pluralised wording on top.
    """
    seconds = int(td.total_seconds())
    days, hours, minutes, secs = split_seconds(seconds)
    if days and not (hours or minutes or secs):
        return f"{days} days"
    if hours and not (minutes or secs):
        return f"{hours} hours"
    return f"{seconds} seconds"


def _vanilla_staging_schema(schema: str) -> str:
    """The scratch schema the vanilla clone is built in.

    Derived from the TaskQ schema's own name (never user input beyond it)
    and guarded loudly: Postgres truncates identifiers at 63 bytes, and a
    silently truncated staging name would not match the references built
    from it.
    """
    staging = f"{schema}__vanilla"
    if len(staging) > 63 or not _IDENT_RE.match(staging):
        raise ValueError(
            f"cannot derive the vanilla staging schema name from {schema!r}: "
            f"{staging!r} is not a legal untruncated identifier"
        )
    return staging


async def _is_hypertable(conn: asyncpg.Connection, schema: str, table: str) -> bool:
    """The same catalog probe :func:`_to_hypertable` gates on."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM _timescaledb_catalog.hypertable
                WHERE schema_name = $1 AND table_name = $2
            )
            """,
            schema,
            table,
        )
    )


def _add_foreign_key_sql(
    schema: str,
    table: str,
    name: str,
    column: str,
    ref_table: str,
    ref_column: str,
    *,
    not_valid: bool = False,
) -> str:
    """Idempotent ``ADD CONSTRAINT ... FOREIGN KEY ... ON DELETE CASCADE``,
    the exact shape the initial migration gives the vanilla tables (the
    constraint name is the ``{table}_{column}_fkey`` a fresh migration
    mints), scoped to schema+table so another schema's same-named
    constraint cannot make the guard skip. No transaction wrapper, like
    :func:`_add_unique_constraint_sql`. *not_valid* appends PostgreSQL's
    two-step keyword: the constraint constrains every new write immediately
    while the existing rows are left for a later ``VALIDATE CONSTRAINT``,
    which checks them without excluding writers."""
    return (
        f"DO $$ BEGIN "  # noqa: S608
        f"IF NOT EXISTS (SELECT 1 FROM pg_constraint c "
        f"JOIN pg_class t ON t.oid = c.conrelid "
        f"JOIN pg_namespace n ON n.oid = t.relnamespace "
        f"WHERE c.conname = '{name}' AND n.nspname = '{schema}' AND t.relname = '{table}') "
        f'THEN ALTER TABLE "{schema}"."{table}" ADD CONSTRAINT {name} '
        f'FOREIGN KEY ({column}) REFERENCES "{schema}"."{ref_table}" ({ref_column}) '
        f"ON DELETE CASCADE{' NOT VALID' if not_valid else ''}; "
        f"END IF; END $$"
    )


async def _remove_registered_policies(
    conn: asyncpg.Connection,
    schema: str,
    *,
    mode: StorageMode,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Remove every registered policy (retention on all three tables,
    compression on the two archives), idempotently, before any table
    surgery; a policy left behind would dangle or re-fire mid-swap.

    Returns ``(retention, compression)`` report entries for the policies
    that WERE registered, read from the jobs' own configs before removal
    (the floor discipline: the registered interval, not a re-derivation).
    The pre-read fails open — a report degradation, never a blocked
    removal — but the removals and the convergence check below are loud:
    nothing of either kind may survive this function.

    ``mode`` is the detected storage mode: the ``timescale-apache`` mode
    refuses every policy API under its license (measured on the pinned
    ``timescale/timescaledb:2.32.1-pg18`` image —
    both the retention and the compression removals raise
    ``FeatureNotSupportedError``), which also means NOTHING can have been
    registered there, so the removal calls are skipped outright and only
    the loud remaining-check runs. A schema converted under the full TSL
    mode and downgraded to the apache license before its disable keeps
    that check's teeth: the stale policies show up in
    ``timescaledb_information.jobs``, the removals cannot land, and the
    disable refuses loudly instead of swapping tables under a live
    policy.
    """
    try:
        jobs = await conn.fetch(
            """
            SELECT hypertable_name, proc_name,
                   COALESCE((config)::text::jsonb ->> 'drop_after',
                            (config)::text::jsonb ->> 'compress_after') AS horizon
            FROM timescaledb_information.jobs
            WHERE hypertable_schema = $1
              AND proc_name IN ('policy_retention', 'policy_compression', 'policy_columnstore')
            """,
            schema,
        )
    except Exception as exc:  # Why: fail-open on the report read only — vanilla Postgres and permission gaps degrade the report, never block the removal.
        logger.debug("disable_policy_read_failed", schema=schema, error=repr(exc))
        jobs = []
    # Removal is hypertable-scoped: ``if_exists`` guards a missing policy,
    # not a plain TABLE (a second disable run finds plain tables here and
    # must skip them — remove_retention_policy on one errors loudly). The
    # trash name is checked too: a crash between the rename-first swap's
    # trash rename and its drop leaves the retired hypertable registered
    # under ``{table}__hypertable_trash``, and a policy that outlived the
    # crashed run's removal must not survive into the converging re-run.
    #
    # In the apache mode both removal APIs raise under the license and
    # nothing can be registered in the first place — skip the calls, let
    # the remaining-check below speak if anything survived anyway.
    if mode is not StorageMode.TIMESCALE_APACHE:
        for table in ("jobs_archive", "job_attempts_archive", "job_events"):
            for name in (table, f"{table}{_TRASH_SUFFIX}"):
                if not await _is_hypertable(conn, schema, name):
                    continue
                await conn.execute(
                    "SELECT remove_retention_policy($1::regclass, if_exists => TRUE)",
                    f'"{schema}"."{name}"',
                )
        for table in ("jobs_archive", "job_attempts_archive"):
            for name in (table, f"{table}{_TRASH_SUFFIX}"):
                if not await _is_hypertable(conn, schema, name):
                    continue
                target = f'"{schema}"."{name}"'
                # Either removal API landing is enough: the new-style columnstore
                # name is a procedure on some versions, the legacy name a function
                # (probed, the house pattern).
                for remover in (
                    "CALL remove_columnstore_policy($1::regclass, if_exists => TRUE)",
                    "SELECT remove_compression_policy($1::regclass, if_exists => TRUE)",
                ):
                    try:
                        await conn.execute(remover, target)
                        break
                    except Exception:  # noqa: S112  # Why: probe across extension versions; a surviving policy fails the loud check below.
                        continue
    remaining = await conn.fetch(
        """
        SELECT hypertable_name, proc_name FROM timescaledb_information.jobs
        WHERE hypertable_schema = $1
          AND proc_name IN ('policy_retention', 'policy_compression', 'policy_columnstore')
        """,
        schema,
    )
    if remaining:
        left = [(r["proc_name"], r["hypertable_name"]) for r in remaining]
        if mode is StorageMode.TIMESCALE_APACHE:
            # The apache-mode arm: the removals above were skipped, never
            # attempted - under this license every removal API refuses
            # (the pinned `timescale/timescaledb:2.32.1-pg18` image),
            # which is also why nothing could have
            # been removed here. The surviving policies are a license
            # downgrade's debris (converted under the full tsl license,
            # then downgraded), and the honest refusal names that: the
            # license is why they are still there, and the license restore
            # is the only way out - nothing under apache can remove them.
            raise RuntimeError(
                f"could not disable the hypertables for schema {schema!r}: this server's "
                f"timescaledb.license is 'apache' and {len(left)} TimescaleDB policy job(s) "
                f"from an earlier timescale-license deployment are still registered ({left}) "
                "- the policy removal APIs were never attempted (they are refused under "
                "this license, so nothing here could remove them), and the swap refuses "
                "to run under a live policy. Restore the timescale license (ALTER SYSTEM "
                "SET timescaledb.license = 'timescale' and reload), re-run "
                "`taskq migrate up` if the policies need converging, then disable under "
                "it (see docs/guides/timescaledb.md)."
            )
        raise RuntimeError(
            f"could not remove the registered policies for schema {schema!r}: "
            f"{left} survived "
            "the removal APIs; refusing to swap tables under a live policy"
        )
    retention = tuple(
        f"{r['hypertable_name']}:{r['horizon']}"
        for r in jobs
        if r["proc_name"] == "policy_retention"
    )
    compression = tuple(
        sorted(
            {
                r["hypertable_name"]
                for r in jobs
                if r["proc_name"] in ("policy_compression", "policy_columnstore")
            }
        )
    )
    return retention, compression


# The per-table vanilla behavior restores that run unconditionally and
# idempotently after (or without) a swap, so a disable that crashed
# mid-swap converges on the re-run. Each guards its own work: the enum
# retype only when the column still points at the staging schema's type,
# the sequence re-anchor forward over restored rows and the retired source
# sequence's allocated position, preserving its called flag on an empty table.

#: The per-table natural key deciding whether an orphan copy's rows are
#: all accounted for in the live table (aliased ``o`` = orphan, ``l`` =
#: live). A full twin match is the only license the disable path has to
#: drop a table holding rows.
_TWIN_MATCH: dict[str, str] = {
    "jobs_archive": "l.id = o.id",
    "job_events": "l.id = o.id",
    "job_attempts_archive": "l.job_id = o.job_id AND l.attempt = o.attempt",
}

#: The relations a crashed disable can leave holding archive rows: the
#: live table plus the two copies the swap stages (``__hypertable_trash``
#: after the rename, ``__restore`` for the verified row copy). The orphan
#: preflight treats every extant relation in a family as ONE population,
#: so a crash state is neither falsely refused (a parent in the trash)
#: nor silently missed (an orphan in the restore heap).
_ARCHIVE_PARENT_RELATIONS: tuple[str, ...] = (
    "jobs_archive",
    f"jobs_archive{_TRASH_SUFFIX}",
    f"jobs_archive{_RESTORE_SUFFIX}",
)
_ARCHIVE_ATTEMPT_RELATIONS: tuple[str, ...] = (
    "job_attempts_archive",
    f"job_attempts_archive{_TRASH_SUFFIX}",
    f"job_attempts_archive{_RESTORE_SUFFIX}",
)

#: The bare live tables: the population the restored foreign key must hold
#: on once the swaps have converged.
_LIVE_ARCHIVE_PARENTS: tuple[str, ...] = ("jobs_archive",)
_LIVE_ARCHIVE_ATTEMPTS: tuple[str, ...] = ("job_attempts_archive",)

#: The vanilla foreign key the conversion drops, because no table may
#: reference a hypertable.
_ARCHIVE_ATTEMPTS_FOREIGN_KEY = "job_attempts_archive_job_id_fkey"

#: The vanilla ``job_events`` foreign key kept by the conversion, dropped
#: while staging moves and restored by the disable's behavior phase.
_EVENT_JOB_FOREIGN_KEY = "job_events_job_id_fkey"

#: The vanilla primary key the restored table will enforce, whose columns
#: the twin guard keys on. The hypertable's widened uniqueness admits rows
#: vanilla cannot hold (same id, different partition-column value), so the
#: swap refuses loudly — before any name moves — when the source carries
#: duplicates the restored table could never accept.
_VANILLA_KEY: dict[str, tuple[str, ...]] = {
    "jobs_archive": ("id",),
    "job_events": ("id",),
    "job_attempts_archive": ("job_id", "attempt"),
}

#: The staging foreign keys that travel with a table moved out of (or into)
#: the staging schema. They reference the staging schema by name and must
#: drop before the staging schema itself can drop cleanly; the real ones
#: come back against this schema's tables in the behavior restore.
_TRAVELED_FOREIGN_KEYS: dict[str, tuple[str, ...]] = {
    "job_events": (_EVENT_JOB_FOREIGN_KEY,),
    "job_attempts_archive": (_ARCHIVE_ATTEMPTS_FOREIGN_KEY,),
}


#: One initial attempt plus two retries for bounded SQLSTATE 40P01 recovery
#: on hypertable DDL, matching the backend deadlock-retry families.
_DDL_DEADLOCK_MAX_ATTEMPTS: Final[int] = 3


async def _run_ddl_with_deadlock_retry[T](
    conn: asyncpg.Connection,
    *,
    operation: str,
    schema: str,
    table: str,
    body: Callable[[], Awaitable[T]],
) -> T:
    """Run *body* in a transaction, retrying only PostgreSQL deadlocks.

    Each attempt runs inside a transaction/savepoint so the failed attempt
    rolls back completely before the backoff and retry. A top-level attempt
    explicitly uses READ COMMITTED so its metadata reads (``max(id)``) see
    rows committed while the pre-lock waited, even when the session default
    isolation is stable-snapshot; a caller-owned transaction supplies its own
    isolation (validated as READ COMMITTED by :func:`disable_hypertables`).
    """
    for attempt in range(1, _DDL_DEADLOCK_MAX_ATTEMPTS + 1):
        try:
            transaction = (
                conn.transaction()
                if conn.is_in_transaction()
                else conn.transaction(isolation="read_committed")
            )
            async with transaction:
                return await body()
        except asyncpg.DeadlockDetectedError as exc:
            if attempt == _DDL_DEADLOCK_MAX_ATTEMPTS:
                raise
            delay = deadlock_backoff_seconds(attempt - 1)
            fields: dict[str, object] = {
                "operation": operation,
                "schema": schema,
                "table": table,
                "attempt": attempt,
                "max_attempts": _DDL_DEADLOCK_MAX_ATTEMPTS,
                "backoff_seconds": round(delay, 4),
            }
            detail = getattr(exc, "detail", None)
            if detail:
                fields["detail"] = detail
            logger.warning("timescale-ddl-deadlock-retry", **fields)
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


async def _run_ddl_statement_with_deadlock_retry(
    conn: asyncpg.Connection,
    *,
    operation: str,
    schema: str,
    table: str,
    statement: str,
) -> None:
    """Run one idempotent DDL statement under the bounded deadlock retry."""

    async def body() -> None:
        await conn.execute(statement)

    await _run_ddl_with_deadlock_retry(
        conn, operation=operation, schema=schema, table=table, body=body
    )


async def _lock_relation_tree(
    conn: asyncpg.Connection,
    schema: str,
    table: str,
    *,
    mode: str,
) -> None:
    """Lock this table and its outbound FK parents in one canonical statement.

    One unqualified ``LOCK TABLE`` (no ``ONLY``) makes PostgreSQL acquire the
    FK parents left-to-right first, then the table and its inheritance
    descendants, so every DDL site takes the same parent-before-child and
    heap-before-descendant order.
    """
    rows = await conn.fetch(
        """
        SELECT DISTINCT c.oid, format('%I.%I', n.nspname, c.relname) AS qualified
        FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.confrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE con.conrelid = to_regclass($1)
          AND con.contype = 'f'
        ORDER BY c.oid ASC
        """,
        f'"{schema}"."{table}"',
    )
    targets = [*[str(row["qualified"]) for row in rows], f'"{schema}"."{table}"']
    # Why: schema is _IDENT_RE-validated; table and parent names come
    # from module-owned constants and pg_catalog.
    await conn.execute(f"LOCK TABLE {', '.join(targets)} IN {mode}")


async def _run_locked_ddl_with_deadlock_retry(
    conn: asyncpg.Connection,
    *,
    operation: str,
    schema: str,
    table: str,
    lock_schema: str,
    lock_table: str,
    statement: str,
) -> None:
    """Pre-lock the relation tree (FK parents first, then the target and its
    inheritance descendants), run one DDL statement, and retry only
    PostgreSQL deadlocks."""

    async def body() -> None:
        await _lock_relation_tree(conn, lock_schema, lock_table, mode="ACCESS EXCLUSIVE MODE")
        await conn.execute(statement)

    await _run_ddl_with_deadlock_retry(
        conn, operation=operation, schema=schema, table=table, body=body
    )


async def _drop_traveled_foreign_keys(conn: asyncpg.Connection, schema: str, table: str) -> None:
    """Drop the staging foreign keys a table carried across a schema move
    under the parent-first lock and bounded deadlock retry (idempotent;
    ``jobs_archive`` references nothing and has none)."""
    names = _TRAVELED_FOREIGN_KEYS.get(table, ())
    if not names:
        return

    async def drop() -> None:
        await _lock_relation_tree(conn, schema, table, mode="ACCESS EXCLUSIVE MODE")
        for name in names:
            await conn.execute(f'ALTER TABLE "{schema}"."{table}" DROP CONSTRAINT IF EXISTS {name}')

    await _run_ddl_with_deadlock_retry(
        conn,
        operation="drop_traveled_foreign_keys",
        schema=schema,
        table=table,
        body=drop,
    )


async def _table_exists(conn: asyncpg.Connection, schema: str, table: str) -> bool:
    """The qualified relation resolves in the catalogs (tables only in
    practice: every caller passes module-owned names)."""
    return bool(await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", f'"{schema}"."{table}"'))


@dataclass(frozen=True, slots=True)
class _ArchiveOrphanCensus:
    """The parentless archived attempts in one population.

    ``logical_orphans`` counts distinct ``(job_id, attempt)`` keys, so one
    key present in two crash copies counts once. ``relations`` names the
    extant attempt relations holding at least one of them, in
    :data:`_ARCHIVE_ATTEMPT_RELATIONS` order.
    """

    logical_orphans: int
    relations: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _CrashConvergence:
    """What :func:`_converge_crashed_swaps` found and finished.

    ``converged`` is the report's reading (tables a stranded state was
    finished for). ``debris_absorbed`` names the tables for which a trash
    or restore crash copy was present and absorbed into the live relation,
    which is what licenses the disable's post-convergence census.
    """

    converged: tuple[str, ...] = ()
    debris_absorbed: tuple[str, ...] = ()


async def _extant_relations(
    conn: asyncpg.Connection, schema: str, candidates: tuple[str, ...]
) -> tuple[str, ...]:
    """The subset of *candidates* that resolves as a relation in *schema*,
    in the order given: one catalog round trip for the whole set."""
    rows = await conn.fetch(
        """
        SELECT candidate.name
        FROM unnest($1::text[], $2::text[]) AS candidate(name, qualified)
        WHERE to_regclass(candidate.qualified) IS NOT NULL
        """,
        list(candidates),
        [f'"{schema}"."{name}"' for name in candidates],
    )
    present = {row["name"] for row in rows}
    return tuple(name for name in candidates if name in present)


def _parent_id_union_sql(schema: str, parents: tuple[str, ...]) -> str:
    """The parent ``id`` set of the population, as an inline subquery.

    SQL cannot bind identifiers, so the relation names come from the
    module-owned constants above (the schema is ``_IDENT_RE``-validated
    by the entry points). No parent relation means no parent row at all,
    which makes every attempt key parentless rather than an empty query.
    """
    if not parents:
        return "SELECT NULL::uuid AS id WHERE false"
    return " UNION ALL ".join(
        f'SELECT id FROM "{schema}"."{name}"'  # noqa: S608  # Why: schema is _IDENT_RE-validated; relation names are module-owned constants.
        for name in parents
    )


def _archive_orphan_census_sql(
    schema: str, parents: tuple[str, ...], attempts: tuple[str, ...]
) -> str:
    """One query over the UNION ALL of the extant parent ids and attempt
    keys: the distinct parentless ``(job_id, attempt)`` count plus the
    attempt relations holding them.

    The full scan is deliberate: this is an operator-run correctness census
    that must count every distinct parentless key and name every relation
    holding one in the remediation SQL, so a ``LIMIT`` would silently miss
    relations or under-report orphans.
    """
    attempt_keys = " UNION ALL ".join(
        # Why noqa S608: schema is _IDENT_RE-validated; relation names are module-owned constants.
        f'SELECT \'{name}\' AS relation, job_id, attempt FROM "{schema}"."{name}"'  # noqa: S608
        for name in attempts
    )
    return (
        # Why noqa S608: as above, identifiers only; every value is a parameter.
        f"WITH parent AS ({_parent_id_union_sql(schema, parents)}), "  # noqa: S608
        f"attempt AS ({attempt_keys}) "
        "SELECT count(DISTINCT (attempt.job_id, attempt.attempt)) AS logical_orphans, "
        "array_agg(DISTINCT attempt.relation) AS relations "
        "FROM attempt "
        "WHERE NOT EXISTS (SELECT 1 FROM parent WHERE parent.id = attempt.job_id)"
    )


async def _archive_orphan_census(
    conn: asyncpg.Connection,
    schema: str,
    *,
    parents: tuple[str, ...],
    attempts: tuple[str, ...],
    stage: str,
) -> _ArchiveOrphanCensus:
    """Count the parentless attempt keys across the extant *parents* and
    *attempts* relations: one query, one snapshot.

    Emits a structured start event before the full-archive anti-join so a
    long scan on a large archive stays observable in logs.
    """
    if not attempts:
        return _ArchiveOrphanCensus(0, ())
    logger.info(
        "hypertable-disable-archive-census-started",
        schema=schema,
        stage=stage,
        parent_relations=list(parents),
        attempt_relations=list(attempts),
    )
    row = await conn.fetchrow(_archive_orphan_census_sql(schema, parents, attempts))
    # An aggregate over one implicit group always returns exactly one row.
    assert row is not None
    found = {str(name) for name in (row["relations"] or ())}
    return _ArchiveOrphanCensus(
        logical_orphans=int(row["logical_orphans"]),
        relations=tuple(name for name in _ARCHIVE_ATTEMPT_RELATIONS if name in found),
    )


def _archive_orphan_remediation_sql(
    schema: str, parents: tuple[str, ...], attempts: tuple[str, ...]
) -> str:
    """The operator's one-statement-per-relation fix: delete the attempt
    keys whose ``job_id`` is absent from the SAME parent population the
    census used, so a crash copy's rows are never judged against the live
    table alone. Nothing here chooses rows to keep; export first if the
    rows matter."""
    parent_ids = _parent_id_union_sql(schema, parents)
    return "\n  ".join(
        f'DELETE FROM "{schema}"."{name}" t WHERE NOT EXISTS '  # noqa: S608  # Why: schema is _IDENT_RE-validated; relation names are module-owned constants.
        f"(SELECT 1 FROM ({parent_ids}) p WHERE p.id = t.job_id);"
        for name in attempts
    )


async def _foreign_key_validation(
    conn: asyncpg.Connection, schema: str, table: str, constraint: str
) -> bool | None:
    """A foreign key's state on this schema's *table*: True when PostgreSQL
    has validated it, False when it exists as ``NOT VALID``, None when
    absent.

    ``convalidated`` is the whole point: a name-only check also passes for
    a constraint that still has to scan the existing rows.
    """
    value = await conn.fetchval(
        """
        SELECT c.convalidated
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE c.conname = $1 AND c.contype = 'f'
          AND n.nspname = $2 AND t.relname = $3
        """,
        constraint,
        schema,
        table,
    )
    return None if value is None else bool(value)


async def _live_archive_orphan_count(conn: asyncpg.Connection, schema: str, *, stage: str) -> int:
    """The parentless attempt keys in the LIVE archive tables only, the
    population the restored foreign key must hold on."""
    return (
        await _archive_orphan_census(
            conn,
            schema,
            parents=await _extant_relations(conn, schema, _LIVE_ARCHIVE_PARENTS),
            attempts=await _extant_relations(conn, schema, _LIVE_ARCHIVE_ATTEMPTS),
            stage=stage,
        )
    ).logical_orphans


def _live_archive_orphan_refusal(schema: str, orphan_count: int, note: str) -> str:
    """The refusal for a live-table census (the post-convergence and the
    locked final one): exact count, the live-table remediation, and the
    caller's note on where in the disable this landed."""
    return (
        "taskq migrate disable-hypertables cannot restore the vanilla archive "
        f"foreign key: {orphan_count} archived job attempt key(s) in "
        f'"{schema}".job_attempts_archive have no row in "{schema}".jobs_archive, '
        "and the job_attempts_archive -> jobs_archive foreign key cannot be "
        f"validated while they exist. {note} Remove the parentless rows and "
        "re-run `taskq migrate disable-hypertables`:\n  "
        + _archive_orphan_remediation_sql(schema, _LIVE_ARCHIVE_PARENTS, _LIVE_ARCHIVE_ATTEMPTS)
    )


def _event_orphan_refusal(
    schema: str, *, in_transaction: bool = False, added_this_run: bool = True
) -> str:
    """The refusal for event rows orphaned while no event foreign key was in
    place to cascade their parent's delete away."""
    if in_transaction and added_this_run:
        constraint_note = (
            "The constraint was added as NOT VALID inside the caller's transaction; "
            "rolling back that transaction rolls back the constraint as well, so new "
            "writes remain unconstrained until you clean up the orphaned rows and re-run."
        )
    elif in_transaction:
        constraint_note = (
            "The pre-existing NOT VALID constraint remains in place even if the caller's "
            "transaction rolls back, so new writes stay constrained."
        )
    else:
        constraint_note = (
            "The constraint is already in place as NOT VALID, so every new write is constrained."
        )
    return (
        "taskq migrate disable-hypertables cannot validate the vanilla "  # noqa: S608  # Why: schema is _IDENT_RE-validated; table names are module-owned constants.
        f'job_events -> jobs foreign key: "{schema}".job_events holds row(s) '
        f'whose job_id has no row in "{schema}".jobs. A DELETE FROM jobs '
        "committed while no event foreign key was in place to cascade it "
        "(inside this disable's own swap and row-return window, or after an "
        f"interrupted earlier run left the key off). {constraint_note} Remove the "
        "parentless rows and re-run `taskq migrate disable-hypertables`:\n  "
        f'DELETE FROM "{schema}"."job_events" e WHERE NOT EXISTS '  # Why: the schema token is validated; table names are module-owned constants.
        f'(SELECT 1 FROM "{schema}"."jobs" j WHERE j.id = e.job_id);'
    )


async def _refuse_effective_archive_orphans(conn: asyncpg.Connection, schema: str) -> None:
    """The disable's pre-flight census: refuse before ANY policy removal,
    staging build, rename or swap when the archive population holds
    attempt rows whose job exists nowhere in the parent population.

    Why the refusal is here and not at the constraint: restoring the
    foreign key is the last step of the disable, after every policy is
    gone and both archive tables have been swapped to plain. A
    ForeignKeyViolationError there strands exactly the tables an operator
    was trying to get back, and a re-run fails identically, so the check
    runs before any of those mutations, leaving the schema byte-identical
    (at most the recovery anchor's forward-only sequence move, which
    touches no row, can precede it).

    Why the census spans crash copies: ``__hypertable_trash`` and
    ``__restore`` hold rows that crash convergence will absorb into the
    live tables, so they are part of the population the foreign key will
    govern. A live-only census would refuse a recoverable state (a parent
    sitting in the trash) and miss an orphan sitting in a copy.

    The fast path is the already-vanilla schema: a validated foreign key
    and no crash copies means no parentless row can exist, so the archive
    is not scanned on every idempotent re-run.
    """
    extant_parents = await _extant_relations(conn, schema, _ARCHIVE_PARENT_RELATIONS)
    extant_attempts = await _extant_relations(conn, schema, _ARCHIVE_ATTEMPT_RELATIONS)
    debris = any(name not in _LIVE_ARCHIVE_PARENTS for name in extant_parents) or any(
        name not in _LIVE_ARCHIVE_ATTEMPTS for name in extant_attempts
    )
    if (
        not debris
        and await _foreign_key_validation(
            conn, schema, "job_attempts_archive", _ARCHIVE_ATTEMPTS_FOREIGN_KEY
        )
        is True
    ):
        return
    census = await _archive_orphan_census(
        conn, schema, parents=extant_parents, attempts=extant_attempts, stage="preflight"
    )
    if not census.logical_orphans:
        return
    relations = ", ".join(f'"{schema}".{name}' for name in census.relations)
    if debris:
        origin = (
            "A crashed earlier disable left crash-recovery copies in place, and this "
            "census counts their rows as part of the same population because the "
            "next run absorbs them into the live tables."
        )
    else:
        origin = (
            "No foreign key is in place to constrain these rows: the conversion drops "
            "it (no table may reference a hypertable) and a failed earlier disable "
            "can leave it absent; parentless attempts can be pre-existing rows from an "
            "older release or direct SQL writes while no key was present."
        )
    raise TimescaleDBUnavailableError(
        "taskq migrate disable-hypertables refuses to run: the archive holds "
        f"{census.logical_orphans} archived job attempt key(s) whose job has no row "
        "in any archive parent table, and the vanilla job_attempts_archive -> "
        "jobs_archive foreign key cannot be validated while they exist. Nothing has "
        "been changed: no policy was removed and no table was renamed or swapped. "
        f"The parentless keys are in {relations}. {origin} Export the rows you want "
        "to keep, then delete the rest (these statements cover every attempt "
        "relation listed above against every parent table that exists now) and "
        "re-run `taskq migrate disable-hypertables`:\n  "
        + _archive_orphan_remediation_sql(schema, extant_parents, census.relations)
    )


async def _restore_archive_attempts_foreign_key(conn: asyncpg.Connection, schema: str) -> bool:
    """Restore or validate the vanilla ``job_attempts_archive -> jobs_archive``
    foreign key under a lock that keeps concurrent archive writers out of the
    locked final census to constraint window.

    Returns True when this call added or validated the foreign key, and False
    when a validated constraint was already in place.

    ``SHARE ROW EXCLUSIVE`` is the lock ``ALTER TABLE ... ADD FOREIGN KEY``
    takes for itself and it conflicts with the ``ROW EXCLUSIVE`` every
    INSERT/UPDATE/DELETE takes, so holding it across the locked final census,
    the constraint statement and the commit means no archive write can commit
    a parentless attempt once the final count has been read. The census
    re-runs under the lock because every earlier census ran outside it (the
    deploy connection is statement-per-transaction), and the typed refusal
    keeps a late orphan from surfacing as a raw ForeignKeyViolationError
    after the swaps have committed.

    Inside a caller's own transaction asyncpg nests this as a savepoint, so
    the lock and the check simply hold to the caller's commit: strictly
    wider, never narrower (the same trade :func:`_absorb_orphan_rows` names).
    """
    validation = await _foreign_key_validation(
        conn, schema, "job_attempts_archive", _ARCHIVE_ATTEMPTS_FOREIGN_KEY
    )
    if validation is True:
        # The vanilla schema is already in place: nothing to restore, and no
        # reason to lock the archive twice on an idempotent re-run.
        return False

    async def restore() -> str:
        await conn.execute(
            f'LOCK TABLE "{schema}"."jobs_archive", "{schema}"."job_attempts_archive" '
            "IN SHARE ROW EXCLUSIVE MODE"
        )
        orphan_count = await _live_archive_orphan_count(conn, schema, stage="final-locked")
        if orphan_count:
            raise TimescaleDBUnavailableError(
                _live_archive_orphan_refusal(
                    schema,
                    orphan_count,
                    "The archive tables are plain at this point, so this run stops "
                    "before creating the foreign key over these rows.",
                )
            )
        current = await _foreign_key_validation(
            conn, schema, "job_attempts_archive", _ARCHIVE_ATTEMPTS_FOREIGN_KEY
        )
        if current is True:
            return "validated"
        if current is False:
            # A leftover NOT VALID constraint still has to scan the existing
            # rows. Validate it rather than re-adding; the vanilla shape is
            # the validated constraint, never a NOT VALID substitute.
            await conn.execute(
                f'ALTER TABLE "{schema}"."job_attempts_archive" '
                f"VALIDATE CONSTRAINT {_ARCHIVE_ATTEMPTS_FOREIGN_KEY}"
            )
            return "validated"
        await conn.execute(
            _add_foreign_key_sql(
                schema,
                "job_attempts_archive",
                _ARCHIVE_ATTEMPTS_FOREIGN_KEY,
                "job_id",
                "jobs_archive",
                "id",
            )
        )
        return "created"

    action = await _run_ddl_with_deadlock_retry(
        conn,
        operation="restore_archive_attempts_foreign_key",
        schema=schema,
        table="job_attempts_archive",
        body=restore,
    )
    logger.info(
        "hypertable-archive-foreign-key-restored",
        schema=schema,
        constraint=_ARCHIVE_ATTEMPTS_FOREIGN_KEY,
        action=action,
    )
    return True


async def _restore_vanilla_behaviors(conn: asyncpg.Connection, schema: str) -> bool:
    """The pieces the swap's moved-in table cannot carry by itself: the
    ``status`` enum re-pointed at THIS schema's ``job_status`` (the moved
    table arrives typing it with the staging schema's twin), the event id
    sequence re-anchored past the restored maximum (the moved-in sequence
    is the staging one - fresh, never incremented), and the two foreign
    keys (LIKE/move machinery and the drop both leave them off; nothing
    may reference the staging schema that is about to be dropped). The
    ``job_events`` key returns in PostgreSQL's own two steps: ``ADD
    CONSTRAINT ... NOT VALID`` under the parent-first ``SHARE ROW EXCLUSIVE``
    lock, so every write from that instant on is constrained, then
    ``VALIDATE CONSTRAINT`` in its own transaction, which checks the
    existing rows without excluding event writers. Rows orphaned
    inside the disable's own swap window surface as a typed refusal with
    the operator's cleanup SQL instead of a raw constraint violation that
    wedges every re-run. The archive attempts key goes through
    :func:`_restore_archive_attempts_foreign_key`, whose locked final
    census and lock keep a late orphan from breaking the restore.

    Returns whether the archive attempts foreign key was added or validated
    by this run."""
    # jobs_archive.status: the moved table's type must be this schema's
    # enum (identical labels, created from the same migration), or the
    # staging drop would take the column's type with it.
    await _retype_archive_status_if_needed(conn, schema)
    # job_events.id: re-anchor past the restored maximum without resetting
    # an already-called sequence on an empty table. The swap also carries
    # the retired source sequence's allocated position, so rows deleted
    # before the copy cannot make the restored sequence reissue their IDs.
    if conn.is_in_transaction():
        # Inside a caller-owned transaction, skip taking an extra
        # SHARE ROW EXCLUSIVE lock on job_events (which would stay held until
        # the outer commit even on an already-plain rerun whose FKs are
        # already validated). Any swap or crash-recovery anchor in this
        # transaction already ran under retained ACCESS EXCLUSIVE locks, and
        # forward-only GREATEST protects live rows here. An empty table needs
        # no row-derived anchor, except an uncalled legacy position above 1
        # must still advance; fresh and already-called empty sequences stay
        # untouched.
        event_id_ceiling = await conn.fetchval(
            f'SELECT max(id) FROM "{schema}".job_events'  # noqa: S608  # Why: schema is _IDENT_RE-validated; table name is module-owned.
        )
        if event_id_ceiling is None:
            sequence_name = await _owned_id_sequence_name(conn, schema, "job_events")
            if sequence_name is not None:
                sequence_state = await conn.fetchrow(
                    f'SELECT last_value, is_called FROM "{schema}"."{sequence_name}"'  # noqa: S608  # Why: validated schema; sequence name comes from pg_catalog.
                )
                assert sequence_state is not None
                if not sequence_state["is_called"]:
                    event_id_ceiling = _sequence_forward_ceiling(sequence_state)
        if event_id_ceiling is not None:
            await _anchor_event_id_sequence(conn, schema, max_id=event_id_ceiling)
    else:

        async def anchor_final_event_sequence() -> None:
            # One short SHARE ROW EXCLUSIVE transaction around the read and
            # the setval: a never-used empty-table sequence starts with
            # is_called false, and a writer committing between an unlocked
            # read and that setval could make the NEXT writer reissue its ID
            # (GREATEST protects the value, never the flag). The lock excludes only
            # event writes, for an indexed max probe, one catalog lookup,
            # and one setval -- never the foreign-key validation that
            # follows.
            await conn.execute(f'LOCK TABLE "{schema}"."job_events" IN SHARE ROW EXCLUSIVE MODE')
            event_max_id = await conn.fetchval(
                f'SELECT max(id) FROM "{schema}".job_events'  # noqa: S608  # Why: schema is _IDENT_RE-validated; table name is module-owned.
            )
            await _anchor_event_id_sequence(conn, schema, max_id=event_max_id)

        await _run_ddl_with_deadlock_retry(
            conn,
            operation="anchor_final_event_sequence",
            schema=schema,
            table="job_events",
            body=anchor_final_event_sequence,
        )
    # The two foreign keys return with their byte-exact vanilla names. The
    # event key returns in PostgreSQL's two steps, each with the bounded
    # deadlock retry: first ADD CONSTRAINT ... NOT VALID under the
    # parent-first SHARE ROW EXCLUSIVE lock -- a metadata-only statement,
    # so the writer-excluding hold lasts milliseconds and every write from
    # that instant on is constrained (a concurrent DELETE FROM jobs
    # cascades again) -- then VALIDATE CONSTRAINT in its own transaction,
    # which scans the existing rows under SHARE UPDATE EXCLUSIVE and does
    # not exclude event writers. A single fully-validating ADD would hold
    # the writer-excluding lock across a whole-relation scan and raise a
    # raw ForeignKeyViolationError that left the key off and wedged every
    # re-run; rows a delete orphaned inside this disable's own swap window
    # surface as the typed refusal instead. The archive key's helper
    # handles both an absent key and an existing NOT VALID key.
    if (
        await _foreign_key_validation(conn, schema, "job_events", _EVENT_JOB_FOREIGN_KEY)
        is not True
    ):

        async def add_event_foreign_key() -> bool:
            await conn.execute(
                f'LOCK TABLE "{schema}"."jobs", "{schema}"."job_events" IN SHARE ROW EXCLUSIVE MODE'
            )
            current = await _foreign_key_validation(
                conn, schema, "job_events", _EVENT_JOB_FOREIGN_KEY
            )
            if current is None:
                await conn.execute(
                    _add_foreign_key_sql(
                        schema,
                        "job_events",
                        _EVENT_JOB_FOREIGN_KEY,
                        "job_id",
                        "jobs",
                        "id",
                        not_valid=True,
                    )
                )
                return True
            return False

        added_this_run = await _run_ddl_with_deadlock_retry(
            conn,
            operation="restore_job_events_foreign_key",
            schema=schema,
            table="job_events",
            body=add_event_foreign_key,
        )
        try:
            await _run_ddl_statement_with_deadlock_retry(
                conn,
                operation="restore_job_events_foreign_key",
                schema=schema,
                table="job_events",
                statement=(
                    f'ALTER TABLE "{schema}".job_events '
                    f"VALIDATE CONSTRAINT {_EVENT_JOB_FOREIGN_KEY}"
                ),
            )
        except asyncpg.ForeignKeyViolationError as exc:
            # In autocommit mode the NOT VALID add has committed, so new writes
            # stay constrained; inside a caller transaction rolling back the
            # outer transaction rolls back the NOT VALID add only if this run
            # created it.
            raise TimescaleDBUnavailableError(
                _event_orphan_refusal(
                    schema,
                    in_transaction=conn.is_in_transaction(),
                    added_this_run=added_this_run,
                )
            ) from exc
    return await _restore_archive_attempts_foreign_key(conn, schema)


def _archive_status_retype_sql(relation_schema: str, target_schema: str) -> str:
    """Retype ``jobs_archive.status`` to *target_schema*'s enum in one statement."""
    return (
        f'ALTER TABLE "{relation_schema}".jobs_archive '
        f'ALTER COLUMN status TYPE "{target_schema}".job_status '
        f'USING status::text::"{target_schema}".job_status'
    )


async def _retype_archive_status_if_needed(conn: asyncpg.Connection, schema: str) -> None:
    """``jobs_archive.status`` re-pointed at THIS schema's ``job_status`` —
    idempotent (a no-op when the column already types it, or the table is
    absent).

    This must run before any ``DROP SCHEMA "{staging}" CASCADE`` that a
    disable's crash convergence precedes: a crash between the moved-in
    table's arrival and its retype leaves the live ``jobs_archive`` typing
    its ``status`` column with the STAGING schema's enum, and the type
    dependency lets a staging-schema CASCADE drop the live table — with
    any rows on it — from under a healthy fleet.
    """
    udt_schema = await conn.fetchval(
        """
        SELECT udt_schema FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = 'jobs_archive' AND column_name = 'status'
        """,
        schema,
    )
    if udt_schema is not None and udt_schema != schema:
        await _run_locked_ddl_with_deadlock_retry(
            conn,
            operation="retype_archive_status",
            schema=schema,
            table="jobs_archive",
            lock_schema=schema,
            lock_table="jobs_archive",
            statement=_archive_status_retype_sql(schema, schema),
        )


async def _owned_id_sequence_name(conn: asyncpg.Connection, schema: str, table: str) -> str | None:
    """Return the unqualified sequence name owned by ``{schema}.{table}.id``, if any."""
    value = await conn.fetchval(
        """
        SELECT s.relname
        FROM pg_class s
        JOIN pg_depend d
          ON d.objid = s.oid AND d.classid = 'pg_class'::regclass
        JOIN pg_class t
          ON t.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass
        JOIN pg_namespace nt ON nt.oid = t.relnamespace
        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
        WHERE d.deptype IN ('a', 'i')
          AND s.relkind = 'S'
          AND s.relnamespace = t.relnamespace
          AND nt.nspname = $1
          AND t.relname = $2
          AND a.attname = 'id'
        ORDER BY s.oid ASC
        LIMIT 1
        """,
        schema,
        table,
    )
    return None if value is None else str(value)


def _sequence_forward_ceiling(sequence_state: asyncpg.Record) -> int | None:
    """The position a restored sequence must not move behind.

    A fresh sequence starts at 1 uncalled and contributes no ceiling. An
    uncalled position above 1 is instead a persisted legacy empty-table
    anchor; treating it as fresh would reopen every lower ID.
    """
    last_value = int(sequence_state["last_value"])
    return last_value if sequence_state["is_called"] or last_value > 1 else None


async def _anchor_event_id_sequence(
    conn: asyncpg.Connection, schema: str, *, max_id: int | None
) -> None:
    """Re-anchor ``job_events``' id sequence past the restored rows.

    *max_id* is the highest restored event id, or None when the restored
    table was empty. GREATEST of the sequence's own state and ``max_id``
    stays forward-only. On an empty table an already-called sequence stays
    called and an uncalled legacy anchor above 1 becomes called, so the next
    insert cannot reissue its last allocated ID; a genuinely fresh sequence
    still hands out its first ID.
    """
    sequence_name = await _owned_id_sequence_name(conn, schema, "job_events")
    if sequence_name is None:
        return
    sequence_state = await conn.fetchrow(
        f'SELECT last_value, is_called FROM "{schema}"."{sequence_name}"'  # noqa: S608  # Why: validated schema; sequence name comes from pg_catalog.
    )
    # The catalog lookup above and this read name the same owned sequence.
    assert sequence_state is not None
    await conn.execute(
        f"""
        SELECT setval(
            $1::regclass,
            GREATEST(
                (SELECT last_value FROM "{schema}"."{sequence_name}"),
                $2
            ),
            $3
        )
        """,  # noqa: S608  # Why: validated schema; sequence name comes from pg_catalog; pg_sequences hides an uncalled last_value.
        f'"{schema}"."{sequence_name}"',
        max_id if max_id is not None else 1,
        max_id is not None or _sequence_forward_ceiling(sequence_state) is not None,
    )


def _trash_sequence_refusal(schema: str, trash: str) -> str:
    """The refusal for a crash-copy trash that owns no id sequence: every
    swap this module commits renames the trash's id sequence aside with it,
    so such a trash was not left by one, and its ceiling cannot be read
    without the whole-relation scan the recovery lock must never perform."""
    return (
        "taskq migrate disable-hypertables cannot re-anchor the event id "
        f'sequence over its crash copies: the trash copy "{schema}"."{trash}" '
        "owns no id sequence to read its ceiling from. Every swap this module "
        "commits renames the trash's id sequence aside with it, so this trash "
        "was not left by one. Inspect the copy, move any rows it holds that "
        "the live table is missing, and give it an id sequence (or drop it "
        "once nothing rescuable remains), then re-run "
        "`taskq migrate disable-hypertables`."
    )


async def _anchor_plain_event_sequence_over_crash_copies(
    conn: asyncpg.Connection, schema: str
) -> None:
    """Cover event ids stranded in crash copies before they can be reused.

    A legacy crashed swap can leave a plain live table whose sequence was
    anchored only to its trash, while the restore heap holds a newer id. The
    live sequence already covers the live rows, so only the copies add a
    ceiling. The anchor is one bounded transaction: the plain live table
    (and the trash, which a pre-rename writer transaction can still commit
    into because renames do not rebind OIDs) is locked ``ACCESS EXCLUSIVE``
    before the ceiling is read and the sequence set, so no allocation can
    commit between the read and the ``setval``; the forward-only
    ``GREATEST`` then preserves every allocation, old and new. The trash's
    ceiling is its own id sequence's metadata: every id the trash holds
    was allocated from that sequence, so its ``last_value`` covers the
    trash's rows (and the ids of rows a delete already took) without
    reading the trash itself: the swap strips the trash's indexes, so a
    ``max(id)`` over it would be a whole-relation scan under this
    writer-excluding lock. A trash that owns no id sequence was not left
    by a swap this module committed and is refused, never scanned. The
    bare restore heap is unwritable debris (only this module ever creates
    it), so its ``max(id)`` is read before any lock and the locked section
    scans no relation.

    A caller-owned transaction retains the live lock until its outer
    commit, just as it retains the metadata swap's locks. Skipping that
    lock would reopen the scan-to-setval collision and silently discard a
    historical heap row whose id a concurrent writer had reused.
    """
    if not await _table_exists(conn, schema, "job_events") or await _is_hypertable(
        conn, schema, "job_events"
    ):
        return
    trash = f"job_events{_TRASH_SUFFIX}"
    heap = f"job_events{_RESTORE_SUFFIX}"
    copies = await _extant_relations(conn, schema, (trash, heap))
    if not copies:
        return
    # The heap is unwritable, so its ceiling is a constant: read it before
    # any lock and keep the locked section free of whole-relation scans.
    heap_max_id = (
        await conn.fetchval(
            f'SELECT max(id) FROM "{schema}"."{heap}" event_rows'  # noqa: S608  # Why: validated schema and module-owned crash-copy name.
        )
        if heap in copies
        else None
    )
    trash_present = trash in copies
    if not trash_present and heap_max_id is None:
        # Empty copies carry no ceiling and say nothing about the live table's
        # emptiness; passing None would clear is_called and reissue the live id.
        return

    async def anchor() -> None:
        # No writer may allocate between the ceiling read and the setval.
        # In a caller transaction this lock lasts to the outer commit, as
        # the swap's own ACCESS EXCLUSIVE locks already do.
        await _lock_relation_tree(conn, schema, "job_events", mode="ACCESS EXCLUSIVE MODE")
        trash_ceiling: int | None = None
        if trash_present:
            # Under the trash's lock: an in-flight pre-rename writer is
            # awaited here, so the metadata below reflects every
            # allocation it committed.
            await _lock_relation_tree(conn, schema, trash, mode="ACCESS EXCLUSIVE MODE")
            trash_sequence_name = await _owned_id_sequence_name(conn, schema, trash)
            if trash_sequence_name is None:
                raise TimescaleDBUnavailableError(_trash_sequence_refusal(schema, trash))
            sequence_state = await conn.fetchrow(
                # Why noqa S608: schema is _IDENT_RE-validated; the sequence
                # name was just read from the catalogs of the trash this
                # module itself renamed, never input.
                f'SELECT last_value, is_called FROM "{schema}"."{trash_sequence_name}"'  # noqa: S608
            )
            # A sequence the catalogs just named exists, and a select over
            # it returns exactly one row.
            assert sequence_state is not None
            # Only a fresh sequence (1, uncalled) contributes no ceiling.
            # An uncalled legacy anchor above 1 still has to move forward.
            trash_ceiling = _sequence_forward_ceiling(sequence_state)
        max_id = max(
            (candidate for candidate in (heap_max_id, trash_ceiling) if candidate is not None),
            default=None,
        )
        if max_id is not None:
            await _anchor_event_id_sequence(conn, schema, max_id=max_id)

    await _run_ddl_with_deadlock_retry(
        conn,
        operation="anchor_plain_event_sequence_over_crash_copies",
        schema=schema,
        table="job_events",
        body=anchor,
    )


async def _refuse_vanilla_key_duplicates(
    conn: asyncpg.Connection, schema: str, table: str, relation: str
) -> None:
    """Loud refusal when *relation* holds rows whose vanilla key
    (:data:`_VANILLA_KEY`) collides — rows the hypertable's widened
    uniqueness admitted and the restored table's primary key cannot.

    Runs before the trash rename (before any name moves): the widened
    constraint is the disable's one unrecoverable mismatch — no ordering
    fixes it, only choosing which of the colliding rows to keep, and that
    choice is the operator's, never a silent dedupe.
    """
    key = ", ".join(_VANILLA_KEY[table])
    dupes = await conn.fetchval(
        f'SELECT count(*) FROM (SELECT {key} FROM "{schema}"."{relation}" '  # noqa: S608
        f"GROUP BY {key} HAVING count(*) > 1) d"
    )
    if dupes:
        raise RuntimeError(
            f"{relation} holds {dupes} vanilla-key collision(s) the hypertable's "
            f"widened uniqueness admitted (same {key}, different partition-column "
            f"value) and the restored vanilla table's primary key cannot hold; "
            f"resolve the duplicate {table} rows (keep the ones you want) before "
            f"disabling — the swap refuses to choose for you"
        )


async def _sever_outbound_foreign_keys(
    conn: asyncpg.Connection, schema: str, table: str, *, operation: str
) -> None:
    """Sever any outbound foreign keys a crashed orphan copy still carries.

    Runs in its own short parent-first pre-locked retryable transaction
    before the orphan's anti-join scan, so a legacy crash copy never drags
    the parent table's lock across that scan. No-op for normal crash copies.
    """

    outbound = await conn.fetchval(
        """
        SELECT EXISTS (
            SELECT 1
            FROM pg_constraint con
            JOIN pg_class t ON t.oid = con.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = $1 AND t.relname = $2 AND con.contype = 'f'
        )
        """,
        schema,
        table,
    )
    if not outbound:
        return

    async def sever() -> None:
        await _lock_relation_tree(conn, schema, table, mode="ACCESS EXCLUSIVE MODE")
        constraints = await conn.fetch(
            """
            SELECT con.conname
            FROM pg_constraint con
            JOIN pg_class t ON t.oid = con.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = $1 AND t.relname = $2 AND con.contype = 'f'
            ORDER BY con.oid ASC
            """,
            schema,
            table,
        )
        for row in constraints:
            await conn.execute(
                # Why noqa S608: schema is _IDENT_RE-validated; the orphan name
                # is module-owned, and constraint names come from the catalogs.
                f'ALTER TABLE "{schema}"."{table}" DROP CONSTRAINT IF EXISTS "{row["conname"]}"'
            )

    await _run_ddl_with_deadlock_retry(
        conn,
        operation=operation,
        schema=schema,
        table=table,
        body=sever,
    )


def _event_row_parent_exists(schema: str, row_alias: str) -> str:
    """The ``EXISTS`` predicate for a copied ``job_events`` row's parent job.

    ``job_events`` is the only swapped table whose rows have a live
    referential parent: its ``jobs`` foreign key survives the conversion,
    so a concurrent ``DELETE FROM jobs`` has already committed the event's
    deletion inside the source itself. A copy row whose parent job is gone
    is that committed cascade's artifact, never data to rescue, and the
    restored foreign key could not hold it anyway. The archive tables
    reference nothing: every archive copy row stays rescuable (an
    expiry-swept parent is preserved from the copy, and the archive orphan
    census governs the attempts such deletes leave behind).
    """
    # Why noqa S608: schema is _IDENT_RE-validated; the row alias is a
    # module-owned call-site constant, never input.
    return (
        f'EXISTS (SELECT 1 FROM "{schema}"."jobs" j '  # noqa: S608
        f"WHERE j.id = {row_alias}.job_id)"
    )


async def _absorb_orphan_rows(
    conn: asyncpg.Connection, schema: str, table: str, orphan: str
) -> None:
    """Move every rescuable *orphan*-table row (one the live
    ``{schema}.{table}`` is missing whose referential parent still exists)
    into it in one atomic twin-guarded insert, and only then drop the
    orphan. A ``job_events`` row whose parent job is gone is a committed
    cascade delete's artifact, not a rescuable row
    (:func:`_event_row_parent_exists`): it is dropped with the orphan
    instead of resurrected into a row the restored foreign key would
    reject.

    Locking *orphan* ``ACCESS EXCLUSIVE MODE`` (without ``ONLY``) before
    the twin-guarded ``INSERT`` and ``DROP TABLE`` in the same bounded-retry
    transaction closes the drop window: no writer commit can land on the
    orphan once the lock is held (renames do not rebind OIDs), and any
    failure rolls the transaction/savepoint back before the drop executes.
    Evaluating the anti-join once in the ``INSERT`` statement avoids both a
    double scan of the index-stripped copy and false failures when an
    authoritative live delete removes a row concurrently under READ
    COMMITTED. Any legacy outbound FKs the orphan still carries are severed
    first in their own short parent-first transaction.
    """
    # The live table may have moved in moments ago still typing jobs_archive's
    # status with the staging schema's enum; the orphan's rows carry this
    # schema's type. The retype is idempotent and must precede the insert.
    if table == "jobs_archive":
        await _retype_archive_status_if_needed(conn, schema)
    if not await _is_hypertable(conn, schema, table):
        # A plain live table cannot hold what the widened uniqueness did:
        # internal key collisions in the orphan are the operator's choice,
        # never a silent twin-skip dedupe.
        await _refuse_vanilla_key_duplicates(conn, schema, table, orphan)
    await _sever_outbound_foreign_keys(conn, schema, orphan, operation="sever_orphan_foreign_keys")
    twin = _TWIN_MATCH[table]
    # A job_events row whose parent job is gone is a committed cascade's
    # artifact, never a rescuable row; it dies with the orphan here.
    rescue_guard = ""
    if table == "job_events":
        rescue_guard = f" AND {_event_row_parent_exists(schema, row_alias='o')}"

    async def absorb() -> None:
        # ``ACCESS EXCLUSIVE`` without ``ONLY`` awaits any in-flight writer
        # that opened the orphan by OID before the trash rename and recurses
        # into inheritance descendants. Lock, single atomic twin-guarded
        # insert, and drop share one bounded-retry transaction (a savepoint
        # inside a caller's open transaction).
        await _lock_relation_tree(conn, schema, orphan, mode="ACCESS EXCLUSIVE MODE")
        await conn.execute(
            f'INSERT INTO "{schema}"."{table}" '  # noqa: S608
            f'SELECT o.* FROM "{schema}"."{orphan}" o '
            f'WHERE NOT EXISTS (SELECT 1 FROM "{schema}"."{table}" l WHERE {twin})'
            f"{rescue_guard}"
        )
        await conn.execute(f'DROP TABLE "{schema}"."{orphan}"')

    for attempt in range(1, _DDL_DEADLOCK_MAX_ATTEMPTS + 1):
        try:
            await _run_ddl_with_deadlock_retry(
                conn,
                operation="absorb_orphan_rows",
                schema=schema,
                table=table,
                body=absorb,
            )
            return
        except asyncpg.ForeignKeyViolationError as exc:
            # Under READ COMMITTED, EXISTS can observe a jobs row whose DELETE
            # is still in flight; the INSERT's FK check then waits on that
            # deleter and fails after it commits. Retry after rollback so the
            # next snapshot skips the committed cascade artifact cleanly.
            if (
                table == "job_events"
                and getattr(exc, "constraint_name", None) == _EVENT_JOB_FOREIGN_KEY
                and attempt < _DDL_DEADLOCK_MAX_ATTEMPTS
            ):
                continue
            if table != "job_attempts_archive":
                raise
            # A validated live FK cascades a parent delete to the live attempts,
            # but not to a crash copy absorbed afterward. Turn that late cascade
            # into the same actionable refusal as the other archive censuses.
            parents = await _extant_relations(conn, schema, _ARCHIVE_PARENT_RELATIONS)
            attempts = await _extant_relations(conn, schema, _ARCHIVE_ATTEMPT_RELATIONS)
            census = await _archive_orphan_census(
                conn,
                schema,
                parents=parents,
                attempts=attempts,
                stage="absorption",
            )
            if not census.logical_orphans:
                raise
            relations = ", ".join(f'"{schema}".{name}' for name in census.relations)
            raise TimescaleDBUnavailableError(
                "taskq migrate disable-hypertables cannot finish absorbing archive "
                f"crash copies: {census.logical_orphans} archived job attempt key(s) "
                "have no row in any archive parent table. A parent delete committed "
                "during convergence cascaded the validated live foreign key, but it "
                f"could not cascade the surviving copy. The parentless keys are in "
                f"{relations}. Export the rows you want to keep, then delete the rest "
                "and re-run `taskq migrate disable-hypertables`:\n  "
                + _archive_orphan_remediation_sql(schema, parents, census.relations)
            ) from exc


async def _converge_crashed_swaps(
    conn: asyncpg.Connection, schema: str, staging: str
) -> _CrashConvergence:
    """Complete any earlier run's crashed per-table swap — before the
    staging schema is dropped and rebuilt, and before any ``DROP SCHEMA
    CASCADE`` can touch a dependency a crash left dangling.

    The crash states, per table (live = ``{schema}.{table}``):

    * **live is the hypertable** (crash during/after the verified copy,
      before the trash rename): the swap below re-copies from scratch; a
      leftover copy is absorbed twin-first.
    * **live missing, trash present** (crash between the trash rename and
      the move-in): the trash renames BACK, any restore heap is absorbed
      twin-first, and the normal swap below redoes the move.
    * **live present and plain, trash or restore heap present** (crash
      between the move-in and the trash drop): the stranded rows are
      absorbed twin-first; a live table already holding every row just
      gets its orphan copies verified away and dropped.
    * **live missing, no trash, restore heap present** (a crash of the
      pre-rename-first ordering's DROP-before-SET window): the staging
      table moves in with the event sequence anchored in the SAME
      transaction (a writer must never see the moved-in table before its
      fresh sequence covers the heap), and the heap is absorbed twin-first;
      with no staging table left, the heap IS the recovery and renames
      into place (rows preserved; the shape is degraded, logged loudly).

    Every branch is twin-verified; nothing holding a row whose live
    twin is missing is ever dropped. ``converged`` names the tables a
    stranded state was found (and finished) for; ``debris_absorbed`` names
    the tables for which a trash or restore crash copy was present and
    absorbed into the live relation, which is what licenses the disable's
    post-convergence census (a rename-back or move-in without a heap is not
    an absorption).
    """
    # First, always: sever the staging enum dependency a crash between the
    # move-in and the retype leaves on the live jobs_archive (the reason
    # this runs before the CASCADE, not after).
    await _retype_archive_status_if_needed(conn, schema)
    converged: list[str] = []
    absorbed: list[str] = []
    for table in ("jobs_archive", "job_attempts_archive", "job_events"):
        trash = f"{table}{_TRASH_SUFFIX}"
        heap = f"{table}{_RESTORE_SUFFIX}"
        if await _table_exists(conn, schema, table):
            if await _is_hypertable(conn, schema, table):
                for orphan in (trash, heap):
                    if await _table_exists(conn, schema, orphan):
                        await _absorb_orphan_rows(conn, schema, table, orphan)
                        if table not in absorbed:
                            absorbed.append(table)
                continue
            absorbed_here = False
            for orphan in (trash, heap):
                if await _table_exists(conn, schema, orphan):
                    await _absorb_orphan_rows(conn, schema, table, orphan)
                    absorbed_here = True
            if absorbed_here:
                converged.append(table)
                absorbed.append(table)
            continue
        # The live table is missing: a crashed swap holds the rows.
        if await _table_exists(conn, schema, trash):
            # Crash between the trash rename and the move-in: rename the
            # trash back, then preserve any restore heap before the fresh
            # swap replaces it. A concurrent delete after the heap copy can
            # leave rows only in that heap, so the trash is not a superset
            # (a job_events row whose parent job is gone is a committed
            # cascade's artifact; the absorb drops it, never preserves it).
            await _run_locked_ddl_with_deadlock_retry(
                conn,
                operation="rename_trash_back",
                schema=schema,
                table=table,
                lock_schema=schema,
                lock_table=trash,
                statement=f'ALTER TABLE "{schema}"."{trash}" RENAME TO "{table}"',
            )
            if await _table_exists(conn, schema, heap):
                await _absorb_orphan_rows(conn, schema, table, heap)
                absorbed.append(table)
            converged.append(table)
            continue
        if await _table_exists(conn, schema, heap):
            # No trash: the pre-rename-first ordering died between its drop
            # and its set SCHEMA. The vanilla shape is still in the staging
            # schema when the crash left it there: move it in with the
            # event sequence anchor in the SAME transaction (a writer must
            # never see the moved-in table before its fresh sequence covers
            # the heap's ids), then absorb the heap. Without a staging table
            # the heap is the recovery: it renames into place (rows
            # preserved, shape degraded loudly).
            if await _table_exists(conn, staging, table):
                # The heap is unwritable debris, so its ceiling is read
                # before any lock; there is no trash here, so the locked
                # section is pure metadata.
                heap_max_id = (
                    await conn.fetchval(
                        f'SELECT max(id) FROM "{schema}"."{heap}" event_rows'  # noqa: S608  # Why: schema is _IDENT_RE-validated; the heap name is module-owned.
                    )
                    if table == "job_events"
                    else None
                )
                # Idempotent: drop the staging foreign keys on the staging
                # table, before the move, so the locked section stays DDL-only.
                await _drop_traveled_foreign_keys(conn, staging, table)

                async def move_staging_table_and_anchor(
                    *, table: str = table, heap_max_id: int | None = heap_max_id
                ) -> None:
                    await _lock_relation_tree(conn, staging, table, mode="ACCESS EXCLUSIVE MODE")
                    await conn.execute(f'ALTER TABLE "{staging}"."{table}" SET SCHEMA "{schema}"')
                    if heap_max_id is not None:
                        # SET SCHEMA already holds ACCESS EXCLUSIVE on the
                        # moved-in table, so no writer can reach it before
                        # this transaction commits; publication and anchor
                        # are atomic by construction.
                        await _anchor_event_id_sequence(conn, schema, max_id=heap_max_id)

                await _run_ddl_with_deadlock_retry(
                    conn,
                    operation="move_staging_table_and_anchor",
                    schema=schema,
                    table=table,
                    body=move_staging_table_and_anchor,
                )
                await _absorb_orphan_rows(conn, schema, table, heap)
                absorbed.append(table)
            else:
                await _run_locked_ddl_with_deadlock_retry(
                    conn,
                    operation="rename_restore_heap",
                    schema=schema,
                    table=table,
                    lock_schema=schema,
                    lock_table=heap,
                    statement=f'ALTER TABLE "{schema}"."{heap}" RENAME TO "{table}"',
                )
                logger.warning(
                    "hypertable-disable-recovery-degraded",
                    schema=schema,
                    table=table,
                    detail=(
                        "no staging table survived the crash; the restore heap moved into "
                        "place as-is. Every row is preserved but the shape is the hypertable's "
                        "copy, not the migrations': re-run the disable after rebuilding "
                        "the vanilla shape by hand if byte-exact shape matters."
                    ),
                )
            converged.append(table)
    return _CrashConvergence(converged=tuple(converged), debris_absorbed=tuple(absorbed))


async def _free_vanilla_names(conn: asyncpg.Connection, schema: str, trash: str) -> None:
    """Strip the trash's outbound FKs, index-backed constraints, and
    standalone indexes, and rename its owned sequence aside.

    The trash rename moves the hypertable's rows but leaves its pg_class
    names in place — and indexes and sequences share one namespace per
    schema, so the migration-built table cannot move in while the trash
    still holds the vanilla names (constraint names do not collide: they
    are per-relation). The trash is the retired copy — its ROWS are what
    the swap still needs, never its shape — so its constraints and indexes
    strip in deterministic catalog-OID order, outbound FKs first (while
    the parent lock is already held), the owned sequence renames aside,
    and the vanilla names return with the table that owns them for real.
    Table-scoped CHECK and NOT NULL constraints are skipped: they cannot
    collide on ``SET SCHEMA`` and drop with the table.
    """
    constraints = await conn.fetch(
        """
        SELECT con.conname
        FROM pg_constraint con
        JOIN pg_class t ON t.oid = con.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1 AND t.relname = $2
          AND (con.conindid <> 0 OR con.contype = 'f')
        ORDER BY (con.contype = 'f') DESC, con.oid ASC
        """,
        schema,
        trash,
    )
    for row in constraints:
        await conn.execute(
            # Why noqa S608: schema is _IDENT_RE-validated; the trash name is
            # module-owned and the constraint names are read from the
            # catalogs of the swap this module itself built, never input.
            f'ALTER TABLE "{schema}"."{trash}" DROP CONSTRAINT IF EXISTS "{row["conname"]}"'
        )
    indexes = await conn.fetch(
        """
        SELECT i.relname AS indexname
        FROM pg_index x
        JOIN pg_class i ON i.oid = x.indexrelid
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1 AND t.relname = $2
          AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.oid)
        ORDER BY i.oid ASC
        """,
        schema,
        trash,
    )
    for row in indexes:
        await conn.execute(f'DROP INDEX IF EXISTS "{schema}"."{row["indexname"]}"')
    sequences = await conn.fetch(
        """
        SELECT s.relname AS seqname
        FROM pg_class s
        JOIN pg_depend d ON d.objid = s.oid AND d.classid = 'pg_class'::regclass
        JOIN pg_class t ON t.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass
        JOIN pg_namespace n ON n.oid = s.relnamespace
        WHERE d.deptype IN ('a', 'i')
          AND s.relkind = 'S'
          AND s.relnamespace = t.relnamespace
          AND n.nspname = $1
          AND t.relname = $2
        ORDER BY s.oid ASC
        """,
        schema,
        trash,
    )
    for row in sequences:
        seqname = str(row["seqname"])
        if seqname.endswith(_TRASH_SUFFIX):
            # Already renamed aside by a crashed earlier swap; avoid double-suffixing.
            continue
        await conn.execute(
            # The rename must stay within pg_class's 63-byte name limit: the
            # suffix is 18 chars, so a sequence name longer than 45 would
            # truncate into collision. Today's only owned sequence is 17
            # (job_events_id_seq).
            f'ALTER SEQUENCE "{schema}"."{seqname}" RENAME TO "{seqname}{_TRASH_SUFFIX}"'
        )


async def _stage_recovery_copy(conn: asyncpg.Connection, schema: str, table: str) -> None:
    """Stage one table's crash-recovery copy under the copy-window lock.

    Drops a leftover restore heap and copies the live table's rows into a
    fresh ``{table}__restore`` heap, as ONE bounded-retry transaction whose
    first statement takes the schema's archive copy-window advisory lock
    (:data:`taskq.constants.ARCHIVE_COPY_WINDOW_LOCK_PURPOSE`). That lock
    is the parent-population contract's enforcement: the maintenance
    orphan-cleanup slice
    (:func:`taskq.worker._leader_shared._run_orphan_attempts_slice`) holds
    the same lock across its shape-read-to-guarded-DELETE window, so a
    recovery copy can never become visible inside a cleanup slice's
    window - without the exclusion, a copy staged after a slice's shape
    read would be invisible to the slice's already-rendered
    parent-existence guard, and a parent deleted from the live table right
    after this copy captured it would lose its attempt even though the
    copy still holds it. The staging transaction's commit is the single
    moment the copy becomes visible AND the transaction-scoped lock
    releases, which is what closes that gap; an advisory lock held by a
    different transaction than the one creating the copy would leave a
    release-to-visibility seam a slice could slip into.

    The advisory acquire is the transaction's first statement, so a
    waiting attempt holds no locks (no cycle through the advisory queue),
    and a deadlock-retried attempt re-acquires after its abort released
    the previous hold. Ordinary writers are unaffected: the staging window
    excludes only cleanup slices, never archive inserts, deletes, or
    reads, and a slice that does contend waits at most its statement
    timeout and then fails loudly through the shared breaker arms.
    """
    restore_heap = f"{table}{_RESTORE_SUFFIX}"

    async def body() -> None:
        await conn.execute(
            ADVISORY_XACT_LOCK_SQL,
            schema_lock_name(ARCHIVE_COPY_WINDOW_LOCK_PURPOSE, schema),
        )
        await conn.execute(f'DROP TABLE IF EXISTS "{schema}"."{restore_heap}"')
        await conn.execute(
            # Why noqa S608: schema is _IDENT_RE-validated; the table and copy
            # names are module-owned constants, never input.
            f'CREATE TABLE "{schema}"."{restore_heap}" AS SELECT * FROM "{schema}"."{table}"'  # noqa: S608
        )

    await _run_ddl_with_deadlock_retry(
        conn,
        operation="stage_recovery_copy",
        schema=schema,
        table=table,
        body=body,
    )


async def _restore_vanilla_table(
    conn: asyncpg.Connection,
    schema: str,
    staging: str,
    table: str,
    post_move: tuple[str, ...] = (),
) -> bool:
    """Swap one hypertable back to its vanilla self. True when swapped.

    RENAME-first, so no order of death loses rows. The vanilla shape is
    never re-typed: the staging schema holds a fresh application of the
    bundled migrations, and the swap moves the migrations' own table into
    place (``SET SCHEMA`` carries its indexes, constraints, defaults, and
    owned sequence across). The stages:

    1. The rows are copied into a bare restore heap in one atomic
       ``CREATE TABLE ... AS SELECT``, staged by
       :func:`_stage_recovery_copy` under the schema's archive copy-window
       advisory lock so no maintenance orphan-cleanup slice can be between
       its parent-population discovery and its guarded DELETE when the
       copy becomes visible. This exercises the full read path
       (compressed chunks decompress) before any name moves; a copy that
       cannot be read back fails loudly while the hypertable is still
       intact. For ``job_events``, the restore heap's ``max(id)`` is read
       for sequence anchoring.
    2. The metadata swap runs in one bounded-retry transaction: direct
       outbound FK parents and the hypertable plus its inheritance
       descendants are pre-locked, the
       event id ceiling across the restore heap, current source, and retired
       source sequence is captured for ``job_events``, the hypertable
       RENAMES to ``{table}__hypertable_trash``, the trash's vanilla names
       are freed, the migration-built table moves into the freed name still
       EMPTY, *post_move* runs (the metadata-only enum retype on the empty
       moved-in ``jobs_archive``), and the event id sequence re-anchors
       past the captured maximum. One atomic commit closes the live
       ``id = 1`` publication window between ``SET SCHEMA`` and the anchor,
       and no row work of any size runs under the swap's locks.
    3. The rows return from the trash, then both copies are twin-verified
       and absorbed. That twin proof, not a point-in-time count that
       concurrent writes can immediately make stale, is the no-loss guarantee
       while the restored table accepts writes. A row committed between the
       restore-heap copy and the rename landed in the trash. A row deleted after
       the heap copy is an authoritative delete: a ``job_events`` row whose parent job
       is gone is a committed cascade's artifact, dropped with the heap
       (:func:`_event_row_parent_exists`); an archive row the expiry
       sweep took is preserved from the heap instead. No copy is dropped
       while any of its rescuable rows lacks a live twin, and the next
       disable's crash convergence (:func:`_converge_crashed_swaps`)
       finishes the move with the same guarantees.

    In autocommit mode, stage 2 commits its short ``ACCESS EXCLUSIVE``
    metadata swap before stage 3 returns rows and absorbs the copies, and
    stage 1's staging transaction (leftover drop, copy, and its copy-window
    advisory lock) commits before any name moves. Inside a caller-owned
    transaction, stage 2 runs as a savepoint and stage 3 runs inside the
    same caller transaction so committing leaves every table plain, fully
    populated, and free of recovery debris (with the transaction's locks -
    stage 1's copy-window advisory lock included - held until the outer
    commit or rollback). The
    swap's ``max(id)`` capture reads with READ COMMITTED statement
    snapshots, so :func:`disable_hypertables` refuses a stable-snapshot
    caller transaction before any writes.

    Orphan-cleanup window wiring differs between the two copies. Stage 1's
    restore heap is created under the schema's archive copy-window advisory
    lock, which every maintenance orphan-cleanup slice also holds across its
    shape-read-to-guarded-DELETE window, so a ``__restore`` heap cannot be
    staged inside that window. Stage 2's ``ALTER TABLE ... RENAME`` produces
    the ``__hypertable_trash`` without taking the copy-window lock; it is
    serialized against a cleanup slice by the slice's root ``ACCESS SHARE``
    table lock on the live table, which conflicts with the rename's
    ``ACCESS EXCLUSIVE`` lock (pre-locked by :func:`_lock_relation_tree`
    below): a slice either sees the trash in its shape read after the swap
    commits, or holds its table lock so the rename waits until the slice
    commits.
    """
    if not await _is_hypertable(conn, schema, table):
        return False
    trash = f"{table}{_TRASH_SUFFIX}"
    restore_heap = f"{table}{_RESTORE_SUFFIX}"
    await _stage_recovery_copy(conn, schema, table)
    restore_heap_max_id: int | None = None
    if table == "job_events":
        restore_heap_max_id = await conn.fetchval(
            f'SELECT max(id) FROM "{schema}"."{restore_heap}"'  # noqa: S608
        )
    # The widened-uniqueness pre-flight, before any name moves.
    await _refuse_vanilla_key_duplicates(conn, schema, table, restore_heap)
    twin = _TWIN_MATCH[table]

    async def _swap_metadata() -> None:
        await _lock_relation_tree(conn, schema, table, mode="ACCESS EXCLUSIVE MODE")
        event_max_id: int | None = None
        if table == "job_events":
            source_max_id = await conn.fetchval(
                f'SELECT max(id) FROM "{schema}"."{table}"'  # noqa: S608  # Why: module-owned identifiers only.
            )
            source_sequence_ceiling: int | None = None
            source_sequence_name = await _owned_id_sequence_name(conn, schema, table)
            if source_sequence_name is not None:
                source_sequence = await conn.fetchrow(
                    # Why noqa S608: schema is _IDENT_RE-validated; the sequence
                    # name comes from pg_catalog for the locked source table.
                    f'SELECT last_value, is_called FROM "{schema}"."{source_sequence_name}"'  # noqa: S608
                )
                assert source_sequence is not None
                source_sequence_ceiling = _sequence_forward_ceiling(source_sequence)
            # Cover rows left only in the heap and allocations whose rows were
            # deleted before the copy: max(id) alone would reissue those IDs.
            event_max_id = max(
                (
                    candidate
                    for candidate in (
                        restore_heap_max_id,
                        source_max_id,
                        source_sequence_ceiling,
                    )
                    if candidate is not None
                ),
                default=None,
            )
        # RENAME takes ACCESS EXCLUSIVE on the root table (pre-locked above).
        # The trash does not take the archive copy-window advisory lock; a
        # maintenance orphan-cleanup slice's root ACCESS SHARE table lock
        # serializes against this rename instead, so the trash appears either
        # before the slice's shape read or after its commit, never inside its
        # shape-read-to-guarded-DELETE window.
        await conn.execute(f'ALTER TABLE "{schema}"."{table}" RENAME TO "{trash}"')
        await _free_vanilla_names(conn, schema, trash)
        await conn.execute(f'ALTER TABLE "{staging}"."{table}" SET SCHEMA "{schema}"')
        for statement in post_move:
            await conn.execute(statement)
        if table == "job_events":
            await _anchor_event_id_sequence(conn, schema, max_id=event_max_id)

    await _run_ddl_with_deadlock_retry(
        conn,
        operation="swap_table_metadata",
        schema=schema,
        table=table,
        body=_swap_metadata,
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{table}" '  # noqa: S608  # Why: module-owned identifiers only.
        f'SELECT o.* FROM "{schema}"."{trash}" o '
        f'WHERE NOT EXISTS (SELECT 1 FROM "{schema}"."{table}" l WHERE {twin})'
    )
    # The absorbs' atomic twin-guarded inserts are the no-loss proof. A count
    # before them would go stale when a retention sweep deletes a returned row.
    for orphan in (trash, restore_heap):
        await _absorb_orphan_rows(conn, schema, table, orphan)
    return True


async def disable_hypertables(
    conn: asyncpg.Connection,
    *,
    schema: str,
    settings: WorkerSettings,
    _pg_capabilities: PgCapabilities | None = None,
) -> HypertableReport:
    """The mirror of :func:`enable_hypertables`: every hypertable back to
    its plain vanilla self, every row preserved, every traded-away
    behavior restored.

    Runs inside the caller's transaction/lock context exactly like
    :func:`enable_hypertables` (the ``taskq migrate up`` deploy step owns
    the migration advisory lock) and is idempotent: already-plain tables
    are skipped, already-absent policies remove as no-ops, and a second
    full run converges to the same report. In autocommit mode (used by the
    CLI), each table's short metadata swap commits before its rows return
    and its copies are absorbed. Inside a caller-owned transaction, the
    swap, row return, absorption, and foreign-key restores all run inside
    the caller's transaction (as savepoints) so committing leaves all
    three tables plain, fully populated, and free of recovery debris (with
    locks held until the outer commit or rollback). A caller-owned
    transaction must be READ COMMITTED: a stable-snapshot transaction
    cannot see rows committed while the swap's lock was pending (the
    ``max(id)`` capture) or during the copy window (row return and orphan
    absorption), so it is refused before any write and leaves the schema
    untouched. The gate mirrors enable's
    zero-SQL contract inverted: with ``settings.timescaledb_hypertables``
    still true this returns immediately having issued ZERO statements —
    the operator flips the flag off first, then disables; a run against
    a server without the extension is equally a no-op (vanilla servers
    have nothing to disable).

    The mechanics per hypertable: the vanilla shape is cloned from a
    scratch schema (``{schema}__vanilla``) that the bundled migrations
    themselves build fresh (never re-typed by hand, so it cannot drift
    from the migrations), the rows are copied out into a restore heap, the
    hypertable RENAMES to ``{table}__hypertable_trash`` (metadata-only:
    from that moment the rows exist in two places and the vanilla name is
    free), the migration-built table moves into place (``SET SCHEMA``,
    carrying its indexes, constraints, defaults, and owned sequence), the
    rows return from the trash twin-verified (a row committed mid-swap is
    caught too), and only then are the trash and the restore heap dropped,
    never while a rescuable row of theirs lacks a live twin (an event row
    whose parent job a committed cascade delete already took is that
    delete's artifact, and is dropped, not resurrected). The vanilla
    behaviors (the bare primary keys, the ``job_attempts_archive`` foreign
    key and its cascade, the ``job_events -> jobs`` foreign key in its
    ``NOT VALID``-then-``VALIDATE`` two steps, and the event id sequence's
    position) are restored unconditionally and idempotently afterward. The
    in-memory
    twins need nothing: vanilla semantics are the default, so there is
    nothing to disable but the schema.

    Crash safety is structural, not procedural: no copy is dropped while
    any of its rows lacks a live twin, so a crashed run leaves every row in
    a live table or a recoverable trash or heap copy. The next disable's
    :func:`_converge_crashed_swaps` finishes every crashed table's move
    under the same twin verification before any ``DROP SCHEMA
    CASCADE``, the one statement that could ever destroy a dependency a
    crash left dangling. The staging schema is
    dropped on the success path; a crashed run leaves it behind and the
    re-run cleans it up only after the convergence has finished with it.

    The report is the mirror reading of :class:`HypertableReport`:
    ``converted`` lists the tables returned to plain by this run,
    ``retention_policies`` the ``table:interval`` strings of the
    retention policies REMOVED (intervals read from the registered jobs'
    own configs before removal), ``compression_policies`` the tables
    whose compression policies were removed,
    ``archive_foreign_key_restored`` is True when this run added or
    validated ``job_attempts_archive_job_id_fkey`` (including on
    already-plain tables), and ``decompression_guc_warning`` is always
    None (nothing was adopted).

    The archive orphan preflight runs before any policy is removed and
    before any table is renamed (only the recovery anchor's forward-only
    sequence move can precede it, touching no row): a parentless
    ``job_attempts_archive``
    row (pre-existing or direct-SQL attempts from before the explicit
    no-FK deleter, or while a failed earlier disable left no key, and the
    conversion has no foreign key to stop them) would otherwise surface as
    a ForeignKeyViolationError after the swaps had committed, stranding
    exactly the tables this run was restoring. See
    :func:`_refuse_effective_archive_orphans` for the population the census
    covers and :func:`_restore_archive_attempts_foreign_key` for the locked
    final check.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    if settings.timescaledb_hypertables:
        # The flag gate, mirrored: the operator flips the flag off
        # first. A zero-statement no-op, like enable's flag-off path.
        return HypertableReport()

    capability = await probe_timescale_capability(conn)
    if not capability.installed:
        # A vanilla server: nothing to disable, nothing to issue.
        return HypertableReport()
    if not capability.preloaded:
        raise TimescaleDBUnavailableError(
            "disabling hypertables requires TimescaleDB to be loadable: the "
            "extension is installed but absent from shared_preload_libraries, "
            "so the hypertable DDL this disable must run cannot execute. "
            "Restore the preload (and restart) before disabling."
        )
    if conn.is_in_transaction():
        isolation = await conn.fetchval(
            "SELECT pg_catalog.current_setting('transaction_isolation')"
        )
        if isolation != "read committed":
            raise TimescaleDBUnavailableError(
                f"disable_hypertables requires a read committed caller "
                f"transaction: the connection is in a {isolation} transaction. "
                "The swap anchors the event id sequence with max(id) reads that "
                "must see rows committed while its lock was pending, and row "
                "return and orphan absorption must see rows committed during the "
                "copy window; a stable snapshot cannot see them. Commit or roll "
                "back, then run disable_hypertables in autocommit or in a "
                "read committed transaction (async with conn.transaction():)."
            )

    # A legacy crashed swap can leave a plain event table's sequence below an
    # id held only by its restore heap. Anchor FIRST, before the potentially
    # long archive census and before convergence opens the heap to
    # absorption: every id a writer allocates from here on already sits above
    # every copy. The anchor moves only the sequence, forward-only, so a
    # census refusal below still leaves every table, row, and policy
    # untouched.
    await _anchor_plain_event_sequence_over_crash_copies(conn, schema)
    # Preflight census: refuse before any policy removal, staging build or
    # swap, so a refusal leaves the converted (or half-restored) schema's
    # tables, rows, and policies byte-identical.
    await _refuse_effective_archive_orphans(conn, schema)
    retention_removed, compression_removed = await _remove_registered_policies(
        conn, schema, mode=await _classify_storage_mode(conn, capability)
    )

    staging = _vanilla_staging_schema(schema)
    # Crash convergence first - before any DROP SCHEMA CASCADE (the one
    # statement that could destroy a dependency a crash left dangling, the
    # staging enum type a half-moved jobs_archive still types its status
    # with) and before the migrations rebuild the staging schema: every
    # crashed table's stranded rows are twin-verified into their live
    # table here, or the trash renames back and the swap below redoes it.
    convergence = await _converge_crashed_swaps(conn, schema, staging)
    if any(
        table in convergence.debris_absorbed for table in ("jobs_archive", "job_attempts_archive")
    ):
        # Post-convergence census: crash convergence absorbed crash copies
        # into the live archive tables, so census the live population again
        # before a fresh staging swap starts. Conditional on an actual
        # absorption: an unconditional scan would read the whole archive on
        # every clean disable for a state that cannot exist then.
        live_orphans = await _live_archive_orphan_count(conn, schema, stage="post-convergence")
        if live_orphans:
            raise TimescaleDBUnavailableError(
                _live_archive_orphan_refusal(
                    schema,
                    live_orphans,
                    "Registered TimescaleDB policies were already removed before "
                    "crash convergence (row-level retention sweeps continue to run). "
                    "The crash-recovery copies this run absorbed are part of the "
                    "live tables now, and the disable stops here before starting "
                    "a fresh swap.",
                )
            )
    # A crashed earlier run's leftovers go last; the convergence above
    # guarantees nothing of value depends on the staging schema (its
    # tables are the migrations' own rowless output — the rows always
    # live in the trash/heap/live tables of this schema). The migrations
    # rebuild the staging schema from zero below.
    await conn.execute(f'DROP SCHEMA IF EXISTS "{staging}" CASCADE')
    await apply_pending(
        conn,
        schema=staging,
        prefer_sql=role_reaches_pooler(settings, direct_role=True),
        _pg_capabilities=_pg_capabilities,
        # Inside a caller-owned transaction the CONCURRENTLY index drops cannot
        # run; the scratch schema is private and empty, so the plain form is
        # equivalent and a savepoint keeps the caller's transaction intact.
        _transactional_scratch=conn.is_in_transaction(),
    )
    # The staged tables' foreign keys point at the staging schema's own
    # jobs / jobs_archive; dropped here so the moved-in tables carry no
    # reference into a schema that is about to be dropped. The real ones
    # come back against this schema's tables in the behavior restore.
    await _drop_traveled_foreign_keys(conn, staging, "job_events")
    await _drop_traveled_foreign_keys(conn, staging, "job_attempts_archive")
    restored: list[str] = []
    for table in ("jobs_archive", "job_attempts_archive", "job_events"):
        # The retype runs inside the swap transaction, on the moved-in table
        # while it is still empty (metadata-only shape work under the lock).
        post_move = (_archive_status_retype_sql(schema, schema),) if table == "jobs_archive" else ()
        if await _restore_vanilla_table(
            conn,
            schema,
            staging,
            table,
            post_move,
        ):
            restored.append(table)
    # Unconditional and idempotent: converges a crashed mid-swap run too.
    archive_fk_restored = await _restore_vanilla_behaviors(conn, schema)
    await conn.execute(f'DROP SCHEMA IF EXISTS "{staging}" CASCADE')

    report = HypertableReport(
        converted=tuple(dict.fromkeys((*restored, *convergence.converged))),
        retention_policies=retention_removed,
        compression_policies=compression_removed,
        archive_foreign_key_restored=archive_fk_restored,
    )
    if restored or convergence.converged:
        logger.info(
            "hypertables-disabled",
            schema=schema,
            restored=list(restored),
            crash_recovered=list(convergence.converged),
            retention_policies=list(retention_removed),
            compression_policies=list(compression_removed),
            archive_foreign_key_restored=archive_fk_restored,
        )
    return report

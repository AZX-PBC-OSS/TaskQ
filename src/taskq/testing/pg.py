from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, NamedTuple, cast
from uuid import UUID

from taskq._ids import new_uuid
from taskq._json import (
    check_no_nul_str,
    dumps_jsonb_str,
    dumps_str,
    jsonb_values_equal,
    loads,
    normalize_jsonb_value,
)
from taskq.actor import ActorRef
from taskq.actor_config import (
    ACTOR_CONFIG_INSERT_COLUMNS,
    ACTOR_CONFIG_INSERT_SELECT_SQL,
    Unset,
    actor_config_from_ref,
    encode_actor_tags_json,
)
from taskq.backend._protocol import (
    _QUEUE_NAME_MAX_CHARS,  # pyright: ignore[reportPrivateUsage]  # Why: the queue name's btree bound governs the actor name's too (jobs.actor rides the same composite dispatch indexes); one constant, no drift.
    ConnLike,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: single canonical queue-name validator, shared with the enqueue and actor chokepoints so a seeded queue cannot be one production rejects.
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the canonical identifier regex rather than redefining
    BIGINT_MAX,
    DEFAULT_ARCHIVE_RETENTION,
    DEFAULT_PRUNE_BATCH_SIZE,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    require_schema,
)
from taskq.testing.assertions import parse_detail
from taskq.types import ArchiveExpiryResult, PruneResult

if TYPE_CHECKING:
    import asyncpg
    from asyncpg.pool import PoolConnectionProxy

    type _Conn = asyncpg.Connection | PoolConnectionProxy

__all__ = [
    "DEFAULT_ACTORS",
    "SCHEMA_DROP_TIMEOUT_SECS",
    "ArchiveExpiryResult",
    "JobTriple",
    "PruneResult",
    "RowVisitCounter",
    "create_pending_job",
    "create_running_job",
    "create_worker",
    "create_workered_running_job",
    "drop_schema_bounded",
    "get_job_triple",
    "install_row_visit_counter",
    "parse_detail",
    "prune_terminal_jobs",
    "read_row_visits",
    "reset_schema",
    "seed_actors",
    "setup_running_job",
    "truncate_schema",
]

# Role the row-visit counter runs statements as. Row-level security is
# bypassed for a table's owner and for superusers, so a counting policy
# only fires for an ordinary role. Cluster-wide (roles are not
# schema-scoped) and reused across tests; the policy and sequence that
# actually isolate one test from another are per schema.
#
# The role is created, never dropped. A teardown that dropped it would
# break any concurrent worker sitting between a ``set role`` and the
# matching ``reset role``, and the suite's xdist workers share one
# cluster. Creation itself is safe under that concurrency:
# :func:`install_row_visit_counter` serialises it with a
# transaction-scoped advisory lock, because a check-then-create inside a
# single do block is atomic per statement but not across connections.
ROW_VISIT_COUNTER_ROLE = "taskq_row_visit_probe"


async def _create_worker(
    conn: _Conn,
    schema: str,
    worker_id: UUID,
    *,
    queues: Sequence[str] | None = None,
    last_seen_at: datetime | None = None,
) -> None:
    """Insert a worker row used by integration tests that exercise leader
    election or per-attempt history (both still FK to workers(id)).
    ``jobs.locked_by_worker`` is not an FK, so
    tests that only dispatch/lock jobs do not strictly need this, it is
    kept for tests that also write ``job_attempts`` or ``maintenance_leader``.

    ``queues`` defaults to ``["default"]``; an explicitly empty sequence is
    preserved so tests can seed an empty-queue worker. A bare string is
    rejected rather than split into one queue per character. ``last_seen_at``
    must be timezone-aware when given (a naive value raises ``ValueError``
    before any SQL runs); when omitted the database stamps ``now()``.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    if isinstance(queues, str):
        raise TypeError("queues must be a sequence of queue names, not a single string")
    if last_seen_at is not None and (
        last_seen_at.tzinfo is None or last_seen_at.utcoffset() is None
    ):
        raise ValueError(
            f"last_seen_at must be timezone-aware, got naive datetime {last_seen_at!r}"
        )
    await conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, last_seen_at) '  # noqa: S608  # Why: schema is _IDENT_RE-validated; every value is $N-bound.
        "VALUES ($1, $2, $3, $4, COALESCE($5::timestamptz, now()))",
        worker_id,
        "test-host",
        12345,
        # Fresh list: any Sequence[str] binds cleanly and caller-held
        # lists are never aliased into the row.
        list(queues) if queues is not None else ["default"],
        last_seen_at,
    )


create_worker = _create_worker

# Default actor_config rows seeded into every test schema.
# The dispatch CTE requires explicit rows in actor_config, even uncapped
# actors need an entry.  Test authors can override via seed_actors() or
# pass their own list to reset_schema().
DEFAULT_ACTORS: tuple[str, ...] = (
    "actor_a",
    "actor_b",
    "actor_c",
    "A",
    "C",
    "X",
    "test_actor",
    "_progress_redis_hundred",
    "_progress_redis_single",
    "_progress_redis_three",
)

# Tables truncated by truncate_schema() in FK-safe cascade order.
# job_attempts_archive is listed before jobs_archive: on vanilla Postgres
# the CASCADE from jobs_archive would reach it anyway, but the optional
# hypertable mode drops that foreign key (no table may reference a
# hypertable), so the explicit entry keeps the reset complete in both
# modes. schema_migrations is excluded, migration metadata is not test data.
_TRUNCATE_TABLES: tuple[str, ...] = (
    # The workflow ledger tables (01.00.24) are FK-less by design (the
    # no-FK decision), so the CASCADE below never reaches them: they are
    # truncated explicitly, in child-first order, or a workflow-scoped
    # suite inherits the previous test's ledger rows. wf_signals and
    # wf_node_progress (01.00.28/01.00.29) are FK-less the same way —
    # unlisted, their rows survive the reset as orphans (the jobs
    # truncate strands them), and the retention arms' orphan-root leg
    # turns last test's rows into this test's phantom deletes.
    "wf_outbox",
    "wf_join_fire",
    "wf_step_ledger",
    "wf_edge",
    "wf_signals",
    "wf_node_progress",
    # wf_node_stream (01.00.29_01) is FK-less like its ledger kin — and
    # it was missing from this list once — the gap was live:
    # a dead node's ring survived the reset, the last test's rows
    # leaked into the next test's counts. The stream channel truncates
    # with the state channel or not at all.
    "wf_node_stream",
    # The cross-run step cache is FK-less like its ledger kin (the
    # no-FK decision) — the CASCADE never reaches it; a cache-asserting
    # suite must not see the previous test's entries.
    "wf_step_cache",
    # The rootless walks' persisted cursors (01.00.36_01) are mutable
    # test state: a cursor advanced by one test would bias the next
    # test's walk. The migration seeds the per-arm rows; after a
    # truncate a walk answers NULL-cursor = from-the-start and re-seeds
    # the row through its own upsert (the job_events_prune_state
    # precedent's reset contract).
    "wf_rootless_sweep_state",
    # The 42_01 capacity/rotation records are mutable test state like the
    # rootless cursors: a capacity row or a rotation cursor advanced by
    # one test must not leak into the next test's counts or walk.
    # Truncating the rotation drops its seeded singleton; the rotation
    # write re-seeds it through its own upsert (the rootless cursors'
    # reset contract).
    "wf_emit_capacity",
    "wf_emit_intent_rotation",
    "reservation_slots",
    "rate_limit_window_entries",
    "rate_limit_buckets",
    # The formal DLQ (01.00.48_01) is FK-less by design — it references jobs by
    # id, not by a foreign key — so the CASCADE below never reaches it: unlisted,
    # every DLQ suite would inherit the previous test's episodes and the
    # open-source partial unique index would refuse the next failure capture.
    "dead_letter_entries",
    "cron_schedules",
    "job_attempts_archive",
    "jobs_archive",
    "jobs",
    # Managed batch rows are FK-less, so the jobs truncate does not reach them.
    "batches",
    "workers",
    "actor_config",
    "queues",
    # The placement-fence marker table is FK-less (a probe must not need a
    # queues row), so truncating queues does not reach it without this entry;
    # a leftover marker would fence a recreated queue in the next test.
    "queue_retirement_fences",
    # The assignment-fence marker table is FK-less the same way, and
    # TRUNCATE does not fire the row-level DELETE trigger that maintains
    # it: unlisted, a marker left by an earlier test's assignment would
    # survive the actor_config truncate and refuse the next test's
    # retirement of the recreated queue.
    "queue_assignment_fences",
    # The per-actor assignment marker is FK-less the same way, and TRUNCATE
    # does not fire the row-level DELETE trigger that maintains it: unlisted,
    # a marker left by an earlier test's assignment would survive the
    # actor_config truncate and let the next test's snapshot-isolated guard
    # discover a committed assignment that no longer exists.
    "actor_assignment_fences",
    # The admin audit trail is test data like any other: a suite that
    # asserts "exactly one row" after one mutation must not see the
    # previous test's rows. Truncating it is also the per-test story an
    # audit-asserting suite needs; nothing else reads it.
    "admin_audit",
    # The event-prune watermark is mutable test state too: a retention-gap
    # pin asserts a cursor reads 0 before its own deleter ran, so the
    # previous test's advanced bound must not leak. The migration seeds the
    # singleton row; after a truncate the read path answers 0 (NULL row)
    # and the next deleter re-seeds it through its upsert.
    "job_events_prune_state",
)


_migrated_triggers: dict[
    tuple[str, str, datetime],
    tuple[tuple[int, int], frozenset[tuple[str, str]]],
] = {}
"""Per-(database, schema, server_start) trigger set as the migrations left it.

Keyed by ``(current_database(), schema, pg_postmaster_start_time())`` and
stamped with ``(db_oid, schema_oid)`` so separate databases sharing a schema
name, a dropped-and-recreated database/schema reusing the same name, or
concurrent disposable containers with identical names and OIDs never share,
thrash, or poison each other's snapshot.

A test that installs a trigger, a commit-time constraint trigger to make
a COMMIT fail, say, changes the schema's DDL, which no TRUNCATE undoes.
The next test on the module's shared schema then meets a rule it never
asked for, so its failure reads as a defect in the code under test.  The
snapshot is what lets a reset put the DDL back.
"""


async def _reset_triggers(conn: _Conn, schema: str) -> None:
    """Drop triggers on the dynamic tables that the migrations did not
    install, restoring the schema's DDL to its migrated state.

    The first call for a ``(database, schema)`` instance records the
    migrated set instead, it runs in per-test setup, before any test body
    can add one.

    The trigger and table names come from the catalog and are interpolated
    into the DROP, so they pass the project's identifier validation first
    (the same rule every user-sourced identifier follows): a name the rule
    cannot admit fails loudly here rather than being interpolated raw ,
    a quote inside it would break out of the quoted identifier.
    """
    rows = await conn.fetch(
        "SELECT d.datname AS db_name, d.oid AS db_oid, n.oid AS schema_oid, "
        "pg_postmaster_start_time() AS server_start, "
        "trg.table_name, trg.trigger_name "
        "FROM pg_database d "
        "JOIN pg_namespace n ON n.nspname = $1 "
        "LEFT JOIN LATERAL ("
        "  SELECT c.relname AS table_name, t.tgname AS trigger_name "
        "  FROM pg_class c "
        "  JOIN pg_trigger t ON t.tgrelid = c.oid "
        "  WHERE c.relnamespace = n.oid "
        "    AND NOT t.tgisinternal "
        "    AND c.relname = ANY($2::text[])"
        ") trg ON true "
        "WHERE d.datname = current_database()",
        schema,
        list(_TRUNCATE_TABLES),
    )
    if not rows:
        return
    server_start = rows[0]["server_start"]
    if not isinstance(server_start, datetime):
        raise TypeError(
            f"expected datetime for pg_postmaster_start_time(), got {type(server_start)!r}"
        )
    key = (str(rows[0]["db_name"]), schema, server_start)
    instance_stamp = (int(rows[0]["db_oid"]), int(rows[0]["schema_oid"]))
    present = {
        (str(row["table_name"]), str(row["trigger_name"]))
        for row in rows
        if row["table_name"] is not None and row["trigger_name"] is not None
    }
    cached = _migrated_triggers.get(key)
    if cached is None or cached[0] != instance_stamp:
        _migrated_triggers[key] = (instance_stamp, frozenset(present))
        return
    migrated = cached[1]
    extra = sorted(present - migrated)
    # Validate the whole drop list before issuing any drop: a reset that
    # fails halfway leaves the schema in neither state.
    for table, trigger in extra:
        if not _IDENT_RE.match(table) or not _IDENT_RE.match(trigger):
            raise ValueError(f"invalid trigger identifier {trigger!r} on table {table!r}")
    for table, trigger in extra:
        await conn.execute(f'DROP TRIGGER "{trigger}" ON "{schema}"."{table}"')


async def truncate_schema(conn: _Conn, schema: str) -> None:
    """Truncate all dynamic tables in FK-safe order using CASCADE, and drop
    triggers a previous test added to them.

    Leaves ``schema_migrations`` intact.  Safe to call repeatedly.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    from asyncpg.exceptions import UndefinedTableError

    targets = ", ".join(f'"{schema}"."{table}"' for table in _TRUNCATE_TABLES)
    try:
        await conn.execute(f"TRUNCATE TABLE {targets} CASCADE")
    except UndefinedTableError:
        if conn.is_in_transaction():
            raise
        existing_rows = await conn.fetch(
            "SELECT c.relname AS table_name "
            "FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND c.relname = ANY($2::text[])",
            schema,
            list(_TRUNCATE_TABLES),
        )
        existing_set = {str(row["table_name"]) for row in existing_rows}
        existing_tables = [table for table in _TRUNCATE_TABLES if table in existing_set]
        if not existing_tables:
            raise
        partial_targets = ", ".join(f'"{schema}"."{table}"' for table in existing_tables)
        await conn.execute(f"TRUNCATE TABLE {partial_targets} CASCADE")
    await _reset_triggers(conn, schema)
    # The 42_01 rotation singleton is migration-seeded state (its
    # truncation is this reset's own completeness — the capacity records
    # above are mutable test state). The preflight's whole-object-set
    # check refuses until the row exists, so the reset restores it here
    # (the rootless cursors' own reset contract: the migration seeds the
    # rows, the truncate drops them, the reset/walk re-seed). Guarded on
    # the table's existence in a single DO block so a pre-42_01 schema is a
    # zero-error no-op (safe inside an open transaction) and full schemas
    # pay one round-trip instead of a regclass probe plus an INSERT.
    await conn.execute(
        "DO $$ BEGIN "  # noqa: S608  # Why: validated schema identifier; all values are literals.
        f"""IF to_regclass('"{schema}".wf_emit_intent_rotation') IS NOT NULL THEN """
        f"""EXECUTE 'INSERT INTO "{schema}".wf_emit_intent_rotation (id) VALUES (true) """
        "ON CONFLICT (id) DO NOTHING'; "
        "END IF; "
        "END $$"
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class _ActorSeedRow:
    """One ``actor_config`` row exactly as a seed will persist it.

    Carries the fourteen declared persisted columns in statement/bind order
    (omitting server-stamped ``updated_at``, dispatch-maintained
    ``last_claimed_at``, and the code-only ``capacity_owner`` policy).
    ``metadata`` is held in its JSON-normalized form (the shape a stored
    ``jsonb`` reads back as), so two rows that would persist the same
    document compare equal whatever key order they were declared in.
    ``actor_tags`` is a tuple like the declaration's, so a stored list and a
    requested tuple compare equal.
    """

    actor: str
    max_concurrent: int | None
    max_pending: int | None
    queue: str
    result_ttl: float | None
    metadata: dict[str, object]
    retry_base: timedelta | None
    retry_cap: timedelta | None
    retry_backoff: str | None
    retry_jitter: float | None
    max_attempts: int
    retry_kind: str
    default_priority: int | None
    actor_tags: tuple[str, ...] | None

    @classmethod
    def from_record(cls, record: asyncpg.Record) -> _ActorSeedRow:
        """Build a row from a stored ``actor_config`` record, with JSONB parsed."""
        return cls(
            actor=str(record["actor"]),
            max_concurrent=record["max_concurrent"],
            max_pending=record["max_pending"],
            queue=str(record["queue"]),
            result_ttl=record["result_ttl"],
            metadata=loads(record["metadata"]),
            retry_base=record["retry_base"],
            retry_cap=record["retry_cap"],
            retry_backoff=record["retry_backoff"],
            retry_jitter=record["retry_jitter"],
            max_attempts=record["max_attempts"],
            retry_kind=str(record["retry_kind"]),
            default_priority=record["default_priority"],
            actor_tags=None
            if record["actor_tags"] is None
            else tuple(str(tag) for tag in record["actor_tags"]),
        )


_ACTOR_SEED_COLUMNS: Final[tuple[str, ...]] = tuple(f.name for f in fields(_ActorSeedRow))
"""The fourteen declared persisted columns in statement/bind order."""

_ACTOR_SEED_COLUMN_LIST: Final[str] = ", ".join(_ACTOR_SEED_COLUMNS)

_SEEDED_COLUMNS: Final[tuple[str, ...]] = tuple(
    column for column in _ACTOR_SEED_COLUMNS if column != "actor"
)
"""The row's payload columns; ``actor`` is its key, not a payload value."""

_INSERT_ACTOR_CONFIG_SQL: Final[str] = (
    f"{ACTOR_CONFIG_INSERT_SELECT_SQL}\nON CONFLICT (actor) DO NOTHING"
)

_INSERT_LEGACY_ACTOR_CONFIG_SQL: Final[str] = (
    'INSERT INTO "{schema}".actor_config (actor, queue)\n'
    "SELECT actor, queue\n"
    "FROM unnest($1::text[], $2::text[]) AS t(actor, queue)\n"
    'ORDER BY actor COLLATE "C"\n'
    "ON CONFLICT (actor) DO NOTHING"
)


def _legacy_actor_seed_row(actor: str) -> _ActorSeedRow:
    """The minimal row a bare actor name persists, matching the DDL defaults."""
    return _ActorSeedRow(
        actor=actor,
        max_concurrent=None,
        max_pending=None,
        queue="default",
        result_ttl=None,
        metadata={},
        retry_base=None,
        retry_cap=None,
        retry_backoff=None,
        retry_jitter=None,
        max_attempts=3,
        retry_kind="transient",
        default_priority=None,
        actor_tags=None,
    )


def _normalized_metadata(metadata: Mapping[str, object]) -> dict[str, object]:
    """The metadata as ``jsonb`` reads it back, validated before any SQL runs.

    The round trip keeps JSONB document semantics: a key-reordered
    declaration collapses onto the same row, and a NUL or an unencodable
    value is rejected here rather than surfacing from inside the INSERT (or,
    worse, after ``reset_schema`` has already truncated the schema).
    """
    return normalize_jsonb_value(dict(metadata))


def _declared_capacity(value: int | Unset | None) -> int | None:
    """Normalize the omitted-capacity sentinel to SQL ``NULL``."""
    return None if isinstance(value, Unset) else value


def _actor_seed_row_from_ref(ref: ActorRef[Any, Any]) -> _ActorSeedRow:
    """The row an ``ActorRef`` declaration persists, via the boot-time carrier.

    ``actor_config_from_ref`` is the worker bootstrap's own projection, so a
    seeded row cannot drift from the row that boot would write.
    """
    config = actor_config_from_ref(ref)
    return _ActorSeedRow(
        actor=config.actor,
        max_concurrent=_declared_capacity(config.max_concurrent),
        max_pending=_declared_capacity(config.max_pending),
        queue=config.queue,
        result_ttl=config.result_ttl,
        metadata=_normalized_metadata(config.metadata),
        retry_base=config.retry_base,
        retry_cap=config.retry_cap,
        retry_backoff=config.retry_backoff,
        retry_jitter=config.retry_jitter,
        max_attempts=config.max_attempts,
        retry_kind=config.retry_kind,
        default_priority=config.default_priority,
        actor_tags=config.actor_tags,
    )


def _actor_seed_field_differs(name: str, existing: _ActorSeedRow, requested: _ActorSeedRow) -> bool:
    """Whether one persisted payload column differs; metadata compares as JSON."""
    if name == "metadata":
        return not jsonb_values_equal(existing.metadata, requested.metadata)
    return getattr(existing, name) != getattr(requested, name)


def _differing_actor_seed_fields(
    existing: _ActorSeedRow, requested: _ActorSeedRow
) -> tuple[str, ...]:
    """Every persisted payload column whose value differs, in column order."""
    return tuple(
        name for name in _SEEDED_COLUMNS if _actor_seed_field_differs(name, existing, requested)
    )


def _describe_actor_seed_conflict(existing: _ActorSeedRow, requested: _ActorSeedRow) -> str:
    """Name the differing columns with both values, for a fail-closed error."""
    return "; ".join(
        f"{name} (existing {getattr(existing, name)!r}, requested {getattr(requested, name)!r})"
        for name in _differing_actor_seed_fields(existing, requested)
    )


def _resolve_actor_seed_rows(actors: object) -> tuple[_ActorSeedRow, ...]:
    """Resolve actor names and refs into the exact rows a seed will persist.

    An :class:`~taskq.actor.ActorRef` seeds every persisted column it
    declares, a plain name seeds :func:`_legacy_actor_seed_row`.

    Bare ``str``/``bytes``, mappings, non-iterables, and entries that are
    neither ``str`` nor ``ActorRef`` are rejected with ``TypeError`` at
    runtime before any SQL runs. Repeated rows collapse to one; the same name
    declared with any differing persisted column is ambiguous
    (``ON CONFLICT (actor) DO NOTHING`` would keep whichever landed first) and
    raises ``ValueError`` before any SQL runs.

    ``None`` seeds :data:`DEFAULT_ACTORS`; an empty sequence seeds nothing.
    """
    actors_type_name = type(actors).__name__
    if actors is None:
        source: Iterable[object] = DEFAULT_ACTORS
    elif isinstance(actors, (str, bytes)):
        raise TypeError(
            f"actors= must be a sequence of actor names or ActorRefs, not a single {actors_type_name}"
        )
    elif isinstance(actors, Mapping):
        raise TypeError(
            "actors= must be a sequence of actor names or ActorRefs, "
            f"not a mapping ({actors_type_name}); pass list(mapping.values()) "
            "or a sequence of ActorRef instances"
        )
    elif isinstance(actors, Iterable):
        # Why the cast: isinstance(actors, Iterable) validates iterability at
        # runtime while narrowing element type to object keeps the element checks
        # below checked under strict pyright.
        source = cast("Iterable[object]", actors)
    else:
        raise TypeError(
            f"actors= must be a sequence of actor names or ActorRefs, not {actors_type_name}"
        )
    rows: list[_ActorSeedRow] = []
    seeded_by_name: dict[str, _ActorSeedRow] = {}
    for entry in source:
        if isinstance(entry, ActorRef):
            # Why the cast: isinstance narrows to a partially unknown generic,
            # while the row projection only reads the ref's declared fields.
            row = _actor_seed_row_from_ref(cast("ActorRef[Any, Any]", entry))
        elif isinstance(entry, str):
            row = _legacy_actor_seed_row(entry)
        else:
            raise TypeError(
                f"actors= entries must be str or ActorRef, got {type(entry).__name__}: {entry!r}"
            )
        seeded = seeded_by_name.get(row.actor)
        if seeded is not None:
            differing = _differing_actor_seed_fields(seeded, row)
            if differing:
                raise ValueError(
                    f"actor {row.actor!r} is seeded with conflicting persisted columns: "
                    f"{_describe_actor_seed_conflict(seeded, row)}"
                )
            continue
        seeded_by_name[row.actor] = row
        rows.append(row)
    return tuple(rows)


def _actor_seed_bind_values(row: _ActorSeedRow) -> tuple[object, ...]:
    """The row's bind values in ``ACTOR_CONFIG_INSERT_SELECT_SQL``'s unnest order."""
    encoded: dict[str, object] = {
        "metadata": dumps_jsonb_str(row.metadata),
        "actor_tags": encode_actor_tags_json(row.actor_tags),
    }
    return tuple(
        encoded.get(column, getattr(row, column)) for column in ACTOR_CONFIG_INSERT_COLUMNS
    )


async def _insert_actor_config(
    conn: _Conn,
    schema: str,
    rows: Sequence[_ActorSeedRow],
) -> None:
    """Seed canonical ``actor_config`` rows in one parameterized statement.

    ``ON CONFLICT (actor) DO NOTHING`` makes this safe to call alongside
    custom seed data: it never overwrites existing rows. One ``unnest`` bind
    keeps the round-trip count constant in the number of actors.
    """
    if not rows:
        return
    if all(row == _legacy_actor_seed_row(row.actor) for row in rows):
        # Bare-name seeds rely solely on table defaults; inserting only
        # (actor, queue) yields the identical row on current schemas and
        # remains compatible with pre-01.00.18 schemas (before retry-curve
        # columns existed) used by stepwise upgrade tests.
        await conn.execute(
            _INSERT_LEGACY_ACTOR_CONFIG_SQL.format(schema=schema),
            [row.actor for row in rows],
            [row.queue for row in rows],
        )
        return
    # One bind array per column, transposed from the rows in statement order.
    bind_arrays = zip(*(_actor_seed_bind_values(row) for row in rows), strict=True)
    # Schema is _IDENT_RE- or require_schema-validated at every caller; all row values are $N-bound.
    await conn.execute(
        _INSERT_ACTOR_CONFIG_SQL.format(schema=schema),
        *bind_arrays,
    )


async def seed_actors(
    conn: _Conn,
    schema: str,
    *,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
) -> None:
    """Insert actor_config rows for the given actors (or DEFAULT_ACTORS).

    An ``ActorRef`` seeds every persisted column it declares: queue,
    ``max_concurrent``, ``max_pending``, ``result_ttl``, ``metadata``, the
    retry policy, and the actor's declared defaults (``priority`` as
    ``default_priority``, ``tags`` as ``actor_tags``), so a real worker
    booting with the default ``capacity_owner="operator"`` finds its own row
    instead of an operator override, metadata drift, or a silent defaults
    backfill. A plain name seeds the minimal legacy row on
    ``"default"`` (no capacity, no metadata, NULL retry curve and defaults),
    which is what an uncapped test actor needs. Bare strings/bytes, mappings,
    non-``str``/non-``ActorRef`` entries, and conflicting persisted columns
    for one actor are rejected at runtime before any SQL runs.

    ``ON CONFLICT (actor) DO NOTHING`` makes this safe to call
    alongside custom seed data, it never overwrites existing rows.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    rows = _resolve_actor_seed_rows(actors)
    await _insert_actor_config(conn, schema, rows)


#: Command budget for a fixture teardown schema drop. Generous for a loaded CI
#: runner, yet far below the suite's 300s pytest-timeout SIGALRM, so a leaked
#: schema lock fails fast and loudly instead of hanging teardown. It bounds the
#: DROP alone: the connect keeps asyncpg's own default, like every other
#: ``asyncpg.connect`` in this layer, so a test that shrinks this to prove the
#: command bound cannot also shrink the connect into the dns/connect band.
SCHEMA_DROP_TIMEOUT_SECS: float = 30.0


async def drop_schema_bounded(dsn: str, schema: str) -> None:
    """Drop a test schema (``CASCADE``) on a dedicated connection, bounded.

    Shared-fixture teardown drops the schema on its own connection after the
    fixture's pools have closed. If a leaked connection still holds a lock
    (the failure mode behind the 300s self-deadlock hang this helper exists
    to prevent), an unbounded ``DROP SCHEMA ... CASCADE`` would park teardown
    until pytest-timeout's SIGALRM corrupts xdist unwinding; the command
    timeout surfaces the leaked lock as a prompt, loud error instead. A
    timeout is deliberately not swallowed; the connection is closed via
    :func:`taskq._close.close_conn_bounded` either way.
    """
    import asyncpg

    from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded

    require_schema(schema)
    conn = await asyncpg.connect(dsn, command_timeout=SCHEMA_DROP_TIMEOUT_SECS)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await close_conn_bounded(conn, schema, CLOSE_TIMEOUT_SECS)


async def reset_schema(
    conn: _Conn,
    schema: str,
    *,
    actors: Sequence[str | ActorRef[Any, Any]] | None = None,
) -> None:
    """Truncate all dynamic tables then seed the given actor_config rows.

    Tests needing a custom actor set can pass ``actors=[...]`` of names or
    :class:`~taskq.actor.ActorRef` refs; a ref seeds every persisted column it
    declares (queue, capacity, ``result_ttl``, metadata, retry policy, and the
    declared priority/tag defaults), and a plain name seeds the legacy
    default-queue row. Tests that need an empty
    actor_config can pass ``actors=[]``. Bare strings/bytes, mappings,
    non-``str``/non-``ActorRef`` entries, and conflicting persisted columns
    are rejected at runtime.

    The actor set is resolved first, so invalid input (including metadata
    ``jsonb`` cannot store) fails before the truncate rather than leaving the
    schema reset and unseeded.
    """
    rows = _resolve_actor_seed_rows(actors)
    await truncate_schema(conn, schema)
    await _insert_actor_config(conn, schema, rows)


class JobTriple(NamedTuple):
    row: asyncpg.Record
    attempts: list[asyncpg.Record]
    events: list[asyncpg.Record]


class _RunningJobSeed(NamedTuple):
    """A running-job seed after validation: the four fields as they bind."""

    actor: str
    queue: str
    progress_state_json: str
    progress_seq: int


def _normalize_running_job_seed(
    *,
    actor: str,
    queue: str,
    progress_state: Mapping[str, Any] | None,
    progress_seq: int,
) -> _RunningJobSeed:
    """Validate the four seed fields and serialize the progress state.

    ``jobs.actor`` and ``jobs.queue`` are plain text columns with no content
    constraint, and ``jobs.progress_seq`` has no CHECK constraint, so this is
    the only enforcement point for their rules. Every rule runs before the
    caller's first statement: :func:`create_workered_running_job` creates its
    worker row before the job row, and an invalid seed must not leave that
    worker behind. Names are used exactly as given; nothing is stripped or
    rewritten. ``progress_state=None`` becomes the empty JSON object the
    ``jsonb NOT NULL`` column defaults to, never SQL ``NULL``.
    """
    if not isinstance(actor, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker; the name checks below would raise on a non-string.
        raise TypeError(f"actor must be a str, got {type(actor).__name__}: {actor!r}")
    if actor.strip() == "":
        raise ValueError(f"actor must be a non-empty, non-whitespace string; got {actor!r}")
    check_no_nul_str(actor, what="actor")
    try:
        actor.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(
            f"actor must be valid UTF-8 without lone surrogates; got {actor!r}"
        ) from exc
    # The queue name's btree bound applies to the actor name for the same
    # reason it does at actor declaration: both ride the composite dispatch
    # index, where an oversized value fails the INSERT with an opaque
    # storage-engine error instead of naming the offending seed.
    if len(actor) > _QUEUE_NAME_MAX_CHARS:
        raise ValueError(
            f"actor name exceeds {_QUEUE_NAME_MAX_CHARS} characters "
            f"(got {len(actor)}); the name must fit a btree index item"
        )
    if not isinstance(queue, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker; the validator below calls len() on its argument.
        raise TypeError(f"queue must be a str, got {type(queue).__name__}: {queue!r}")
    validated_queue = _validate_queue_name(queue)
    if progress_state is None:
        progress_state_json = "{}"
    elif not isinstance(progress_state, Mapping):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker; a bare str or list would otherwise bind as JSON that can never read back as the mapping the consumer expects.
        raise TypeError(
            "progress_state must be a mapping or None, got "
            f"{type(progress_state).__name__}: {progress_state!r}"
        )
    else:
        # Serialize a fresh copy: the caller's mapping is never aliased into
        # the row, and a value jsonb cannot store (a NUL, an unencodable
        # type) is refused here rather than by the database mid-INSERT.
        progress_state_json = dumps_jsonb_str(dict(progress_state))
    if not isinstance(progress_seq, int) or isinstance(progress_seq, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard; bool is an int subclass but is never a sequence number.
        raise TypeError(
            f"progress_seq must be an int, not {type(progress_seq).__name__}: {progress_seq!r}"
        )
    if not 0 <= progress_seq <= BIGINT_MAX:
        raise ValueError(
            f"progress_seq must be in the signed bigint range 0..{BIGINT_MAX}, got {progress_seq}"
        )
    return _RunningJobSeed(
        actor=actor,
        queue=validated_queue,
        progress_state_json=progress_state_json,
        progress_seq=progress_seq,
    )


async def _insert_running_job(
    conn: _Conn,
    schema: str,
    worker_id: UUID,
    seed: _RunningJobSeed,
    *,
    job_id: UUID | None = None,
    cancel_phase: int = 0,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    attempt: int = 1,
    cancel_requested_at: datetime | None = None,
    lock_expires_at: datetime | None = None,
    schedule_to_close: datetime | None = None,
    with_events: bool = True,
) -> UUID:
    """Insert a running job row from an already-validated :class:`_RunningJobSeed`."""
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    job_id = job_id or new_uuid()
    expires_at = lock_expires_at or (datetime.now(UTC) + timedelta(seconds=60))
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, attempt, claim_epoch, scheduled_at,
            locked_by_worker, lock_expires_at, started_at, last_heartbeat_at,
            cancel_phase, cancel_requested_at, schedule_to_close,
            progress_state, progress_seq
        ) VALUES (
            $1, $2, $3, $4::jsonb, $5, $6,
            'running', 0, $7, $13, clock_timestamp(),
            $8, $9, clock_timestamp(), clock_timestamp(),
            $10, $11, $12,
            $14::jsonb, $15
        )""",  # noqa: S608
        job_id,
        seed.actor,
        seed.queue,
        '{"key": "value"}',
        max_attempts,
        retry_kind,
        attempt,
        worker_id,
        expires_at,
        cancel_phase,
        cancel_requested_at,
        schedule_to_close,
        # The epoch seed models the refund-free history this helper
        # represents: a row that reached attempt N through N claims, each
        # of which stamped attempt and claim_epoch together, so the row's
        # epoch is N and the fences under test are satisfiable by
        # presenting the row's own values. attempt and claim_epoch are
        # distinct counters that do diverge in production (the attempt
        # saturates at the smallint ceiling and non-terminal releases
        # refund it; the epoch only ever increments, so the row's epoch is
        # always >= its attempt); the equality fences treat a diverged row
        # identically, and a test that needs a diverged shape seeds the
        # two columns separately.
        attempt,
        seed.progress_state_json,
        seed.progress_seq,
    )
    if with_events:
        detail = dumps_str(
            {"from_state": "pending", "to_state": "running", "worker_id": str(worker_id)}
        )
        await conn.execute(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '  # noqa: S608
            "VALUES ($1, $2, 'state_change', $3::jsonb)",
            job_id,
            now,
            detail,
        )
    return job_id


async def create_running_job(
    conn: _Conn,
    schema: str,
    worker_id: UUID,
    job_id: UUID | None = None,
    *,
    cancel_phase: int = 0,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    attempt: int = 1,
    cancel_requested_at: datetime | None = None,
    lock_expires_at: datetime | None = None,
    schedule_to_close: datetime | None = None,
    with_events: bool = True,
    actor: str = "test_actor",
    queue: str = "default",
    progress_state: Mapping[str, Any] | None = None,
    progress_seq: int = 0,
) -> UUID:
    """Insert a running job row locked by *worker_id* and return its id.

    ``actor``, ``queue`` and ``progress_seq`` are validated and
    ``progress_state`` is serialized before the first statement, so an
    invalid seed never reaches the database. Seed validation treats
    ``progress_state`` and ``progress_seq`` independently (an empty state
    with a non-zero seq, or a non-empty state with seq 0, both seed fine;
    SSE reconnect replay still requires ``progress_seq > Last-Event-ID``).
    No ``actor_config`` row is seeded: tests that dispatch through the
    claim CTE call :func:`seed_actors` themselves.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    seed = _normalize_running_job_seed(
        actor=actor,
        queue=queue,
        progress_state=progress_state,
        progress_seq=progress_seq,
    )
    return await _insert_running_job(
        conn,
        schema,
        worker_id,
        seed,
        job_id=job_id,
        cancel_phase=cancel_phase,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        attempt=attempt,
        cancel_requested_at=cancel_requested_at,
        lock_expires_at=lock_expires_at,
        schedule_to_close=schedule_to_close,
        with_events=with_events,
    )


async def create_pending_job(
    conn: _Conn,
    schema: str,
    job_id: UUID | None = None,
    *,
    schedule_to_close: datetime | None = None,
    status: str = "pending",
    scheduled_at: datetime | None = None,
) -> UUID:
    """Seed one job row directly. ``scheduled_at`` defaults to the
    application clock's ``now()``, a stamp a claim CTE comparing against
    the database's ``statement_timestamp()`` reads as not-yet-due whenever
    the database clock lags the application clock (Docker VM pause and NTP
    drift both cause it). Seed a past margin or an explicit ``scheduled_at``
    whenever the test then asserts the row is claimable.
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    job_id = job_id or new_uuid()
    stc = schedule_to_close or (datetime.now(UTC) + timedelta(seconds=60))
    sa = scheduled_at or datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close
        ) VALUES (
            $1, $2, $3, $4::jsonb, $5, $6,
            $7, 0, $8, $9
        )""",  # noqa: S608
        job_id,
        "test_actor",
        "default",
        '{"key": "value"}',
        3,
        "transient",
        status,
        sa,
        stc,
    )
    return job_id


async def get_job_triple(conn: _Conn, schema: str, job_id: UUID) -> JobTriple:
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    row = await conn.fetchrow(
        f'SELECT * FROM "{schema}".jobs WHERE id = $1',  # noqa: S608
        job_id,
    )
    assert row is not None
    attempts = await conn.fetch(
        f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1',  # noqa: S608
        job_id,
    )
    events = await conn.fetch(
        f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',  # noqa: S608
        job_id,
    )
    return JobTriple(row=row, attempts=list(attempts), events=list(events))


async def setup_running_job(
    conn: _Conn,
    schema: str,
    *,
    worker_id: UUID | None = None,
    job_id: UUID | None = None,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    cancel_phase: int = 0,
    cancel_requested_at: datetime | None = None,
    lock_expires_at: datetime | None = None,
    schedule_to_close: datetime | None = None,
    with_events: bool = True,
    actor: str = "test_actor",
    queue: str = "default",
    progress_state: Mapping[str, Any] | None = None,
    progress_seq: int = 0,
) -> tuple[UUID, UUID]:
    """Create a worker row and a running job row in one call.

    Returns ``(worker_id, job_id)``.  Delegates to
    :func:`create_workered_running_job`, so the worker is registered on
    ``[queue]`` and the four seed fields are validated before any row is
    written.  ``actor_config`` is not seeded; call :func:`seed_actors` when
    a test then dispatches through the claim CTE.
    """
    return await create_workered_running_job(
        conn,
        schema,
        worker_id=worker_id,
        job_id=job_id,
        cancel_phase=cancel_phase,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        attempt=attempt,
        cancel_requested_at=cancel_requested_at,
        lock_expires_at=lock_expires_at,
        schedule_to_close=schedule_to_close,
        with_events=with_events,
        actor=actor,
        queue=queue,
        progress_state=progress_state,
        progress_seq=progress_seq,
    )


async def create_workered_running_job(
    conn: _Conn,
    schema: str,
    *,
    worker_id: UUID | None = None,
    actor: str = "test_actor",
    queue: str = "default",
    progress_state: Mapping[str, Any] | None = None,
    progress_seq: int = 0,
    **job_kwargs: Any,
) -> tuple[UUID, UUID]:
    """Create a worker row and a running job row, returning ``(worker_id, job_id)``.

    The worker is registered on ``[queue]`` so the fleet reads report the
    queue its seeded job came from. The four seed fields are validated and
    serialized once here, before the worker row exists, and that single
    normalized seed drives both inserts so an invalid or stateful input
    cannot leave an orphan worker behind. ``actor_config`` is not seeded;
    call :func:`seed_actors` when a test then dispatches through the claim
    CTE. All extra keyword arguments are forwarded to the job insert
    (matching :func:`create_running_job`).
    """
    if not _IDENT_RE.match(schema):
        raise ValueError(f"invalid schema name {schema!r}")
    seed = _normalize_running_job_seed(
        actor=actor,
        queue=queue,
        progress_state=progress_state,
        progress_seq=progress_seq,
    )
    wid = worker_id or new_uuid()
    await _create_worker(conn, schema, wid, queues=[seed.queue])
    jid = await _insert_running_job(
        conn,
        schema,
        wid,
        seed,
        **job_kwargs,
    )
    return wid, jid


# ── Row-visit counting (cost oracles) ────────────────────────────────────


def _create_role_or_reuse_do_block(role: str) -> str:
    """A DO block that creates *role* if absent, or reuses the winner's.

    The guard exists because role creation is cluster-wide while the
    advisory lock that serialises installs is per-database: two xdist
    workers on different databases of one cluster can both see the role
    as absent, and the loser of the concurrent CREATE ROLE dies on
    pg_authid_rolname_index with UniqueViolationError (23505) or
    DuplicateObjectError (42710). Both mean the winner's CREATE ROLE
    committed, so the guard re-checks the role and proceeds with the
    winner's; it re-raises when the role genuinely is absent, so real
    breakage still surfaces.
    """
    # Why: create role takes no parameters, so the role name must be interpolated; the caller passes this module's own constant or a pin test's scratch name, never external input.
    return (
        "DO $$ BEGIN "  # noqa: S608
        f"  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') "
        "  THEN BEGIN "
        f"    CREATE ROLE {role} NOLOGIN; "
        "    EXCEPTION "
        "    WHEN duplicate_object OR unique_violation THEN "
        f"    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') "
        "    THEN RAISE; END IF; "
        "  END; END IF; "
        "END $$"
    )


async def install_row_visit_counter(conn: _Conn, schema: str, table: str = "jobs") -> None:
    """Make *table* count every row the engine actually visits.

    Installs a permissive row-level-security policy whose USING expression
    bumps a sequence. PostgreSQL evaluates that expression once per row it
    reads from the table, so the sequence advances by exactly the number
    of rows a statement looked at -- including the rows it looked at and
    then discarded, which is the number a cost oracle wants.

    This exists so a test can assert "this operation's cost is bounded by
    its batch, not by the table" as **observable behaviour**, without any
    of the usual brittleness:

    * **Survives engine upgrades.** It reads no ``EXPLAIN`` output, so no
      plan node name, plan shape, or counter spelling can change under
      it. Plan text is not a stable interface across PostgreSQL major
      versions; "rows the engine read" is.
    * **Tests behaviour, not implementation.** It needs no knowledge of
      the SQL under test -- it is not parsed, re-spelled, re-bound or
      re-run -- so it follows any rewrite that keeps cost bounded and
      fails any that does not.
    * **Deterministic.** An exact count: no clock, no buffer-cache state,
      no machine-speed dependence, nothing to make it flaky.

    Use it for any bounded-cost contract where a drain, sweep or scan
    must not re-read what it already processed -- the failure mode where
    nothing errors and no count is wrong, but the work grows with the
    backlog until the operation stops finishing.

    The policy is permissive and always true, so it changes visibility not
    at all. Statements must run as :data:`ROW_VISIT_COUNTER_ROLE` for it
    to fire; :class:`RowVisitCounter` arranges that.

    Safe to call from concurrent processes against one cluster (the
    suite's xdist workers do exactly that): role creation survives two
    concurrent first-installs. The transaction-scoped advisory lock
    serialises callers in the same database. Across databases the lock
    cannot help: advisory locks are per-database while CREATE ROLE is
    cluster-wide, so the create is additionally guarded: the loser of
    the cluster-level duplicate catches the duplicate and reuses the
    winner's role.
    """
    require_schema(schema)  # pragma: no cover - guards a test-only helper
    if not _IDENT_RE.match(table):  # pragma: no cover - guards a test-only helper
        raise ValueError(f"invalid table identifier: {table!r}")
    await conn.execute(f'CREATE SEQUENCE IF NOT EXISTS "{schema}".taskq_rows_visited')
    # volatile with a high cost so the planner never folds it away,
    # caches it, or hoists it above the scan it is counting.
    await conn.execute(
        f'CREATE OR REPLACE FUNCTION "{schema}".taskq_count_row_visit() RETURNS boolean '
        f"AS $$ SELECT nextval('\"{schema}\".taskq_rows_visited') IS NOT NULL $$ "
        "LANGUAGE sql VOLATILE COST 10000"
    )
    await conn.execute(f'ALTER TABLE "{schema}".{table} ENABLE ROW LEVEL SECURITY')
    await conn.execute(f'DROP POLICY IF EXISTS taskq_count_row_visits ON "{schema}".{table}')
    await conn.execute(
        f'CREATE POLICY taskq_count_row_visits ON "{schema}".{table} '
        f'USING ("{schema}".taskq_count_row_visit())'
    )
    # Creating the role is the one cluster-level statement here, and the
    # suite's xdist workers share one Postgres cluster across per-module
    # databases. Two guards make the check-then-create safe. First, the
    # transaction-scoped advisory lock serialises same-database callers,
    # so a loser that shares the winner's database waits, re-reads the
    # role after the winner commits, and reuses it. Second, the guard is
    # needed because advisory locks are per-database while create role is
    # cluster-wide: two workers on different databases of one cluster are
    # never serialised by the lock, both see the role as absent, and the
    # loser of the index insert dies on pg_authid_rolname_index with
    # UniqueViolationError. The guard in _create_role_or_reuse_do_block
    # catches that duplicate, re-checks the role, and reuses the winner's
    # role; it re-raises when the role genuinely is absent, so real
    # breakage still surfaces.
    async with conn.transaction():
        await conn.execute(
            # Why: the lock key derives from this module's own role-name constant, never caller input.
            f"SELECT pg_advisory_xact_lock(hashtext('{ROW_VISIT_COUNTER_ROLE}'), 0)"
        )
        await conn.execute(_create_role_or_reuse_do_block(ROW_VISIT_COUNTER_ROLE))
    await conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO {ROW_VISIT_COUNTER_ROLE}')
    await conn.execute(f'GRANT ALL ON ALL TABLES IN SCHEMA "{schema}" TO {ROW_VISIT_COUNTER_ROLE}')
    await conn.execute(
        f'GRANT ALL ON ALL SEQUENCES IN SCHEMA "{schema}" TO {ROW_VISIT_COUNTER_ROLE}'
    )


async def read_row_visits(conn: _Conn, schema: str) -> int:
    """Rows visited so far, per :func:`install_row_visit_counter`."""
    return int(
        await conn.fetchval(
            f'SELECT last_value FROM "{schema}".taskq_rows_visited'  # noqa: S608  # Why: a sequence name cannot be $N-bound; `schema` is validated against _IDENT_RE in install_row_visit_counter before any of this runs.
        )
        or 0
    )


class RowVisitCounter:
    """Pool stand-in recording how many rows each statement visited.

    Wraps a real pool and hands out real pooled connections, so the code
    under test runs untouched against the real engine; this only samples the
    counting sequence either side of each statement it issues.

    ``per_statement`` ends up with one entry per driving statement, in
    order -- so a bounded drain shows a flat list and an unbounded one
    shows a list that climbs.

    ``force_read_write`` exists for reads that open their own ``READ ONLY``
    transaction: the counting policy bumps a sequence, which PostgreSQL
    refuses there. Read-only only rejects writes, so it cannot change which
    rows a SELECT visits; the read's own read-only contract stays pinned by a
    separate visibility check (an RLS policy keyed on
    ``transaction_read_only``), never by this flag.

    Requires :func:`install_row_visit_counter` to have been called for
    *schema* first.
    """

    def __init__(
        self,
        pool: Any,
        schema: str,
        *,
        method: str = "fetchrow",
        force_read_write: bool = False,
    ) -> None:
        self._pool = pool
        self._schema = schema
        self._method = method
        self._force_read_write = force_read_write
        self.per_statement: list[int] = []
        # Row visits grouped by the statement text that caused them, so a
        # caller that issues more than one distinct driving statement (the
        # bulk cancel runs a terminal arm and then a cooperative-cancel
        # arm) can assert each one's cost against its own contract instead
        # of against a concatenation of both.
        self.by_statement: dict[str, list[int]] = {}

    def acquire(self, **kwargs: object) -> Any:
        outer = self

        class _Acquire:
            async def __aenter__(self) -> Any:
                self._ctx = outer._pool.acquire(**kwargs)
                self._conn = await self._ctx.__aenter__()
                # rls is bypassed for the table owner and for superusers,
                # so the counting policy only fires for an ordinary role.
                await self._conn.execute(f"SET ROLE {ROW_VISIT_COUNTER_ROLE}")
                return _CountingConnection(self._conn, outer)

            async def __aexit__(self, *exc: object) -> Any:
                # Hand the pooled connection back exactly as it was found.
                await self._conn.execute("RESET ROLE")
                return await self._ctx.__aexit__(*exc)

        return _Acquire()


class _CountingConnection:
    """Delegates everything to a real connection, counting row visits
    around the one statement-issuing method under measurement."""

    def __init__(self, inner: Any, counter: RowVisitCounter) -> None:
        self._inner = inner
        self._counter = counter

    def transaction(
        self,
        *,
        isolation: str | None = None,
        readonly: bool = False,
        deferrable: bool = False,
    ) -> Any:
        """Forward the transaction context, dropping the read-only flag when
        the counter needs the measured statement inside a writable one."""
        if self._counter._force_read_write:
            readonly = False
        return self._inner.transaction(
            isolation=isolation, readonly=readonly, deferrable=deferrable
        )

    def __getattr__(self, name: str) -> Any:
        inner_attr = getattr(self._inner, name)
        if name != self._counter._method:
            return inner_attr

        async def _measured(*args: object, **kwargs: object) -> Any:
            counter = self._counter
            schema = counter._schema
            before = await read_row_visits(self._inner, schema)
            result = await inner_attr(*args, **kwargs)
            after = await read_row_visits(self._inner, schema)
            visits = after - before
            counter.per_statement.append(visits)
            sql = str(args[0]) if args else ""
            counter.by_statement.setdefault(sql, []).append(visits)
            return result

        return _measured


# ── Terminal-job retention ─────────────────────────────────────────────


def _reject_negative_windows(label: str, windows: Mapping[str, timedelta]) -> None:
    """Raise ``ValueError`` naming every key whose window is negative."""
    negative = sorted(name for name, window in windows.items() if window < timedelta(0))
    if negative:
        raise ValueError(f"{label} must not be negative; got a negative window for {negative}")


async def prune_terminal_jobs(
    conn: ConnLike,
    schema: str = "taskq",
    *,
    retention: timedelta | None = None,
    retention_per_status: Mapping[str, timedelta] | None = None,
    archive_retention: timedelta = DEFAULT_ARCHIVE_RETENTION,
    actor_overrides: Mapping[str, timedelta] | None = None,
    batch_size: int = DEFAULT_PRUNE_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    workflows_enabled: bool = True,
) -> PruneResult:
    """Run the real terminal-job prune against *conn*, for integration tests.

    Wraps :func:`taskq.worker._leader_shared.prune_terminal_jobs` (the same
    archive-and-delete SQL the maintenance leader runs, with the same bounded,
    self-committing batches, ``statement_timeout`` bound, workflow-liveness
    holds, and metrics) so a test exercises production retention behaviour
    instead of a hand-written approximation. Safe inside an already-open
    transaction: each batch becomes a savepoint of it and the batch's
    ``SET LOCAL`` bounds are restored on exit.

    The leader-only knobs stay internal: this helper passes no ``drain_gate``
    and starts no sweep breaker (no ``sizer``). A run stopped at the bounded
    attempt cap under persistent contention returns ``exhausted=False`` on the
    result so callers can retry the remainder.

    Args:
        conn: A driver connection or pool proxy on a migrated schema.
        schema: Schema holding the TaskQ tables.
        retention: One window applied to every terminal status.
        retention_per_status: Per-status windows; a terminal status absent
            from the mapping keeps :data:`~taskq.constants.DEFAULT_PRUNE_RETENTION`.
            Mutually exclusive with *retention*.
        archive_retention: How long an archived row lives before the
            archive-expiry sweep may delete it. Defaults to
            :data:`~taskq.constants.DEFAULT_ARCHIVE_RETENTION` (365 days,
            matching ``WorkerSettings.archive_retention_period``).
        actor_overrides: Per-actor windows, each applied only where it is
            shorter than the status's window.
        batch_size: Rows per committed batch.
        statement_timeout_ms: Server-side bound per batch statement.
        workflows_enabled: Set ``False`` only for a schema without workflow
            tables; it drops the workflow root/liveness holds.

    With neither *retention* nor *retention_per_status* the prune uses
    ``timedelta(0)`` for every terminal status, so a test can seed terminal
    rows and prune them with no retention boilerplate.

    Raises:
        ValueError: both retention arguments given, an unknown status in
            *retention_per_status*, a negative *retention*, per-status window,
            *archive_retention*, or *actor_overrides* window, or any bound the
            underlying prune validates (schema identifier, positive batch size
            and statement timeout).

    The module stays importable without the asyncpg driver: the driver-backed
    implementation is imported inside this function's body.
    """
    if retention is not None and retention_per_status is not None:
        raise ValueError(
            "pass retention or retention_per_status, not both: retention applies one "
            "window to every terminal status, retention_per_status sets them individually"
        )
    if retention is not None:
        if retention < timedelta(0):
            raise ValueError(f"retention must not be negative, got {retention!r}")
        windows: dict[str, timedelta] = dict.fromkeys(TERMINAL_STATUSES, retention)
    elif retention_per_status is not None:
        unknown = sorted(set(retention_per_status) - TERMINAL_STATUSES)
        if unknown:
            raise ValueError(
                f"retention_per_status names non-terminal status(es) {unknown}; "
                f"terminal statuses are {sorted(TERMINAL_STATUSES)}"
            )
        windows = dict(retention_per_status)
        _reject_negative_windows("retention_per_status", windows)
    else:
        windows = dict.fromkeys(TERMINAL_STATUSES, timedelta(0))
    if archive_retention < timedelta(0):
        raise ValueError(f"archive_retention must not be negative, got {archive_retention!r}")
    overrides = None if actor_overrides is None else dict(actor_overrides)
    if overrides is not None:
        _reject_negative_windows("actor_overrides", overrides)

    from taskq.worker._leader_shared import (
        prune_terminal_jobs as _prune_terminal_jobs,
    )

    return await _prune_terminal_jobs(
        conn,
        retention_per_status=windows,
        archive_retention=archive_retention,
        batch_size=batch_size,
        schema=schema,
        actor_overrides=overrides,
        statement_timeout_ms=statement_timeout_ms,
        workflows_enabled=workflows_enabled,
    )

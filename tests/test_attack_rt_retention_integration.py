# ruff: noqa: S608  # Why: schema is a fixed test identifier, not user input; every value is $-bound.
"""ATTACK tests: the prune/archive path integrated with optional TimescaleDB
hypertables and the row-level expiry sweeps (branch fix/rt-retention territory).

The deterministic pins (test_leader_prune.py, test_attack_prune_ghost.py,
test_index_audit.py) fix one interleaving each on vanilla Postgres. These
attacks hunt the INTEGRATION surface where the prune/archive machinery meets
the optional hypertable mode and the flag boundary:

* The FOLD path under both engines, looped: a stale ghost (an archive row
  whose job retried and re-terminalized) must converge to exactly one
  archive row on the first prune and never re-enter the candidate window
  (probed directly, statement by statement, not just through counts).
* Re-archive racing the chunk boundary: the fold runs while a REAL
  retention-policy run drops the standing row's chunk underneath it.
* Expiry sweep vs drop_chunks on the same rows: no double-delete, no
  resurrection, and the final state is the union of the two mechanisms'
  legitimate targets — while the sweep holds no lock on the chunk the
  policy owns (an old chunk held ACCESS EXCLUSIVE for the whole sweep),
  for both the archive expiry sweep and the event-TTL sweep.
* The two directions of the chunk-granularity vs expire_at gap: rows
  outliving expire_at inside a young chunk are bounded by one chunk
  interval (verified against the live catalogs), and a chunk holding
  write-stamped rows (expire_at = finished_at + archive_retention) can
  never drop before its rows expire (verified as a catalog invariant that
  follows from the write's stamping contract).
* Plan truth on the hypertable: without a policy floor the expiry sweep's
  only bound is expire_at - not the partition column - so its candidate
  window cannot prune chunks; the pin is per-chunk index-boundedness (no
  per-chunk population walk), while partition-column windows must prune
  chunks. The floor-composed statement's old-chunk exclusion is pinned
  separately by the ACCESS EXCLUSIVE lock test.
* The flag boundary on one database: off -> on -> off -> on converges with
  no duplicate policies, no orphaned chunks, the ledger checksums
  untouched, the off position a verified ZERO-SQL gate, and the vanilla
  runtime paths unharmed on a still-converted schema after a downgrade
  attempt (runtime code never branches on the mode).
* The loud refusal on a vanilla server leaves the migration ledger and the
  prune path untouched.
* The bounded-writes discipline enforced at the SQL itself: the write
  statement moves exactly the ids bound in its array - a subset candidate
  cannot leak past it and an empty array moves nothing.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sql_templates import render
from taskq.backend._sweeps import (  # pyright: ignore[reportPrivateUsage]  # Why: this integration test runs the real event-TTL sweep statement, the same tier as the archive expiry sweep it sits beside.
    sweep_expired_events,
)
from taskq.migrate import apply_pending
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.timescale import (
    HypertableReport,
    TimescaleDBUnavailableError,
    enable_hypertables,
)
from taskq.worker._leader_shared import (  # pyright: ignore[reportPrivateUsage]  # Why: the attack binds the exact statements the sweep machinery renders, so a drift in either fails here first.
    _ARCHIVE_CANDIDATE_SQL,
    _ARCHIVE_CTE_SQL,
    _EXPIRY_CTE_SQL,
)
from taskq.worker.leader import archive_expiry_sweep, prune_terminal_jobs

from .test_attack_prune_ghost import assert_master_invariant
from .test_leader_prune import _apply, _seed_terminal_job, _seed_terminal_jobs_bulk
from .test_timescale_retention_interplay import (
    _seed_archive_row,
    _seed_event,
    _widen_event_retention_policy,
)
from .test_timescaledb_hypertables import _chunk_names, _RefusingConn, _schedule_policies

pytestmark = [pytest.mark.integration, pytest.mark.timescale]

# The fold scenario's clocks. Prune retention 6h makes both ghost stamps
# (30h and 54h old) aged candidates; the two stamps are 30h apart, which
# 1-day chunks cannot span, so on the hypertable the ghost's two versions
# are guaranteed to sit in different chunks - the exact shape where a
# missing archive-once guard would silently duplicate (UNIQUE (id,
# finished_at) cannot catch a second row with a different finished_at).
_FOLD_RETENTION = timedelta(hours=6)
_FOLD_ARCHIVE_RETENTION = timedelta(days=2)

#: Headroom for the stamping contract's upper side. archived_at and
#: expire_at are two separate clock_timestamp() evaluations in one target
#: list - two independent server clock reads, not one - so the pair can
#: straddle a microsecond tick, and the DB host's scheduler can put a few
#: microseconds between the two evaluations (CI observed retention + 3us).
#: A later expire_at keeps the row longer - the safe direction - so the
#: data-safety side below pins tight while this side only guards the
#: contract against a real stamping bug (a wrong retention misses by
#: seconds/minutes, not by the scheduler's microseconds).
_STAMP_GAP_SANITY = timedelta(seconds=1)
_STANDING_FIN = timedelta(hours=30)
_LIVE_FIN = timedelta(hours=54)
_NOW = datetime.now(UTC)


# ── Shared seeding ───────────────────────────────────────────────────────


async def _compression_job(conn: asyncpg.Connection, schema: str) -> tuple[int, str]:
    """This schema's exact jobs_archive compression policy job: its id
    and its worker's application name (the execution identity the
    mid-flight drain waits on)."""
    row = await conn.fetchrow(
        "SELECT job_id, application_name FROM timescaledb_information.jobs "
        "WHERE hypertable_schema=$1 AND hypertable_name='jobs_archive' "
        "AND proc_name='policy_compression'",
        schema,
    )
    assert row is not None, "the compression policy job is not registered"
    return int(row["job_id"]), row["application_name"]


async def _wait_for_job_drained(
    conn: asyncpg.Connection, application_name: str, deadline_s: float = 60.0
) -> None:
    """Wait out a policy run that is IN FLIGHT on the real engine:
    pausing stops future claims, and a claimed run finishes on its own -
    the drain is the worker's exact execution identity gone from the
    process table, never a sleep. (A claimed-but-not-yet-started run is
    a different gap: the plan's lock transaction covers that one.)"""
    deadline = asyncio.get_running_loop().time() + deadline_s
    while asyncio.get_running_loop().time() < deadline:
        live = await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE application_name = $1 AND datname = current_database()",
            application_name,
        )
        if not live:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"the policy worker {application_name!r} never drained: its run "
        "outlived the barrier's bound"
    )


async def _schema_policy_jobs(conn: asyncpg.Connection, schema: str) -> list[asyncpg.Record]:
    """Every TimescaleDB policy job registered on the schema's hypertables."""
    return await conn.fetch(
        "SELECT job_id, application_name FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 ORDER BY job_id",
        schema,
    )


async def _drain_claimed_policy_runs(conn: asyncpg.Connection, schema: str) -> None:
    """Wait out any policy run the launcher had already claimed for *schema*.

    Deferring a job's next_start stops FUTURE claims only: a run claimed
    before the deferral still executes, and would land in the middle of a
    test's seeds (or outlive the schema's teardown).
    """
    jobs = await _schema_policy_jobs(conn, schema)
    for application_name in sorted({job["application_name"] for job in jobs}):
        await _wait_for_job_drained(conn, application_name)


async def _release_ts_schema(dsn: str, schema: str) -> None:
    """Pause the schema's policy jobs, wait out a claimed run, then drop it.

    The container is module-scoped, so a schema left armed keeps a
    background worker waking against it for the rest of the module.
    """
    conn = await asyncpg.connect(dsn)
    try:
        for job in await _schema_policy_jobs(conn, schema):
            await conn.execute("SELECT alter_job($1, scheduled => false)", job["job_id"])
        await _drain_claimed_policy_runs(conn, schema)
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


async def _retention_job_id(conn: asyncpg.Connection, schema: str, table: str) -> int:
    """The registered retention policy job for one hypertable."""
    job_id = await conn.fetchval(
        "SELECT job_id FROM timescaledb_information.jobs "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2 "
        "AND proc_name = 'policy_retention'",
        schema,
        table,
    )
    assert job_id is not None, f"no retention policy registered for {schema}.{table}"
    return int(job_id)


async def _chunk_holding(conn: asyncpg.Connection, schema: str, table: str, *, at: datetime) -> str:
    """The schema-qualified hypertable chunk that owns the instant *at*."""
    row = await conn.fetchrow(
        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = $1 AND hypertable_name = $2 "
        "AND range_start <= $3 AND range_end > $3",
        schema,
        table,
        at,
    )
    assert row is not None, f"no {table} chunk covers {at}"
    return f"{row['chunk_schema']}.{row['chunk_name']}"


async def _seed_ghost_pair(
    conn: asyncpg.Connection,
    schema: str,
    *,
    standing_fin: datetime,
    live_fin: datetime,
) -> Any:
    """A stale ghost: one id with a STANDING archive row (the pre-retry
    version) and a LIVE terminal row (the retried, re-terminalized
    version). This is the state a pre-guard wedge dies on."""
    gid = new_uuid()
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {schema}.jobs_archive (
            id, actor, queue, payload, max_attempts, retry_kind, status,
            scheduled_at, schedule_to_close, finished_at, archived_at, expire_at
        ) VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4, $5, $6)""",
        gid,
        standing_fin,
        standing_fin + timedelta(hours=1),
        standing_fin,
        now,
        standing_fin + _FOLD_ARCHIVE_RETENTION,
    )
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind, status,
            scheduled_at, schedule_to_close, finished_at
        ) VALUES ($1, 'test_actor', 'default', '{{"v":1}}'::jsonb, 3, 'transient',
            'succeeded', $2, $3, $4)""",
        gid,
        live_fin,
        live_fin + timedelta(hours=1),
        live_fin,
    )
    return gid


async def _ghost_facts(conn: asyncpg.Connection, schema: str, gid: Any) -> dict[str, int]:
    return {
        "live": await conn.fetchval(f"SELECT count(*) FROM {schema}.jobs WHERE id = $1", gid),
        "archived": await conn.fetchval(
            f"SELECT count(*) FROM {schema}.jobs_archive WHERE id = $1", gid
        ),
    }


async def _candidate_ids(
    conn: asyncpg.Connection, schema: str, *, status: str, retention: timedelta, limit: int = 100
) -> list[Any]:
    """Run the EXACT candidate window the prune runs and return its ids -
    the direct probe for 'no re-entry into the candidate window forever'."""
    rows = await conn.fetch(
        _ARCHIVE_CANDIDATE_SQL.format(schema=schema),
        status,
        retention,
        limit,
    )
    return [r["id"] for r in rows]


async def _migrate_ts(
    conn: asyncpg.Connection, schema: str, dsn: str, *, flag: bool
) -> WorkerSettings:
    """Migrate one fresh schema and, when flagged, convert it with policies deferred.

    ``enable_hypertables`` runs on this autocommit connection, never inside
    an explicit transaction: its compression-policy registration retries
    through ``try/except Exception`` without savepoints, so a caller's
    transaction could not roll a half-applied conversion back. Registration
    arms every policy at ~now, so deferral and draining any run the launcher
    already claimed follow immediately. Tests trigger any later policy work
    explicitly.
    """
    await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    await apply_pending(conn, schema=schema)
    settings = _ts_settings(dsn, schema, flag=flag)
    if flag:
        report = await enable_hypertables(conn, schema=schema, settings=settings)
        assert set(report.converted) == {
            "job_events",
            "jobs_archive",
            "job_attempts_archive",
        }
        await _schedule_policies(conn, schema, next_start=datetime.now(UTC) + timedelta(days=3650))
        await _drain_claimed_policy_runs(conn, schema)
    return settings


def _ts_settings(dsn: str, schema: str, *, flag: bool) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_TIMESCALEDB_HYPERTABLES": "true" if flag else "false",
            "TASKQ_ARCHIVE_RETENTION_PERIOD": f"{int(_FOLD_ARCHIVE_RETENTION.total_seconds())}s",
        }
    )


# ── 1. The fold path, looped, under both engines ─────────────────────────


async def _fold_loop_scenario(dsn: str, schema: str, *, convert: bool) -> None:
    """Seed a stale ghost plus two ordinary aged jobs; run the prune once,
    then LOOP it, asserting convergence and permanent non-reentry."""
    conn = await asyncpg.connect(dsn)
    try:
        await _migrate_ts(conn, schema, dsn, flag=convert)
        # The vanilla leg shares the module schema with this file's other
        # vanilla legs: start every run from empty tables.
        await conn.execute(
            f"TRUNCATE {schema}.jobs, {schema}.jobs_archive, "
            f"{schema}.job_attempts, {schema}.job_attempts_archive, {schema}.job_events CASCADE"
        )
        ordinary = await _seed_terminal_jobs_bulk(
            conn, schema, count=2, status="succeeded", finished_at=_NOW - timedelta(days=31)
        )
        gid = await _seed_ghost_pair(
            conn,
            schema,
            standing_fin=_NOW - _STANDING_FIN,
            live_fin=_NOW - _LIVE_FIN,
        )

        first = await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=_FOLD_ARCHIVE_RETENTION,
            schema=schema,
            batch_size=100,
        )
        # Both ordinary jobs archived and the ghost's live row removed in
        # the same drain (the fold deletes via `verified`, not via `moved`).
        assert first.total_deleted == 3, f"first prune: {first.total_deleted}"
        facts = await _ghost_facts(conn, schema, gid)
        assert facts == {"live": 0, "archived": 1}, f"post-fold: {facts}"

        # no re-entry, forever: the candidate window itself must stop
        # selecting the folded id, and five further drains must each be a
        # no-op with the archive row count pinned at exactly one.
        for round_no in range(5):
            assert gid not in await _candidate_ids(
                conn, schema, status="succeeded", retention=_FOLD_RETENTION
            ), f"round {round_no}: the folded ghost re-entered the candidate window"
            again = await prune_terminal_jobs(
                conn,
                retention_per_status={"succeeded": _FOLD_RETENTION},
                archive_retention=_FOLD_ARCHIVE_RETENTION,
                schema=schema,
                batch_size=100,
            )
            assert again.total_deleted == 0, f"round {round_no} re-archived: {again.total_deleted}"
            facts = await _ghost_facts(conn, schema, gid)
            assert facts == {"live": 0, "archived": 1}, f"round {round_no}: {facts}"

        # The two ordinary jobs remain exactly-once archived, and the
        # master invariant holds over the whole population.
        n_archive = await conn.fetchval(f"SELECT count(*) FROM {schema}.jobs_archive")
        assert n_archive == 3
        await assert_master_invariant(
            conn, schema, retention=_FOLD_RETENTION, seeded={gid, *ordinary}
        )
    finally:
        await conn.close()


async def test_vanilla_ghost_fold_converges_and_never_reenters(
    pg_dsn: str, module_pg_schema: Any
) -> None:
    """Vanilla mode: the fold is the archive-once guard + the verified CTE;
    the looped probe must show permanent convergence."""
    await _fold_loop_scenario(pg_dsn, module_pg_schema.schema_name, convert=False)


async def test_timescale_ghost_fold_converges_and_never_reenters(
    timescale_dsn: str, ts_schema: str
) -> None:
    """Hypertable mode: the ghost's two versions sit in DIFFERENT chunks
    (their stamps are 30h apart), so UNIQUE (id, finished_at) cannot catch
    a re-archive by accident - the not EXISTS guard is the only thing
    standing. The looped probe must show the fold, not a duplicate."""
    await _fold_loop_scenario(timescale_dsn, ts_schema, convert=True)


# ── 2. Deterministic attack on the lock-time age re-check ─────────────────


class _RetermBetweenWindowAndWriteConn:
    """ConnLike proxy that, the instant the candidate window returns (it
    holds no row locks - that is its design), retries a seeded job and
    re-terminalizes it with a FRESH finished_at on a second connection.
    The write statement's lock-time re-check is what must then drop the
    zero-age row instead of archiving it as a ghost."""

    def __init__(
        self,
        inner: asyncpg.Connection,
        race_conn: asyncpg.Connection,
        schema: str,
        jid: Any,
    ) -> None:
        self._inner = inner
        self._race = race_conn
        self._schema = schema
        self._jid = jid
        self.fired = False

    def transaction(self) -> object:
        return self._inner.transaction()

    def is_in_transaction(self) -> bool:
        return self._inner.is_in_transaction()

    def is_closed(self) -> bool:
        return self._inner.is_closed()

    async def fetchval(self, sql: str, *args: object) -> object:
        return await self._inner.fetchval(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        rows = await self._inner.fetch(sql, *args)
        # Fire on the target status's candidate window only: the prune
        # loop runs one candidate per terminal status, and a fire on an
        # earlier status's window would re-time the row before the
        # succeeded window ever ran (the candidate's own age predicate
        # would then mask the re-check under test).
        if not self.fired and "ORDER BY finished_at" in sql and args and args[0] == "succeeded":
            self.fired = True
            retried = await self._race.fetchrow(render(self._schema).retry_job, self._jid)
            assert retried is not None, "the mid-window retry did not match"
            await self._race.execute(
                f"UPDATE {self._schema}.jobs SET status = 'succeeded'::"
                f"{self._schema}.job_status, finished_at = clock_timestamp() WHERE id = $1",
                self._jid,
            )
        return rows

    async def execute(self, sql: str, *args: object) -> str:
        return await self._inner.execute(sql, *args)


async def test_zero_age_reterminalization_between_window_and_write_is_dropped(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """A job retried and re-terminalized inside the batch (between the
    candidate window and the write, deterministically) is terminal again
    but zero seconds old: the lock-time age re-check must keep it out of
    the archive - archiving it would remove a just-finished job from the
    live tables without serving its retention."""
    await _apply(pg_conn, settings)
    schema = settings.schema_name
    await pg_conn.execute(
        f"TRUNCATE {schema}.jobs, {schema}.jobs_archive, "
        f"{schema}.job_attempts, {schema}.job_attempts_archive CASCADE"
    )
    jid = await _seed_terminal_job(
        pg_conn, schema=schema, status="succeeded", finished_at=_NOW - timedelta(days=31)
    )
    race_conn = await asyncpg.connect(str(settings.pg_dsn))
    proxy = _RetermBetweenWindowAndWriteConn(pg_conn, race_conn, schema, jid)
    try:
        result = await prune_terminal_jobs(
            proxy,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=timedelta(days=365),
            schema=schema,
        )
    finally:
        await race_conn.close()

    assert proxy.fired, "the candidate window never ran"
    assert result.total_deleted == 0, "a zero-age re-terminalization was archived"
    live = await pg_conn.fetchrow(
        f"SELECT status, finished_at FROM {schema}.jobs WHERE id = $1", jid
    )
    assert live is not None and live["status"] == "succeeded", (
        "the just-re-terminalized job vanished from the live tables"
    )
    assert _NOW - live["finished_at"] < _FOLD_RETENTION, "the live row is not the fresh version"
    n_archive = await pg_conn.fetchval(
        f"SELECT count(*) FROM {schema}.jobs_archive WHERE id = $1", jid
    )
    assert n_archive == 0
    await assert_master_invariant(pg_conn, schema, retention=_FOLD_RETENTION, seeded={jid})


# ── 3. The write statement binds exactly its id array ────────────────────


async def test_write_statement_binds_exactly_its_id_array(
    pg_conn: asyncpg.Connection, settings: TaskQSettings
) -> None:
    """The bounded-writes discipline, enforced at the SQL itself: the write
    statement moves EXACTLY the ids bound in $3 - a subset candidate cannot
    leak onto eligible rows outside the array, and an empty array moves
    nothing even with a full candidate window waiting."""
    await _apply(pg_conn, settings)
    schema = settings.schema_name
    await pg_conn.execute(
        f"TRUNCATE {schema}.jobs, {schema}.jobs_archive, "
        f"{schema}.job_attempts, {schema}.job_attempts_archive CASCADE"
    )
    ids = await _seed_terminal_jobs_bulk(
        pg_conn, schema, count=5, status="succeeded", finished_at=_NOW - timedelta(days=31)
    )
    write_sql = _ARCHIVE_CTE_SQL.format(schema=schema)
    retention = timedelta(days=30)
    archive_retention = timedelta(days=365)

    # A strict subset bound: exactly those ids move, the rest stay live.
    # (The write CTE's own RETURNING is grouped counts; the moved set is
    # observed through the archive itself.)
    subset = ids[:2]
    rows = await pg_conn.fetch(write_sql, "succeeded", archive_retention, subset, retention)
    assert sum(r["cnt"] for r in rows) == len(subset)
    archived = await pg_conn.fetch(f"SELECT id FROM {schema}.jobs_archive")
    assert {r["id"] for r in archived} == set(subset)
    still_live = await pg_conn.fetch(f"SELECT id FROM {schema}.jobs WHERE status = 'succeeded'")
    assert {r["id"] for r in still_live} == set(ids) - set(subset)

    # An empty array: the window is full but NOTHING may move.
    rows = await pg_conn.fetch(write_sql, "succeeded", archive_retention, [], retention)
    assert rows == []
    assert await pg_conn.fetchval(f"SELECT count(*) FROM {schema}.jobs_archive") == 2

    # The full sweep finishes the rest through the same statement shape.
    result = await prune_terminal_jobs(
        pg_conn,
        retention_per_status={"succeeded": retention},
        archive_retention=archive_retention,
        schema=schema,
    )
    assert result.total_deleted == 3
    await assert_master_invariant(pg_conn, schema, retention=retention, seeded=set(ids))


# ── Timescale container (per module, the established pattern) ────────────

_TIMESCALE_IMAGE = "timescale/timescaledb:2.32.1-pg18"


@pytest.fixture(scope="module")
def timescale_container() -> Iterator[Any]:
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    with with_ephemeral_data(
        PostgresContainer(
            image=_TIMESCALE_IMAGE,
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


@pytest.fixture(scope="module")
def timescale_dsn(timescale_container: Any) -> str:
    return timescale_container.get_connection_url().replace(
        "postgresql+psycopg2://", "postgresql://"
    )


@pytest.fixture
async def ts_schema(timescale_dsn: str) -> AsyncIterator[str]:
    """A unique schema per test, released with no policy worker left on it."""
    schema = "ts_atk_" + new_uuid().hex[:12]
    try:
        yield schema
    finally:
        await _release_ts_schema(timescale_dsn, schema)


# ── 4. Re-archive racing the chunk boundary ──────────────────────────────


@pytest.mark.load_sensitive
async def test_rearchive_racing_chunk_drop_folds_without_duplicates(
    timescale_dsn: str, ts_schema: str
) -> None:
    """The fold runs while a REAL retention-policy run drops the standing
    row's chunk underneath it, across a fleet of ghosts straddling the
    boundary. Whatever order the two mechanisms land in, no id may ever
    hold two archive rows, no live row may survive, and a final drain
    must be a converged no-op (no resurrection, no re-entry)."""
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(conn, ts_schema, timescale_dsn, flag=True)
        # Eight ghosts whose standing rows are 3.0-3.8 days old: with 2-day
        # retention and 1-day chunks every standing row's chunk is
        # policy-droppable, and the ages straddle enough chunk boundaries
        # that the background worker and the prune genuinely interleave.
        gids = [
            await _seed_ghost_pair(
                conn,
                ts_schema,
                standing_fin=_NOW - timedelta(days=3.0 + 0.1 * i, hours=12),
                live_fin=_NOW - timedelta(days=3.0 + 0.1 * i, hours=36),
            )
            for i in range(8)
        ]
        # Pull the policies' next_start back to now: the chunk drops race
        # the prune from this moment on.
        await _schedule_policies(conn, ts_schema, next_start=datetime.now(UTC))

        for _ in range(3):
            # The production loop classifies a deadlock as transient. This
            # direct test call needs the equivalent retry on the idempotent
            # batch after PostgreSQL resolves the policy/prune race.
            for attempt in range(3):
                try:
                    await prune_terminal_jobs(
                        conn,
                        retention_per_status={"succeeded": _FOLD_RETENTION},
                        archive_retention=_FOLD_ARCHIVE_RETENTION,
                        schema=ts_schema,
                        batch_size=3,  # small batches widen the race window
                    )
                    break
                except asyncpg.exceptions.DeadlockDetectedError:
                    if attempt == 2:
                        raise
                    await asyncio.sleep(0.05)
            for gid in gids:
                facts = await _ghost_facts(conn, ts_schema, gid)
                assert not (facts["live"] and facts["archived"]), (
                    f"a ghost row reappeared live AND archived: {facts}"
                )
                assert facts["archived"] <= 1, (
                    f"an id holds {facts['archived']} archive rows - the "
                    "archive-once guard lost to the chunk-boundary race"
                )

        # Settle: let the policy's own run finish whatever the prune left.
        remaining_live = -1
        for _ in range(60):
            remaining_live = await conn.fetchval(
                f"SELECT count(*) FROM {ts_schema}.jobs WHERE status = 'succeeded'"
            )
            if remaining_live == 0:
                break
            await asyncio.sleep(0.5)
        assert remaining_live == 0, "a ghost's live row survived both mechanisms"

        # Convergence forever after: one more drain is a no-op and nothing
        # resurrects - an id whose standing row was chunk-dropped stays
        # gone; an id that still holds its archive row holds exactly one.
        final = await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=_FOLD_ARCHIVE_RETENTION,
            schema=ts_schema,
        )
        assert final.total_deleted == 0, "the settled state re-entered the prune window"
        for gid in gids:
            facts = await _ghost_facts(conn, ts_schema, gid)
            assert facts["live"] == 0
            assert facts["archived"] <= 1
        dupes = await conn.fetchval(
            f"SELECT count(*) FROM (SELECT id FROM {ts_schema}.jobs_archive "
            "GROUP BY id HAVING count(*) > 1) d"
        )
        assert dupes == 0, "duplicate archive rows exist somewhere in the archive"
    finally:
        await conn.close()


# ── 5. Expiry sweep vs drop_chunks on the same rows ─────────────────────

#: Bound on the concurrent pair. Both calls are short (a handful of small
#: batches and one chunk drop); the bound exists so a regression that blocks
#: on a chunk lock fails this test instead of the lane's own timeout.
_INTERPLAY_TIMEOUT_SECONDS = 60.0


async def test_expiry_sweep_vs_chunk_drop_no_double_delete_no_resurrection(
    timescale_dsn: str, ts_schema: str
) -> None:
    """Run archive expiry and the registered retention policy concurrently.

    Independent connections start behind one barrier. The sweep must delete
    exactly the young chunk's four expired rows while ``CALL run_job`` drops
    the old chunk, leaving no archive rows and a no-op final sweep. Running
    the job directly makes its completion synchronous; compression stays
    deferred because a simultaneous columnstore swap can deadlock the drop.
    """
    sweep_conn = await asyncpg.connect(timescale_dsn)
    policy_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(sweep_conn, ts_schema, timescale_dsn, flag=True)
        now = datetime.now(UTC)
        old_fin = now - timedelta(days=3, hours=12)  # policy-droppable chunk
        young_fin = now - timedelta(hours=6)  # young chunk, policy-kept
        for fin, expire_offset in [
            (old_fin, timedelta(days=1)),  # old chunk, future expire_at
            (old_fin, timedelta(hours=-1)),  # old chunk, past expire_at
            (young_fin, timedelta(hours=-1)),  # young chunk, past expire_at
        ]:
            for _ in range(4):
                await _seed_archive_row(
                    sweep_conn, ts_schema, finished_at=fin, expire_at=now + expire_offset
                )
        old_chunk = await _chunk_holding(sweep_conn, ts_schema, "jobs_archive", at=old_fin)
        young_chunk = await _chunk_holding(sweep_conn, ts_schema, "jobs_archive", at=young_fin)
        assert old_chunk != young_chunk, "the seed must span two chunks"
        retention_job = await _retention_job_id(sweep_conn, ts_schema, "jobs_archive")

        barrier = asyncio.Barrier(2)

        async def sweep() -> int:
            await barrier.wait()
            result = await archive_expiry_sweep(sweep_conn, schema=ts_schema, batch_size=3)
            return result.total_deleted

        async def drop_old_chunk() -> None:
            await barrier.wait()
            await policy_conn.execute("CALL run_job($1)", retention_job)

        async with asyncio.timeout(_INTERPLAY_TIMEOUT_SECONDS):
            async with asyncio.TaskGroup() as tasks:
                sweep_task = tasks.create_task(sweep())
                tasks.create_task(drop_old_chunk())

        # The composed work distribution, exact and quiescent by
        # construction: the four young-chunk past-expire rows are the
        # sweep's alone (their chunk is policy-kept), and the old chunk's
        # eight rows are the policy's (four below the floor and past
        # expire_at, four never the sweep's, one drop for all of them).
        assert sweep_task.result() == 4, (
            "the floor-bounded sweep owns exactly the young chunk's expired rows"
        )

        chunks_after = await _chunk_names(sweep_conn, ts_schema, "jobs_archive")
        assert old_chunk not in chunks_after, "the policy did not drop the old chunk"
        assert young_chunk in chunks_after, "the young chunk must survive the drop"
        assert await sweep_conn.fetchval(f"SELECT count(*) FROM {ts_schema}.jobs_archive") == 0

        # No resurrection: the settled state is a converged no-op.
        final_sweep = await archive_expiry_sweep(sweep_conn, schema=ts_schema, batch_size=100)
        assert final_sweep.total_deleted == 0
        assert await sweep_conn.fetchval(f"SELECT count(*) FROM {ts_schema}.jobs_archive") == 0
    finally:
        await sweep_conn.close()
        await policy_conn.close()


async def test_expiry_sweep_never_locks_the_policy_owned_chunk(
    timescale_dsn: str, ts_schema: str
) -> None:
    """An exclusively locked policy-owned chunk must not block archive expiry.

    Warms the sweep connection with six prepared executions under the default
    ``plan_cache_mode = auto`` (past PostgreSQL's five-custom-plan threshold)
    before seeding young expired rows and locking the old chunk. The sweep must
    still prune the policy-owned chunk, delete the young chunk's expired rows,
    preserve the old chunk's rows, and leave session ``plan_cache_mode``
    unchanged. A two-second statement timeout turns a missing write-arm floor
    or generic-plan fallback into a focused cancellation instead of blocking
    until the lane timeout.
    """
    sweep_conn = await asyncpg.connect(timescale_dsn)
    holder_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(sweep_conn, ts_schema, timescale_dsn, flag=True)
        assert await sweep_conn.fetchval("SHOW plan_cache_mode") == "auto"
        now = datetime.now(UTC)
        old_fin = now - timedelta(days=3, hours=12)  # policy-owned chunk
        young_fin = now - timedelta(hours=6)  # young chunk, sweep-owned
        old_ids = {
            await _seed_archive_row(
                sweep_conn, ts_schema, finished_at=old_fin, expire_at=now - timedelta(hours=1)
            )
            for _ in range(2)
        }
        old_chunk = await _chunk_holding(sweep_conn, ts_schema, "jobs_archive", at=old_fin)
        chunk_schema, chunk_name = old_chunk.split(".", 1)

        # Warm the connection past PostgreSQL's 5-execution custom-plan window
        # so a missing SET LOCAL plan_cache_mode = 'force_custom_plan' flips
        # the prepared floor-composed DELETE onto a generic plan.
        for _ in range(6):
            warm = await archive_expiry_sweep(
                sweep_conn, schema=ts_schema, batch_size=100, statement_timeout_ms=60_000
            )
            assert warm.total_deleted == 0

        young_ids = {
            await _seed_archive_row(
                sweep_conn, ts_schema, finished_at=young_fin, expire_at=now - timedelta(hours=1)
            )
            for _ in range(2)
        }

        async with holder_conn.transaction():
            await holder_conn.execute(
                f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN ACCESS EXCLUSIVE MODE'
            )
            result = await archive_expiry_sweep(
                sweep_conn, schema=ts_schema, batch_size=100, statement_timeout_ms=2000
            )

        assert await sweep_conn.fetchval("SHOW plan_cache_mode") == "auto"
        assert result.total_deleted == 2, (
            "the sweep deletes the young chunk's expired rows and none of the old chunk's"
        )
        surviving = {
            r["id"] for r in await sweep_conn.fetch(f"SELECT id FROM {ts_schema}.jobs_archive")
        }
        assert surviving == old_ids, (
            "the old chunk's rows are the policy's to drop; the young chunk's expired rows are gone"
        )
        assert not (young_ids & surviving)
    finally:
        await sweep_conn.close()
        await holder_conn.close()


async def test_event_ttl_sweep_never_locks_the_policy_owned_chunk(
    timescale_dsn: str, ts_schema: str
) -> None:
    """An exclusively locked policy-owned chunk must not block event retention.

    Warms the sweep connection with six prepared executions while the session
    keeps ``plan_cache_mode = auto`` (each shipped call pins a custom plan,
    while an unpinned counterfactual crosses PostgreSQL's five-execution
    custom-plan threshold and flips to a generic plan) before seeding rows,
    then holds the below-floor chunk ACCESS EXCLUSIVE and runs the event-TTL
    sweep. The write arm carries the same policy floor as
    the two read arms, so TimescaleDB prunes — and therefore locks — only the
    chunks the ``occurred_at >= $floor`` bound admits: the sweep deletes the
    above-floor expired rows while the below-floor rows are left to the policy
    and the ``force_custom_plan`` pin keeps the prepared statement from flipping
    to a generic plan that would re-expand the DELETE across every chunk. A
    two-second statement timeout turns a missing write-arm floor or plan pin
    into a focused cancellation instead of blocking until the lane timeout.
    """
    sweep_conn = await asyncpg.connect(timescale_dsn)
    holder_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(sweep_conn, ts_schema, timescale_dsn, flag=True)
        widened = timedelta(days=3)
        await _widen_event_retention_policy(sweep_conn, ts_schema, widened)
        # Re-registering the policy re-armed its job at ~now: wait out any run
        # the launcher already claimed before the seeds land, or the policy's
        # own drop_chunks races this test's below-floor chunk.
        await _drain_claimed_policy_runs(sweep_conn, ts_schema)
        assert await sweep_conn.fetchval("SHOW plan_cache_mode") == "auto"

        # Warm the connection past PostgreSQL's 5-execution custom-plan window
        # so a missing SET LOCAL plan_cache_mode = 'force_custom_plan' flips
        # the prepared floor-composed DELETE onto a generic plan.
        for _ in range(6):
            warm = await sweep_expired_events(
                sweep_conn,
                schema=ts_schema,
                retention=timedelta(days=1),
                statement_timeout_ms=60_000,
            )
            assert warm == 0

        now = datetime.now(UTC)
        # 5 d clears the 3 d floor by more than one whole event chunk interval
        # (event_retention_period / 4 = 1.75 d at the default), so the seed's
        # chunk lies wholly below the floor at ANY phase of the absolute chunk
        # grid - the invariant the lock hold below depends on.
        below_floor_age = timedelta(days=5)  # policy-owned: past the 3-day floor
        inside_window_age = timedelta(days=2)  # expired under 1 day, above the floor
        below_ids = {
            await _seed_event(sweep_conn, ts_schema, occurred_at=now - below_floor_age, detail={})
            for _ in range(2)
        }
        expired_ids = {
            await _seed_event(sweep_conn, ts_schema, occurred_at=now - inside_window_age, detail={})
            for _ in range(2)
        }
        old_chunk = await _chunk_holding(
            sweep_conn, ts_schema, "job_events", at=now - below_floor_age
        )
        young_chunk = await _chunk_holding(
            sweep_conn, ts_schema, "job_events", at=now - inside_window_age
        )
        assert old_chunk != young_chunk, "the seed must span two chunks"
        chunk_schema, chunk_name = old_chunk.split(".", 1)
        # Exclusion prunes on the chunk's RANGE, not the row's timestamp: a
        # chunk straddling the floor stays in the DELETE's plan, so the hold
        # below would block a sweep that is behaving correctly - a failure
        # indistinguishable from the regression this test exists to catch.
        assert await sweep_conn.fetchval(
            "SELECT range_end <= $3 FROM timescaledb_information.chunks "
            "WHERE chunk_schema = $1 AND chunk_name = $2",
            chunk_schema,
            chunk_name,
            now - widened,
        ), "the locked chunk must lie wholly below the policy floor"

        async with holder_conn.transaction():
            await holder_conn.execute(
                f'LOCK TABLE "{chunk_schema}"."{chunk_name}" IN ACCESS EXCLUSIVE MODE'
            )
            deleted = await sweep_expired_events(
                sweep_conn,
                schema=ts_schema,
                retention=timedelta(days=1),
                statement_timeout_ms=2000,
            )

        assert await sweep_conn.fetchval("SHOW plan_cache_mode") == "auto"
        assert deleted == 2, (
            "the sweep deletes the young chunk's expired rows and none of the policy-owned chunk's"
        )
        surviving = {
            int(r["id"]) for r in await sweep_conn.fetch(f"SELECT id FROM {ts_schema}.job_events")
        }
        assert surviving == below_ids, (
            "rows below the policy floor are the policy's to drop; the young "
            "chunk's expired rows are gone"
        )
        assert not (expired_ids & surviving)
    finally:
        await sweep_conn.close()
        await holder_conn.close()


# ── 6. The chunk-granularity vs expire_at gap, both directions ───────────


def _parse_interval(text: str) -> timedelta:
    """Parse the human interval form timescaledb_information renders
    ('2 days', '6 hours'), never SQL."""
    value, unit = text.strip().split(" ", 1)
    seconds = float(value)
    if unit.startswith("day"):
        return timedelta(days=seconds)
    if unit.startswith("hour"):
        return timedelta(hours=seconds)
    return timedelta(seconds=seconds)


async def test_policy_never_drops_a_chunk_before_its_rows_expire(
    timescale_dsn: str, ts_schema: str
) -> None:
    """The chunk-granularity vs expire_at gap, both directions, verified
    against the LIVE catalogs for rows the REAL archive write stamped.

    The write's stamping contract: expire_at = archived_at +
    archive_retention. Chunk drops key off finished_at: a chunk goes at
    the first policy run T with chunk_end < T - drop_after.

    Direction 1 (documented, BOUNDED): a row can outlive its expire_at
    inside a young chunk - the overshoot is chunk_end - archived_at,
    strictly less than one chunk interval.

    Direction 2 (the docs call hypertable retention 'stricter than
    vanilla expiry by however long the row sat in the hot table'): a
    chunk CAN drop before its rows' expire_at - exactly when the row was
    archived after its finished_at's chunk had elapsed - and the
    early-drop magnitude is strictly bounded by the hot-table latency
    (archived_at - finished_at). This attack DISPROVES the stronger
    'never drops before expire_at' reading: on main the early drop is
    real, deliberate, and bounded.

    The invariant that must actually hold: the earliest chunk-drop
    instant strictly follows finished_at + archive_retention for every
    write-stamped row (retention is never cut short of the job's own
    finish), and the registered drop_after equals the retention the
    write stamps with. A policy registered with a diverged interval cuts
    rows' retention short - the invariant fails on arrival.
    """
    conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(conn, ts_schema, timescale_dsn, flag=True)
        # Eight jobs across more than one chunk, archived by the real
        # prune (so expire_at is stamped by the write, not by hand).
        for i in range(8):
            await _seed_terminal_job(
                conn,
                schema=ts_schema,
                status="succeeded",
                finished_at=_NOW - timedelta(hours=6 * i + 6),
            )
        result = await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=_FOLD_ARCHIVE_RETENTION,
            schema=ts_schema,
        )
        assert result.total_deleted == 8

        policy_row = await conn.fetchrow(
            "SELECT config FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert policy_row is not None, "no retention policy registered for jobs_archive"
        config = policy_row["config"]
        if isinstance(config, str):
            config = json.loads(config)
        drop_after = _parse_interval(config["drop_after"])
        assert drop_after == _FOLD_ARCHIVE_RETENTION, (
            f"the policy's drop_after {drop_after} diverges from the retention "
            f"the archive write stamps expire_at with ({_FOLD_ARCHIVE_RETENTION})"
        )

        chunk_interval = await conn.fetchval(
            "SELECT d.interval_length FROM _timescaledb_catalog.hypertable h "
            "JOIN _timescaledb_catalog.dimension d ON d.hypertable_id = h.id "
            "WHERE h.schema_name = $1 AND h.table_name = 'jobs_archive'",
            ts_schema,
        )
        chunk_interval = timedelta(microseconds=chunk_interval)
        rows = await conn.fetch(
            f"SELECT id, finished_at, archived_at, expire_at FROM {ts_schema}.jobs_archive"
        )
        assert len(rows) == 8
        chunks = await conn.fetch(
            "SELECT range_start, range_end FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive'",
            ts_schema,
        )
        assert len(chunks) >= 2, "the seeds must span more than one chunk"
        cut_short: list[dict[str, str]] = []
        saw_direction_2 = False
        for row in rows:
            # The stamping contract: the write's expire_at is
            # archive-time plus the retention. archived_at and expire_at
            # are two separate clock_timestamp() evaluations in one
            # target list - two independent server clock reads. The
            # data-safety direction pins tight: the stamp may not cut the
            # promised retention short by more than one straddled clock
            # tick (an early expire_at is what lets the expiry sweep drop
            # a live row). The upper side carries the scheduler's
            # headroom (a late expire_at keeps the row longer - harmless)
            # while still reding a real stamping bug; see
            # _STAMP_GAP_SANITY for the CI evidence.
            stamp_gap = row["expire_at"] - row["archived_at"]
            assert stamp_gap >= _FOLD_ARCHIVE_RETENTION - timedelta(microseconds=1), (
                f"row {row['id']}: expire_at - archived_at = {stamp_gap}, cut "
                f"the promised {_FOLD_ARCHIVE_RETENTION} short - the expiry "
                "sweep could drop this row before its retention ends"
            )
            assert stamp_gap <= _FOLD_ARCHIVE_RETENTION + _STAMP_GAP_SANITY, (
                f"row {row['id']}: expire_at - archived_at = {stamp_gap}, not "
                f"the promised {_FOLD_ARCHIVE_RETENTION} (+{_STAMP_GAP_SANITY} "
                "scheduler headroom) - the write stamps expire_at from "
                "something other than archived_at + retention"
            )
            mine = [c for c in chunks if c["range_start"] <= row["finished_at"] < c["range_end"]]
            assert len(mine) == 1, f"row {row['id']} matches {len(mine)} chunks"
            chunk_end = mine[0]["range_end"]
            earliest_drop = chunk_end + drop_after
            # The invariant that must actually hold: the earliest chunk
            # drop is strictly after finished_at + retention - the job's
            # own finish is never retention-cut-short.
            if earliest_drop <= row["finished_at"] + _FOLD_ARCHIVE_RETENTION:
                cut_short.append(
                    {
                        "id": str(row["id"]),
                        "earliest_drop": str(earliest_drop),
                        "finished_at+retention": str(row["finished_at"] + _FOLD_ARCHIVE_RETENTION),
                    }
                )
            if chunk_end > row["archived_at"]:
                # Direction 1: the row can outlive its expire_at inside
                # its young chunk - bounded by one chunk interval.
                overshoot = chunk_end - row["archived_at"]
                assert overshoot < chunk_interval, (
                    f"row {row['id']} can outlive its expire_at by {overshoot}, "
                    f"past the one-chunk bound {chunk_interval}"
                )
            else:
                # Direction 2: the chunk drops first - the early-drop
                # magnitude is strictly bounded by the hot-table latency.
                saw_direction_2 = True
                early = row["expire_at"] - earliest_drop
                latency = row["archived_at"] - row["finished_at"]
                assert early < latency, (
                    f"row {row['id']} drops {early} before its expire_at, "
                    f"past the hot-table latency bound {latency}"
                )
        assert not cut_short, (
            f"chunks whose rows the policy would drop BEFORE finished_at + retention: {cut_short}"
        )
        # The freshly archived rows sit ~30h after their finished_at, so
        # their 1-day chunks had already elapsed at archive time: the
        # corpus must exercise the early-drop direction, not just the
        # young-chunk one.
        assert saw_direction_2, "the corpus never exercised the early-drop direction"
    finally:
        await conn.close()


# ── 7. Plan truth on the hypertable ──────────────────────────────────────


async def test_expiry_sweep_plan_is_index_bounded_per_chunk_and_windows_prune(
    timescale_dsn: str, ts_schema: str
) -> None:
    """Pin the no-floor expiry plan and partition-column window pruning.

    The bare expiry template bounds expire_at, not the finished_at partition
    column, so every chunk its candidate window touches must use the
    expire_at index as an Index Cond rather than walking the chunk
    population. This is the no-floor/policy-less shape; the floor-composed
    statement's old-chunk exclusion has its own lock-based regression test.
    A finished_at-windowed read must prune chunks for real.
    """
    conn = await asyncpg.connect(timescale_dsn)
    compressor_conn = await asyncpg.connect(timescale_dsn)
    try:
        await _migrate_ts(conn, ts_schema, timescale_dsn, flag=True)
        now = datetime.now(UTC)
        # The expiry corpus: three ages over three 1-day chunks. The
        # sixth day's rows are the negative control's WITNESS chunk: a
        # non-overlapping, guaranteed-rowstore chunk the forced policy
        # run can compress even when the setup window's claimed run
        # compressed the three expiry chunks first; it is dropped
        # before the plan runs, restoring the three-chunk shape.
        for age_days in (6.0, 3.5, 1.5, 0.5):
            fin = now - timedelta(days=age_days)
            for _ in range(3):
                await _seed_archive_row(
                    conn,
                    ts_schema,
                    finished_at=fin,
                    expire_at=fin + _FOLD_ARCHIVE_RETENTION,
                )

        # THE NEGATIVE CONTROL (the real engine, not a faked plan): the
        # deferral moved next_start, but an already-claimed policy run
        # executes anyway - the exact interleave the CI run hit. The
        # control runs the REAL policy synchronously through the
        # engine's own job runner: CALL run_job returns only after that
        # policy run completes, so there is no launch-versus-finish race
        # to gate on. The witness chunk is decompressed to rowstore
        # FIRST, the compressed-identity baseline is snapshotted AFTER
        # that (the witness's rowstore state is part of the baseline and
        # its recompression is a strict NEW identity), and both are
        # pinned: the witness is rowstore immediately before the call
        # and columnar after it - a setup run that already compressed
        # every expiry chunk cannot satisfy this vacuously.
        job_id, application_name = await _compression_job(conn, ts_schema)
        witness = await conn.fetchrow(
            "SELECT chunk_schema, chunk_name, COALESCE(is_compressed, false) AS compressed "
            "FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "ORDER BY range_start LIMIT 1",
            ts_schema,
        )
        assert witness is not None, "the hypertable has no chunks after the seed"
        if witness["compressed"]:
            await conn.execute(
                f"SELECT decompress_chunk('{witness['chunk_schema']}.{witness['chunk_name']}')"
            )
        baseline_names = {
            r["chunk_name"]
            for r in await conn.fetch(
                "SELECT chunk_name FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
                "AND is_compressed",
                ts_schema,
            )
        }
        witness_state = await conn.fetchval(
            "SELECT COALESCE(is_compressed, false) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND chunk_name = $2",
            ts_schema,
            witness["chunk_name"],
        )
        assert witness_state is False, (
            "the witness chunk is columnar immediately before the policy call"
        )
        # CALL run_job executes the policy in this session and returns
        # after it completes; a background copy still claimed would
        # serialize on the chunks' locks, never corrupt the control.
        for _attempt in range(3):
            try:
                await conn.execute("CALL run_job($1)", job_id)
                break
            except asyncpg.exceptions.ObjectNotInPrerequisiteStateError:
                raise
            except Exception:
                if _attempt == 2:
                    raise
                await asyncio.sleep(0.5)
        witness_after = await conn.fetchval(
            "SELECT COALESCE(is_compressed, false) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND chunk_name = $2",
            ts_schema,
            witness["chunk_name"],
        )
        assert witness_after is True, (
            "the witness chunk did not rematerialize columnar under the synchronous policy run"
        )
        after_names = {
            r["chunk_name"]
            for r in await conn.fetch(
                "SELECT chunk_name FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
                "AND is_compressed",
                ts_schema,
            )
        }
        assert after_names - baseline_names, (
            f"the synchronous policy run produced no NEW columnar chunk - "
            f"the negative control's witness did not compress: "
            f"baseline={sorted(baseline_names)} after={sorted(after_names)}"
        )

        # THE POLICY BARRIER: the exact compression job paused (no
        # future claims), its in-flight run drained by the exact
        # execution identity (the forced run's multi-chunk compression
        # can straddle the decompression below otherwise), every chunk
        # decompressed, and the witness's chunk dropped, restoring the
        # three expiry chunks the plan's assertions expect.
        await conn.execute("SELECT alter_job($1, scheduled => false)", job_id)
        await _wait_for_job_drained(conn, application_name)
        compressed = await conn.fetch(
            "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
            "AND is_compressed",
            ts_schema,
        )
        for c in compressed:
            await conn.execute(f"SELECT decompress_chunk('{c['chunk_schema']}.{c['chunk_name']}')")
        await conn.execute(
            f"SELECT drop_chunks('{ts_schema}.jobs_archive', "
            "older_than => (now() - interval '4 days'))"
        )

        n_chunks = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks "
            "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive'",
            ts_schema,
        )
        assert n_chunks == 3

        # THE PLAN, ATOMIC AGAINST A CLAIMED RUN: a claimed-but-not-yet-
        # visible compression worker cannot be seen in pg_stat_activity,
        # so the observation is guarded by real locks instead: this
        # transaction holds the hypertable and its exact chunks, any
        # claimed run blocks on them, and the rowstore premise is
        # re-asserted under the lock before both plans are read. The
        # serialization is proven with the probe compression's OWN
        # backend: its pid is captured before the task, and the poll
        # observes that exact pid in a real Lock wait for as long as
        # the plan observation runs - no timing-only claim. The task is
        # reaped on every path: the normal path waits for it only after
        # the transaction has rolled back (the lock released), and any
        # other exception cancels and reaps it, suppressing only the
        # child's CancelledError while the outer exception propagates.
        class _PlanObservedError(Exception):
            pass

        compress_task: asyncio.Task[object] | None = None
        try:
            with pytest.raises(_PlanObservedError):
                async with conn.transaction():
                    await conn.execute(
                        f'LOCK TABLE "{ts_schema}".jobs_archive IN ACCESS SHARE MODE'
                    )
                    for chunk in await conn.fetch(
                        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
                        "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive'",
                        ts_schema,
                    ):
                        await conn.execute(
                            f'LOCK TABLE "{chunk["chunk_schema"]}"."{chunk["chunk_name"]}" '
                            "IN ACCESS EXCLUSIVE MODE"
                        )
                    compressed_now = await conn.fetchval(
                        "SELECT count(*) FROM timescaledb_information.chunks "
                        "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
                        "AND COALESCE(is_compressed, false)",
                        ts_schema,
                    )
                    assert compressed_now == 0, (
                        f"{compressed_now} chunk(s) are still columnar at the plan's "
                        "read: the barrier failed to restore the rowstore premise"
                    )
                    oldest = await conn.fetchrow(
                        "SELECT chunk_schema, chunk_name FROM timescaledb_information.chunks "
                        "WHERE hypertable_schema = $1 AND hypertable_name = 'jobs_archive' "
                        "ORDER BY range_start LIMIT 1",
                        ts_schema,
                    )
                    assert oldest is not None
                    compressor_pid = await compressor_conn.fetchval("SELECT pg_backend_pid()")
                    compress_task = asyncio.create_task(
                        compressor_conn.execute(
                            "SELECT compress_chunk($1)",
                            f'"{oldest["chunk_schema"]}"."{oldest["chunk_name"]}"',
                        )
                    )
                    # The real Lock wait: the compressor's own backend,
                    # observed waiting on the held chunk lock.
                    lock_wait_deadline = asyncio.get_running_loop().time() + 10.0
                    waiting = 0
                    while asyncio.get_running_loop().time() < lock_wait_deadline:
                        waiting = await conn.fetchval(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE pid = $1 AND wait_event_type = 'Lock' "
                            "AND datname = current_database()",
                            compressor_pid,
                        )
                        if waiting:
                            break
                        await asyncio.sleep(0.05)
                    assert waiting and not compress_task.done(), (
                        "the probe compression never entered a real lock wait: "
                        "the plan observation is not atomic against a claimed run"
                    )
                    plan_rows = await conn.fetch(
                        f"EXPLAIN (FORMAT TEXT) {_EXPIRY_CTE_SQL.format(schema=ts_schema)}", 10
                    )
                    plan = "\n".join(r[0] for r in plan_rows)
                    expired_arm = plan.split("CTE expired", 1)[1].split("CTE deleted", 1)[0]
                    # Timescale's chunk-exclusion machinery scans the compressed
                    # chunk's metadata; that is not the sweep's row scan. The bound
                    # under test is the one on the real chunks.
                    chunk_scans = [
                        line
                        for line in expired_arm.splitlines()
                        if "Scan" in line
                        and " on _hyper" in line
                        and "_chunk_compressed" not in line
                    ]
                    assert chunk_scans, f"the expiry window names no chunk scan:\n{expired_arm}"
                    for line in chunk_scans:
                        assert "Index Scan" in line and "_jobs_archive_expire_at_idx" in line, (
                            f"a chunk scan in the expiry window is not index-bounded: {line}"
                        )
                    # Every alive chunk is present in this no-floor plan (its
                    # only bound is not the partition column) and each is
                    # index-bounded above.
                    expired_chunks = {
                        tok
                        for line in expired_arm.splitlines()
                        for tok in line.split()
                        if tok.startswith("_hyper_") and tok.endswith("_chunk")
                    }
                    assert len(expired_chunks) == 3, (
                        f"the expiry window must touch every alive chunk, index-bounded:\n{expired_arm}"
                    )

                    # Partition-column window: chunk pruning, for real.
                    window_rows = await conn.fetch(
                        f"""EXPLAIN (FORMAT TEXT) SELECT count(*) FROM "{ts_schema}".jobs_archive
                        WHERE finished_at >= $1::timestamptz AND finished_at < $2::timestamptz""",
                        now - timedelta(hours=12),
                        now,
                    )
                    window_plan = "\n".join(r[0] for r in window_rows)
                    chunk_tokens = {
                        tok
                        for line in window_plan.splitlines()
                        for tok in line.split()
                        if tok.startswith("_hyper_") and tok.endswith("_chunk")
                    }
                    assert chunk_tokens, f"the plan must read chunks:\n{window_plan}"
                    assert len(chunk_tokens) < n_chunks, (
                        f"a partition-column window must prune at least one chunk "
                        f"(read {len(chunk_tokens)} of {n_chunks}):\n{window_plan}"
                    )
                    raise _PlanObservedError
            # The normal path: the transaction has rolled back and the
            # lock is released; the compression lands now, which closes
            # the serialization proof.
            assert compress_task is not None
            await compress_task
        finally:
            if compress_task is not None:
                if not compress_task.done():
                    compress_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await compress_task
                elif not compress_task.cancelled():
                    # The compression's own outcome is consumed on every
                    # path (a compress that failed before the finally
                    # included), so no unretrieved-task diagnostic can
                    # follow the outer exception.
                    with contextlib.suppress(Exception):
                        compress_task.exception()

    finally:
        await conn.close()
        await compressor_conn.close()


# ── 8. The flag boundary on one database ─────────────────────────────────


async def test_flag_flip_cycle_on_one_database_converges(
    timescale_dsn: str, ts_schema: str
) -> None:
    """off -> on -> off -> on on the same schema: convergence, no duplicate
    policies, no orphaned chunks, the migration ledger checksums untouched,
    the off position a verified ZERO-SQL gate, and the vanilla runtime
    paths unharmed on the still-converted schema after each downgrade
    attempt (runtime code never branches on the mode)."""
    conn = await asyncpg.connect(timescale_dsn)
    try:
        # off (virgin): plain migrations, vanilla schema.
        await conn.execute(f'DROP SCHEMA IF EXISTS "{ts_schema}" CASCADE')
        await apply_pending(conn, schema=ts_schema)
        ledger = await conn.fetch(
            f"SELECT version, checksum FROM {ts_schema}.schema_migrations ORDER BY version"
        )
        ht_off = await conn.fetchval(
            "SELECT count(*) FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert ht_off == 0

        # on.
        on_settings = _ts_settings(timescale_dsn, ts_schema, flag=True)
        report = await enable_hypertables(conn, schema=ts_schema, settings=on_settings)
        assert set(report.converted) == {"job_events", "jobs_archive", "job_attempts_archive"}
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )
        jid_on = await _seed_terminal_job(
            conn, schema=ts_schema, status="succeeded", finished_at=_NOW - timedelta(days=31)
        )
        prune_on = await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=_FOLD_ARCHIVE_RETENTION,
            schema=ts_schema,
        )
        assert prune_on.total_deleted == 1, "the prune must work on the converted schema"

        # off (downgrade attempt): the zero-SQL gate, verified against the
        # refusing stub; the schema stays converted and the vanilla paths
        # (the same prune, the expiry sweep) keep working on it.
        off_settings = _ts_settings(timescale_dsn, ts_schema, flag=False)
        noop = await enable_hypertables(
            _RefusingConn(),  # pyright: ignore[reportArgumentType]  # Why: the contract under test is that this value is never used.
            schema=ts_schema,
            settings=off_settings,
        )
        assert noop == HypertableReport(converted=(), retention_policies=())
        ht_still = await conn.fetchval(
            "SELECT count(*) FROM _timescaledb_catalog.hypertable WHERE schema_name = $1",
            ts_schema,
        )
        assert ht_still == 3, "a downgrade attempt must not silently un-convert"
        jid_off = await _seed_terminal_job(
            conn, schema=ts_schema, status="failed", finished_at=_NOW - timedelta(days=31)
        )
        prune_off = await prune_terminal_jobs(
            conn,
            retention_per_status={"failed": _FOLD_RETENTION},
            archive_retention=_FOLD_ARCHIVE_RETENTION,
            schema=ts_schema,
        )
        assert prune_off.total_deleted == 1, "the prune broke after a downgrade attempt"
        sweep_off = await archive_expiry_sweep(conn, schema=ts_schema, batch_size=100)
        assert sweep_off.total_deleted >= 0  # runs clean on the converted schema

        # on again: skip conversion, exactly three policies - no duplicates.
        report2 = await enable_hypertables(conn, schema=ts_schema, settings=on_settings)
        assert report2.converted == (), "an already-converted schema must not re-convert"
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert n_policies == 3, f"policies accumulated: {n_policies}"
        # The re-registration (remove-then-add inside enable) reset the
        # policies' next_start to the scheduler's default - the
        # background worker can fire mid-test and eat the archived rows
        # the final read counts. The policies defer again, the same way
        # the first lap deferred them.
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )

        # off once more, then on (the cycle's second lap).
        await enable_hypertables(_RefusingConn(), schema=ts_schema, settings=off_settings)  # pyright: ignore[reportArgumentType]  # Why: same zero-SQL contract, second lap of the cycle.
        report3 = await enable_hypertables(conn, schema=ts_schema, settings=on_settings)
        assert report3.converted == ()
        n_policies = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.jobs "
            "WHERE hypertable_schema = $1 AND proc_name = 'policy_retention'",
            ts_schema,
        )
        assert n_policies == 3
        await _schedule_policies(
            conn, ts_schema, next_start=datetime.now(UTC) + timedelta(days=3650)
        )

        # No orphaned chunks: every chunk the catalogs show belongs to one
        # of the schema's three hypertables, and show_chunks agrees with
        # the information view.
        info_chunks = await conn.fetchval(
            "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = $1",
            ts_schema,
        )
        shown = await conn.fetchval(
            "SELECT count(*) FROM ("
            "SELECT show_chunks(format('%I.%I', hypertable_schema, hypertable_name)) AS ch "
            "FROM timescaledb_information.hypertables WHERE hypertable_schema = $1) s",
            ts_schema,
        )
        assert info_chunks == shown, "orphaned chunks: the catalogs disagree"

        # The migration ledger is untouched by the whole cycle.
        ledger_after = await conn.fetch(
            f"SELECT version, checksum FROM {ts_schema}.schema_migrations ORDER BY version"
        )
        assert [tuple(r) for r in ledger_after] == [tuple(r) for r in ledger], (
            "the flag cycle wrote to the migration ledger"
        )
        # And the archive holds the cycle's own rows and nothing else.
        # The rows' persistence is deliberately not this pin's claim: on
        # the converted schema the aged tail belongs to the retention
        # policy (the policy floor's documented boundary — the policy's
        # first registered run drops the aged tail whole-chunk, silently,
        # at the scheduler's own instant), so a drop between the prunes
        # and this read is the policy's legitimate expiry, never a cycle
        # defect. The cycle's claim is the other direction: no FOREIGN
        # archive row exists (a re-archive or a spurious move would put
        # one there), and each lap's prune deleted exactly one job
        # (asserted at the lap).
        archive_ids = await conn.fetch(f"SELECT id FROM {ts_schema}.jobs_archive")
        foreign = {r["id"] for r in archive_ids} - {jid_on, jid_off}
        assert not foreign, f"the cycle's archive gained foreign rows: {foreign}"
        await assert_master_invariant(
            conn,
            ts_schema,
            retention=_FOLD_RETENTION,
        )
    finally:
        await conn.close()


# ── 9. The loud refusal leaves the ledger and the prune untouched ────────


async def test_loud_refusal_leaves_ledger_and_prune_untouched(pg_dsn: str) -> None:
    """Opt-in on a vanilla server after the schema migrated: the refusal
    names the setting, converts nothing, writes nothing to the migration
    ledger, and the prune path still converges on the schema afterwards."""
    schema = "ts_atk_refusal"
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
        ledger = await conn.fetch(
            f"SELECT version, checksum FROM {schema}.schema_migrations ORDER BY version"
        )
        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_TIMESCALEDB_HYPERTABLES": "true",
            }
        )
        with pytest.raises(TimescaleDBUnavailableError, match="TASKQ_TIMESCALEDB_HYPERTABLES"):
            await enable_hypertables(conn, schema=schema, settings=settings)
        ledger_after = await conn.fetch(
            f"SELECT version, checksum FROM {schema}.schema_migrations ORDER BY version"
        )
        assert [tuple(r) for r in ledger_after] == [tuple(r) for r in ledger], (
            "the refused opt-in wrote to the migration ledger"
        )
        # The vanilla prune path is unharmed after the refusal.
        jid = await _seed_terminal_job(
            conn, schema=schema, status="succeeded", finished_at=_NOW - timedelta(days=31)
        )
        result = await prune_terminal_jobs(
            conn,
            retention_per_status={"succeeded": _FOLD_RETENTION},
            archive_retention=timedelta(days=365),
            schema=schema,
        )
        assert result.total_deleted == 1
        await assert_master_invariant(conn, schema, retention=_FOLD_RETENTION, seeded={jid})
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

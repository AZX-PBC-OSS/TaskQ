"""PG 18 server-side uuid7 defaults and the keyset cursors that replaced the
double-``array_agg`` UUID-max workaround.

Three claims, each pinned against a real PostgreSQL schema built by the
bundled migrations:

1. ``01.00.44_03`` gives the plain-``uuid`` id columns a ``DEFAULT
   uuidv7()``: a row inserted without an id anywhere (an operator's repair
   INSERT, a backfill, the sweep's own fire row) gets a valid RFC 9562
   version-7 id, while an explicitly bound id still wins. Two tables are
   deliberate exceptions - ``workers`` (its registration INSERT binds the
   worker's own id) and ``jobs_archive`` (the archive writer copies ``jobs``'
   explicit column list) - and the catalog-derived coverage pin at the end of
   this module fails when a new ``uuid``-id table appears without either a
   default or a recorded exemption. The mechanism is
   the column default; inserting the row is the only way to observe it.
2. The keyset cursors of the bulk cancel and batch abort drains read the
   window's last id. NOTE ON THE NAME: this module is named for the
   ``max(uuid)`` aggregate the plan expected PG 18 to ship - it does not
   exist. Measured on 18.6, 18.7 and 19.0:
   ``SELECT count(*) FROM pg_proc WHERE proname IN ('min','max') AND
   pg_get_function_arguments(oid) LIKE '%uuid%'`` returns 0 and
   ``select max(uuidv7())`` fails with ``function max(uuid) does not
   exist``. The cursor is therefore the window's tail row, and the pins
   below cover the behaviour it owes (every page, every matching row,
   exactly once) rather than a phantom aggregate.
3. ``_RUN_REVISION_SQL`` - the admin run stream's emit decision - moves for
   a row INSERT, an in-place UPDATE, and absorption-changing edge retention,
   including an admin retry or join reconciliation that advances no lifecycle
   clock and resolutions whose commit order is the reverse of their timestamp
   order. Job, signal, and ledger families pair their last-change clock with
   exact status/derived-state totals in the same aggregate scan; the edge
   family contributes its exact row count.
"""

# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema identifier; every value is $-bound.

from __future__ import annotations

import json
import uuid
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._batch_sql import abort_batch, render_batch_sql
from taskq.backend._protocol import JobFilter
from taskq.testing.fixtures import (
    ModulePgSchema,
    pg_backend_on_throwaway_schema,
)
from taskq.testing.pg import create_pending_job, create_running_job, create_worker
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sql_ledger import LEDGER_TERMINAL_BY_ID_SQL
from taskq.workflows._sweep import prune_wf_edge, sweep_join_rederive
from taskq.workflows.api._hitl import _RESOLVE_CAS_SQL
from taskq.workflows.api._runner_exit import retry_workflow_node
from tests._wf_fixtures import (
    fire_count,
    seed_edge,
    seed_flow,
    seed_join,
    seed_running_node,
)

pytestmark = pytest.mark.integration


def _run_revision_sql(schema: str) -> str:
    """Lazy import so non-[fastapi] extras lanes can collect this module."""
    from taskq.web.admin._wf_actions import _RUN_REVISION_SQL

    return _RUN_REVISION_SQL.format(schema=schema)


def _wf_rows() -> tuple[Any, Any]:
    """Lazy import so non-[fastapi] extras lanes can collect this module."""
    from taskq.web.admin._wf_rows import fetch_run_view, run_state_json

    return fetch_run_view, run_state_json


#: The tables whose ``id`` is a plain ``uuid`` and therefore takes the
#: server-side default, each with the minimal INSERT that omits the column.
#: ``admin_audit`` is deliberately absent: its id is ``bigserial`` (a bigint
#: identity), so ``DEFAULT uuidv7()`` is a type error there - see
#: ``test_admin_audit_id_stays_a_bigint_identity``.
_ID_DEFAULT_INSERTS: dict[str, tuple[str, tuple[Any, ...]]] = {
    "jobs": (
        'INSERT INTO "{schema}".jobs (actor, queue, payload, max_attempts, retry_kind) '
        "VALUES ('ops', 'default', '{{}}'::jsonb, 3, 'transient') RETURNING id",
        (),
    ),
    "wf_join_fire": (
        'INSERT INTO "{schema}".wf_join_fire (join_job_id, flow_id, step_key) '
        "VALUES ($1, $2, 'join') RETURNING id",
        (new_uuid(), new_uuid()),
    ),
    "wf_outbox": (
        'INSERT INTO "{schema}".wf_outbox (join_job_id, flow_id, consumer_step_key) '
        "VALUES ($1, $2, 'consume') RETURNING id",
        (new_uuid(), new_uuid()),
    ),
    "wf_step_ledger": (
        'INSERT INTO "{schema}".wf_step_ledger (flow_id, job_id, step_key, attempt, status) '
        "VALUES ($1, $2, 'step', 1, 'running') RETURNING id",
        (new_uuid(), new_uuid()),
    ),
    "wf_signals": (
        'INSERT INTO "{schema}".wf_signals '
        "(workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
        "VALUES ($1, 'node', 'signal', 1, 'call', 'held') RETURNING id",
        (new_uuid(),),
    ),
    "cron_schedules": (
        'INSERT INTO "{schema}".cron_schedules (actor, cron_expr, next_fire_at) '
        "VALUES ('ops', '0 * * * *', statement_timestamp()) RETURNING id",
        (),
    ),
    "batches": (
        "INSERT INTO \"{schema}\".batches (queue) VALUES ('default') RETURNING id",
        (),
    ),
}


def _assert_uuid7(minted: uuid.UUID, where: str) -> None:
    assert minted.version == 7, f"{where} minted a v{minted.version} id: {minted}"
    assert minted.variant == uuid.RFC_4122, f"{where} minted a non-RFC-4122 id: {minted}"


@pytest.mark.parametrize("table", sorted(_ID_DEFAULT_INSERTS))
async def test_id_default_mints_a_uuid7(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    table: str,
) -> None:
    """An INSERT that omits ``id`` on *table* comes back with a version-7 id
    the server minted, and the catalog shows where it came from."""
    schema = module_pg_schema.schema_name
    insert, args = _ID_DEFAULT_INSERTS[table]

    minted = await clean_pg_conn.fetchval(insert.format(schema=schema), *args)
    _assert_uuid7(minted, table)

    column_default = await clean_pg_conn.fetchval(
        "SELECT column_default FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 AND column_name = 'id'",
        schema,
        table,
    )
    assert column_default is not None and "uuidv7" in column_default, (
        f"{table}.id carries no uuidv7 default: {column_default!r}"
    )


async def test_id_defaults_stay_time_ordered_across_inserts(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """Two ids the server mints in sequence sort in insert order - the
    property every keyset cursor over these tables depends on."""
    schema = module_pg_schema.schema_name
    first = await clean_pg_conn.fetchval(
        f"INSERT INTO \"{schema}\".batches (queue) VALUES ('default') RETURNING id"
    )
    second = await clean_pg_conn.fetchval(
        f"INSERT INTO \"{schema}\".batches (queue) VALUES ('default') RETURNING id"
    )
    _assert_uuid7(second, "batches")
    assert first < second, (
        f"the server-minted ids are not time-ordered: {first} !< {second} - a "
        "keyset cursor over them would re-walk"
    )


async def test_an_explicit_id_still_wins_over_the_default(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """The default is additive: the application's own minted id (the TID251
    seam) is stored unchanged, so a producer that knows the id before the row
    exists keeps that contract."""
    schema = module_pg_schema.schema_name
    job_id = new_job_id()
    stored = await clean_pg_conn.fetchval(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind) '
        "VALUES ($1, 'ops', 'default', '{}'::jsonb, 3, 'transient') RETURNING id",
        job_id,
    )
    assert stored == job_id


async def test_admin_audit_id_stays_a_bigint_identity(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """``admin_audit.id`` is ``bigserial``, not uuid: the one table in the
    plan's list that cannot take ``DEFAULT uuidv7()``. Pinned so the absence
    reads as a decision rather than an oversight."""
    schema = module_pg_schema.schema_name
    column = await clean_pg_conn.fetchrow(
        "SELECT data_type, column_default FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'admin_audit' AND column_name = 'id'",
        schema,
    )
    assert column is not None
    assert column["data_type"] == "bigint", column
    assert column["column_default"] is not None and "nextval" in column["column_default"], column
    minted = await clean_pg_conn.fetchval(
        f'INSERT INTO "{schema}".admin_audit '
        "(principal_subject, action, target_type, target_id) "
        "VALUES ('ops', 'probe', 'job', 'none') RETURNING id"
    )
    assert isinstance(minted, int)


# ── the keyset cursors: every page, every matching row, exactly once ────


async def test_bulk_cancel_drains_every_page_with_the_window_cursor(pg_dsn: str) -> None:
    """The bulk cancel drain over more rows than one page, through the real
    ``PostgresBackend.cancel_where`` -> ``event_writer_batch_size`` wiring:
    every matching row is cancelled,
    exactly once, in id order across pages.
    A cursor that does not advance (NULL, or the window's head) either stops
    the drain with rows left pending or re-walks them."""
    async with pg_backend_on_throwaway_schema(
        pg_dsn,
        prefix="pg18cursor_c",
        settings_overrides={"event_writer_batch_size": "3"},
    ) as app:
        schema = app.deps.settings.schema_name
        conn = await asyncpg.connect(pg_dsn)
        try:
            seeded = [await create_pending_job(conn, schema) for _ in range(11)]

            result = await app.backend.cancel_where(JobFilter(), reason="page-drain")

            assert result.cancelled_directly == len(seeded)
            assert list(result.cancelled_ids) == sorted(seeded), (
                "the drain must return every matching id once, ascending across pages: "
                f"{len(result.cancelled_ids)} ids for {len(seeded)} seeded rows"
            )
            statuses = await conn.fetch(f'SELECT id, status FROM "{schema}".jobs ORDER BY id')
            assert [row["status"] for row in statuses] == ["cancelled"] * len(seeded)
        finally:
            await conn.close()


async def test_bulk_cancel_running_arm_drains_every_page_with_the_window_cursor(
    pg_dsn: str,
) -> None:
    """The running arm's rows stay ``running`` after their cancel stamp, so
    its cursor is the only thing keeping later pages from re-walking the
    prefix. Drive more rows than one page and require every id exactly once,
    ascending, with the cooperative (never terminal) outcome on every row."""
    async with pg_backend_on_throwaway_schema(
        pg_dsn,
        prefix="pg18cursor_r",
        settings_overrides={"event_writer_batch_size": "3"},
    ) as app:
        schema = app.deps.settings.schema_name
        conn = await asyncpg.connect(pg_dsn)
        try:
            worker_id = new_uuid()
            await create_worker(conn, schema, worker_id)
            seeded = [await create_running_job(conn, schema, worker_id) for _ in range(11)]

            result = await app.backend.cancel_where(JobFilter(), reason="running-page-drain")

            assert result.cancelled_directly == 0
            assert result.cancel_requested == len(seeded)
            assert list(result.cancel_requested_ids) == sorted(seeded), (
                "the running drain must return every matching id once, ascending across pages: "
                f"{len(result.cancel_requested_ids)} ids for {len(seeded)} seeded rows"
            )
            rows = await conn.fetch(f'SELECT status, cancel_phase FROM "{schema}".jobs ORDER BY id')
            assert [(row["status"], row["cancel_phase"]) for row in rows] == [("running", 1)] * len(
                seeded
            )
        finally:
            await conn.close()


async def test_batch_abort_drains_every_page_with_the_window_cursor(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """The batch abort's member drain over more rows than one page: every
    pending member is cancelled. Same statement family, same cursor defect
    class, pinned separately because it is a separate statement."""
    schema = module_pg_schema.schema_name
    batch_id = new_uuid()
    await clean_pg_conn.execute(
        f"INSERT INTO \"{schema}\".batches (id, queue) VALUES ($1, 'default')", batch_id
    )
    member_ids = []
    for _ in range(5):
        member = await create_pending_job(clean_pg_conn, schema)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
            member,
            '{"batch_id": "' + str(batch_id) + '"}',
        )
        member_ids.append(member)

    aborted = await abort_batch(
        clean_pg_conn, render_batch_sql(schema), batch_id, batch_size=2, statement_timeout_ms=5000
    )

    assert aborted == len(member_ids), (
        f"the abort drain stopped after {aborted} of {len(member_ids)} members"
    )
    statuses = await clean_pg_conn.fetch(
        f'SELECT status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])', member_ids
    )
    assert [row["status"] for row in statuses] == ["cancelled"] * len(member_ids)


# ── the SSE revision: insert and in-place update both move it ───────────


async def test_run_revision_moves_for_every_family_on_insert_and_in_place_update(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """Every row family the run page draws from moves the revision on BOTH
    change shapes: a row appearing (an INSERT) and a row rewritten in place
    (an UPDATE, which keeps the row's id). The three in-place cases are the
    ones a terminal-only clock misses - a node starting, a hold being
    resolved (the operator's own click), and a ledger row completing - and
    each is asserted on the shipped statement, so a leg that stops reading
    its family's change clock reds here."""
    schema = module_pg_schema.schema_name
    revision_sql = _run_revision_sql(schema)
    flow_id = new_uuid()

    async def revision() -> str:
        return await clean_pg_conn.fetchval(revision_sql, flow_id)

    seen = await revision()

    async def assert_moves(what: str) -> None:
        nonlocal seen
        moved = await revision()
        assert moved != seen, f"{what} must move the run revision"
        seen = moved

    # jobs: a node row appears, then starts running (started_at, same id).
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, '
        "status, metadata, step_key, fairness_key) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', $2::jsonb, "
        "'child', $3)",
        new_uuid(),
        '{"flow_id": "' + str(flow_id) + '"}',
        str(flow_id),
    )
    await assert_moves("a node row insert")
    await clean_pg_conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'running', started_at = clock_timestamp(), "
        "attempt = 1 WHERE (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    await assert_moves("a node claim (in place)")

    # wf_signals: a hold appears, then is resolved (resolved_at, same id).
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".wf_signals '
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
        "VALUES ($1, $2, 'approve', 'Approval', 1, 'call', 'held')",
        new_uuid(),
        flow_id,
    )
    await assert_moves("a hold insert")
    await clean_pg_conn.execute(
        f"UPDATE \"{schema}\".wf_signals SET status = 'delivered', "
        "resolved_at = clock_timestamp() WHERE workflow_id = $1",
        flow_id,
    )
    await assert_moves("a hold resolve (in place)")

    # wf_step_ledger: an attempt is recorded, then completes (updated_at).
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, attempt, status) "
        "VALUES ($1, $2, $3, 'child', 1, 'running')",
        new_uuid(),
        flow_id,
        new_uuid(),
    )
    await assert_moves("a ledger claim insert")
    await clean_pg_conn.execute(
        f"UPDATE \"{schema}\".wf_step_ledger SET status = 'succeeded', "
        "updated_at = clock_timestamp() WHERE flow_id = $1",
        flow_id,
    )
    await assert_moves("a ledger terminal write (in place)")

    # Rows of another run never enter this run's revision.
    assert await clean_pg_conn.fetchval(revision_sql, new_uuid()) != seen


async def test_run_revision_moves_when_the_admin_retries_a_failed_node(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The admin's real manual-resume path is a visible state update too:
    ``retry_workflow_node`` re-pends a failed node without rewriting its
    creation, claim, or terminal clocks. The stream must emit the pending
    state now, not stay on the failed snapshot until some later write."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="retry_me")
    later = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="later")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'scheduled', "
        "scheduled_at = clock_timestamp() + interval '1 day', "
        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
        later,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, lock_expires_at = NULL "
        "WHERE id = $1",
        node_id,
    )
    revision_sql = _run_revision_sql(wf_schema)
    before = await wf_conn.fetchval(revision_sql, flow_id)

    applied = await retry_workflow_node(
        module_pg_pool,
        schema=wf_schema,
        flow_id=flow_id,
        node_key="retry_me",
        reason="watch the resume",
    )

    assert applied == 1
    assert (
        await wf_conn.fetchval(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', node_id)
        == "pending"
    )
    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "the admin retry must move the run revision to emit pending"


async def test_run_revision_moves_when_the_sweep_releases_a_join_without_a_status_change(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The healing sweep is a visible jobs update with no status or clock
    transition: reconciling the last dependency changes the derived run from
    ``blocked`` to ``pending`` while the join row stays ``pending``. The
    revision must emit that state even when the join has no consumers whose
    later insert could move it indirectly."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = clock_timestamp() "
        "WHERE id = $1",
        parent,
    )
    fetch_run_view, _ = _wf_rows()
    revision_sql = _run_revision_sql(wf_schema)
    before = await wf_conn.fetchval(revision_sql, flow_id)
    before_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert before_view is not None and before_view.derive() == "blocked"

    summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    assert [fired.join_job_id for fired in summary.fired] == [join_id]
    after_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert after_view is not None and after_view.derive() == "pending"
    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "releasing the join must move the revision to emit the unblocked run"


async def test_run_revision_moves_when_the_sweep_fences_a_join_on_an_already_dead_flow(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A cancel can win after the dependency reached zero but before the
    fire. The later healing pass changes the never-fired join's marker to
    ``flow_dead`` without changing any job status or dependency count, and
    the visible derivation changes ``pending -> blocked``."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=0)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = clock_timestamp() "
        "WHERE id = $1",
        parent,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', finished_at = clock_timestamp() "
        "WHERE id = $1",
        flow_id,
    )
    fetch_run_view, _ = _wf_rows()
    revision_sql = _run_revision_sql(wf_schema)
    before = await wf_conn.fetchval(revision_sql, flow_id)
    before_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert before_view is not None and before_view.derive() == "pending"

    summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    assert summary.flow_fenced == 1
    after_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert after_view is not None and after_view.derive() == "blocked"
    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "fencing the join must move the revision to emit the blocked run"


async def test_run_revision_moves_when_an_older_hold_resolution_commits_after_a_new_hold(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Commit order is not timestamp order. A resolver can stamp its hold,
    then wait for the resume/audit work while another hold commits. Once the
    newer hold is visible, the older resolution's commit must still emit:
    its ``resolved_at`` is behind the newer hold's ``created_at``, so a
    clock-only maximum hides the transition indefinitely."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    first_hold = new_uuid()
    second_hold = new_uuid()
    insert_signal = (
        f'INSERT INTO "{wf_schema}".wf_signals '
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
        "VALUES ($1, $2, $3, 'Approval', 1, $4, 'held')"
    )
    await wf_conn.execute(insert_signal, first_hold, flow_id, "first", "first-call")
    revision_sql = _run_revision_sql(wf_schema)

    async with module_pg_pool.acquire() as resolver:
        tx = resolver.transaction()
        await tx.start()
        try:
            await resolver.execute(
                _RESOLVE_CAS_SQL.format(schema=wf_schema), first_hold, '{"approved": true}'
            )
            await wf_conn.execute(insert_signal, second_hold, flow_id, "second", "second-call")
            before = await wf_conn.fetchval(revision_sql, flow_id)
            await tx.commit()
        except BaseException:
            await tx.rollback()
            raise

    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "the older hold resolution must move the revision when it commits"


async def test_run_revision_moves_when_an_older_ledger_write_commits_after_a_new_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The ledger leg has the same commit-order boundary as signals: a
    terminal write stamped before a newer claim's ``updated_at`` can commit
    after that claim is already visible. The revision must observe the
    terminal status, not wait for an unrelated later write."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    first_ledger = new_uuid()
    second_ledger = new_uuid()
    insert_ledger = (
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, attempt, status) "
        "VALUES ($1, $2, $3, $4, 1, 'running') RETURNING updated_at"
    )
    claimed_at = await wf_conn.fetchval(insert_ledger, first_ledger, flow_id, new_uuid(), "first")
    revision_sql = _run_revision_sql(wf_schema)

    async with module_pg_pool.acquire() as writer:
        tx = writer.transaction()
        await tx.start()
        try:
            await writer.execute(
                LEDGER_TERMINAL_BY_ID_SQL.format(schema=wf_schema),
                first_ledger,
                "succeeded",
                None,
                None,
                None,
                None,
                claimed_at,
            )
            await wf_conn.fetchval(insert_ledger, second_ledger, flow_id, new_uuid(), "second")
            before = await wf_conn.fetchval(revision_sql, flow_id)
            await tx.commit()
        except BaseException:
            await tx.rollback()
            raise

    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "the older ledger terminal write must move the revision on commit"


async def test_run_revision_moves_when_edge_retention_changes_absorbed_status(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The frame's derived status reads absorption from ``wf_edge`` too.
    Flow-history retention can delete an absorbing edge without touching any
    job, signal, or ledger row. The revision must emit the resulting
    ``complete -> failed`` derivation rather than leaving an open stream on
    the pre-prune snapshot."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
    child = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="child")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'failed', "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, lock_expires_at = NULL "
        "WHERE id = $1",
        parent,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, lock_expires_at = NULL "
        "WHERE id = $1",
        child,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, 'collect')",
        child,
        parent,
        flow_id,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', "
        "finished_at = clock_timestamp() - interval '1 day' WHERE id = $1",
        flow_id,
    )
    fetch_run_view, run_state_json = _wf_rows()
    revision_sql = _run_revision_sql(wf_schema)
    before = await wf_conn.fetchval(revision_sql, flow_id)
    before_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert before_view is not None
    assert run_state_json(before_view, seq=1)["status"] == "complete"

    deleted = await prune_wf_edge(module_pg_pool, wf_sql, retention=timedelta(0))

    assert deleted == 1
    after_view = await fetch_run_view(wf_conn, wf_schema, flow_id)
    assert after_view is not None
    assert run_state_json(after_view, seq=2)["status"] == "failed"
    after = await wf_conn.fetchval(revision_sql, flow_id)
    assert after != before, "deleting an absorption-changing edge must move the run revision"


async def test_run_revision_jobs_leg_stays_on_the_workflow_flow_index(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """The per-second SSE poll must read one run, not the fleet's jobs.

    The existing partial flow index is predicated on ``step_key IS NOT NULL``
    and the metadata flow link. The revision reads the root as well as nodes,
    so it needs the former predicate explicitly; the latter alone does not
    prove the index applies. Seed a realistic unrelated workflow population
    so the planner has a meaningful choice.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    await seed_running_node(wf_conn, wf_schema, flow_id)
    other_flow = new_uuid()
    await wf_conn.copy_records_to_table(
        "jobs",
        schema_name=wf_schema,
        columns=[
            "id",
            "actor",
            "queue",
            "payload",
            "max_attempts",
            "retry_kind",
            "status",
            "step_key",
            "metadata",
            "fairness_key",
        ],
        records=[
            (
                new_uuid(),
                "wf",
                "default",
                "{}",
                3,
                "transient",
                "pending",
                "node",
                '{"flow_id": "' + str(other_flow) + '"}',
                str(other_flow),
            )
            for _ in range(5000)
        ],
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    rows = await wf_conn.fetch(f"EXPLAIN (BUFFERS) {_run_revision_sql(wf_schema)}", flow_id)
    plan = "\n".join(row["QUERY PLAN"] for row in rows)
    assert "jobs_wf_flow_nodes_idx" in plan, plan
    assert "Seq Scan on jobs" not in plan, plan


# ── the sweep's fire id comes from the column default ───────────────────


async def test_sweep_fire_mints_the_fire_id_server_side(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The sweep's fire statement binds no id array: the ``wf_join_fire``
    row's id comes from the column default, and the fire still runs
    exactly-once (the UNIQUE arbiter is untouched)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )

    summary = await sweep_join_rederive(module_pg_pool, wf_sql)

    assert [fired.join_job_id for fired in summary.fired] == [join_id]
    assert await fire_count(wf_conn, wf_schema, join_id) == 1
    fire_id = await wf_conn.fetchval(
        f'SELECT id FROM "{wf_schema}".wf_join_fire WHERE join_job_id = $1', join_id
    )
    _assert_uuid7(fire_id, "wf_join_fire")


async def test_the_fire_row_cannot_be_inserted_without_the_default(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    module_pg_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The default is required, proved by removing it: with
    ``wf_join_fire.id``'s default dropped, the same sweep pass fails on the
    NOT NULL column instead of silently firing. Restored in ``finally`` so
    the module's later tests see the migrated schema."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    join_id = await seed_join(wf_conn, wf_schema, flow_id, deps=1)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running' AND attempt = 1 AND claim_epoch = 0",
        parent,
    )
    await wf_conn.execute(f'ALTER TABLE "{wf_schema}".wf_join_fire ALTER COLUMN id DROP DEFAULT')
    try:
        with pytest.raises(asyncpg.NotNullViolationError, match="id"):
            await sweep_join_rederive(module_pg_pool, wf_sql)
    finally:
        await wf_conn.execute(
            f'ALTER TABLE "{wf_schema}".wf_join_fire ALTER COLUMN id SET DEFAULT uuidv7()'
        )
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


#: The relations the run revision reads, one per leg.
_REVISION_LEGS = ("wf_step_ledger", "wf_signals", "wf_edge", "jobs")


def _plan_nodes(plan: dict[str, Any]) -> Any:
    yield plan
    for child in plan.get("Plans", []):
        yield from _plan_nodes(child)


async def test_the_run_revision_reads_every_leg_through_an_index_scan(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    """All four legs of the per-second SSE poll are index reads.

    The revision is polled once a second per connected viewer, so a sequential
    scan in any leg makes one run's page cost the fleet's population. Each leg
    must reach its rows through the flow-indexed path: the ledger's flow prefix,
    the signals' run index, ``wf_edge_flow_idx``, and
    ``jobs_wf_flow_nodes_idx``. Noise on unrelated runs gives the planner a
    real choice; ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` of the production
    statement is the verdict.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    child = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    await seed_edge(wf_conn, wf_schema, child, parent, flow_id)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, attempt, status) "
        "VALUES ($1, $2, $3, 'a', 1, 'running')",
        new_uuid(),
        flow_id,
        parent,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_signals '
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status) "
        "VALUES ($1, $2, 'approve', 'Approval', 1, 'call', 'held')",
        new_uuid(),
        flow_id,
    )

    other_flow = new_uuid()
    await wf_conn.copy_records_to_table(
        "wf_step_ledger",
        schema_name=wf_schema,
        columns=["id", "flow_id", "job_id", "step_key", "attempt", "status"],
        records=[
            (new_uuid(), other_flow, new_uuid(), f"noise_{i}", 1, "succeeded") for i in range(3000)
        ],
    )
    await wf_conn.copy_records_to_table(
        "wf_signals",
        schema_name=wf_schema,
        columns=[
            "id",
            "workflow_id",
            "node_key",
            "signal_name",
            "hold_epoch",
            "call_id",
            "status",
        ],
        records=[
            (new_uuid(), other_flow, f"noise_{i}", "Approval", 1, f"call_{i}", "delivered")
            for i in range(3000)
        ],
    )
    await wf_conn.copy_records_to_table(
        "wf_edge",
        schema_name=wf_schema,
        columns=["child_id", "parent_id", "flow_id"],
        records=[(new_uuid(), new_uuid(), other_flow) for _ in range(3000)],
    )
    await wf_conn.copy_records_to_table(
        "jobs",
        schema_name=wf_schema,
        columns=[
            "id",
            "actor",
            "queue",
            "payload",
            "max_attempts",
            "retry_kind",
            "status",
            "step_key",
            "metadata",
            "fairness_key",
        ],
        records=[
            (
                new_uuid(),
                "wf",
                "default",
                "{}",
                3,
                "transient",
                "pending",
                f"noise_{i}",
                '{"flow_id": "' + str(other_flow) + '"}',
                str(other_flow),
            )
            for i in range(5000)
        ],
    )
    for relation in _REVISION_LEGS:
        await wf_conn.execute(f'ANALYZE "{wf_schema}".{relation}')

    rec = await wf_conn.fetchrow(
        f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {_run_revision_sql(wf_schema)}",
        flow_id,
    )
    assert rec is not None
    plan: Any = rec[0]
    document = plan if isinstance(plan, dict) else json.loads(plan)
    root: dict[str, Any] = document[0]["Plan"]
    nodes = list(_plan_nodes(root))

    sequential = [
        node.get("Relation Name")
        for node in nodes
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") in _REVISION_LEGS
    ]
    assert sequential == [], (
        f"the run revision walked a whole relation instead of one run's rows: {sequential}"
    )
    index_reads = {
        node.get("Relation Name")
        for node in nodes
        if node.get("Node Type") in ("Index Scan", "Index Only Scan", "Bitmap Heap Scan")
    }
    assert set(_REVISION_LEGS) <= index_reads, (
        f"a leg was not served by an index read: missing {set(_REVISION_LEGS) - index_reads}"
    )


#: Plain-``uuid`` id columns that deliberately carry no column default, with
#: the reason. Adding a table here is the record of that decision.
_NO_SERVER_DEFAULT: dict[str, str] = {
    "workers": "the registration INSERT binds the worker's own id",
    "jobs_archive": "the archive writer copies jobs' explicit column list",
}

_PLAIN_UUID_ID_COLUMNS = """
SELECT c.relname AS table_name,
       pg_get_expr(d.adbin, d.adrelid) AS default_expr
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a
  ON a.attrelid = c.oid AND a.attname = 'id' AND a.attnum > 0 AND NOT a.attisdropped
LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
WHERE n.nspname = $1 AND c.relkind = 'r' AND a.atttypid = 'uuid'::regtype
ORDER BY c.relname
"""


async def test_every_plain_uuid_id_column_has_a_server_default_or_a_stated_exemption(
    clean_pg_conn: asyncpg.Connection, module_pg_schema: ModulePgSchema
) -> None:
    """A new ``uuid``-id table cannot appear without an id-source decision.

    Derived from the catalog rather than hand-listed, so the check covers
    tables no particular migration names: a table with neither a ``uuidv7``
    default nor a recorded exemption is a decision nobody made.
    """
    rows = await clean_pg_conn.fetch(_PLAIN_UUID_ID_COLUMNS, module_pg_schema.schema_name)

    assert rows, "the migrated schema has no plain-uuid id column at all"
    undecided = {
        rec["table_name"]: rec["default_expr"]
        for rec in rows
        if "uuidv7" not in (rec["default_expr"] or "")
        and rec["table_name"] not in _NO_SERVER_DEFAULT
    }
    assert undecided == {}, (
        "plain-uuid id columns with neither a uuidv7 default nor a recorded exemption: "
        f"{undecided}. Give the column a server-side default or add it to "
        "_NO_SERVER_DEFAULT with the reason its id is always bound."
    )

    # The exemption list must describe this schema, not an older one: a table
    # that gained a default since (or was dropped) is a stale entry.
    by_name = {rec["table_name"]: rec["default_expr"] for rec in rows}
    stale = {
        table: reason
        for table, reason in _NO_SERVER_DEFAULT.items()
        if table not in by_name or "uuidv7" in (by_name[table] or "")
    }
    assert stale == {}, f"stale exemptions in _NO_SERVER_DEFAULT: {stale}"

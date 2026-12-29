# ruff: noqa: S608  # Why: every f-string SQL below interpolates only the fixture's own schema identifier; all values are $n-bound.

"""Real-PostgreSQL behaviour for ``Backend.has_active_descendants``.

Covers what the in-memory mirror in ``tests/test_has_active_descendants.py``
cannot: the production read against a migrated schema. The oracles are the
observable contract, not the SQL text:

* the status matrix - every non-terminal descendant state reports live work and
  every terminal one does not, while the root's own row never counts;
* semantic parity with ``InMemoryBackend`` on identical states reached through
  both backends' own write paths;
* the executed plan, taken from ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`` of
  the statement the read actually sent: it runs through
  ``jobs_active_root_descendants_idx``, touches no sequential scan, reports its
  actual output rows and shared buffer counts, and names ``jobs_archive``
  nowhere;
* the read-only and statement-timeout bounds, proven through real Postgres
  visibility and lock behaviour rather than by inspecting kwargs.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import ErrorInfo, JobId
from taskq.backend._reads import _has_active_descendants
from taskq.backend._sql_templates import render
from taskq.backend.postgres import PostgresBackend
from taskq.backend.statemachine import ACTIVE_STATUSES
from taskq.constants import ROOT_JOB_ID_METADATA_KEY
from taskq.migrate import apply_pending
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args
from taskq.testing.pg import RowVisitCounter, install_row_visit_counter
from tests._dispatch_explain import plan_nodes

from ._read_bounds import plan_index_usage as _plan_index_usage
from ._read_bounds import seed_terminal_jobs as _seed_terminal

if TYPE_CHECKING:
    from taskq.testing.fixtures import JobsApp, ModulePgSchema

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=60)

#: Unrelated terminal history and live backlog the plan oracle puts in front of
#: the planner, so an index-only answer has to beat both a large table walk and
#: a walk of the live population.
_PLAN_HISTORY_ROWS = 50_000
_PLAN_LIVE_BACKLOG_ROWS = 20_000

#: The partial index ``has_active_descendants`` is authored against.
_ROOT_DESCENDANTS_INDEX = "jobs_active_root_descendants_idx"

#: Every status a descendant row can hold, and whether it keeps the tree live.
#: The terminal half is the exclusion the root-tree stream closes on.
_STATUS_MATRIX: list[tuple[str, bool]] = [
    ("pending", True),
    ("scheduled", True),
    ("running", True),
    ("succeeded", False),
    ("failed", False),
    ("cancelled", False),
    ("crashed", False),
    ("abandoned", False),
]

#: The states both backends' public write paths reach identically: the parity
#: matrix seeds these on each side through enqueue/dispatch/terminal writes.
_PARITY_STATUSES: tuple[str, ...] = (
    "pending",
    "scheduled",
    "running",
    "succeeded",
    "cancelled",
    "failed",
)


def _schema(app: JobsApp) -> str:
    return app.deps.settings.schema_name  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


def _pool(app: JobsApp) -> asyncpg.Pool:
    return app.deps.worker_pool  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING fixture shim.


async def _seed_hot_descendants(
    conn: asyncpg.Connection,
    schema: str,
    *,
    root_job_id: JobId,
    status: str,
    count: int = 1,
) -> None:
    """Seed *count* hot rows in *status*, each stamped into one root's tree."""
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, "
        "scheduled_at, started_at, metadata) "
        "SELECT uuidv7(), 'test_actor', 'default', '{}'::jsonb, "
        f"$1::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp(), "
        "CASE WHEN $1 = 'running' THEN clock_timestamp() END, "
        "jsonb_build_object($2::text, $3::text) "
        "FROM generate_series(1, $4)",
        status,
        ROOT_JOB_ID_METADATA_KEY,
        str(root_job_id),
        count,
    )


async def _seed_archived_descendant(
    conn: asyncpg.Connection,
    schema: str,
    *,
    root_job_id: JobId,
) -> UUID:
    """Seed one archived row into a root's tree (the prune moved a terminal
    row out of the hot table, where this read must not look)."""
    archived_id: UUID = await conn.fetchval(
        f'INSERT INTO "{schema}".jobs_archive '
        "(id, actor, queue, payload, status, attempt, max_attempts, retry_kind, "
        "created_at, scheduled_at, started_at, finished_at, archived_at, expire_at, metadata) "
        f"VALUES (uuidv7(), 'test_actor', 'default', '{{}}'::jsonb, "
        f"'succeeded'::\"{schema}\".job_status, 1, 3, 'transient', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '2 days', "
        "clock_timestamp() - interval '2 days', clock_timestamp() - interval '1 day', "
        "clock_timestamp(), clock_timestamp() + interval '365 days', "
        "jsonb_build_object($1::text, $2::text)) "
        "RETURNING id",
        ROOT_JOB_ID_METADATA_KEY,
        str(root_job_id),
    )
    return archived_id


async def _seed_state(
    backend: PostgresBackend | InMemoryBackend,
    *,
    status: str,
    metadata: dict[str, object],
) -> JobId:
    """Drive one job into *status* through *backend*'s own write paths."""
    args = make_enqueue_args(
        max_attempts=1,
        metadata=metadata,
        scheduled_at=(datetime.now(UTC) + timedelta(hours=1)) if status == "scheduled" else None,
    )
    await backend.enqueue(args)
    if status in ("pending", "scheduled"):
        return args.id

    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, _LEASE)
    row = next(claimed_row for claimed_row in claimed if claimed_row.id == args.id)
    if status == "succeeded":
        await backend.mark_succeeded(
            args.id, worker_id, {"ok": True}, attempt=row.attempt, claim_epoch=row.claim_epoch
        )
    elif status == "cancelled":
        await backend.mark_cancelled(
            args.id, worker_id, attempt=row.attempt, claim_epoch=row.claim_epoch
        )
    elif status == "failed":
        await backend.mark_failed_or_retry(
            args.id,
            worker_id,
            ErrorInfo(
                error_class="TestFailure",
                error_message="terminal",
                error_traceback=None,
            ),
            None,
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
    elif status != "running":
        raise AssertionError(f"unhandled fixture status {status!r}")

    stored = await backend.get(args.id)
    assert stored is not None and stored.status == status, (
        f"fixture: expected the row to land in {status!r}, got {stored.status if stored else None!r}"
    )
    return args.id


@pytest.mark.parametrize(
    ("status", "expected"), _STATUS_MATRIX, ids=[row[0] for row in _STATUS_MATRIX]
)
async def test_only_non_terminal_descendants_report_live_work(
    clean_jobs_app: JobsApp,
    status: str,
    expected: bool,
) -> None:
    """The read uses the tree's stored state: pending, scheduled and running
    keep it live, every terminal status leaves it at rest, and a root nobody
    fanned out from is at rest whatever exists elsewhere."""
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_hot_descendants(
            conn, _schema(clean_jobs_app), root_job_id=root_job_id, status=status
        )

    assert await clean_jobs_app.backend.has_active_descendants(root_job_id) is expected
    assert await clean_jobs_app.backend.has_active_descendants(new_job_id()) is False


async def test_root_row_is_not_its_own_descendant(clean_jobs_app: JobsApp) -> None:
    """A live root row carries no marker, so it never keeps its own tree alive:
    streaming a root's tree depends on this exclusion."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, '
            "retry_kind, scheduled_at) "
            "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
            "clock_timestamp())",
            root_job_id,
        )

    assert await backend.has_active_descendants(root_job_id) is False


async def test_archived_rows_are_never_descendants(clean_jobs_app: JobsApp) -> None:
    """The prune moves a terminal row out of the hot table; a marker in
    ``jobs_archive`` can never leave a tree looking alive."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        archived_id = await _seed_archived_descendant(conn, schema, root_job_id=root_job_id)

    assert await backend.has_active_descendants(root_job_id) is False

    async with _pool(clean_jobs_app).acquire() as conn:
        hot_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = $1 OR metadata @> $2::jsonb',
            archived_id,
            json.dumps({ROOT_JOB_ID_METADATA_KEY: str(root_job_id)}),
        )
        archived_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs_archive WHERE id = $1', archived_id
        )
    assert (int(hot_rows), int(archived_rows)) == (0, 1), (
        "fixture: the archived row must be the tree's only stored member, "
        "otherwise the at-rest answer proves nothing"
    )


async def test_root_descendant_index_build_accepts_oversized_legacy_metadata(
    pg_dsn: str,
) -> None:
    """Arbitrary pre-lineage metadata must not make the online upgrade fail.

    The reserved key did not exist on older releases, so an active legacy row
    can carry any JSON string under it. The index predicate bounds the extracted
    marker to a rendered job id's 36 bytes, so a value too large for a B-tree
    entry never enters the index - the online build completes and the ledger
    records the migration instead of failing, and every retry with it.
    """
    schema = f"desc_legacy_{new_job_id().hex[:12]}"
    legacy_marker = "".join(
        hashlib.sha256(f"legacy-{position}".encode()).hexdigest() for position in range(64)
    )
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema, target="01.00.53_01")
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '
            "(id, actor, queue, payload, status, max_attempts, retry_kind, metadata) "
            "VALUES (uuidv7(), 'legacy', 'default', '{}'::jsonb, 'pending', 3, "
            "'transient', $1::jsonb)",
            json.dumps({ROOT_JOB_ID_METADATA_KEY: legacy_marker}),
        )

        applied = await apply_pending(conn, schema=schema)

        assert [migration.key for migration in applied] == [
            "01.00.54_01:pre",
            "01.00.55_01:pre",
            "01.00.55_02:pre",
            "01.00.55_03:pre",
            "01.00.56_01:pre",
            "01.00.57_01:pre",
            "01.00.58_01:pre",
            "01.00.59_01:pre",
            "01.00.59_02:pre",
            "01.00.60_01:pre",
        ]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_in_memory_and_postgres_agree_on_every_reachable_state(
    clean_jobs_app: JobsApp,
) -> None:
    """Both backends, seeded through their own public write paths, answer the
    same for each state the tree can hold: the mirror is the oracle tests lean
    on, so a divergence here is a false green for every caller below it."""
    now = datetime.now(UTC)
    memory = InMemoryBackend(clock=FakeClock(now))
    memory.register_actor_config(actor="test_actor")
    pg_backend = clean_jobs_app.backend

    for status in _PARITY_STATUSES:
        root_job_id = new_job_id()
        marker = {ROOT_JOB_ID_METADATA_KEY: str(root_job_id)}
        await _seed_state(memory, status=status, metadata=marker)
        await _seed_state(pg_backend, status=status, metadata=marker)

        memory_answer = await memory.has_active_descendants(root_job_id)
        pg_answer = await pg_backend.has_active_descendants(root_job_id)

        assert pg_answer is memory_answer, (
            f"divergence for a {status!r} descendant: postgres={pg_answer}, memory={memory_answer}"
        )
        assert pg_answer is (status in ACTIVE_STATUSES), status


async def test_terminal_sibling_does_not_mask_live_descendant_on_either_backend(
    clean_jobs_app: JobsApp,
) -> None:
    """Existence is not an all-terminal check: one pending row keeps a mixed tree live."""
    memory = InMemoryBackend(clock=FakeClock(datetime.now(UTC)))
    memory.register_actor_config(actor="test_actor")
    root_job_id = new_job_id()
    marker = {ROOT_JOB_ID_METADATA_KEY: str(root_job_id)}

    for backend in (clean_jobs_app.backend, memory):
        await _seed_state(backend, status="succeeded", metadata=marker)
        await _seed_state(backend, status="pending", metadata=marker)

        assert await backend.has_active_descendants(root_job_id) is True


async def test_non_canonical_marker_is_not_lineage_on_either_backend(
    clean_jobs_app: JobsApp,
) -> None:
    """A marker that parses as a UUID but is not canonical text keeps no tree
    live on either backend, while the canonical rendering of the same root
    does.

    The running job's lineage parser reads this same rule, so a pre-lineage
    row can never be lineage to the parser while the stream sees its tree at
    rest - the disagreement that would close a stream over live work.
    """
    root_job_id = new_job_id()
    memory = InMemoryBackend(clock=FakeClock(datetime.now(UTC)))
    legacy_marker = str(root_job_id).upper()
    canonical_marker = str(root_job_id)

    for backend in (clean_jobs_app.backend, memory):
        args = make_enqueue_args(metadata={ROOT_JOB_ID_METADATA_KEY: legacy_marker})
        await backend.enqueue(args)
        stored = await backend.get(args.id)
        assert stored is not None and stored.metadata[ROOT_JOB_ID_METADATA_KEY] == legacy_marker, (
            "fixture: the pre-lineage marker must be stored as written"
        )
        assert await backend.has_active_descendants(root_job_id) is False

    for backend in (clean_jobs_app.backend, memory):
        args = make_enqueue_args(metadata={ROOT_JOB_ID_METADATA_KEY: canonical_marker})
        await backend.enqueue(args)
        stored = await backend.get(args.id)
        assert stored is not None and stored.metadata[ROOT_JOB_ID_METADATA_KEY] == canonical_marker
        assert await backend.has_active_descendants(root_job_id) is True


class _PlanRecordingPool:
    """Delegate the real pool and record the read statement and its plan."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        self.plans: list[dict[str, Any]] = []

    def acquire(self, **kwargs: object) -> Any:
        outer = self
        inner_acquire = self._pool.acquire(**kwargs)

        class _Acquire:
            async def __aenter__(self) -> Any:
                return _PlanRecordingConnection(await inner_acquire.__aenter__(), outer)

            async def __aexit__(self, *exc: object) -> Any:
                return await inner_acquire.__aexit__(*exc)

        return _Acquire()


class _PlanRecordingConnection:
    def __init__(self, inner: Any, owner: _PlanRecordingPool) -> None:
        self._inner = inner
        self._owner = owner

    async def fetchval(self, sql: str, *args: object, **kwargs: object) -> Any:
        self._owner.statements.append((sql, args))
        plan_raw = await self._inner.fetchval(
            f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}", *args
        )
        parsed: Any = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
        self._owner.plans.append(parsed[0]["Plan"])
        return await self._inner.fetchval(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def test_has_active_descendants_runs_the_shared_statement_through_the_root_lineage_index(
    clean_jobs_app: JobsApp,
) -> None:
    """The production read sends the rendered statement, binds the root id as
    text, and its executed plan is index-served: an index scan over
    ``jobs_active_root_descendants_idx``, no sequential scan, one actual output
    row, buffers reported, and no reference to ``jobs_archive`` - on a hot
    table carrying both unrelated terminal history and a large live backlog.

    The backlog matters to the oracle: with only a handful of live rows the
    planner can reach the answer through an unrelated status-partial index
    while still never touching terminal history, so the population here is the
    one where walking live rows per check would be the unbounded answer.
    """
    schema = _schema(clean_jobs_app)
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_terminal(conn, schema, _PLAN_HISTORY_ROWS)
        await _seed_hot_descendants(
            conn, schema, root_job_id=new_job_id(), status="pending", count=_PLAN_LIVE_BACKLOG_ROWS
        )
        await _seed_hot_descendants(
            conn, schema, root_job_id=root_job_id, status="pending", count=2
        )
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    templates = render(schema)
    pool = _PlanRecordingPool(_pool(clean_jobs_app))
    found = await _has_active_descendants(pool, templates, root_job_id, timeout=5.0)  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.

    assert found is True
    assert pool.statements == [(templates.has_active_descendants, (str(root_job_id),))], (
        "the read must send the shared rendered statement with the root id bound as text"
    )

    assert len(pool.plans) == 1
    plan = pool.plans[0]
    rows_filtered = sum(node.rows_removed for node in plan_nodes(plan) if node.relation == "jobs")
    usage = _plan_index_usage(plan)
    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"has_active_descendants sequential-scans jobs: {usage}"
    )
    assert any(
        node in ("Index Scan", "Index Only Scan") and index == _ROOT_DESCENDANTS_INDEX
        for node, _, index, _ in usage
    ), f"the descendant read must be served by {_ROOT_DESCENDANTS_INDEX}: {usage}"
    assert plan["Actual Rows"] == 1, f"the LIMIT 1 existence check returned {plan['Actual Rows']}"
    assert rows_filtered == 0, f"the live read filtered jobs rows: {rows_filtered}, plan={usage}"
    for counter in ("Shared Hit Blocks", "Shared Read Blocks"):
        assert isinstance(plan[counter], int), f"the executed plan reported no {counter}: {plan}"
    assert "jobs_archive" not in json.dumps(plan), (
        "the read's plan references jobs_archive: archived rows must never be read"
    )


async def test_at_rest_read_does_not_visit_terminal_descendants(
    clean_jobs_app: JobsApp,
) -> None:
    """A completed tree's final liveness read must not walk its terminal
    history: the partial index holds no terminal row, so the read returns no
    row and filters nothing."""
    schema = _schema(clean_jobs_app)
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_terminal(conn, schema, _PLAN_HISTORY_ROWS)
        await _seed_hot_descendants(
            conn, schema, root_job_id=root_job_id, status="succeeded", count=100
        )
        await _seed_hot_descendants(
            conn,
            schema,
            root_job_id=new_job_id(),
            status="pending",
            count=_PLAN_LIVE_BACKLOG_ROWS,
        )
        await conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')

    pool = _PlanRecordingPool(_pool(clean_jobs_app))
    found = await _has_active_descendants(  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
        pool, render(schema), root_job_id, timeout=5.0
    )

    assert found is False
    assert len(pool.plans) == 1
    plan = pool.plans[0]
    rows_filtered = sum(node.rows_removed for node in plan_nodes(plan) if node.relation == "jobs")
    usage = _plan_index_usage(plan)

    assert not any(node == "Seq Scan" and relation == "jobs" for node, relation, _, _ in usage), (
        f"the at-rest read sequentially scans jobs: rows_filtered={rows_filtered}, plan={usage}"
    )
    assert any(
        node in ("Index Scan", "Index Only Scan") and index == _ROOT_DESCENDANTS_INDEX
        for node, _, index, _ in usage
    ), f"the at-rest read must be served by {_ROOT_DESCENDANTS_INDEX}: {usage}"
    assert rows_filtered == 0, (
        "the root-lineage index returns terminal descendants for heap filtering: "
        f"rows_filtered={rows_filtered}, plan nodes={usage}"
    )
    assert plan["Actual Rows"] == 0, f"the at-rest read returned {plan['Actual Rows']} rows"
    for counter in ("Shared Hit Blocks", "Shared Read Blocks"):
        assert isinstance(plan[counter], int), f"the executed plan reported no {counter}: {plan}"
    assert "jobs_archive" not in json.dumps(plan), (
        "the at-rest read's plan references jobs_archive: archived rows must never be read"
    )


async def test_has_active_descendants_accepts_the_checkout_only_pool_the_progress_bridge_holds(
    clean_jobs_app: JobsApp,
) -> None:
    """The reuse seam the FastAPI progress bridge will call: a ``CheckoutPool``
    whose ``acquire()`` offers only the async-context-manager form (the shape
    ``taskq.web._pool.BoundedPool`` exposes, with no ``timeout`` keyword) runs the
    same statement and returns the same answer.
    """
    pytest.importorskip("fastapi")
    from taskq.web._pool import BoundedPool

    schema = _schema(clean_jobs_app)
    root_job_id = new_job_id()
    async with _pool(clean_jobs_app).acquire() as conn:
        await _seed_hot_descendants(conn, schema, root_job_id=root_job_id, status="running")

    pool = BoundedPool(_pool(clean_jobs_app), acquire_timeout=1.0, role="progress")
    templates = render(schema)

    assert await _has_active_descendants(pool, templates, root_job_id, timeout=5.0) is True
    assert await _has_active_descendants(pool, templates, new_job_id(), timeout=5.0) is False


async def test_has_active_descendants_runs_inside_a_read_only_transaction(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The read executes in a ``READ ONLY`` transaction, asserted through a
    real Postgres visibility rule rather than by inspecting kwargs.

    The visit-counter installer owns the shared, race-safe role/grant setup;
    its sequence policy is replaced here (the sequence write is itself illegal
    in the read-only transaction this test proves) with a policy that only
    exposes job rows while ``transaction_read_only`` is on. A read that forgot
    the flag would see no descendant and report the tree at rest.
    """
    schema = module_pg_schema.schema_name
    pool = _pool(clean_jobs_app)
    root_job_id = new_job_id()

    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await install_row_visit_counter(conn, schema, table="jobs")
        await conn.execute(f'DROP POLICY taskq_count_row_visits ON "{schema}".jobs')
        await conn.execute(
            f'CREATE POLICY has_active_descendants_read_only_visibility ON "{schema}".jobs '
            "USING (current_setting('transaction_read_only') = 'on')"
        )
        await _seed_hot_descendants(
            conn, schema, root_job_id=root_job_id, status="pending", count=2
        )

        counter = RowVisitCounter(pool, schema, method="not_measured")
        found = await _has_active_descendants(  # type: ignore[arg-type]  # Why: duck-typed pool; the production read only acquires from it.
            counter, render(schema), root_job_id, timeout=5.0
        )
    finally:
        for policy in (
            "taskq_count_row_visits",
            "has_active_descendants_read_only_visibility",
        ):
            await conn.execute(f'DROP POLICY IF EXISTS {policy} ON "{schema}".jobs')
        await conn.execute(f'ALTER TABLE "{schema}".jobs DISABLE ROW LEVEL SECURITY')
        await conn.close()

    assert found is True


async def test_statement_timeout_bounds_a_blocked_liveness_check(
    clean_jobs_app: JobsApp,
) -> None:
    """The caller's deadline is armed server-side: a read blocked by database
    maintenance is cancelled, and the pooled connection it held is reusable
    afterwards rather than poisoned."""
    backend = clean_jobs_app.backend
    schema = _schema(clean_jobs_app)

    async with _pool(clean_jobs_app).acquire() as holder:
        # Warm a second pooled connection before locking so the 0.1s deadline
        # exercises Postgres's server-side statement_timeout rather than a cold
        # TCP handshake inside pool.acquire(timeout=0.1).
        async with _pool(clean_jobs_app).acquire():
            pass
        async with holder.transaction():
            await holder.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')
            with pytest.raises(asyncpg.QueryCanceledError):
                await backend.has_active_descendants(new_job_id(), timeout=0.1)

    assert await backend.has_active_descendants(new_job_id(), timeout=5.0) is False

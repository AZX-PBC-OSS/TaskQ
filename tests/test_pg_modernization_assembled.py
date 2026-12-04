# ruff: noqa: S608  # Why: every f-string SQL below interpolates only this module's own throwaway schema/queue identifiers (validated by the migration runner's identifier regex); all values are $n-bound.
"""The assembled PostgreSQL 18/19 system, proved end to end.

Every other modernization module pins ONE slice. This one exists for the
failures that only appear when the slices run together, so it drives the
production entry points in the order a deploy does and asserts across them:

* the ``dotenvmodel`` cascade (``.env`` -> ``.env.local`` -> process env)
  loaded into ``WorkerSettings``, then reaching ``open_worker_deps`` (the pool
  floor), the ``TaskQ`` client (strict queues, the
  idempotency-key byte cap) and ``taskq doctor``;
* a schema migrated from zero through the bundled tail under
  ``apply_pending_locked``, with the live server's capability probe on top
  (the PG 18.6+ floor, and the PG 19 ``ON CONFLICT DO SELECT`` flag exactly
  as that server reports it);
* the write path through the real statements: idempotent enqueue, batch
  enqueue, the COPY enqueue, the dispatch claim, the retry deferral (whose
  claim-time due time comes from ``RETURNING OLD``) and cancellation;
* the dispatch claim staying cached and value-planned across separate worker
  openings (the raised cacheable cap plus the dispatcher's plan pin);
* the per-slot pool's own statement bound, kept decoupled from the
  dispatcher's checkout bound;
* a bounded maintenance transaction killed by the server's
  ``transaction_timeout`` (FATAL ``25P04``) leaving a ``min_size=1`` pool
  healthy after its background replacement;
* reservation slot reconciliation and the maintenance-leader handover;
* the workflow join sweep, whose ``wf_join_fire`` id is minted by the
  server's column default;
* the capability-gated idempotency path: zero heap updates on repeated
  enqueues, ``doctor``'s wording for the major in front of it, and the SQL
  selection reverting to the floor render when the attested capability is
  rotated down.

The version-dependent arms branch on the live server, so the same module
runs on the PG 18.6 managed-cloud patch, the floating 18 tag and PG 19: the
image is the shared harness's ``TASKQ_TEST_PG_IMAGE`` seam.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import AsyncIterator, Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._close import close_pool_bounded
from taskq._ids import new_base62, new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend import _txn_gucs
from taskq.backend._dispatch_sql import dispatch_batch as dispatch_batch_sql
from taskq.backend._pg_capabilities import (
    MIN_PG_VERSION_NUM,
    PgCapabilities,
    probe_pg_capabilities,
)
from taskq.backend._protocol import IdempotencyKey, JobId
from taskq.backend._sql_templates import render as render_sql
from taskq.backend._txn_gucs import bounded_batch_gucs, is_transaction_timeout
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.batch import EnqueueItem
from taskq.cli import app
from taskq.client._taskq import TaskQ
from taskq.constants import _IDENT_RE
from taskq.exceptions import UnknownQueueError
from taskq.migrate import apply_pending_locked, discover, list_applied
from taskq.ratelimit.reservation import ConcurrencyReservation, sync_slots
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.pg import create_worker as _create_worker
from taskq.testing.settings import make_integration_settings_dict
from taskq.worker._bootstrap import _slot_pool_factory
from taskq.worker.deps import open_worker_deps
from taskq.worker.leader import LeaderElection, build_leader_lease_sql
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.engine import finalize_node
from tests._wf_fixtures import (
    claim_view,
    fire_count,
    node_state,
    seed_edge,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

pytestmark = pytest.mark.integration

_SERVER_VERSION_NUM_SQL = "SELECT current_setting('server_version_num')::int"
_ASSEMBLED_QUEUE = "assembled_queue"
#: The dispatch-cache probe's own queue, so its backlog is only what that test
#: seeds (the module's tests share one schema and pytest randomizes their order).
_CLAIM_QUEUE = "assembled_claim_queue"
_CLAIM_LIMIT = 10
_LOCK_LEASE = timedelta(seconds=30)


class _Payload(BaseModel):
    value: int


@actor(name="assembled_actor", queue=_ASSEMBLED_QUEUE)
async def _assembled_actor(payload: _Payload) -> None: ...


_ASSEMBLED_ACTOR: ActorRef[_Payload, None] = _assembled_actor
#: The registry the ``taskq doctor`` CLI resolves actors through.
_REGISTRY: dict[str, ActorRef[Any, Any]] = {"assembled_actor": _assembled_actor}
_REGISTRY_PATH = "tests.test_pg_modernization_assembled:_REGISTRY"

runner = CliRunner()


# ── The environment cascade ─────────────────────────────────────────────


def _write_dotfiles(directory: Path, base: dict[str, str], local: dict[str, str]) -> None:
    """The two dotfiles the cascade reads, in dotenvmodel's own format."""
    for name, values in ((".env", base), (".env.local", local)):
        (directory / name).write_text(
            "".join(f"{key}={value}\n" for key, value in values.items()), encoding="utf-8"
        )


@contextlib.contextmanager
def _cascaded_env(
    directory: Path,
    process_env: dict[str, str],
) -> Generator[None, None, None]:
    """Resolve settings exactly as a deploy does, then leave no trace.

    Every ``TASKQ_*`` variable is cleared first so an ambient shell value
    cannot win a layer, ``DOTENV_DIR`` points at the test's own dotfiles, and
    the process-environment layer carries only the names no dotfile sets.
    ``load()`` also writes the file layer into the process environment; the
    sanctioned ``MonkeyPatch`` instance removes those too, so a later module
    cannot read this deploy's values - one seam for every write, with undo on
    every exit path.
    """
    patch = pytest.MonkeyPatch()
    saved = {name: value for name, value in os.environ.items() if name.startswith("TASKQ_")}
    for name in saved:
        patch.delenv(name, raising=False)
    patch.setenv("DOTENV_DIR", str(directory))
    for name, value in process_env.items():
        patch.setenv(name, value)
    try:
        yield
    finally:
        for name in [key for key in os.environ if key.startswith("TASKQ_") and key not in saved]:
            patch.delenv(name, raising=False)
        patch.undo()


def _deploy_env(schema: str, pg_dsn: str) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """The three layers of one realistic deploy.

    *base* is the deploy's ``.env`` (its fast test timing plus the
    modernized knobs), *local* is the developer's ``.env.local`` override
    (the slot statement bound), and *process_env* is the operator's
    orchestrator-provided layer (the strict-queue gate and the idempotency
    byte cap).
    """
    base = make_integration_settings_dict(pg_dsn)
    base["TASKQ_SCHEMA_NAME"] = schema
    base.update(
        {
            "TASKQ_MAX_CACHEABLE_STATEMENT_SIZE": "131072",
            "TASKQ_POOL_MIN_SIZE": "2",
            "TASKQ_SLOT_COMMAND_TIMEOUT": "7.0",
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "5.0",
            "TASKQ_PG_CONNECT_TIMEOUT": "11",
        }
    )
    local = {"TASKQ_SLOT_COMMAND_TIMEOUT": "1.0"}
    process_env = {"TASKQ_QUEUES_STRICT": "true", "TASKQ_IDEMPOTENCY_KEY_MAX_BYTES": "1300"}
    return base, local, process_env


def test_the_cascade_restores_the_process_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A settings probe must not leak its deployment into the next test.

    The cascade touches process-global state shared by every later test. An
    ambient value and an originally-absent key pin both sides of restoration.
    """
    base, local, process_env = _deploy_env(
        "assembled_cleanup", "postgresql://taskq:taskq@localhost:5432/taskq"
    )
    _write_dotfiles(tmp_path, base, local)
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "ambient")
    monkeypatch.delenv("TASKQ_SLOT_COMMAND_TIMEOUT", raising=False)
    monkeypatch.delenv("TASKQ_MAX_CACHEABLE_STATEMENT_SIZE", raising=False)

    with _cascaded_env(tmp_path, process_env):
        settings = WorkerSettings.load()
        assert settings.pool_min_size == "2"
        assert settings.slot_command_timeout == 1.0

    assert os.environ.get("TASKQ_POOL_MIN_SIZE") == "ambient"
    assert "TASKQ_SLOT_COMMAND_TIMEOUT" not in os.environ
    assert "TASKQ_MAX_CACHEABLE_STATEMENT_SIZE" not in os.environ


async def _await_pool_floor(pool: asyncpg.Pool, *, timeout: float = 10.0) -> None:  # noqa: ASYNC109  # Why: a per-call deadline for this wait, not an enclosing scope.
    """Wait for asyncpg's background ``min_size`` replacement to settle.

    The suite's event-loop guard fails a test that leaves that task pending,
    so waiting for it is also the observable proof the pool recovered rather
    than that one acquire happened to succeed.
    """
    async with asyncio.timeout(timeout):
        while pool.get_size() < pool.get_min_size():  # noqa: ASYNC110  # Why: the pool's live size is the completion event the driver exposes; polling it is the only observable.
            await asyncio.sleep(0.01)
    await asyncio.sleep(0)


# ── The cascade reaching every consumer ─────────────────────────────────


async def test_the_env_cascade_reaches_the_worker_client_and_doctor(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One deploy's configuration, read by all three production consumers.

    The precedence itself is the first claim: ``.env.local`` beats ``.env``
    for the slot statement bound, and a name only the process environment
    carries is still read. Then each consumer must act on it - the worker's
    pools on the floor, the client on the strict-queue gate and the key-length
    cap, and ``doctor`` on the same DSN/schema. The raised statement-cache cap
    is proved on the pool it matters for by the dispatch-claim pin below.
    """
    schema = module_pg_schema.schema_name
    base, local, process_env = _deploy_env(schema, pg_dsn)
    _write_dotfiles(tmp_path, base, local)

    with _cascaded_env(tmp_path, process_env):
        settings = WorkerSettings.load()
        assert settings.max_cacheable_statement_size == 131072
        assert settings.pool_min_size == "2"
        # .env.local wins over .env for the same name.
        assert settings.slot_command_timeout == 1.0
        assert settings.dispatcher_command_timeout == 5.0
        assert settings.pg_connect_timeout == 11.0
        # Present only in the process environment.
        assert settings.queues_strict is True
        assert settings.idempotency_key_max_bytes == 1300

        async with open_worker_deps(settings) as deps:
            assert deps.settings is settings
            # The pool floor reached every TaskQ-built role pool.
            for pool in (deps.dispatcher_pool, deps.heartbeat_pool, deps.worker_pool):
                assert pool.get_min_size() == 2, (
                    "TASKQ_POOL_MIN_SIZE did not reach a role pool's min_size"
                )

        async with TaskQ(dsn=pg_dsn, schema=schema, min_pool_size=1) as client:
            # TASKQ_IDEMPOTENCY_KEY_MAX_BYTES=1300 (the ceiling): a key the 1024 default refuses.
            long_key = "k" * 1200
            handle = await client.enqueue(
                _ASSEMBLED_ACTOR,
                _Payload(value=1),
                queue="default",
                idempotency_key=IdempotencyKey(long_key),
            )
            assert isinstance(handle.job_id, UUID)
            # TASKQ_QUEUES_STRICT=true: an unserved queue is refused before any
            # write, against the registered assignments the seed created.
            with pytest.raises(UnknownQueueError):
                await client.enqueue(_ASSEMBLED_ACTOR, _Payload(value=2), queue="assembled_nowhere")

        exit_code, output = await asyncio.to_thread(_run_doctor)
        assert exit_code == 0, output
        assert "doctor failed" not in output
        assert "database engine: PostgreSQL " in output


def _run_doctor() -> tuple[int, str]:
    """The real CLI against the current environment (the caller sets the layer)."""
    result = runner.invoke(app, ["doctor", "--actors", _REGISTRY_PATH])
    if result.exit_code != 0:
        detail = repr(result.exception) if result.exception else "(no exception)"
        return result.exit_code, f"{result.output}\n[{detail}]"
    return result.exit_code, plain_cli_output(result.output)


@contextlib.contextmanager
def _doctor_environment(
    monkeypatch: pytest.MonkeyPatch, pg_dsn: str, schema: str
) -> Generator[None, None, None]:
    """The minimal process-environment layer the CLI's own settings load reads."""
    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema)
    yield


# ── The migration chain and the capability probe ────────────────────────


async def test_a_fresh_schema_migrates_to_the_tail_under_the_advisory_lock(pg_dsn: str) -> None:
    """The whole forward chain on a database that has never had a schema.

    The tail is read from the bundled set rather than hardcoded, so a new
    migration is covered by construction; the ledger must agree with the
    files, and the live probe must report the server in front of it with the
    PG 18.6 patch floor it is running.
    """
    schema = f"assembled_{new_base62()}".lower()
    assert _IDENT_RE.match(schema)
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        applied = await apply_pending_locked(schema=schema, conn=conn)

        assert applied, "a fresh schema must have pending migrations"
        pre_migrations = [m for m in discover() if m.phase == "pre"]
        assert applied[-1].key == pre_migrations[-1].key, "the chain did not reach the bundled tail"
        assert {m.version for m in applied if m.version.startswith("01.00.44")} >= {
            "01.00.44_04",
            "01.00.44_06",
            "01.00.44_09",
            "01.00.44_10",
        }
        ledger = await list_applied(conn, schema)
        assert ledger == {m.key for m in discover() if m.phase == "pre"}

        capabilities = await probe_pg_capabilities(conn)
        reported = int(await conn.fetchval(_SERVER_VERSION_NUM_SQL))
        assert capabilities.server_version_num == reported
        assert capabilities.server_version_num >= MIN_PG_VERSION_NUM
        assert capabilities.supports_on_conflict_do_select is (reported >= 190000)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


# ── The write path through the real statements ──────────────────────────


@pytest.fixture(scope="module")
async def assembled_conn(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await conn.execute(
            f'INSERT INTO "{module_pg_schema.schema_name}".actor_config (actor, queue) '
            "VALUES ('assembled_actor', $1) ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue",
            _ASSEMBLED_QUEUE,
        )
        await conn.execute(
            f'INSERT INTO "{module_pg_schema.schema_name}".actor_config (actor, queue) '
            "VALUES ('assembled_claim_actor', $1) ON CONFLICT (actor) DO UPDATE SET queue = EXCLUDED.queue",
            _CLAIM_QUEUE,
        )
        yield conn
    finally:
        await conn.close()


async def test_enqueue_dispatch_retry_and_cancel_round_trip(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    assembled_conn: asyncpg.Connection,
) -> None:
    """The queue's whole lifecycle through the production statements.

    A repeated idempotent enqueue answers the same job, the batch arm and the
    COPY arm land their rows, the dispatch claim takes the queue's due work,
    the retry deferral writes the CLAIM-TIME due time from ``RETURNING OLD``
    while the row moves to a later due time, and cancellation terminalises an
    unclaimed row.
    """
    schema = module_pg_schema.schema_name
    sql = render_sql(schema)

    async with TaskQ(dsn=pg_dsn, schema=schema) as client:
        key_raw = f"assembled-{new_base62()}"
        first = await client.enqueue(
            _ASSEMBLED_ACTOR,
            _Payload(value=1),
            queue=_ASSEMBLED_QUEUE,
            idempotency_key=IdempotencyKey(key_raw),
        )
        again = await client.enqueue(
            _ASSEMBLED_ACTOR,
            _Payload(value=1),
            queue=_ASSEMBLED_QUEUE,
            idempotency_key=IdempotencyKey(key_raw),
        )
        assert first.was_existing is False
        assert again.was_existing is True
        assert again.job_id == first.job_id

        batch = await client.enqueue_batch(
            [
                _batch_item(1),
                _batch_item(2),
            ]
        )
        assert batch.batch_id is not None
        copied = await client.enqueue_batch_fast([_batch_item(3), _batch_item(4)])
        assert copied == 2, "the COPY enqueue must report every row it landed"
        assert (
            await assembled_conn.fetchval(
                f'SELECT count(*) FROM "{schema}".jobs WHERE queue = $1',
                _ASSEMBLED_QUEUE,
            )
            >= 5
        )

    # The dispatch claim, through the production statement on a real connection.
    worker_id = new_uuid()
    claimed = await dispatch_batch_sql(
        assembled_conn,
        sql=sql.dispatch_round_robin,
        queues=[_ASSEMBLED_QUEUE],
        limit_n=_CLAIM_LIMIT,
        worker_id=worker_id,
        lock_lease=_LOCK_LEASE,
        oversample=2,
    )
    assert claimed, "the dispatch claim found nothing in a queue it just filled"
    job_id = claimed[0]["id"]
    claim_due_at = claimed[0]["scheduled_at"]
    claimed_attempt = int(claimed[0]["attempt"])
    claimed_epoch = int(claimed[0]["claim_epoch"])

    async with open_worker_deps(_assembled_settings(pg_dsn, schema)) as deps:
        backend = PostgresBackend(
            deps,
            SystemClock(),
            cancellation_grace_period=timedelta(seconds=deps.settings.cancellation_grace_period),
            cleanup_grace_period=timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        # The retry deferral: the row moves to a later due time, while the
        # attempt record keeps the claim-time due time the locked UPDATE saw
        # (the RETURNING OLD projection, not a pre-read snapshot).
        outcome = await backend.mark_retry_after(
            job_id,
            worker_id,
            timedelta(minutes=5),
            attempt=claimed_attempt,
            claim_epoch=claimed_epoch,
        )
        assert outcome == "scheduled", outcome
        row = await backend.get(job_id)
        assert row is not None and row.status == "scheduled"
        deferred_due = await assembled_conn.fetchval(
            f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1', job_id
        )
        assert deferred_due > claim_due_at, "the deferral must move the due time forward"
        recorded_due = await assembled_conn.fetchval(
            f'SELECT due_at FROM "{schema}".job_attempts WHERE job_id = $1 AND attempt = 1',
            job_id,
        )
        assert recorded_due == claim_due_at, (
            "the attempt must record the claim-time due time the locked row carried "
            f"(OLD.scheduled_at), got {recorded_due!r} instead of {claim_due_at!r}"
        )

    async with TaskQ(dsn=pg_dsn, schema=schema) as client:
        # A job nothing has claimed, so the cancellation's read-back is
        # deterministic: a running row would report the running arm instead.
        pending = await client.enqueue(_ASSEMBLED_ACTOR, _Payload(value=9), queue=_ASSEMBLED_QUEUE)
        cancelled = await client.cancel(pending.job_id)
        assert cancelled.cancellation_initiated is True
        assert cancelled.previous_status == "pending"
        assert cancelled.new_status == "cancelled"
        row = await client.get_row(pending.job_id)
        assert row is not None and row.status == "cancelled"
        event_states = await assembled_conn.fetch(
            f"SELECT detail->>'to_state' AS to_state FROM \"{schema}\".job_events "
            "WHERE job_id = $1 AND kind = 'state_change'",
            pending.job_id,
        )
        assert "cancelled" in {str(r["to_state"]) for r in event_states}, (
            "the cancellation must record the state change it performed"
        )


def _batch_item(n: int) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_ASSEMBLED_ACTOR, payload=_Payload(value=n))


def _assembled_settings(pg_dsn: str, schema: str) -> WorkerSettings:
    settings = WorkerSettings.load_from_dict(make_integration_settings_dict(pg_dsn))
    settings.schema_name = schema
    return settings


# ── The dispatch claim: cached and custom-planned ────────────────────────

#: The rendered claim statement's own opening text; comments are stripped at
#: render time, so this is the first real SQL the server sees.
_CLAIM_MARKER = "WITH RECURSIVE params AS ("
_DISPATCH_ROUNDS = 4


async def test_the_dispatch_claim_stays_cached_and_custom_planned_across_openings(
    assembled_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Two separate worker openings, four claim rounds each.

    The claim statement is longer than asyncpg's 15 KiB cacheable default, so
    the raised ``TASKQ_MAX_CACHEABLE_STATEMENT_SIZE`` is what keeps it
    prepared; the dispatcher connection's plan pin is what keeps PostgreSQL on
    value-specific plans once it is prepared. Both are observed from
    ``pg_prepared_statements`` on the pool's own single session, so a knob that
    stopped reaching the pool - or a planner that started preferring a generic
    plan - reds here rather than silently under-dispatching in production.
    """
    schema = module_pg_schema.schema_name
    sql = render_sql(schema)
    settings = _assembled_settings(module_pg_schema.pg_dsn, schema)
    # One physical connection, so the session read back below describes the same
    # backend every round ran on (the pool would otherwise round-robin).
    settings.dispatcher_pool_size = 1

    for opening in range(2):
        for _ in range(_DISPATCH_ROUNDS):
            await assembled_conn.execute(
                f'INSERT INTO "{schema}".jobs '
                "(id, actor, queue, payload, status, priority, scheduled_at, "
                "max_attempts, retry_kind) "
                "VALUES (gen_random_uuid(), 'assembled_claim_actor', $1, '{}'::jsonb, 'pending', "
                "0::smallint, clock_timestamp() - interval '1 minute', 3, 'transient')",
                _CLAIM_QUEUE,
            )
        async with open_worker_deps(settings) as deps:
            async with deps.dispatcher_pool.acquire() as conn:
                claimed = 0
                for _ in range(_DISPATCH_ROUNDS):
                    rows = await dispatch_batch_sql(
                        conn,
                        sql=sql.dispatch_round_robin,
                        queues=[_CLAIM_QUEUE],
                        limit_n=_CLAIM_LIMIT,
                        worker_id=new_uuid(),
                        lock_lease=_LOCK_LEASE,
                        oversample=2,
                    )
                    claimed += len(rows)
                prepared = [
                    row
                    for row in await conn.fetch(
                        "SELECT statement, generic_plans, custom_plans, length(statement) AS len "
                        "FROM pg_prepared_statements"
                    )
                    if _CLAIM_MARKER in str(row["statement"])
                ]
            assert claimed == _DISPATCH_ROUNDS, f"opening {opening}: claimed {claimed} rows"
            assert len(prepared) == 1, (
                f"opening {opening}: the claim statement was not prepared, so it is not "
                "cached and TASKQ_MAX_CACHEABLE_STATEMENT_SIZE did not reach the pool"
            )
            [statement] = prepared
            assert int(statement["len"]) > 15 * 1024, (
                "the cached claim statement must be one asyncpg's default cap would exclude: "
                f"len={statement['len']}"
            )
            assert int(statement["generic_plans"]) == 0, (
                f"opening {opening}: the planner switched the cached claim to a generic plan "
                f"(generic_plans={statement['generic_plans']}); the dispatcher's "
                "force_custom_plan pin is not reaching this connection"
            )
            assert int(statement["custom_plans"]) >= _DISPATCH_ROUNDS - 1, (
                f"opening {opening}: custom_plans={statement['custom_plans']} of "
                f"{_DISPATCH_ROUNDS} rounds"
            )


# ── The per-slot pool's own bound ───────────────────────────────────────


async def test_the_slot_statement_bound_is_decoupled_from_the_checkout_bound(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``TASKQ_SLOT_COMMAND_TIMEOUT`` bounds actor statements on the slot pool;
    ``dispatcher_command_timeout`` bounds the pool checkout, not the statement.

    A query slower than the slot bound must be cancelled by it - not by the
    dispatcher's much larger budget - while the same query on the dispatcher
    pool (whose role deliberately carries no per-statement bound) is allowed
    to finish. That is the defect this knob exists for: inheriting the
    checkout bound silently cancelled every actor query slower than 5 s.
    """
    schema = module_pg_schema.schema_name
    base, local, process_env = _deploy_env(schema, pg_dsn)
    base["TASKQ_MAX_CONCURRENCY"] = "2"
    _write_dotfiles(tmp_path, base, local)
    with _cascaded_env(tmp_path, process_env):
        settings = WorkerSettings.load()
        # The slot bound (.env.local: 1.0) is the one under test; the checkout
        # bound is five times larger so a mix-up is unambiguous.
        assert settings.slot_command_timeout == 1.0
        assert settings.dispatcher_command_timeout == 5.0

        pool = await _slot_pool_factory(settings, None)()
        try:
            async with pool.acquire() as conn:
                with pytest.raises(TimeoutError):
                    await conn.fetchval("SELECT pg_sleep(1.5)")
        finally:
            await close_pool_bounded(pool, "assembled-slot-pool", 10.0)

        async with open_worker_deps(settings) as deps, deps.dispatcher_pool.acquire() as conn:
            assert await conn.fetchval("SELECT pg_sleep(1.5)") is None, (
                "the dispatcher pool must not carry the slot statement bound"
            )


# ── transaction_timeout is FATAL, and the pool floor recovers ────────────


async def test_a_bounded_batch_hitting_transaction_timeout_recovers_the_pool_floor(
    monkeypatch: pytest.MonkeyPatch,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The server's cumulative bound is FATAL, and a ``min_size=1`` pool heals.

    The margin is shortened through the production constant so the test runs
    in seconds; the bound itself is still armed by the shipped statement and
    enforced by the server. The killed backend must not cost the pool a slot:
    the background ``min_size`` replacement restores the floor and the next
    checkout is a live, clean session.
    """
    monkeypatch.setattr(_txn_gucs, "TRANSACTION_TIMEOUT_MARGIN_MS", 100)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, init_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            with pytest.raises(asyncpg.PostgresError) as excinfo:
                async with bounded_batch_gucs(conn, statement_timeout_ms=1500, statement_count=1):
                    # Spend the cumulative budget with nothing in flight, so the
                    # timer fires while the next statement is still running
                    # (the one shape where the driver keeps 25P04 as the cause).
                    await asyncio.sleep(1.8)
                    await conn.fetchval("SELECT pg_sleep(2)")
        assert is_transaction_timeout(excinfo.value), (
            "the batch must surface PostgreSQL's 25P04, not a driver state error: "
            f"{excinfo.value!r} (cause: {excinfo.value.__cause__!r})"
        )
        await _await_pool_floor(pool)
        async with pool.acquire(timeout=5) as fresh:
            assert await fresh.fetchval("SELECT 1") == 1
    finally:
        await asyncio.wait_for(pool.close(), 15)


# ── Reservation slots and the maintenance-leader handover ────────────────


async def test_reservation_reconcile_and_leader_handover_telemetry(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Slot reconciliation reports what it changed, and the leader election
    classifies each handover from the row's own previous holder."""
    schema = module_pg_schema.schema_name
    bucket = f"assembled_res_{new_base62()}".lower()
    reservation = ConcurrencyReservation(name=bucket, slots=3, lease=_LOCK_LEASE)

    grown = await sync_slots([reservation], module_pg_pool, schema=schema)
    assert sorted(grown.inserted) == [(bucket, 0), (bucket, 1), (bucket, 2)]
    assert grown.deleted == []

    shrunk = await sync_slots(
        [ConcurrencyReservation(name=bucket, slots=1, lease=_LOCK_LEASE)],
        module_pg_pool,
        schema=schema,
    )
    assert sorted(shrunk.deleted) == [(bucket, 1), (bucket, 2)]
    remaining = await module_pg_pool.fetch(
        f'SELECT slot_index FROM "{schema}".reservation_slots WHERE bucket_name = $1 '
        "ORDER BY slot_index",
        bucket,
    )
    assert [int(r["slot_index"]) for r in remaining] == [0]

    elect_sql, _renew, _resign = build_leader_lease_sql(schema)
    holder_a, holder_b = new_uuid(), new_uuid()
    # A short lease so the handover is reachable in test time: the elect's own
    # WHERE clause decides takeover from the row's expiry, not from a test knob.
    lease_seconds = 0.05
    async with module_pg_pool.acquire() as conn:
        await _create_worker(conn, schema, holder_a)
        await _create_worker(conn, schema, holder_b)
        first = await conn.fetchrow(elect_sql, holder_a, lease_seconds, 0.0)
        assert first is not None
        assert LeaderElection.from_row(first, holder_a).transition == "elected"

        refreshed = await conn.fetchrow(elect_sql, holder_a, lease_seconds, 0.0)
        assert refreshed is not None
        election = LeaderElection.from_row(refreshed, holder_a)
        assert election.transition == "refreshed"
        assert election.previous_worker_id == holder_a

        deadline = datetime.now(UTC) + timedelta(seconds=10)
        while True:
            taken = await conn.fetchrow(elect_sql, holder_b, lease_seconds, 0.0)
            if taken is not None:
                break
            assert datetime.now(UTC) < deadline, "the lease never lapsed for the handover"
            await asyncio.sleep(0.02)
        handover = LeaderElection.from_row(taken, holder_b)
        assert handover.transition == "took_over"
        assert handover.previous_worker_id == holder_a


# ── The workflow join fire ─────────────────────────────────────────────


async def test_the_join_sweep_mints_the_fire_id_server_side(
    assembled_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The sweep fires a satisfied join and the fire row's id comes from the
    column default, so nothing but the batch bound crosses the wire."""
    schema = module_pg_schema.schema_name
    flow_id = await seed_flow(assembled_conn, schema)
    join_id = await seed_join(assembled_conn, schema, flow_id, deps=1)
    parent = await seed_running_node(assembled_conn, schema, flow_id)
    await seed_edge(assembled_conn, schema, join_id, parent, flow_id)
    await assembled_conn.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'succeeded', finished_at = now() "
        "WHERE id = $1 AND status = 'running'",
        parent,
    )

    summary = await sweep_join_rederive(module_pg_pool, WorkflowSql.build(schema))

    assert [fired.join_job_id for fired in summary.fired] == [join_id]
    assert await fire_count(assembled_conn, schema, join_id) == 1
    fire = await assembled_conn.fetchrow(
        f'SELECT id, fired_by FROM "{schema}".wf_join_fire WHERE join_job_id = $1', join_id
    )
    assert fire is not None
    minted = UUID(str(fire["id"]))
    assert minted.version == 7, f"wf_join_fire's id must be a server-minted UUIDv7, got {fire!r}"
    assert str(fire["fired_by"]) == "sweep"
    # The fire's own guard: the join's dependency counter is reconciled to 0
    # (the state the fire arm requires before it terminalises the join).
    deps_pending = await assembled_conn.fetchval(
        f'SELECT deps_pending FROM "{schema}".jobs WHERE id = $1', join_id
    )
    assert int(deps_pending) == 0


# ── The run's terminal status, through the engine's finalize ──────────────


async def test_a_workflow_run_reaches_a_terminal_status_through_the_engine_finalize(
    assembled_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The run's own status (`__flow__` root) is the linearization point the
    engine's finalize writes, on the terminal mark's adopting statement.

    A running child is finalized ``succeeded`` through the real two-transaction
    finalize (the ledger-truth door, the attempt fence and the terminal mark's
    ``RETURNING OLD`` all included), then the root does the same: the run is
    terminal because the root row is, which is what the admin/SSE run view
    reads.
    """
    schema = module_pg_schema.schema_name
    wsql = WorkflowSql.build(schema)
    flow_id = await seed_flow(assembled_conn, schema)
    node = await seed_running_node(assembled_conn, schema, flow_id, step_key="work")

    worker_id, attempt, epoch = await claim_view(assembled_conn, schema, node)
    ledger_id, claimed_at = await seed_ledger_claim(
        assembled_conn,
        schema,
        flow_id=flow_id,
        job_id=node,
        step_key="work",
        attempt=attempt,
        epoch=epoch,
    )
    finalized = await finalize_node(
        module_pg_pool,
        wsql,
        flow_id=flow_id,
        job_id=node,
        step_key="work",
        worker_id=worker_id,
        attempt=attempt,
        claim_epoch=epoch,
        outcome="succeeded",
        ledger_id=ledger_id,
        ledger_claimed_at=claimed_at,
    )
    assert finalized.applied is True, finalized
    assert (await node_state(assembled_conn, schema, node))["status"] == "succeeded"
    # The run is still live: one node finished, the run has not.
    assert (
        await assembled_conn.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id)
        == "running"
    )

    # The root takes the same path: its run status is what becomes terminal.
    root_worker = new_uuid()
    await assembled_conn.execute(
        f'UPDATE "{schema}".jobs SET locked_by_worker = $2, attempt = 1, claim_epoch = 0, '
        "lock_expires_at = now() + interval '90 seconds' WHERE id = $1",
        flow_id,
        root_worker,
    )
    root_ledger_id, root_claimed_at = await seed_ledger_claim(
        assembled_conn,
        schema,
        flow_id=flow_id,
        job_id=flow_id,
        step_key="__flow__",
        attempt=1,
        epoch=0,
    )
    root_finalized = await finalize_node(
        module_pg_pool,
        wsql,
        flow_id=flow_id,
        job_id=flow_id,
        step_key="__flow__",
        worker_id=JobId(root_worker),
        attempt=1,
        claim_epoch=0,
        outcome="succeeded",
        ledger_id=root_ledger_id,
        ledger_claimed_at=root_claimed_at,
    )
    assert root_finalized.applied is True, root_finalized
    assert (
        await assembled_conn.fetchval(f'SELECT status FROM "{schema}".jobs WHERE id = $1', flow_id)
        == "succeeded"
    ), "the run's status is its root row's, and the finalize writes the terminal there"


# ── The capability-gated idempotency path and its rotation ───────────────


async def test_the_idempotent_path_follows_the_live_capability_and_rotates_down(
    monkeypatch: pytest.MonkeyPatch,
    assembled_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Repeated idempotent enqueues cost no heap update, and the statement
    selection reverts to the floor render when the attested capability does.

    The first half is the live server's: the same key answers the same job
    on every submit without an in-place update, and the ``doctor`` line names
    the path this major actually runs. The second half rotates the attested
    answer through the capability cache - the seam a redeploy or a failover
    drives - and asserts the rendered bundle's pinned choice follows it, so a
    PG 19 render can never keep being chosen after the server behind the pool
    is a PG 18 one.
    """
    schema = module_pg_schema.schema_name
    server_version_num = int(await assembled_conn.fetchval(_SERVER_VERSION_NUM_SQL))
    supports_do_select = server_version_num >= 190000

    updates_before = await _jobs_updates(assembled_conn, schema)
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as client:
        key_raw = f"assembled-rot-{new_base62()}"
        ids: set[UUID] = set()
        for _ in range(4):
            handle = await client.enqueue(
                _ASSEMBLED_ACTOR,
                _Payload(value=1),
                queue=_ASSEMBLED_QUEUE,
                idempotency_key=IdempotencyKey(key_raw),
            )
            ids.add(handle.job_id)
    updates_after = await _jobs_updates(assembled_conn, schema)
    assert len(ids) == 1, "the idempotency key must answer one job across every submit"
    assert updates_after == updates_before, (
        "an idempotent re-enqueue must not rewrite the existing job row "
        f"(n_tup_upd moved from {updates_before} to {updates_after})"
    )

    settings = _assembled_settings(module_pg_schema.pg_dsn, schema)
    # The pooler declaration is what pins the attested answer into the render
    async with open_worker_deps(settings) as deps:
        backend = PostgresBackend(
            deps,
            SystemClock(),
            cancellation_grace_period=timedelta(seconds=deps.settings.cancellation_grace_period),
            cleanup_grace_period=timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        live = await backend.pg_capabilities()
        assert live.server_version_num == server_version_num
        assert live.supports_on_conflict_do_select is supports_do_select
        assert backend._sql.supports_on_conflict_do_select is supports_do_select  # pyright: ignore[reportPrivateUsage]

        deps.pg_capabilities = PgCapabilities.from_server_version_num(MIN_PG_VERSION_NUM)
        assert backend._sql.supports_on_conflict_do_select is False  # pyright: ignore[reportPrivateUsage]
        deps.pg_capabilities = PgCapabilities.from_server_version_num(190000)
        assert backend._sql.supports_on_conflict_do_select is True  # pyright: ignore[reportPrivateUsage]

    with _doctor_environment(monkeypatch, module_pg_schema.pg_dsn, schema):
        exit_code, output = await asyncio.to_thread(_run_doctor)
    assert exit_code == 0, output
    if supports_do_select:
        assert "INSERT ... ON CONFLICT DO SELECT is available" in output
    else:
        assert "INSERT ... ON CONFLICT DO SELECT requires PostgreSQL 19" in output


async def _jobs_updates(conn: asyncpg.Connection, schema: str) -> int:
    """The ``jobs`` relation's in-place update count, flushed so it is current."""
    await conn.execute("SELECT pg_stat_force_next_flush()")
    reported = await conn.fetchval(
        "SELECT coalesce(n_tup_upd, 0) FROM pg_stat_user_tables "
        "WHERE schemaname = $1 AND relname = 'jobs'",
        schema,
    )
    return int(reported)

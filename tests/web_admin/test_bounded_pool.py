"""Behavioural coverage for bounded admin pool checkouts and bounded reads.

A handler or backend mutation that awaits ``pool.acquire()`` without a bound
hangs for as long as the pool has no connection to hand out. These tests own
the cross-cutting bounded-pool seams: :class:`taskq.web._pool.BoundedPool`,
settings/timeout resolution in :mod:`taskq.web.admin._state`, the cached read
adapter's live timeout updates, direct route saturation, backend-mediated
mutations (:class:`taskq.backend.postgres.PostgresMutationView`), and workflow
action routes. They also own the read half of the same discipline,
:mod:`taskq.web.admin._bounded_read`: one ``READ ONLY`` transaction with a
transaction-local statement bound per statement, under one aggregate deadline
whose overrun is logged and raised as a chained ``TimeoutError``. Base route
contracts remain owned by their route suites (``test_jobs.py``,
``test_ops_mutations.py``, ``test_dead_letters.py``,
``test_backend_delegation.py``, ``test_wf_admin_lifecycle.py``,
``test_wf_admin_abandon.py``, and ``tests/test_saml_shared_replay_store.py``).

Repeatable raw-checkout audit
-----------------------------
Run the following ``rg`` audit across ``src/taskq/web`` whenever adding or
modifying web handlers to verify no new route acquires a raw ``asyncpg.Pool``,
injects ``get_pg_pool`` directly, or unwraps ``BoundedPool.pool`` into an
unbounded helper::

    rg -n '\\.acquire\\(|Depends\\(get_pg_pool\\)|Depends\\(get_stream_pool\\)|\\bget_(pg|stream)_pool\\(|\\.pool\\b' src/taskq/web

Every match must fall into one of these accepted categories:

* ``BoundedPool`` checkouts (``pool.acquire()``, ``current.acquire()``,
  ``pg_pool.acquire()``, ``self._bounded_pool.acquire()``) on a
  :class:`~taskq.web._pool.BoundedPool` instance.
* :class:`~taskq.web._pool.BoundedPool` itself (``src/taskq/web/_pool.py``) and
  :func:`~taskq.web.admin._factory.get_admin_pool` (which wraps
  ``Depends(get_pg_pool)`` in ``BoundedPool``).
* Long-lived SSE ``LISTEN`` handlers (``src/taskq/web/admin/sse.py`` and
  ``src/taskq/web/admin/jobs.py``) that take ``get_stream_pool`` /
  ``get_pg_pool`` to manage their own bounded ``LISTEN`` connection lifecycle.
* Identity-only ``pool.pool`` reads for cache/rotation keying
  (``src/taskq/web/admin/history.py`` and
  ``src/taskq/web/admin/_wf_actions.py``); never passed to queries.
* Rate-limit and reservation helpers in ``src/taskq/web/admin/ops.py``
  (``peek_all``, ``reset``, ``sync_slots``) that unwrap ``pool.pool`` and
  explicitly pass ``timeout=settings.admin_acquire_timeout``.
* Non-database semaphore acquisition in ``src/taskq/web/_sse_limit.py``.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import asyncpg
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs
from taskq.backend.postgres import PostgresBackend, PostgresMutationView
from taskq.constants import DEFAULT_ADMIN_ACQUIRE_TIMEOUT
from taskq.settings import TaskQSettings
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.web._pool import BoundedPool, pool_acquire_timeout
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._bounded_read import bounded_read_context, bounded_reads
from taskq.web.admin._bulk_cancel import bulk_cancel_review_digest
from taskq.web.admin._factory import get_backend, get_settings
from taskq.web.admin._state import (
    resolve_live_admin_acquire_timeout,
    resolve_live_settings,
)
from tests._dlq_fixtures import enqueue_and_claim, ensure_worker, failed_job, fresh_worker_id

from . import StubPool, StubRecord, bounded
from ._fixtures import (
    AlwaysExhaustedPool,
    FailAfterNCheckoutsPool,
    admin_app,
    admin_client,
    admin_csrf_token,
    postgres_backend_for_pool,
)

pytestmark = [pytest.mark.fastapi]


# ── The bound itself ─────────────────────────────────────────────────────


class _AcquireCtx:
    def __init__(self, pool: _Pool) -> None:
        self._pool = pool

    async def __aenter__(self) -> Any:
        if self._pool.hang:
            raise TimeoutError
        return self._pool.conn

    async def __aexit__(self, *_: object) -> None:
        return None


class _Conn:
    async def fetch(self, *_: object) -> list[Any]:
        return []

    async def fetchval(self, *_: object) -> Any:
        return None

    async def fetchrow(self, *_: object) -> Any:
        return None

    async def execute(self, *_: object) -> str:
        return "OK"


class _Pool:
    """A pool that either hands out a connection or times out the checkout."""

    def __init__(self, *, hang: bool) -> None:
        self.hang = hang
        self.conn = _Conn()
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        self.timeouts.append(timeout)
        return _AcquireCtx(self)

    def get_size(self) -> int:
        return 4

    def get_idle_size(self) -> int:
        return 0


async def test_a_checkout_that_never_arrives_is_a_503_with_retry_after() -> None:
    pool = _Pool(hang=True)
    bounded = BoundedPool(pool, acquire_timeout=0.25, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with structlog.testing.capture_logs() as logs, pytest.raises(HTTPException) as info:
        async with bounded.acquire():
            pytest.fail("no connection can be handed out")
    assert info.value.status_code == 503
    assert info.value.headers is not None and info.value.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in str(info.value.detail)
    assert pool.timeouts == [0.25]
    entry = next(e for e in logs if e["event"] == "pool-acquire-timeout")
    assert entry["role"] == "test"
    assert entry["pool_size"] == 4 and entry["pool_idle"] == 0


async def test_a_timeout_inside_the_checkout_is_the_handlers_own() -> None:
    """A TimeoutError raised by the handler's work while it holds the
    connection propagates as itself, never as a 503 blaming the checkout."""
    bounded = BoundedPool(_Pool(hang=False), acquire_timeout=1.0, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with pytest.raises(TimeoutError):
        async with bounded.acquire():
            await asyncio.wait_for(asyncio.sleep(1), timeout=0.01)


async def test_an_explicit_checkout_bound_overrides_the_configured_one() -> None:
    """A caller holding its own deadline passes it through: the pool waits that
    long, logs that long, and names that long in the 503 - a workflow sweep's
    checkout bound, never the router's configured request bound."""
    pool = _Pool(hang=True)
    bounded = BoundedPool(pool, acquire_timeout=5.0, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with structlog.testing.capture_logs() as logs, pytest.raises(HTTPException) as info:
        async with bounded.acquire(timeout=0.25):
            pytest.fail("no connection can be handed out")

    assert info.value.status_code == 503
    assert info.value.headers is not None and info.value.headers["Retry-After"] == "2"
    assert "0.25s" in str(info.value.detail)
    assert pool.timeouts == [0.25]
    entry = next(e for e in logs if e["event"] == "pool-acquire-timeout")
    assert entry["acquire_timeout"] == 0.25


async def test_an_explicit_checkout_bound_leaves_the_handlers_own_timeout_alone() -> None:
    """The override bounds the wait for a connection only: a TimeoutError the
    handler raises while holding one still propagates as itself."""
    pool = _Pool(hang=False)
    bounded = BoundedPool(pool, acquire_timeout=5.0, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with pytest.raises(TimeoutError, match="the driver gave up"):
        async with bounded.acquire(timeout=0.25):
            raise TimeoutError("the driver gave up")

    assert pool.timeouts == [0.25]


def test_pool_acquire_timeout_handles_bounded_and_raw_pools() -> None:
    """pool_acquire_timeout extracts the configured timeout from BoundedPool
    and returns None when handed a raw pool without the attribute."""
    raw = _Pool(hang=False)
    bounded = BoundedPool(raw, acquire_timeout=3.5, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    assert pool_acquire_timeout(bounded) == 3.5
    assert pool_acquire_timeout(raw) is None


# ── The per-statement bounded read ───────────────────────────────────────


async def _fetch_label(conn: Any, *, label: str) -> str:
    """A fetcher in the ``fetch(conn, **kwargs)`` shape the reads use."""
    row = await conn.fetchrow("SELECT 1 AS row_value")
    return f"{label}:{row['value']}"


def _bounded_read_pool() -> StubPool:
    """The fail-closed stub answering one scalar and one row statement."""
    return StubPool(
        scripts={
            "set_config('statement_timeout'": "SELECT 1",
            "AS label_value": 7,
            "AS row_value": [StubRecord(value=1)],
        }
    )


async def test_every_read_opens_its_own_read_only_transaction_under_the_statement_bound() -> None:
    """Each read - a statement or a fetcher - gets its own READ ONLY
    transaction, opened with a transaction-local statement timeout, so one
    overrun aborts the request instead of holding a long transaction."""
    pool = _bounded_read_pool()

    async with bounded_reads(
        bounded(pool), operation="unit-reads", deadline_s=5.0, schema="unit"
    ) as reads:
        assert await reads.fetch("SELECT 1 AS row_value") == [StubRecord(value=1)]
        assert await reads.fetchrow("SELECT 1 AS row_value") == StubRecord(value=1)
        assert await reads.fetchval("SELECT 2 AS label_value") == 7
        await reads.read(_fetch_label, label="unit")

    connection = pool.connections[0]
    assert [transaction.readonly for transaction in connection.transactions] == [True] * 4
    assert [transaction.exits for transaction in connection.transactions] == [1] * 4
    statement_bounds = [
        args
        for query, args in connection.executed_calls
        if "set_config('statement_timeout'" in query
    ]
    assert statement_bounds == [("2000ms",)] * 4


async def test_a_fetcher_receives_the_checkout_and_its_keyword_facts() -> None:
    """The callable style hands the fetcher the session's own connection plus
    the facts the page passes, exactly as the inline statement style does."""
    pool = _bounded_read_pool()

    async with bounded_reads(bounded(pool), operation="unit-reads", deadline_s=5.0) as reads:
        assert await reads.read(_fetch_label, label="fleet") == "fleet:1"

    assert pool.connections[0].fetchrow_calls == [("SELECT 1 AS row_value", ())]


async def test_a_read_sequence_that_overruns_its_deadline_fails_loudly() -> None:
    """The aggregate deadline ends the read with a TimeoutError naming the
    operation and its facts, chains the cause, and attaches structured context
    for the single boundary timeout log."""

    async def yields_to_event_loop(conn: Any) -> None:
        # One scheduling turn lets a zero deadline fire. Without that deadline
        # the read completes and the expected-error assertion fails cleanly.
        await asyncio.sleep(0)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(TimeoutError) as failure,
    ):
        async with bounded_reads(
            bounded(_bounded_read_pool()),
            operation="unit-reads",
            deadline_s=0.0,
            schema="unit",
        ) as reads:
            await reads.read(yields_to_event_loop)

    message = str(failure.value)
    assert "unit-reads" in message, "the error names the operation"
    assert "0s" in message, "the error names the budget it overran"
    assert "schema=unit" in message, "the error carries the page's facts"
    assert failure.value.__cause__ is not None, "the deadline keeps its cancellation attached"
    ctx = bounded_read_context(failure.value)
    assert ctx is not None
    assert ctx.operation == "unit-reads"
    assert ctx.timeout_kind == "deadline"
    assert ctx.deadline_s == 0.0
    assert ctx.context == {"schema": "unit"}
    assert logs == [], (
        "bounded_reads attaches context instead of double-logging before the boundary"
    )


async def test_a_reads_own_timeout_is_not_reported_as_the_aggregate_deadline() -> None:
    """A TimeoutError the read raised itself is not the page's budget ending it:
    it propagates unchanged instead of being relabelled as a deadline overrun."""

    async def driver_timeout(conn: Any) -> None:
        raise TimeoutError("the driver gave up")

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(TimeoutError, match="the driver gave up") as failure,
    ):
        async with bounded_reads(
            bounded(_bounded_read_pool()), operation="unit-reads", deadline_s=5.0
        ) as reads:
            await reads.read(driver_timeout)

    assert bounded_read_context(failure.value) is None
    assert logs == []


async def test_a_statement_cancellation_propagates_without_being_relabelled() -> None:
    """Postgres cancelling the statement-bound read stays QueryCanceledError
    and carries structured operation context for the boundary timeout log."""
    pool = _bounded_read_pool()

    async def statement_cancelled(conn: Any) -> None:
        raise asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(asyncpg.exceptions.QueryCanceledError, match="statement timeout") as failure,
    ):
        async with bounded_reads(
            bounded(pool), operation="unit-reads", deadline_s=5.0, schema="unit"
        ) as reads:
            await reads.read(statement_cancelled)

    assert pool.connections[0].transactions[0].exits == 1
    ctx = bounded_read_context(failure.value)
    assert ctx is not None
    assert ctx.operation == "unit-reads"
    assert ctx.timeout_kind == "statement"
    assert ctx.deadline_s == 5.0
    assert ctx.context == {"schema": "unit"}
    assert logs == []


def test_queue_overview_answers_503_when_the_pool_is_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One route end to end: a checkout that times out is a 503 with a
    clear body, and the timeout it waited is the admin setting."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.5")
    pool = _Pool(hang=True)
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    client = TestClient(app, raise_server_exceptions=False)

    with structlog.testing.capture_logs() as logs:
        response = client.get("/queues")

    assert response.status_code == 503, response.text
    assert response.headers["retry-after"] == "2"
    assert "no database connection became available" in response.text
    assert 0.5 in pool.timeouts
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.5
        for e in logs
    )


async def test_cached_read_adapter_observes_in_place_timeout_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mutating ``app.state.taskq_settings.admin_acquire_timeout`` in place
    takes effect on the next request through an already-cached read adapter
    without rebuilding or invalidating ``app.state.taskq_pool_backend``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    exhausted = AlwaysExhaustedPool()
    app = admin_app(cast("Any", exhausted), "taskq")
    app.state.taskq_db_clock_offset.expires_at = time.monotonic() + 300.0

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            first = await client.get("/dead-letters")
            assert first.status_code == 503
            assert first.headers["Retry-After"] == "2"
            cached_adapter = app.state.taskq_pool_backend
            assert cached_adapter is not None

            app.state.taskq_settings.admin_acquire_timeout = 0.75

            second = await client.get("/dead-letters")

    assert second.status_code == 503
    assert second.headers["Retry-After"] == "2"
    assert app.state.taskq_pool_backend is cached_adapter
    assert exhausted.timeouts == [0.25, 0.75]
    timeout_logs = [e for e in logs if e.get("event") == "pool-acquire-timeout"]
    assert [(e["role"], e["acquire_timeout"]) for e in timeout_logs] == [
        ("admin-read", 0.25),
        ("admin-read", 0.75),
    ]


def test_settings_selection_is_consistent_across_mixed_namespaced_and_legacy_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``get_settings`` and ``resolve_live_admin_acquire_timeout`` share one
    settings-selection rule across namespaced, legacy, and mixed state shapes."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "30.0")
    legacy_settings = TaskQSettings.load(read_dotfiles=False)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.25")
    namespaced_settings = TaskQSettings.load(read_dotfiles=False)

    # Mixed namespaced pool/schema + legacy TaskQSettings (no taskq_settings):
    # both accessors must agree rather than splitting 30.0 vs default 5.0.
    mixed_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        settings=legacy_settings,
    )
    mixed_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=mixed_state)))
    assert resolve_live_settings(mixed_state) is legacy_settings
    assert get_settings(mixed_req) is legacy_settings
    assert resolve_live_admin_acquire_timeout(mixed_state) == 30.0

    # When taskq_settings is present alongside legacy settings, taskq_settings wins.
    both_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        taskq_settings=namespaced_settings,
        settings=legacy_settings,
    )
    both_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=both_state)))
    assert resolve_live_settings(both_state) is namespaced_settings
    assert get_settings(both_req) is namespaced_settings
    assert resolve_live_admin_acquire_timeout(both_state) == 1.25

    # Foreign host app.state.settings is never misread as TaskQSettings.
    foreign_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        settings=SimpleNamespace(admin_acquire_timeout=99.0),
    )
    foreign_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=foreign_state)))
    assert resolve_live_settings(foreign_state) is None
    with pytest.raises(AttributeError, match="taskq_settings"):
        get_settings(foreign_req)
    assert resolve_live_admin_acquire_timeout(foreign_state) == DEFAULT_ADMIN_ACQUIRE_TIMEOUT

    # Explicit taskq_settings=None does not fall back to legacy app.state.settings.
    explicit_none_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        taskq_settings=None,
        settings=legacy_settings,
    )
    explicit_none_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=explicit_none_state)))
    assert resolve_live_settings(explicit_none_state) is None
    with pytest.raises(AttributeError, match="taskq_settings"):
        get_settings(explicit_none_req)
    assert resolve_live_admin_acquire_timeout(explicit_none_state) == DEFAULT_ADMIN_ACQUIRE_TIMEOUT


# ── Backend-mediated admin mutations ────────────────────────────────────


@pytest.mark.integration
async def test_job_cancel_bounds_write_cancel_request_after_preflight(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/{id}/cancel`` bounds both the preflight ``get`` and the
    subsequent ``write_cancel_request`` checkout to ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    job_id = new_job_id()
    await clean_jobs_app.backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="bounded-cancel",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=datetime.now(UTC),
        )
    )

    # Checkout #1 is preflight backend.get(job_id); checkout #2 is write_cancel_request.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "operator cancel"},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert backend_pool.timeouts == [0.3, 0.3]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.3
        for e in logs
    )


@pytest.mark.integration
async def test_job_snooze_bounds_its_single_admin_pool_checkout(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/{id}/snooze`` makes exactly ONE bounded checkout.

    The deferral has no ``backend.get`` preflight: the guarded write classifies
    the row itself, so the admin pool's single checkout is both the job-row
    write and the audit insert's connection. Saturating the admin pool therefore
    produces the bounded 503 on the first checkout, and the backend's own pool
    is never touched (``snooze_job_with_conn`` takes the connection it is
    handed).
    """
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    job_id = new_job_id()
    await clean_jobs_app.backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="bounded-snooze",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=datetime.now(UTC),
        )
    )

    admin_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=1)
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=1)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(admin_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/snooze",
                data={"csrf_token": token, "delay_seconds": "600"},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert admin_pool.timeouts == [0.3], "one bounded admin-pool checkout, no preflight"
    assert backend_pool.timeouts == [], (
        "the caller-supplied-connection form must not check out the backend's own pool"
    )
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.3
        for e in logs
    )


@pytest.mark.integration
async def test_job_cancel_post_commit_notify_timeout_still_redirects_and_logs(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When ``write_cancel_request`` commits the cancel flag and only its
    post-commit ``pg_notify`` checkout times out, the route still returns 303
    while logging both ``pool-acquire-timeout`` and ``cancel-request-notify-failed``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(clean_jobs_app.backend, worker_id)
    job_id = await enqueue_and_claim(clean_jobs_app.backend, worker_id)

    # Checkout #1: backend.get; #2: write_cancel_request UPDATE+COMMIT; #3: pg_notify checkout.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=3)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "notify timeout test"},
            )

    assert resp.status_code == 303
    assert resp.headers["location"] == f"/jobs/{job_id}"
    assert backend_pool.timeouts == [0.25, 0.25, 0.25]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.25
        for e in logs
    )
    assert any(e.get("event") == "cancel-request-notify-failed" for e in logs)
    stored = await clean_jobs_app.backend.get(job_id)
    assert stored is not None and stored.cancel_phase == 1


@pytest.mark.integration
async def test_bulk_cancel_bounds_its_review_probe_checkout(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/bulk-cancel`` bounds its first backend checkout, the
    review probe, by ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``.

    The probe and the write both check out of the backend's own pool (the
    bounded mutation view), so a saturated backend pool answers the bounded
    503 at the probe's checkout - before any write - and the admin pool is
    never touched for the target population.
    """
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(clean_jobs_app.backend, worker_id)
    await enqueue_and_claim(clean_jobs_app.backend, worker_id)

    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=1)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                "/jobs/bulk-cancel",
                data={
                    "csrf_token": token,
                    "queue": "default",
                    "confirm": "on",
                },
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert backend_pool.timeouts == [0.3], "one bounded checkout, the probe's"
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.3
        for e in logs
    )


@pytest.mark.integration
async def test_bulk_cancel_bounds_its_post_commit_notify_checkout(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/bulk-cancel`` bounds the post-commit NOTIFY checkout too.

    The worker that owns a cooperatively cancelled job is woken by a NOTIFY
    sent after the drain's batches committed. That checkout carries the same
    bound: when it times out the request still reports what it did (the cancel
    is durable and the row says so), and the failure is logged rather than
    reported as a failed mutation. The failing checkout is calibrated rather
    than hardcoded: a first run against a pass-through pool records the
    request's backend checkout count, and the second run times out exactly
    the NOTIFY checkout - the second-to-last, since the route's post-write
    residual probe follows it - once, so the outcome page still renders.
    """
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    schema = module_pg_schema.schema_name
    token = await admin_csrf_token(module_pg_pool, schema)

    async def _run(pool: FailAfterNCheckoutsPool) -> Any:
        worker_id = fresh_worker_id()
        await ensure_worker(clean_jobs_app.backend, worker_id)
        job_id = await enqueue_and_claim(clean_jobs_app.backend, worker_id)
        # The run's one eligible match is the claimed job it just seeded, so
        # its digest is the one a review of that population would render.
        digest = bulk_cancel_review_digest((job_id,))
        app = admin_app(module_pg_pool, schema, backend=postgres_backend_for_pool(pool, schema))
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            return await client.post(
                "/jobs/bulk-cancel",
                data={
                    "csrf_token": token,
                    "queue": "default",
                    "reviewed_digest": digest,
                    "confirm": "on",
                },
            )

    # The request's backend checkouts, in order: the review probe, the
    # drain's batches, the post-commit NOTIFY, and the post-write residual
    # probe that renders the outcome page. A first run against a pass-through
    # pool counts them all; the NOTIFY is that total minus one (the residual
    # probe follows it), and failing exactly that checkout once - while the
    # residual probe still delegates - proves the NOTIFY timeout is survived.
    calibration_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=10_000)
    with structlog.testing.capture_logs():
        calibration = await _run(calibration_pool)
    assert calibration.status_code == 200
    assert calibration_pool.calls > 1, "the request made more than one backend checkout"

    notify_pool = FailAfterNCheckoutsPool(
        module_pg_pool, fail_on=calibration_pool.calls - 1, fail_once=True
    )
    with structlog.testing.capture_logs() as logs:
        resp = await _run(notify_pool)

    assert resp.status_code == 200, "the write committed; only its wake-up failed"
    assert "Bulk cancel finished: 0 cancelled, 1 cooperative cancel requests." in resp.text
    assert set(notify_pool.timeouts) == {0.25}
    assert any(e.get("event") == "cancel-where-notify-failed" for e in logs)
    assert any(
        e.get("event") == "pool-acquire-timeout" and e.get("role") == "admin-mutation" for e in logs
    )


@pytest.mark.integration
async def test_job_retry_bounds_retry_job_after_preflight(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/{id}/retry`` bounds the ``retry_job`` checkout after the
    preflight ``get`` succeeds."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.35")
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(clean_jobs_app.backend, worker_id)
    job_id = await failed_job(clean_jobs_app.backend, worker_id)

    # Checkout #1 is preflight backend.get(job_id); checkout #2 is retry_job.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/retry",
                data={"csrf_token": token},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert backend_pool.timeouts == [0.35, 0.35]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.35
        for e in logs
    )


@pytest.mark.integration
async def test_schedule_run_now_bounds_enqueue_on_saturated_backend_pool(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With a healthy admin pool and a saturated backend pool,
    ``POST /schedules/{id}/run`` bounds ``backend.enqueue`` to
    ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.4")
    schema = module_pg_schema.schema_name
    schedule_id = new_uuid()
    actor = "bounded-schedule-actor"
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, max_attempts, retry_kind) '  # noqa: S608  # Why: fixture-owned schema identifier; actor is $1-bound.
        "VALUES ($1, 'default', 3, 'transient') ON CONFLICT (actor) DO NOTHING",
        actor,
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules '  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
        "(id, actor, cron_expr, enabled, next_fire_at) "
        "VALUES ($1, $2, '*/5 * * * *', true, clock_timestamp() + interval '5 minutes')",
        schedule_id,
        actor,
    )

    exhausted_backend_pool = AlwaysExhaustedPool()
    backend = postgres_backend_for_pool(exhausted_backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/schedules/{schedule_id}/run",
                data={"csrf_token": token},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert exhausted_backend_pool.timeouts == [0.4]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.4
        for e in logs
    )


async def test_admin_mutation_view_never_mutates_caller_postgres_backend(
    stub_pool: StubPool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wrapping a caller's ``PostgresBackend`` in ``PostgresMutationView`` leaves
    the original backend's pool and direct checkout semantics untouched, and
    both surfaces preserve explicit DLQ method signatures."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.2")
    exhausted = AlwaysExhaustedPool()
    original = postgres_backend_for_pool(exhausted, "taskq")

    app = admin_app(stub_pool, "taskq", backend=original)
    view = get_backend(cast("Any", SimpleNamespace(app=app)))
    assert isinstance(view, PostgresMutationView)
    assert view is not original

    # View checkouts map TimeoutError to HTTPException(503) using admin_acquire_timeout
    # and attribute saturation to the admin-mutation role.
    with structlog.testing.capture_logs() as logs, pytest.raises(HTTPException) as exc_info:
        await view.get(new_job_id())
    assert exc_info.value.status_code == 503
    assert exhausted.timeouts == [0.2]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.2
        for e in logs
    )

    # Original backend still uses its own unwrapped pool directly (raw TimeoutError, timeout=None).
    with pytest.raises(TimeoutError):
        await original.get(new_job_id())
    assert exhausted.timeouts == [0.2, None]

    # Public DLQ methods on both PostgresBackend and PostgresMutationView expose
    # explicit keyword signatures (never opaque **kwargs) and agree on defaults.
    for method_name in ("redrive_dead_letter", "redrive_dead_letters", "discard_dead_letters"):
        backend_sig = inspect.signature(getattr(PostgresBackend, method_name))
        view_sig = inspect.signature(getattr(PostgresMutationView, method_name))
        assert backend_sig == view_sig
        assert all(
            p.kind is not inspect.Parameter.VAR_KEYWORD for p in backend_sig.parameters.values()
        )
    with pytest.raises(TypeError, match="redrive_dead_letters"):
        await cast("Any", original).redrive_dead_letters(object(), unknown_option=True)


# ── Workflow actions ────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("path_template", "form_data", "needs_workflow_app"),
    [
        pytest.param(
            "/api/runs/{run_id}/cancel",
            {"reason": "operator stop"},
            False,
            id="cancel",
        ),
        pytest.param(
            "/api/runs/{run_id}/resolve",
            {"hold_id": "{hold_id}", "decision": '{"verdict": "ok"}'},
            True,
            id="resolve",
        ),
        pytest.param(
            "/api/runs/{run_id}/abandon",
            {"hold_id": "{hold_id}", "reason": "stale hold"},
            False,
            id="abandon",
        ),
        pytest.param(
            "/api/runs/{run_id}/deliver",
            {"node": "review", "payload": '{"verdict": "ok"}'},
            True,
            id="deliver",
        ),
    ],
)
async def test_workflow_actions_bound_pool_checkouts_when_saturated(
    path_template: str,
    form_data: dict[str, str],
    needs_workflow_app: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Workflow action routes pass ``BoundedPool`` into ``HitlClient`` and
    ``cancel_workflow_run`` so a saturated admin pool returns 503 with
    ``Retry-After`` and logs ``pool-acquire-timeout`` instead of hanging."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    exhausted = AlwaysExhaustedPool()
    wf_app = SimpleNamespace() if needs_workflow_app else None
    app = admin_app(exhausted, "taskq", workflow_app=wf_app)

    run_id = new_uuid()
    hold_id = new_uuid()
    csrf_token = "a" * 64
    path = path_template.format(run_id=run_id)
    payload = {
        "csrf_token": csrf_token,
        **{k: v.replace("{hold_id}", str(hold_id)) for k, v in form_data.items()},
    }

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", csrf_token)
            resp = await client.post(path, data=payload)

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert exhausted.timeouts == [0.25]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.25
        for e in logs
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    "path_template",
    [
        pytest.param("/api/runs/{run_id}/nodes/extract/retry", id="node-retry"),
        pytest.param("/api/runs/{run_id}/rerun", id="run-rerun"),
    ],
)
async def test_workflow_retry_and_rerun_bound_retry_workflow_node_after_preflight(
    path_template: str,
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``node_retry`` and ``run_rerun`` bound the ``retry_workflow_node``
    checkout after their initial run-lookup checkout succeeds."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    run_id = new_uuid()
    node_id = new_uuid()
    flow_meta = f'{{"flow_id": "{run_id}", "workflow": "demo"}}'

    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
        "(id, actor, queue, status, retry_kind, step_key, fairness_key, metadata, payload, attempt, max_attempts) "
        "VALUES ($1, 'wf', 'default', 'failed', 'transient', '__flow__', NULL, $2::jsonb, '{}'::jsonb, 1, 1), "
        "($3, 'demo.extract', 'default', 'failed', 'transient', 'extract', $4, $2::jsonb, '{}'::jsonb, 1, 1)",
        run_id,
        flow_meta,
        node_id,
        str(run_id),
    )

    # Checkout #1: preflight existence check / fetch_run_view; checkout #2: retry_workflow_node.
    flaky_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(flaky_pool, schema)
    path = path_template.format(run_id=run_id)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(path, data={"csrf_token": token, "reason": "retry failed"})

    assert resp.status_code == 503, resp.text
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert flaky_pool.timeouts == [0.3, 0.3]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.3
        for e in logs
    )


async def test_deliver_settled_terminal_intents_degrades_on_saturated_bounded_pool() -> None:
    """Post-commit best-effort terminal-hook delivery treats a ``BoundedPool``
    checkout timeout (503) as a logged degradation rather than surfacing a
    failure over an already-committed workflow cancel or retry."""
    from taskq.workflows._effects import deliver_settled_terminal_intents
    from taskq.workflows.engine import render_workflow_sql

    exhausted = AlwaysExhaustedPool()
    bounded = BoundedPool(
        cast("asyncpg.Pool", exhausted),
        acquire_timeout=0.25,
        role="admin",
    )
    wsql = render_workflow_sql("taskq")

    with structlog.testing.capture_logs() as logs:
        await deliver_settled_terminal_intents(bounded, wsql)

    assert exhausted.timeouts == [0.25]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.25
        for e in logs
    )
    assert any(e.get("event") == "wf-terminal-hook-delivery-failed" for e in logs)

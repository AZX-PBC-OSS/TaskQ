"""Integration tests for the client against the real PG backend.

Covers:
- ``JobsClient.enqueue`` against the PG backend with pg_notify actually firing.
- ``JobHandle.poll_result()`` through a client-built handle: the live
  pending → running transition, the typed terminal result, and the terminal
  failure outcomes ``wait()`` documents (``JobFailed``, ``ResultUnavailable``,
  terminal ``None``), each pinned against the ``InMemoryBackend`` twin so the
  two implementations cannot drift apart.
- The assembled ``TaskQ(dsn=..., pg_provider=..., reload_schedule=...,
  lifecycle_kwargs=...)`` credential lifecycle: a capped schedule derived from
  the granted lease, live pool rotation as the lease tightens and recovers, a
  malformed provider response that fails closed without disturbing the serving
  pool, and result polling across the rotation.
"""

import contextlib
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NamedTuple
from urllib.parse import unquote, urlsplit, urlunsplit
from uuid import UUID

import pytest
from pydantic import BaseModel, TypeAdapter

from taskq import TaskQ, actor
from taskq._ids import new_job_id, new_uuid
from taskq.auth import LEASE_RELOAD_FRACTION, PgCredential, ReloadSchedule, reload_schedule_of
from taskq.backend._protocol import Backend, EnqueueArgs, JobRow, JobStatus
from taskq.client import JobHandle, JobsClient, NotFinished
from taskq.connections import PoolLifecycleKwargs
from taskq.exceptions import JobFailed, QueueRetiringError, ResultUnavailable
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args, make_job_row
from taskq.testing.pg import create_worker, seed_actors

pytestmark = pytest.mark.integration

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=60)
_POLL_READ_TIMEOUT = 5.0


class _OrderResult(BaseModel):
    order_id: str


class _OrderPayload(BaseModel):
    value: int = 1


_ORDER_ADAPTER: TypeAdapter[_OrderResult] = TypeAdapter(_OrderResult)
_NONE_ADAPTER: TypeAdapter[None] = TypeAdapter(type(None))

_ORDER_RESULT: dict[str, object] = {"order_id": "ord_1"}


@actor(name="client_poll_lifecycle_order")
async def _order_actor(_payload: _OrderPayload) -> _OrderResult:
    return _OrderResult(order_id="ord_1")


class TestJobsClientIntegration:
    """Integration: JobsClient.enqueue against the PG backend."""

    async def test_enqueue_against_pg(self, clean_jobs_app: JobsApp) -> None:
        """Verify the same surface works end-to-end with pg_notify
        actually firing.
        """

        backend = clean_jobs_app.backend

        client = JobsClient(backend)
        _ra: TypeAdapter[None] = TypeAdapter(type(None))
        args = EnqueueArgs(
            id=new_job_id(),
            actor="test_actor",
            queue="default",
            payload={"value": 1},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=None,
        )

        job_row = await backend.enqueue(args)
        handle: JobHandle[None] = JobHandle(
            client=client, row=job_row, result_adapter=_ra, was_existing=False
        )
        assert isinstance(handle, JobHandle)
        assert handle.job_id == args.id

        # Verify row in PG
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.id == handle.job_id

    async def test_enqueue_durable_queue_overrides_persist_on_pg(
        self, clean_jobs_app: JobsApp
    ) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)

        pinned = await client.enqueue(_order_actor, _OrderPayload(), queue="gpu")
        first_placement = await client.enqueue(
            _order_actor, _OrderPayload(), queue="gpu", durable=False
        )
        omitted_default = await client.enqueue(_order_actor, _OrderPayload())
        omitted_durable_false = await client.enqueue(_order_actor, _OrderPayload(), durable=False)

        expected = [
            (pinned, "gpu", "gpu"),
            (first_placement, "gpu", None),
            (omitted_default, _order_actor.queue, None),
            (omitted_durable_false, _order_actor.queue, None),
        ]
        for handle, expected_queue, expected_override in expected:
            row = await backend.get(handle.job_id)
            assert row is not None
            assert (row.queue, row.queue_override) == (expected_queue, expected_override)

        await backend.set_queue_retiring("retiring", True)
        for durable in (True, False):
            with pytest.raises(QueueRetiringError):
                await client.enqueue(
                    _order_actor, _OrderPayload(), queue="retiring", durable=durable
                )


# ── Shared seeding for the poll-outcome pins ─────────────────────────

_TerminalScenario = Literal["succeeded", "succeeded_without_result", "cancelled"]
"""The terminal outcomes the pins drive a job to through the Backend writes a
worker uses, never by hand-writing a status column."""


async def _enqueue_job(backend: Backend) -> JobRow:
    # Due at _START rather than "one second before the wall clock": the twin's
    # fake clock stands at _START, so the job is due on both backends.
    return await backend.enqueue(make_enqueue_args(scheduled_at=_START))


async def _claim_one(backend: Backend, worker_id: UUID) -> JobRow:
    claimed = await backend.dispatch_batch(
        worker_id=worker_id,
        queues=["default"],
        limit=1,
        lock_lease=_LOCK_LEASE,
    )
    assert len(claimed) == 1, "the job this test enqueued was not claimable"
    return claimed[0]


async def _drive_to_terminal(
    backend: Backend, worker_id: UUID, terminal: _TerminalScenario
) -> JobRow:
    """Enqueue one job, claim it, and land *terminal* through the worker writes."""
    enqueued = await _enqueue_job(backend)
    claimed = await _claim_one(backend, worker_id)
    if terminal == "succeeded":
        landed = await backend.mark_succeeded(
            claimed.id,
            worker_id,
            _ORDER_RESULT,
            attempt=claimed.attempt,
            claim_epoch=claimed.claim_epoch,
        )
    elif terminal == "succeeded_without_result":
        landed = await backend.mark_succeeded(
            claimed.id, worker_id, attempt=claimed.attempt, claim_epoch=claimed.claim_epoch
        )
    else:
        landed = await backend.mark_cancelled(
            claimed.id, worker_id, attempt=claimed.attempt, claim_epoch=claimed.claim_epoch
        )
    assert landed is not None, f"the terminal write for {terminal!r} did not land"
    row = await backend.get(enqueued.id)
    assert row is not None
    expected_status: JobStatus = "cancelled" if terminal == "cancelled" else "succeeded"
    assert row.status == expected_status, f"the {terminal!r} scenario did not land"
    return row


async def _poll_outcome(handle: JobHandle[Any]) -> object:
    """One poll's public outcome: the value, or the failure's identity and
    reason, so two backends' answers compare like for like."""
    try:
        return await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT)
    except (JobFailed, ResultUnavailable) as exc:
        return (type(exc), exc.reason if isinstance(exc, ResultUnavailable) else None)


@pytest.fixture
def twin_backend() -> InMemoryBackend:
    """The in-memory twin the real backend's outcomes are pinned against."""
    backend = InMemoryBackend(clock=FakeClock(_START))
    backend.register_actor_config(actor="test_actor")
    return backend


# ── poll_result over the real backend ────────────────────────────────


class TestPollResultOverPostgres:
    """``poll_result()`` through client-built handles on the real backend."""

    async def test_poll_result_follows_a_live_job_to_its_typed_result_on_both_backends(
        self,
        clean_jobs_app: JobsApp,
        twin_backend: InMemoryBackend,
    ) -> None:
        """The pending → running → succeeded read sequence holds identically on
        the real backend and the twin, advancing ``handle.row`` each time.

        The real backend materialises a fresh row from SQL on every read, so
        this is where a status or result projection that only the twin gets
        right would show up.
        """
        pg = clean_jobs_app.backend
        pg_worker = new_uuid()
        twin_worker = new_uuid()

        pg_row = await _enqueue_job(pg)
        twin_row = await _enqueue_job(twin_backend)
        pg_handle = await JobsClient(pg).get(pg_row.id, result_adapter=_ORDER_ADAPTER)
        twin_handle = await JobsClient(twin_backend).get(twin_row.id, result_adapter=_ORDER_ADAPTER)
        assert pg_handle is not None and twin_handle is not None

        assert await pg_handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == NotFinished(
            status="pending"
        )
        assert await twin_handle.poll_result() == NotFinished(status="pending")

        pg_claim = await _claim_one(pg, pg_worker)
        twin_claim = await _claim_one(twin_backend, twin_worker)

        assert await pg_handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == NotFinished(
            status="running"
        )
        assert await twin_handle.poll_result() == NotFinished(status="running")
        assert pg_handle.row.status == twin_handle.row.status == "running"

        for backend, claim, worker_id in (
            (pg, pg_claim, pg_worker),
            (twin_backend, twin_claim, twin_worker),
        ):
            assert await backend.mark_succeeded(
                claim.id,
                worker_id,
                _ORDER_RESULT,
                attempt=claim.attempt,
                claim_epoch=claim.claim_epoch,
            )

        expected = _OrderResult(order_id="ord_1")
        assert await pg_handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == expected
        assert await twin_handle.poll_result() == expected
        assert pg_handle.row.status == "succeeded"
        assert pg_handle.row.archived is False

    @pytest.mark.parametrize(
        ("terminal", "outcome_adapter", "expected"),
        [
            pytest.param(
                "succeeded", _ORDER_ADAPTER, _OrderResult(order_id="ord_1"), id="typed-result"
            ),
            pytest.param("succeeded_without_result", _NONE_ADAPTER, None, id="none-result"),
            pytest.param(
                "succeeded_without_result",
                _ORDER_ADAPTER,
                (ResultUnavailable, "not_stored"),
                id="missing-result",
            ),
            pytest.param("cancelled", _NONE_ADAPTER, (JobFailed, None), id="cancelled"),
        ],
    )
    async def test_poll_result_reports_the_same_terminal_outcome_as_the_in_memory_twin(
        self,
        clean_jobs_app: JobsApp,
        twin_backend: InMemoryBackend,
        terminal: _TerminalScenario,
        outcome_adapter: TypeAdapter[Any],
        expected: object,
    ) -> None:
        """Every terminal outcome ``wait()`` documents answers identically from
        the real backend's materialised row and the twin's stored row.

        A failure carries the terminal row and keeps ``wait()``'s
        ``ResultUnavailable.reason``; a ``JobHandle[None]`` success returns
        ``None`` rather than a plausible empty value.
        """
        pg = clean_jobs_app.backend
        pg_row = await _drive_to_terminal(pg, new_uuid(), terminal)
        twin_row = await _drive_to_terminal(twin_backend, new_uuid(), terminal)

        pg_handle = await JobsClient(pg).get(pg_row.id, result_adapter=outcome_adapter)
        twin_handle = await JobsClient(twin_backend).get(
            twin_row.id, result_adapter=outcome_adapter
        )
        assert pg_handle is not None and twin_handle is not None

        pg_outcome = await _poll_outcome(pg_handle)
        twin_outcome = await _poll_outcome(twin_handle)

        assert pg_outcome == expected, "the real backend's poll outcome is wrong"
        assert twin_outcome == pg_outcome, "the in-memory twin drifted from the real backend"

    async def test_poll_result_raises_key_error_for_an_id_in_neither_tier(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """A missing id raises ``KeyError(job_id)`` and keeps the last observed
        row: the handle reports what it saw, not a fabricated empty state."""
        missing = new_job_id()
        seed = make_job_row(status="running", job_id=missing)
        handle: JobHandle[None] = JobHandle(
            client=JobsClient(clean_jobs_app.backend),
            row=seed,
            result_adapter=_NONE_ADAPTER,
            was_existing=False,
        )

        with pytest.raises(KeyError, match=str(missing)):
            await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT)

        assert handle.row is seed


# ── The assembled TaskQ credential lifecycle ─────────────────────────


_TRUST_AUTH_FALLBACK_PASSWORD = "unused-under-trust-auth"
"""Used only when the module DSN carries no password (a trust-auth dev
cluster). The shared test container and CI require the supplied password."""

_CONFIGURED_INTERVAL = 3600.0
_LEASED_INTERVAL = 900.0
_TIGHTENED_LEASE = 300.0
_RECOVERED_LEASE = 7200.0


class _RotatingLeaseProvider:
    """A real credential provider whose granted lease and password the test controls.

    ``username``/``password`` are the credentials the next pool build
    authenticates with; ``lease_duration`` is what the issuer grants it.
    """

    def __init__(self, *, username: str, password: str, lease_duration: float) -> None:
        self.username = username
        self.password = password
        self.lease_duration = lease_duration
        self.calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(
            password=self.password,
            username=self.username,
            lease_duration=self.lease_duration,
        )


def _credential_dsn(dsn: str) -> tuple[str, str, str]:
    """Split *dsn* into the credentials a provider will issue and the
    credential-free DSN the client dials.

    The client DSN keeps no userinfo, so a connection can only succeed if the
    provider's credential reached asyncpg. ``sslmode=disable`` is explicit
    because the factory injects ``sslmode=require`` when the DSN is silent and
    the test container serves no TLS. The DSN must name a user: the scenario
    needs a pinned username+password pair for the lease to cap the cadence.
    """
    parts = urlsplit(dsn)
    username = unquote(parts.username or "")
    if not username:
        # Never echo the DSN: it carries the password this helper splits off.
        raise AssertionError("the module DSN must name a user for the pinned-lease scenario")
    password = unquote(parts.password or "")
    host = parts.hostname or ""
    netloc = f"{host}:{parts.port}" if parts.port is not None else host
    query = parts.query
    if "sslmode=" not in query:
        query = f"{query}&sslmode=disable" if query else "sslmode=disable"
    return (
        username,
        password or _TRUST_AUTH_FALLBACK_PASSWORD,
        urlunsplit(parts._replace(netloc=netloc, query=query)),
    )


class _RotatingClient(NamedTuple):
    """The assembled client, the issuer the test drives, and the issuer's ledger."""

    tq: TaskQ
    provider: _RotatingLeaseProvider
    schedule: ReloadSchedule
    lifecycle_draws: list[int]


@contextlib.asynccontextmanager
async def _opened_rotating_client(
    pg_schema: ModulePgSchema,
) -> AsyncGenerator[_RotatingClient]:
    """A ``TaskQ(pg_provider=...)`` client opened on a real provider-issued lease.

    The client is assembled the way a rotating-credential deployment assembles
    it - a credential-free DSN plus the provider - so a connection can only
    succeed through the provider's credential. A context manager rather than a
    fixture: the client (and the rotation task it owns) must be closed inside
    the test body, or the suite's task-leak guard reports it. Closing asserts
    the owned pool was released.
    """
    username, password, dsn = _credential_dsn(pg_schema.pg_dsn)
    provider = _RotatingLeaseProvider(
        username=username, password=password, lease_duration=_LEASED_INTERVAL
    )
    schedule = ReloadSchedule(configured=_CONFIGURED_INTERVAL, cap_by_lease=True)
    lifecycle_draws: list[int] = []

    def lifecycle() -> PoolLifecycleKwargs:
        lifecycle_draws.append(len(lifecycle_draws))
        return PoolLifecycleKwargs(
            max_inactive_connection_lifetime=120.0,
            max_queries=5000,
            timeout=10.0,
        )

    tq = TaskQ(
        dsn=dsn,
        pg_provider=provider,
        schema=pg_schema.schema_name,
        reload_schedule=schedule,
        lifecycle_kwargs=lifecycle,
        min_pool_size=1,
        max_pool_size=2,
    )
    await tq.open()
    try:
        yield _RotatingClient(
            tq=tq, provider=provider, schedule=schedule, lifecycle_draws=lifecycle_draws
        )
    finally:
        serving_pool = tq.pg_pool
        await tq.close()
        assert serving_pool.is_closing(), "close() must release the currently serving pool"


async def _finish_the_pending_job(jobs_app: JobsApp, schema_name: str) -> None:
    """Complete the pending job this module enqueued, through the worker writes.

    Seeds the actor registration a worker deployment writes (dispatch's
    per-actor admission window has no capacity for an unknown actor) and a
    worker row, then lands the terminal write.
    """
    worker_id = new_uuid()
    async with jobs_app.deps.worker_pool.acquire() as conn:
        await seed_actors(conn, schema_name, actors=["client_poll_lifecycle_order"])
        await create_worker(conn, schema_name, worker_id)
    claimed = await _claim_one(jobs_app.backend, worker_id)
    assert await jobs_app.backend.mark_succeeded(
        claimed.id,
        worker_id,
        _ORDER_RESULT,
        attempt=claimed.attempt,
        claim_epoch=claimed.claim_epoch,
    )


class TestTaskQCredentialLifecycleOverPostgres:
    """The assembled ``TaskQ(pg_provider=...)`` client against real PostgreSQL."""

    async def test_a_capped_lease_tightens_and_relaxes_the_live_pool_while_polling_continues(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A granted lease caps the configured cadence, a shorter grant tightens
        it and replaces the live pool, and a recovered grant relaxes it back to
        the ceiling - while one handle keeps polling to the terminal result.
        """
        async with _opened_rotating_client(module_pg_schema) as client:
            tq, provider, schedule = client.tq, client.provider, client.schedule

            # The granted lease caps the configured cadence on the exact schedule
            # instance the caller passed: one instance serves the factory's lease
            # ledger and the client's timer.
            assert schedule.interval == pytest.approx(_LEASED_INTERVAL * LEASE_RELOAD_FRACTION)
            assert schedule.derived is True
            assert reload_schedule_of(tq._pool_factory) is schedule  # pyright: ignore[reportPrivateUsage]  # Why: the factory's declared schedule is the seam taskq.auth.reload_schedule_of reads by design.
            assert client.lifecycle_draws == [0]

            handle = await tq.enqueue(_order_actor, _OrderPayload(value=1))
            assert await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == NotFinished(
                status="pending"
            )

            # A shorter grant pulls the cadence down and the live pool is
            # replaced; the same handle keeps reading through the new pool.
            pool_before = tq.pg_pool
            provider.lease_duration = _TIGHTENED_LEASE
            await tq.reload_credentials()
            assert schedule.interval == pytest.approx(_TIGHTENED_LEASE * LEASE_RELOAD_FRACTION)
            assert schedule.derived is True
            assert tq.pg_pool is not pool_before
            assert pool_before.is_closing()
            assert await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == NotFinished(
                status="pending"
            )

            # A longer grant relaxes the cadence back up to the configured
            # ceiling, which is no longer lease-derived.
            provider.lease_duration = _RECOVERED_LEASE
            await tq.reload_credentials()
            assert schedule.interval == pytest.approx(_CONFIGURED_INTERVAL)
            assert schedule.derived is False

            # The job finishes while the client serves the replacement pool: the
            # terminal result is extracted through the same handle.
            await _finish_the_pending_job(clean_jobs_app, module_pg_schema.schema_name)
            assert await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == _OrderResult(
                order_id="ord_1"
            )
            assert handle.row.status == "succeeded"

            # One lifecycle draw per pool build; the pinned pair is reused by the
            # pool's physical connections, so one provider fetch per build.
            assert client.lifecycle_draws == [0, 1, 2]
            assert provider.calls == 3

    async def test_a_refused_reload_fails_closed_and_keeps_the_serving_pool(
        self,
        clean_jobs_app: JobsApp,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A malformed provider response is rejected with the fixed, secret-safe
        message before any connection, and the serving pool and its cadence are
        untouched: the client keeps enqueuing and polling on that pool.
        """
        async with _opened_rotating_client(module_pg_schema) as client:
            tq, provider, schedule = client.tq, client.provider, client.schedule
            serving_pool = tq.pg_pool
            interval_before = schedule.interval

            provider.password = ""
            with pytest.raises(ValueError) as excinfo:
                await tq.reload_credentials()

            assert str(excinfo.value) == "PgCredential.password must be a non-empty string"
            assert tq.pg_pool is serving_pool
            assert not serving_pool.is_closing()
            assert schedule.interval == pytest.approx(interval_before)
            assert schedule.pins_pair is True

            # The preserved pool still serves the client, so the refusal did not
            # cost it a rebuild or a working pool.
            handle = await tq.enqueue(_order_actor, _OrderPayload(value=1))
            assert await handle.poll_result(read_timeout=_POLL_READ_TIMEOUT) == NotFinished(
                status="pending"
            )
            assert provider.calls == 2, "one fetch for the open, one for the refused reload"

"""PG-restart chaos e2e - stop Postgres mid-job; the worker isolates, a replacement reclaims.

Scenario: a worker running ``long_running_job`` loses its Postgres
container mid-run. After TASKQ_MAX_HEARTBEAT_FAILURES consecutive
heartbeat failures the worker isolates (``isolate_self``) and its
container exits. When Postgres comes back, a replacement worker's
leader sweep reclaims the expired lock and re-dispatches the job, which
then completes exactly once overall.

This module runs its own function-scoped PostgresContainer
(``chaos_pg``): the shared session PG (``e2e_pg``) must never be
stopped, so the outage is confined to infrastructure this module owns.

The autouse ``clean_e2e_state`` fixture needs no module-local override:
the test requests none of ``e2e_client`` / ``e2e_pg_pool`` /
``e2e_schema`` / ``e2e_worker``, so the conftest guard early-yields
without touching shared module state.

Why the design is deterministic: the test waits for the isolated
worker's container to reach ``exited`` before restarting Postgres, so
the old worker can never heartbeat or sweep again - there is no
sweep-vs-heartbeat reclaim race. The outage lasts only a few seconds
(local timeline: PG stop -> accepting connections ~3 s), so the job's
12 s lock lease is still live when PG returns; it expires ~12 s after
the last good renewal, well before the replacement can act. The
replacement cannot reclaim until it wins leadership after the isolated
worker's 40 s leader lease lapses (~50 s after enqueue in the measured
timeline), and until then no consumer can observe the expired lock.
During the outage the test-side pool and TaskQ client are equally
blind, so outage-phase assertions are limited to Docker container
state.

Lease margin (why 12 s, wider than the fleet's 8 s): the lease IS the
loop-stall budget for the in-flight 30 s actor. Every 0.5 s heartbeat
tick re-records ``lock_expires_at = now + lease`` for running jobs, and
the leader sweep (2 s interval) reclaims any running job whose lock has
expired - so a transient worker-loop stall longer than the lease
(under full-tier Docker load) reclaims the LIVE attempt mid-run and
adds a spurious ``started`` effect, failing the strict == 2 assertion.
That is exactly the failure signature of full-tier runs that pass in
isolation, with the pre-widening 3 s lease leaving zero margin. 12 s
gives a loaded-but-healthy loop 4.0x that
zero-margin budget (the fleet's 8 s conveys the same protection at
2.7x - see the conftest's worker_env comment) while changing nothing
the test measures: the lease still expires well before the
replacement's first sweep (which waits on the 40 s leader lease
lapse), so the replacement reclaims attempt 1 exactly as before, and
the settings invariants hold (the 2.0 s command timeout and 0.5 s
interval put the cascade floor at
``max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0``; cancellation 1.0 + cleanup
1.0 grace stays far below 12 s).

Heartbeat command budget: the worker env pins the state-asserting
production budget (2.0 s, from ``tests/_heartbeat_budget.py``) so a
loaded CI runner or a just-restarted disk-backed PG cannot time out a
slow tick and self-isolate a healthy replacement before it reclaims.
The budget bounds a tick's SQL statements, not its pool acquire or
connect: during a real outage connection errors fail immediately at the
0.5 s cadence, so isolation still lands at ~2 s.

Timing budget (worst case):
  ~2 s (4 heartbeat failures at the 0.5 s e2e interval; isolate fires on
      failures > TASKQ_MAX_HEARTBEAT_FAILURES=3)
  + ~5 s (isolate_self's bounded PG reconnect attempt fails)
  + the sibling-drain tail: isolate_self sets shutdown_event, every loop
      observes it and returns, the in-flight actor's terminal write to the
      dead PG fails fast, and the bounded teardown closes (~5 s each) run
      last. not bounded by TASKQ_TERMINATION_GRACE_PERIOD: that setting is
      validated in settings.py but no runtime path enforces it, so the
      drain is only as prompt as the slowest loop.
  ~= 20 s to container exit in practice (120 s poll budget).
After PG returns, each phase waits on its own observable completion event
with a budget derived from the settings that bound it (see the per-phase
budget derivation above the constants): replacement boot -> fresh
heartbeat (running_worker's 30 s readiness gate), reclaim + re-dispatch
-> the second 'started' effect (_RECLAIM_TIMEOUT), terminal write ->
handle.wait (_TERMINAL_TIMEOUT). A phase that overruns its budget fails
NAMING the phase, never as an anonymous wall-clock expiry.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.testing._shared_containers import (
    creator_labels,
    persistent_test_volume,
    skip_test_without_docker,
)
from tests._heartbeat_budget import STATE_HEARTBEAT_SETTINGS_OVERRIDES
from tests.conftest import free_host_port

from ._assertions import (
    fetch_effects,
    fetch_job_rows,
    poll_until,
    wait_for_effects,
    wait_terminal_with_diagnostics,
)
from .actors import LongRunningPayload, long_running_job
from .conftest import (
    _E2E_EFFECTS_DDL,
    _PG_DB,
    _PG_IMAGE,
    _PG_PASSWORD,
    _PG_USER,
    _SCHEMA_NAME_RE,
    E2EDragonfly,
    E2EWorker,
    _container_logs,
    _flushdb,
    _next_redis_db,
    _probe_pg,
    build_e2e_worker_env,
    running_worker,
)

if TYPE_CHECKING:
    import asyncpg
    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.core.network import Network

    from taskq import TaskQ

    from ._types import BuiltImage

pytestmark = [pytest.mark.e2e, pytest.mark.timeout(900)]

# The old single budget (handle.wait(timeout=180) across the whole
# recovery) was a wall-clock guess about an unbounded environment: a CI
# Docker-starvation run expired it with the row non-terminal the whole
# time, and nothing could attribute the 180 s to a phase. The worst
# case is bounded and narrow: leadership handover (up to ~72 s) +
# reclaim + re-dispatch (~13 s) + the actor's 30 s sleep puts the
# starved worst case at ~180 s - the old wall guessed exactly the bound
# it sat on, and the red tail (1/5 contended repeats locally and a CI
# Docker-starvation run) is what crossing it looks like. The wait is now
# split into one poll per observable recovery event, each with its own
# budget derived from the settings that bound that phase (so the test
# cannot flake on green code) and a failure that names the phase (so a
# red codebase cannot hide):
#
# * _RECLAIM_TIMEOUT covers replacement-ready -> claim observed (the
#   second 'started' effect; the actor only executes after a claim):
#   the leadership handover (the isolated worker held the leader lease;
#   the replacement cannot win it until it lapses - leader.py's failover
#   SLA: worker killed <= leader_lease + heartbeat_interval + one round
#   trip, and the won-but-unassumable state adds one failing connection
#   cycle bounded by reload_factory_timeout before the hand-back):
#   TASKQ_LEADER_LEASE = 40 s + heartbeat_interval 0.5 s + one
#   reload_factory_timeout cycle 30 s + one election retry 0.5 s
#   ~= 72 s from the dead leader's last good renewal (which precedes
#   the outage; measured idle, the claim lands at leader_lease + sweep
#   + backoff ~= 47 s after enqueue, matching to the second)
#   + one leader-sweep tick (TASKQ_SWEEP_INTERVAL = 2 s, the env below)
#   + the reclaim hand-back delay (deterministic per-(job, attempt) draw
#   on the actor's RetryPolicy - base 5 s, exponential, attempt 1,
#   jitter 0.2 -> [4, 6] s; the 1 s MIN_DEFERRAL_INTERVAL floor is far
#   below the draw) + the claim wake (NOTIFY is on by default, so
#   near-instant; the notify_poll_interval fallback is 5 s)
#   ~= 85 s worst case. 120 s is ~1.4x that; the lease lapse is
#   wall-clock (not CPU-bound), so starvation does not stretch it.
# * _TERMINAL_TIMEOUT covers claim observed -> terminal write: the
#   actor's own bounded work (asyncio.sleep(30) in long_running_job)
#   + the terminal write + the wait poll interval (0.5 s) ~= 31 s worst
#   case; 60 s is ~2x that.
_RECLAIM_TIMEOUT = 120.0
_TERMINAL_TIMEOUT = 60.0

# Worker exit poll after PG loss: ~22 s worst case, generously padded for
# Docker starvation on constrained hosts.
# Isolate at ~2s (4 failed 0.5s heartbeat ticks) sets shutdown_event; the
# in-flight actor is cancelled, its terminal write to the dead PG fails
# fast, every sibling loop observes shutdown_event and returns, and the
# bounded teardown closes (~5s each) run last. No runtime deadline bounds
# that drain today (TASKQ_TERMINATION_GRACE_PERIOD is validation-only), so
# the budget is empirical: 45s shaved the teardown tail too closely.
_WORKER_EXIT_TIMEOUT = 120.0

# PG restart + readiness probe: the host port is pinned explicitly and the
# network alias is preserved by Docker, so both DSNs stay valid across the
# restart (see chaos_pg); 60 s covers slow restarts.
_PG_RESTART_PROBE_TIMEOUT = 60.0


class _PhaseClock:
    """Recovery-choreography timestamp log: one mark per observable phase
    event, in elapsed seconds from the test's start.

    The flake family this module guards against expired a monolithic budget
    with every poll succeeding, so knowing THAT it timed out said nothing
    about WHICH phase ate the wall clock. Every state transition the test
    waits on is marked here and the report is printed on completion (pytest
    shows captured stdout on failure, and ``-rP`` shows it on pass), so any
    future budget expiry - per-phase or module-level - carries its own
    attribution: container restart -> worker exit observed -> PG accepting
    -> replacement ready -> first claim observed -> terminal write.
    """

    def __init__(self) -> None:
        self._start = time.monotonic()
        self._marks: list[tuple[str, float]] = []

    def mark(self, name: str) -> None:
        """Record *name* as observed now."""
        self._marks.append((name, time.monotonic() - self._start))

    def report(self) -> str:
        """One line per mark: the phase name and its elapsed time."""
        return "\n".join(f"  {name}: +{elapsed:.2f}s" for name, elapsed in self._marks)


class ChaosPg(NamedTuple):
    """Chaos PG endpoints and container: host-mapped (test process) and
    in-network (workers) DSNs, plus the container for stop/start control."""

    container: PostgresContainer
    host_dsn: str
    network_dsn: str


class ChaosSchema(NamedTuple):
    """Chaos isolation unit: PG schema on the chaos PG + Dragonfly logical DB."""

    schema_name: str
    host_dsn: str
    redis_db: int


# -- Module-local fixtures ---------------------------------------------------


@pytest.fixture
def chaos_pg(e2e_network: Network) -> Iterator[ChaosPg]:
    """Function-scoped chaos PG container on the shared e2e network.

    Own PostgresContainer so the test can stop/start it without touching
    the shared session ``e2e_pg`` container. The network alias is unique
    per test and Docker preserves the container's network config across
    stop/start, so the in-network DSN survives the outage untouched.

    The HOST port is pinned explicitly with ``with_bind_ports``. Docker
    does not preserve a *Docker-assigned* ephemeral host port across
    stop/start - it allocates a fresh one on start (observed: 34252 →
    34253) - which would silently invalidate ``host_dsn`` mid-test and
    strand the test-side pool, TaskQ client, and schema teardown on a
    port nothing listens on. An explicitly published port is part of the
    container's declared config and is restored verbatim on start.
    Skips with a reason (never errors) when the Docker daemon is
    unreachable.
    """
    skip_test_without_docker()
    from testcontainers.community.postgres import PostgresContainer

    alias = f"pg-restart-{new_uuid().hex[:8]}"
    container = PostgresContainer(
        image=_PG_IMAGE,
        username=_PG_USER,
        password=_PG_PASSWORD,
        dbname=_PG_DB,
        # Same headroom rationale as the conftest's e2e_pg: worker pools
        # plus test-side asyncpg pools would otherwise approach PG's
        # default of 100 connections.
        command="-c max_connections=1000",
    )
    container.with_kwargs(
        labels=creator_labels()
    )  # Ownership labels: sweepable under disabled Ryuk (see e2e_network's sweep).
    container.with_network(e2e_network).with_network_aliases(alias)
    container.with_bind_ports(5432, free_host_port())
    # A labelled named volume rather than tmpfs: the test stops and starts this
    # container mid-run and asserts the migrated schema and job rows survived.
    with persistent_test_volume(container, purpose="pg-restart"), container:
        host_dsn = container.get_connection_url().replace("postgresql+psycopg2://", "postgresql://")
        yield ChaosPg(
            container=container,
            host_dsn=host_dsn,
            network_dsn=f"postgresql://{_PG_USER}:{_PG_PASSWORD}@{alias}:5432/{_PG_DB}",
        )


@pytest_asyncio.fixture
async def chaos_schema(
    chaos_pg: ChaosPg,
    e2e_dragonfly: E2EDragonfly,
) -> AsyncIterator[ChaosSchema]:
    """Function-scoped PG schema + Dragonfly logical DB on the chaos PG.

    Mirrors the conftest's e2e_schema setup: DROP SCHEMA IF EXISTS ...
    CASCADE before migrating (crash-safe), TaskQ migrations applied, the
    e2e_effects scratch table created, and the allocated Dragonfly DB
    flushed. Teardown drops the schema CASCADE; it assumes the test
    restarted PG (a test that fails mid-outage reports a teardown
    connect error on top of the primary failure).
    """
    import asyncpg

    from taskq.migrate import apply_pending_locked

    schema = f"tpr_{new_uuid().hex[:10]}"
    if not _SCHEMA_NAME_RE.fullmatch(schema):
        msg = f"derived chaos schema name {schema!r} is not a valid PG identifier"
        raise RuntimeError(msg)

    # Belt-and-braces readiness probe on top of the testcontainers wait
    # strategy (mirrors the conftest's e2e_pg probe).
    await _probe_pg(chaos_pg.host_dsn)

    conn = await asyncpg.connect(chaos_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()

    await apply_pending_locked(chaos_pg.host_dsn, schema=schema)

    conn = await asyncpg.connect(chaos_pg.host_dsn)
    try:
        await conn.execute(_E2E_EFFECTS_DDL.format(schema=schema))
    finally:
        await conn.close()

    redis_db = _next_redis_db()
    await asyncio.to_thread(_flushdb, f"{e2e_dragonfly.host_url}/{redis_db}")

    yield ChaosSchema(schema_name=schema, host_dsn=chaos_pg.host_dsn, redis_db=redis_db)

    conn = await asyncpg.connect(chaos_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def chaos_pool(chaos_schema: ChaosSchema) -> AsyncIterator[asyncpg.Pool]:
    """Function-scoped asyncpg pool on the chaos host DSN (mirrors
    e2e_pg_pool). All direct-SQL assertions go through this pool.

    Connections cached before the outage are marked closed when Docker
    tears down the proxied connection at container stop, so post-restart
    acquires transparently open fresh connections.
    """
    import asyncpg

    pool = await asyncpg.create_pool(
        chaos_schema.host_dsn,
        min_size=1,
        max_size=4,
    )
    assert pool is not None  # asyncpg returns None only for record_class paths
    try:
        yield pool
    finally:
        await pool.close()


def _worker_env(
    chaos_pg: ChaosPg,
    dragonfly: E2EDragonfly,
    chaos_schema: ChaosSchema,
) -> dict[str, str]:
    """Standard e2e worker env pointed at the chaos PG, schema, and Dragonfly
    logical DB, with the state-asserting heartbeat budget and a lease wide
    enough for this test's PG-restart timeline.

    TASKQ_MAX_HEARTBEAT_FAILURES is not elevated: the default of 3 with
    the 0.5 s heartbeat interval drives isolate_self within a few seconds
    of PG loss (connection failures fail immediately, outside the 2.0 s
    command budget).

    The 12.0 s lock lease is the settings cascade floor for the 2.0 s
    heartbeat command timeout at the 0.5 s interval:
    ``max(0.5, 2.0) + 4 * (0.5 + 2.0) = 12.0``. It is deliberately wider
    than the fleet's 8.0: this test's purpose is PG-restart isolation and
    replacement recovery, not lease tightness. long_running_job stays in
    flight for 30 s, and the lease is renewed only on each heartbeat tick,
    so the lease doubles as the loop-stall budget - at 3.0 s any transient
    stall (full-tier Docker load) reclaimed the live attempt mid-run and
    produced a third ``started`` effect. 12 s gives a loaded-but-healthy
    loop 4.0x that zero-margin budget while still expiring well before the
    replacement can sweep (it must first win leadership after the 40 s
    leader lease lapses), so the replacement reclaims attempt 1 exactly as
    before. See the module docstring's lease-margin arithmetic.
    """
    return build_e2e_worker_env(
        pg_dsn=chaos_pg.network_dsn,
        redis_url=f"{dragonfly.network_url}/{chaos_schema.redis_db}",
        schema_name=chaos_schema.schema_name,
        **STATE_HEARTBEAT_SETTINGS_OVERRIDES,
    )


@pytest_asyncio.fixture
async def chaos_worker(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_worker_image: BuiltImage,
    e2e_dragonfly: E2EDragonfly,
    chaos_pg: ChaosPg,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
) -> AsyncIterator[E2EWorker]:
    """Worker container bound to the chaos PG/schema (mirrors e2e_worker).

    Heartbeat failure knobs keep their defaults: with the 0.5 s e2e
    heartbeat interval and TASKQ_MAX_HEARTBEAT_FAILURES=3, PG loss drives
    isolate_self in ~2 s.
    """
    async with running_worker(
        request,
        network=e2e_network,
        schema=chaos_schema,
        pg_pool=chaos_pool,
        image=e2e_worker_image,
        alias=f"worker-pgr-{chaos_schema.schema_name}",
        env=_worker_env(chaos_pg, e2e_dragonfly, chaos_schema),
        label="chaos e2e worker",
    ) as worker:
        yield worker


@pytest_asyncio.fixture
async def chaos_client(chaos_schema: ChaosSchema) -> AsyncIterator[TaskQ]:
    """Function-scoped open ``TaskQ`` client on the chaos host DSN + schema
    (mirrors e2e_client)."""
    from taskq import TaskQ

    async with TaskQ(dsn=chaos_schema.host_dsn, schema=chaos_schema.schema_name) as client:
        yield client


# -- Test --------------------------------------------------------------------


async def _guarded_failure_context(
    failure_context: Callable[[], Awaitable[str]],
) -> str:
    """Await a diagnostics dump, reporting its own failure as report text."""
    try:
        return await failure_context()
    except Exception as exc:  # Why: diagnostics must not replace the primary fault.
        return f"<failure context unavailable: {exc!r}>"


async def _check_replacement_claim(
    worker: E2EWorker,
    *,
    started_count: Callable[[], Awaitable[int]],
    failure_context: Callable[[], Awaitable[str]],
) -> bool:
    """Return whether the replacement claimed, or fail fast if it exited."""
    wrapped = worker.container.get_wrapped_container()
    await asyncio.to_thread(wrapped.reload)
    if str(wrapped.status) == "exited":
        context = await _guarded_failure_context(failure_context)
        msg = (
            "RECLAIM phase: the replacement worker exited before "
            "claiming the re-pended job (self-isolation or crash)\n"
            f"{context}"
        )
        raise RuntimeError(msg)
    return await started_count() >= 2


async def _poll_replacement_claim(
    worker: E2EWorker,
    *,
    started_count: Callable[[], Awaitable[int]],
    failure_context: Callable[[], Awaitable[str]],
    timeout: float,  # noqa: ASYNC109  # Why: forwarded to poll_until as a polling deadline, not an asyncio timeout wrapper.
) -> None:
    """Drive the fail-fast replacement check through the bounded RECLAIM poll."""

    async def _claim() -> bool:
        return await _check_replacement_claim(
            worker,
            started_count=started_count,
            failure_context=failure_context,
        )

    await poll_until(
        _claim,
        timeout=timeout,
        description="replacement worker to claim the re-pended job",
    )


async def test_pg_restart_isolates_worker_and_recovers_on_replacement(
    request: pytest.FixtureRequest,
    chaos_client: TaskQ,
    chaos_worker: E2EWorker,
    chaos_pg: ChaosPg,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
    e2e_network: Network,
    e2e_worker_image: BuiltImage,
    e2e_dragonfly: E2EDragonfly,
    run_id: str,
) -> None:
    """Stop PG mid-job: the worker isolates and exits; a replacement completes it.

    (a) After the ``started`` effect lands, the test stops the chaos PG
    container. The worker's heartbeat fails through
    TASKQ_MAX_HEARTBEAT_FAILURES, isolate_self runs (its own bounded
    reconnect fails because PG is down), and the container exits after
    its shutdown drain. The only outage-phase assertion is the Docker
    container state: every PG reader on the test side is blind.

    (b) With PG restarted, a replacement worker (identical env) starts.
    Once the isolated worker's leader lease lapses (TASKQ_LEADER_LEASE),
    the replacement wins leadership: its leader sweep records attempt 1
    as crashed and re-pends the job with the deterministic reclaim
    backoff, then dispatches and completes it.

    (c) Two ``started`` effects prove the job ran once per attempt
    (isolated worker, then replacement); one ``finished`` effect proves
    exactly-once completion overall.
    """
    schema = chaos_schema.schema_name
    clock = _PhaseClock()

    # -- Enqueue and wait for the job to start ------------------------------
    handle = await chaos_client.enqueue(
        long_running_job,
        LongRunningPayload(run_id=run_id),
    )

    await wait_for_effects(
        chaos_pool,
        schema,
        run_id,
        kind="started",
        min_count=1,
        timeout=30.0,
    )
    clock.mark("attempt-1 started observed")

    # -- Stop PG: the worker loses its heartbeat ----------------------------
    wrapped_pg = chaos_pg.container.get_wrapped_container()
    await asyncio.to_thread(wrapped_pg.stop, timeout=2)
    clock.mark("chaos PG stopped")

    # -- Wait for the worker to isolate and exit ----------------------------
    # 4 heartbeat failures at the 0.5 s interval (~2 s) trigger
    # isolate_self; its bounded reconnect (5 s) fails against the dead PG,
    # and the worker shuts down through its sibling-loop drain. PG is
    # down, so this is a Docker-only assertion: no test-side SQL here.
    wrapped_worker = chaos_worker.container.get_wrapped_container()

    async def _worker_exited() -> bool:
        await asyncio.to_thread(wrapped_worker.reload)
        return str(wrapped_worker.status) == "exited"

    try:
        await poll_until(
            _worker_exited,
            timeout=_WORKER_EXIT_TIMEOUT,
            description="chaos worker container to exit after PG-loss isolation",
        )
    except TimeoutError:
        # The timeout message alone cannot show WHERE the shutdown chain
        # stalled (heartbeat isolate, phase machine, scope close, bounded
        # pool teardown) - attach the worker's own tail so the failure is
        # diagnosable without a manual container reproduction.
        msg = (
            f"chaos worker did not exit within {_WORKER_EXIT_TIMEOUT}s\n"
            f"phase log so far:\n{clock.report()}\n"
            f"{_container_logs(chaos_worker.container)}"
        )
        raise RuntimeError(msg) from None
    clock.mark("isolated worker container exited")

    # -- Restart PG and probe until it accepts connections ------------------
    await asyncio.to_thread(wrapped_pg.start)

    async def _pg_accepts_connections() -> bool:
        import asyncpg

        try:
            conn = await asyncpg.connect(chaos_pg.host_dsn)
        except (OSError, asyncpg.PostgresError):
            return False
        try:
            await conn.fetchval("SELECT 1")
        finally:
            await conn.close()
        return True

    await poll_until(
        _pg_accepts_connections,
        timeout=_PG_RESTART_PROBE_TIMEOUT,
        description="chaos PG to accept connections after restart",
    )
    clock.mark("chaos PG accepting connections")

    # -- Start the replacement worker ---------------------------------------
    # Identical env to the first worker. The readiness gate snapshots the
    # workers beating before the replacement starts; the first worker's
    # last heartbeat predates the outage, so only the replacement can
    # satisfy the gate.
    async with running_worker(
        request,
        network=e2e_network,
        schema=chaos_schema,
        pg_pool=chaos_pool,
        image=e2e_worker_image,
        alias=f"worker-pgr2-{schema}",
        env=_worker_env(chaos_pg, e2e_dragonfly, chaos_schema),
        label="replacement chaos e2e worker",
    ) as replacement_worker:
        clock.mark("replacement worker ready (fresh heartbeat in DB)")

        # The failure-context dump for both phase waits below: what the
        # poll loops last observed plus both workers' own logs, so a budget
        # expiry is attributable (reclaim never happened / attempt starved
        # mid-run / replacement re-isolated) without a manual reproduction.
        # Guarded by the wait helpers: a diagnostics failure is report
        # content, never a replacement for the timeout.
        async def _replacement_failure_context() -> str:
            started = await fetch_effects(chaos_pool, schema, run_id, kind="started")
            finished = await fetch_effects(chaos_pool, schema, run_id, kind="finished")
            job_rows = await fetch_job_rows(chaos_pool, schema, [handle.job_id])
            job_state = (
                (
                    f"status={job_rows[0]['status']!r} "
                    f"attempt={job_rows[0]['attempt']} "
                    f"scheduled_at={job_rows[0]['scheduled_at']}"
                )
                if job_rows
                else "<job row gone>"
            )
            return (
                f"job row: {job_state}\n"
                f"effects so far: started={len(started)} finished={len(finished)}\n"
                f"phase log so far:\n{clock.report()}\n"
                f"--- replacement worker logs ---\n"
                f"{_container_logs(replacement_worker.container)}\n"
                f"--- isolated worker logs ---\n"
                f"{_container_logs(chaos_worker.container)}"
            )

        # -- Phase: reclaim + re-dispatch ------------------------------------
        # The replacement's leader sweep (TASKQ_SWEEP_INTERVAL = 2 s)
        # reclaims the expired lock, records attempt 1 as crashed, and
        # re-pends with the deterministic [4, 6] s hand-back delay; the job
        # re-dispatches and the actor runs. The observable completion event
        # is the second 'started' effect: the actor only executes after a
        # claim, so its presence is the first successful claim. This phase
        # waits only for that event, on its own derived budget (_RECLAIM_
        # timeout) - a claim that never lands fails here, naming the phase,
        # instead of expiring an undifferentiated wall later. A replacement
        # that crashes or self-isolates and exits fails the phase immediately
        # with its own logs instead of burning the rest of the 120 s budget.
        async def _replacement_claimed() -> bool:
            async def _started_count() -> int:
                started = await fetch_effects(chaos_pool, schema, run_id, kind="started")
                return len(started)

            return await _check_replacement_claim(
                replacement_worker,
                started_count=_started_count,
                failure_context=_replacement_failure_context,
            )

        try:
            await poll_until(
                _replacement_claimed,
                timeout=_RECLAIM_TIMEOUT,
                description=(
                    "replacement worker to win leadership (leader lease "
                    "lapse, <= 40s), reclaim the expired lock (sweep 2s), "
                    "and re-dispatch the job (reclaim backoff <= 6s + "
                    f"claim wake <= 5s, budget {_RECLAIM_TIMEOUT}s)"
                ),
            )
        except TimeoutError:
            context = await _guarded_failure_context(_replacement_failure_context)
            msg = (
                f"RECLAIM phase: the replacement worker never claimed the "
                f"re-pended job within {_RECLAIM_TIMEOUT}s\n"
                f"{context}"
            )
            raise RuntimeError(msg) from None
        clock.mark("replacement claim observed (2nd started effect)")

        # -- Phase: terminal write -------------------------------------------
        # The claim is observed; what remains is the actor's bounded work
        # (the 30 s sleep) and the terminal write, on the derived
        # _TERMINAL_TIMEOUT. The wait-timeout report carries the last
        # observed row (status and attempt) plus the context dump.
        await wait_terminal_with_diagnostics(
            handle,
            timeout=_TERMINAL_TIMEOUT,
            description=(
                f"the claimed attempt to reach a terminal state "
                f"({_TERMINAL_TIMEOUT}s budget; the claim is already "
                f"observed - this expiry means the terminal write stalled)"
            ),
            failure_context=_replacement_failure_context,
        )
        clock.mark("terminal state observed")

    # -- Phase log -----------------------------------------------------------
    print(f"pg-restart recovery phase log:\n{clock.report()}")

    # -- Assertions ----------------------------------------------------------
    started = await fetch_effects(chaos_pool, schema, run_id, kind="started")
    assert len(started) == 2, (
        f"expected 2 'started' effects (one from the isolated worker, "
        f"one from the replacement), got {len(started)}"
    )

    finished = await fetch_effects(chaos_pool, schema, run_id, kind="finished")
    assert len(finished) == 1, (
        f"expected 1 'finished' effect (replacement worker completed the job), got {len(finished)}"
    )

    status = await chaos_pool.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
        handle.job_id,
    )
    assert status == "succeeded"


class _ExitedWorkerContainer:
    """Docker-container double modelling cached inspect state.

    Docker exposes ``Container.status`` from the last inspect: a container
    that just exited still reports ``running`` until ``reload()`` refreshes
    it. The double starts ``running`` and transitions to ``exited`` on
    reload, so the fail-fast check must refresh before reading the status.
    """

    def __init__(self) -> None:
        self.status = "running"
        self.reload_calls = 0

    def get_wrapped_container(self) -> _ExitedWorkerContainer:
        return self

    def reload(self) -> None:
        self.reload_calls += 1
        self.status = "exited"


async def test_reclaim_wait_fails_fast_with_logs_when_replacement_exits() -> None:
    """A dead replacement fails the bounded RECLAIM poll before its timeout
    and includes the diagnostic payload instead of timing out."""
    container = _ExitedWorkerContainer()
    worker = E2EWorker(
        container=container,  # type: ignore[arg-type]  # Why: Docker boundary double.
        schema="tpr_reclaim_exit",
    )

    async def _started_count() -> int:
        return 1

    async def _failure_context() -> str:
        return "replacement and isolated worker logs"

    with pytest.raises(RuntimeError, match="replacement worker exited before claiming") as exc:
        await _poll_replacement_claim(
            worker,
            started_count=_started_count,
            failure_context=_failure_context,
            timeout=1.0,
        )

    assert "replacement and isolated worker logs" in str(exc.value)
    assert container.reload_calls >= 1, (
        "the fail-fast path must refresh cached Docker container state before reading status"
    )


async def test_reclaim_wait_preserves_worker_exit_when_diagnostics_fail() -> None:
    """A diagnostics-query failure must not replace the worker-exit fault."""
    container = _ExitedWorkerContainer()
    worker = E2EWorker(
        container=container,  # type: ignore[arg-type]  # Why: Docker boundary double.
        schema="tpr_reclaim_exit",
    )

    async def _started_count() -> int:
        return 1

    async def _failure_context() -> str:
        raise OSError("PostgreSQL diagnostics unavailable")

    with pytest.raises(RuntimeError, match="replacement worker exited before claiming") as exc:
        await _poll_replacement_claim(
            worker,
            started_count=_started_count,
            failure_context=_failure_context,
            timeout=1.0,
        )

    assert "failure context unavailable" in str(exc.value)
    assert "PostgreSQL diagnostics unavailable" in str(exc.value)
    assert container.reload_calls >= 1, (
        "the fail-fast path must refresh cached Docker container state before reading status"
    )


class _LoadedHeartbeatTx:
    """Minimal transaction double adding bounded per-round-trip latency."""

    def __init__(self, latency_s: float) -> None:
        self._latency_s = latency_s

    async def start(self) -> None:
        await asyncio.sleep(self._latency_s)

    async def commit(self) -> None:
        await asyncio.sleep(self._latency_s)

    async def rollback(self) -> None:
        await asyncio.sleep(self._latency_s)


class _LoadedHeartbeatConn:
    """Heartbeat connection double adding bounded per-statement latency to
    model slow heartbeat ticks on a loaded CI runner / disk-backed PG."""

    def __init__(self, per_op_s: float) -> None:
        self._per_op_s = per_op_s
        self.terminated = False

    def transaction(self) -> _LoadedHeartbeatTx:
        return _LoadedHeartbeatTx(self._per_op_s)

    async def execute(self, sql: str, *args: object) -> str:
        await asyncio.sleep(self._per_op_s)
        return "UPDATE 1"

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
        await asyncio.sleep(self._per_op_s)
        return {
            "renewed_count": 1,
            "skipped_count": 0,
            "skipped_at_risk_count": 0,
            "skipped_safe_count": 0,
            "skipped_min_remaining_s": None,
        }

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        await asyncio.sleep(self._per_op_s)
        return []

    async def close(self) -> None:
        return None

    def terminate(self) -> None:
        self.terminated = True


class _LoadedHeartbeatPool:
    """Pool double returning fresh ``_LoadedHeartbeatConn`` instances."""

    def __init__(self, per_op_s: float) -> None:
        self._per_op_s = per_op_s
        self.conns: list[_LoadedHeartbeatConn] = []

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire(timeout=...) signature.
    ) -> AsyncGenerator[_LoadedHeartbeatConn, None]:
        conn = _LoadedHeartbeatConn(self._per_op_s)
        self.conns.append(conn)
        yield conn


def test_e2e_worker_env_rejects_incoherent_timing_overrides() -> None:
    """The shared builder rejects an override that violates the cascade floor."""
    from dotenvmodel import ValidationError

    with pytest.raises(ValidationError, match="lock_lease"):
        build_e2e_worker_env(
            pg_dsn="postgresql://taskq:taskq@pg:5432/taskq",
            redis_url="redis://dragonfly:6379/1",
            schema_name="te_invalid_timing",
            TASKQ_LOCK_LEASE="4.0",
        )


async def test_chaos_worker_env_survives_loaded_runner_heartbeat_latency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chaos worker env (validated via dotenvmodel ``WorkerSettings``) must
    sustain a loaded-runner heartbeat tick that exceeds the fleet's 0.5 s
    blitz budget without tripping ``heartbeat-tick-budget`` and
    self-isolating; a regression to that blitz budget turns this pin red."""
    import taskq.worker.heartbeat as hb_mod
    from taskq.settings import WorkerSettings
    from taskq.worker.deps import WorkerDeps
    from taskq.worker.heartbeat import heartbeat_loop
    from tests.conftest import _FakePool

    env = _worker_env(
        ChaosPg(
            container=Any,  # type: ignore[arg-type]  # Why: this in-process pin reads only network_dsn.
            host_dsn="postgresql://taskq:taskq@127.0.0.1:5432/taskq",
            network_dsn="postgresql://taskq:taskq@pg-restart:5432/taskq",
        ),
        E2EDragonfly(
            host_url="redis://127.0.0.1:6379",
            network_url="redis://dragonfly:6379",
        ),
        ChaosSchema(
            schema_name="tpr_budget_pin",
            host_dsn="postgresql://taskq:taskq@127.0.0.1:5432/taskq",
            redis_db=1,
        ),
    )
    settings = WorkerSettings.load_from_dict(env)

    # 6 operations per tick (BEGIN + 4 DML/probe statements + COMMIT) at
    # 100 ms each = 600 ms total tick latency: above the 500 ms fleet blitz
    # budget that self-isolated the replacement in CI, inside the 2.0 s
    # state-asserting command budget this module pins.
    pool = _LoadedHeartbeatPool(per_op_s=0.1)
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]  # Why: unused by heartbeat_loop.
        heartbeat_pool=pool,  # type: ignore[arg-type]  # Why: duck-typed asyncpg pool boundary.
        worker_pool=_FakePool(),  # type: ignore[arg-type]  # Why: unused by heartbeat_loop.
        notify_conn=None,
        leader_conn=None,
    )
    # Keep every beat on the full six-round-trip path, not just the opening
    # beat before the idle-window settles.
    deps.active_jobs.mark_enqueued(new_uuid(), 1)

    shutdown = asyncio.Event()
    isolate_calls: list[int] = []
    healthy_beats = 0

    async def _fake_isolate(
        iso_deps: WorkerDeps, worker_id: object, iso_shutdown: asyncio.Event
    ) -> None:
        isolate_calls.append(iso_deps.heartbeat_failures)
        iso_shutdown.set()

    orig_update = hb_mod.update_heartbeat_consecutive_failures

    def _track_beats(worker_id: str, count: int) -> None:
        nonlocal healthy_beats
        orig_update(worker_id, count)
        if count == 0:
            healthy_beats += 1
            if healthy_beats >= 4:
                shutdown.set()

    monkeypatch.setattr(hb_mod, "isolate_self", _fake_isolate)
    monkeypatch.setattr(hb_mod, "update_heartbeat_consecutive_failures", _track_beats)

    await asyncio.wait_for(heartbeat_loop(deps, new_uuid(), shutdown), timeout=10.0)

    assert not isolate_calls, (
        f"worker self-isolated on healthy 600 ms heartbeat ticks "
        f"(heartbeat_command_timeout={settings.heartbeat_command_timeout}s, "
        f"failures={deps.heartbeat_failures}, "
        f"terminated_conns={sum(c.terminated for c in pool.conns)})"
    )
    assert deps.heartbeat_failures == 0
    assert healthy_beats == 4
    assert not any(conn.terminated for conn in pool.conns), (
        "a healthy tick hit the command budget and recovered later; the scenario "
        "requires every 600 ms transaction to commit without a budget cut"
    )

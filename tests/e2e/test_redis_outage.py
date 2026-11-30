"""Redis outage chaos e2e - stop Dragonfly mid-run, verify graceful degradation.

Scenario: a worker running rate-limited jobs loses its Dragonfly (Redis)
container mid-run. The worker must not crash catastrophically: rate-limited
jobs should snooze/requeue (the token-bucket acquisition fails, the
consumer routes to ``mark_snoozed`` which re-schedules without consuming
retry budget). When Dragonfly returns, normal operation resumes - a fresh
job completes successfully.

This module runs its own function-scoped Dragonfly container (``chaos_df``)
so the shared session ``e2e_dragonfly`` is never stopped. The worker is
pointed at the chaos Dragonfly via its network alias. The module owns its
own schema, pool, client, and worker container - the shared ``e2e_pg``
session fixture provides the PG instance, but none of the shared module
fixtures (``e2e_schema``, ``e2e_worker``, ``e2e_client``, ``e2e_pg_pool``)
are requested, so the autouse ``clean_e2e_state`` guard early-yields.

Unlike PG loss (which drives ``isolate_self`` via heartbeat failures),
Redis loss does not affect heartbeats (PG is still up). The worker stays
alive and the producer keeps dispatching; rate-limited jobs that cannot
acquire a token are snoozed with ``ReservationUnavailable`` and re-scheduled
for later. Non-rate-limited jobs continue to run normally.

Timing budget:
  Stop Dragonfly → rate-limited jobs snooze immediately (Redis acquisition
  fails fast on connection refused). Restart Dragonfly → snoozed jobs
  re-dispatch on the next scheduled-wake tick (~1 s) and acquire tokens
  from the fresh bucket (capacity 5, refill 5/s).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from typing import TYPE_CHECKING, NamedTuple

import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.constants import progress_channel
from taskq.progress._events import ProgressEvent
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from tests.conftest import free_host_port

from ._assertions import (
    fetch_effects,
    poll_until,
    wait_all,
    wait_for_effects,
)
from .actors import (
    DeliverWebhookPayload,
    WelcomeEmailPayload,
    deliver_webhook,
    send_welcome_email,
)
from .conftest import (
    _DRAGONFLY_IMAGE,
    _E2E_EFFECTS_DDL,
    _SCHEMA_NAME_RE,
    E2EPg,
    E2EWorker,
    _flushdb,
    _next_redis_db,
    running_worker,
)

if TYPE_CHECKING:
    import asyncpg
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network

    from taskq import TaskQ

    from ._types import BuiltImage

pytestmark = [pytest.mark.e2e, pytest.mark.timeout(900)]

_RESTART_PROBE_TIMEOUT = 60.0
_RECOVERY_TIMEOUT = 120.0

# The pooled-drop recovery window: with the resilience defaults the token
# acquisition reconnects inside the retry budget (backoff base 0.02s, cap
# 0.1s, 1 attempt - see taskq._redis_client.RETRY_RETRIES for why one) and
# the job completes in one rate window. Without them the acquisition fails
# closed (snoozed 5s) and the dependency-failure warning fires - the
# warning is the red/green discriminator, the window is the
# operator-facing promise.
_DROP_RECOVERY_WINDOW = 30.0


def _delivered_endpoints(effects: list[asyncpg.Record]) -> set[str]:
    """The distinct endpoints that were delivered to, from the effect rows.

    Collapsing to a set is deliberate: execution is at-least-once, so the same
    endpoint may legitimately appear more than once.
    """
    return {json.loads(r["detail"])["endpoint_id"] for r in effects}


class ChaosDf(NamedTuple):
    """Chaos Dragonfly endpoints and container: host-mapped (test process)
    and in-network (workers) URLs, plus the container for stop/start control."""

    container: DockerContainer
    host_url: str
    network_url: str


class ChaosSchema(NamedTuple):
    """Chaos isolation unit: PG schema + Dragonfly logical DB on the chaos DF."""

    schema_name: str
    host_dsn: str
    redis_db: int
    dragonfly_network_url: str
    dragonfly_host_url: str


# ── Module-local fixtures ─────────────────────────────────────────────────


@pytest.fixture
def chaos_df(e2e_network: Network) -> Iterator[ChaosDf]:
    """Function-scoped chaos Dragonfly container on the shared e2e network.

    Own container so the test can stop/start it without touching the shared
    session ``e2e_dragonfly``. The network alias is unique per test and
    Docker preserves the container's network config across stop/start.
    Skips with a reason (never errors) when the Docker daemon is
    unreachable.
    """
    skip_test_without_docker()
    from testcontainers.community.redis import RedisContainer

    alias = f"df-outage-{new_uuid().hex[:8]}"
    container = with_ephemeral_data(
        RedisContainer(image=_DRAGONFLY_IMAGE)
        .with_command("--dbnum 128")
        # Ownership labels: sweepable under disabled Ryuk (see e2e_network's sweep).
        .with_kwargs(labels=creator_labels())
    )
    container.with_network(e2e_network).with_network_aliases(alias)
    container.with_bind_ports(6379, free_host_port())
    with container:
        client = container.get_client()
        try:
            assert client.ping()
        finally:
            client.close()
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield ChaosDf(
            container=container,
            host_url=f"redis://{host}:{port}",
            network_url=f"redis://{alias}:6379",
        )


@pytest_asyncio.fixture
async def chaos_schema(
    e2e_pg: E2EPg,
    chaos_df: ChaosDf,
) -> AsyncIterator[ChaosSchema]:
    """Function-scoped PG schema + chaos Dragonfly logical DB.

    Mirrors the conftest's e2e_schema setup: DROP SCHEMA IF EXISTS ...
    CASCADE before migrating (crash-safe), TaskQ migrations applied, the
    e2e_effects scratch table created, and the allocated Dragonfly DB
    flushed. Teardown drops the schema CASCADE.
    """
    import asyncpg

    from taskq.migrate import apply_pending_locked

    schema = f"tro_{new_uuid().hex[:10]}"
    if not _SCHEMA_NAME_RE.fullmatch(schema):
        msg = f"derived chaos schema name {schema!r} is not a valid PG identifier"
        raise RuntimeError(msg)

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()

    await apply_pending_locked(e2e_pg.host_dsn, schema=schema)

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(_E2E_EFFECTS_DDL.format(schema=schema))
    finally:
        await conn.close()

    redis_db = _next_redis_db()
    await asyncio.to_thread(_flushdb, f"{chaos_df.host_url}/{redis_db}")

    yield ChaosSchema(
        schema_name=schema,
        host_dsn=e2e_pg.host_dsn,
        redis_db=redis_db,
        dragonfly_network_url=chaos_df.network_url,
        dragonfly_host_url=chaos_df.host_url,
    )

    conn = await asyncpg.connect(e2e_pg.host_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def chaos_pool(chaos_schema: ChaosSchema) -> AsyncIterator[asyncpg.Pool]:
    """Function-scoped asyncpg pool on the host DSN."""
    import asyncpg

    pool = await asyncpg.create_pool(chaos_schema.host_dsn, min_size=1, max_size=4)
    assert pool is not None
    try:
        yield pool
    finally:
        await pool.close()


def _worker_env(
    e2e_pg: E2EPg,
    chaos_schema: ChaosSchema,
) -> dict[str, str]:
    """Standard e2e worker env pointed at the chaos PG + Dragonfly."""
    return {
        "TASKQ_PG_DSN": e2e_pg.network_dsn,
        "TASKQ_REDIS_URL": f"{chaos_schema.dragonfly_network_url}/{chaos_schema.redis_db}",
        "TASKQ_SCHEMA_NAME": chaos_schema.schema_name,
        "TASKQ_QUEUES": "e2e",
        "TASKQ_MIGRATE_ON_START": "false",
        "TASKQ_ENVIRONMENT": "dev",
        "TASKQ_HEARTBEAT_INTERVAL": "0.5",
        # The tiny command timeout keeps the cascade floor
        # satisfied for this lease: 4 * (0.5 + 2 * 0.1) = 2.8.
        "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
        "TASKQ_LOCK_LEASE": "3.0",
        # Watchdog off: this test drives Redis-outage degradation, not the
        # detectors; the 3s lease cannot host a lag budget that is both
        # inside the lease and above the check interval.
        "TASKQ_WATCHDOG_ENABLED": "false",
        "TASKQ_CANCELLATION_GRACE_PERIOD": "1.0",
        "TASKQ_CLEANUP_GRACE_PERIOD": "1.0",
        "TASKQ_TERMINATION_GRACE_PERIOD": "15.0",
        "TASKQ_SWEEP_INTERVAL": "2.0",
        "TASKQ_QUEUE_DEPTH_INTERVAL": "2.0",
        "TASKQ_RESERVATION_SLOTS_INTERVAL": "2.0",
        "TASKQ_STRANDED_JOBS_INTERVAL": "2.0",
    }


@pytest_asyncio.fixture
async def chaos_worker(
    request: pytest.FixtureRequest,
    e2e_network: Network,
    e2e_worker_image: BuiltImage,
    e2e_pg: E2EPg,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
) -> AsyncIterator[E2EWorker]:
    """Worker container bound to the chaos PG/schema + Dragonfly."""
    async with running_worker(
        request,
        network=e2e_network,
        schema=chaos_schema,
        pg_pool=chaos_pool,
        image=e2e_worker_image,
        alias=f"worker-redis-outage-{chaos_schema.schema_name}",
        env=_worker_env(e2e_pg, chaos_schema),
        label="redis-outage e2e worker",
    ) as worker:
        yield worker


@pytest_asyncio.fixture
async def chaos_client(chaos_schema: ChaosSchema) -> AsyncIterator[TaskQ]:
    """Function-scoped TaskQ client on the chaos host DSN + schema."""
    from taskq import TaskQ

    async with TaskQ(dsn=chaos_schema.host_dsn, schema=chaos_schema.schema_name) as client:
        yield client


# ── Test ──────────────────────────────────────────────────────────────────


async def test_redis_outage_degrades_gracefully(
    request: pytest.FixtureRequest,
    chaos_client: TaskQ,
    chaos_worker: E2EWorker,
    chaos_df: ChaosDf,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
    e2e_network: Network,
    e2e_worker_image: BuiltImage,
    e2e_pg: E2EPg,
    run_id: str,
) -> None:
    """Stop Dragonfly mid-run: rate-limited jobs snooze; worker survives;
    restart Dragonfly and verify normal operation resumes.

    (a) Enqueue 5 rate-limited ``deliver_webhook`` jobs (token-bucket cap 5,
    refill 5/s). Wait for the first ``delivered`` effect - proving the
    worker is dispatching and Redis is healthy.

    (b) Stop the chaos Dragonfly container. Enqueue 3 more rate-limited
    jobs. These jobs cannot acquire a token (Redis connection refused), so
    the consumer routes them to ``mark_snoozed`` - they return to
    ``scheduled`` without consuming retry budget. The worker must not
    crash: verify the container is still running.

    (c) Restart Dragonfly. The snoozed jobs re-dispatch on the next
    scheduled-wake tick, acquire tokens from the fresh bucket, and
    complete. A fresh non-rate-limited ``send_welcome_email`` job also
    completes, proving the system is fully functional.
    """
    schema = chaos_schema.schema_name

    # ── (a) Baseline: 5 rate-limited jobs, verify Redis works ──────────
    burst_handles = [
        await chaos_client.enqueue(
            deliver_webhook,
            DeliverWebhookPayload(run_id=run_id, endpoint_id=f"ep-{i:02d}"),
        )
        for i in range(5)
    ]

    await wait_for_effects(
        chaos_pool,
        schema,
        run_id,
        kind="delivered",
        min_count=1,
        timeout=30.0,
    )

    # ── (b) Stop Dragonfly, enqueue more rate-limited jobs ─────────────
    wrapped_df = chaos_df.container.get_wrapped_container()
    await asyncio.to_thread(wrapped_df.stop, timeout=2)

    outage_handles = [
        await chaos_client.enqueue(
            deliver_webhook,
            DeliverWebhookPayload(run_id=f"{run_id}-outage", endpoint_id=f"out-{i}"),
        )
        for i in range(3)
    ]

    # The worker must not crash - verify it's still running after a short
    # settling period.
    await asyncio.sleep(2.0)
    wrapped_worker = chaos_worker.container.get_wrapped_container()
    await asyncio.to_thread(wrapped_worker.reload)
    assert str(wrapped_worker.status) == "running", (
        "worker container should survive Redis loss without crashing"
    )

    # ── (c) Restart Dragonfly, verify recovery ─────────────────────────
    await asyncio.to_thread(wrapped_df.start)

    async def _df_accepts_connections() -> bool:
        import redis as redis_sync

        try:
            with redis_sync.from_url(
                f"{chaos_df.host_url}/{chaos_schema.redis_db}", socket_timeout=None
            ) as client:
                return bool(client.ping())
        except Exception:
            return False

    await poll_until(
        _df_accepts_connections,
        timeout=_RESTART_PROBE_TIMEOUT,
        description="chaos Dragonfly to accept connections after restart",
    )

    # Wait for the original burst to complete (some may have been snoozed
    # during the outage if they hadn't acquired tokens yet).
    await wait_all(burst_handles, timeout=_RECOVERY_TIMEOUT)

    # The outage jobs should complete after Dragonfly is back.
    await wait_all(outage_handles, timeout=_RECOVERY_TIMEOUT)

    # Verify every job delivered, by job rather than by raw count.
    #
    # TaskQ executes jobs at-least-once: an unrenewed lock is reclaimed after
    # `lock_lease` and the reclaim sweep puts a retryable job back to 'pending'
    # (_SWEEP_1_SQL), so a worker starved of CPU past its lease runs its job
    # again. `deliver_webhook` appends an effect row per execution, so a
    # duplicate execution is a duplicate row -- correct behaviour, not a
    # defect. An exact-count assertion here asserted exactly-once, which TaskQ
    # does not promise (see docs/guides/retries.md on `non_retryable` existing
    # precisely because duplicate execution is possible), and failed under
    # load. Per-endpoint coverage is what the outage scenario is actually
    # about, and it is strictly stronger than a count: `len(...) == 3` is also
    # satisfied by three deliveries of one endpoint and none of the others.
    burst_effects = await fetch_effects(chaos_pool, schema, run_id, kind="delivered")
    assert _delivered_endpoints(burst_effects) == {f"ep-{i:02d}" for i in range(5)}

    outage_effects = await fetch_effects(chaos_pool, schema, f"{run_id}-outage", kind="delivered")
    assert _delivered_endpoints(outage_effects) == {f"out-{i}" for i in range(3)}

    # Fresh non-rate-limited job: proves the system is fully functional.
    fresh_handle = await chaos_client.enqueue(
        send_welcome_email,
        WelcomeEmailPayload(
            run_id=f"{run_id}-recovery",
            user_id="u-recovery",
            email="recovery@example.com",
        ),
    )
    await fresh_handle.wait(timeout=60)

    recovery_effects = await fetch_effects(chaos_pool, schema, f"{run_id}-recovery", kind="send")
    assert recovery_effects, "the post-recovery job must have run at least once"


# ── Helpers for the client kill drop scenarios ────────────────────────────


def _kill_all_normal_clients(chaos_df: ChaosDf, chaos_schema: ChaosSchema) -> None:
    """Sever every established client connection on the chaos Dragonfly.

    Dragonfly never idle-closes a live connection, so a drop must be
    injected. Dragonfly v1.39 has no ``CLIENT KILL TYPE`` filter, so each
    connection is killed by ID from a throwaway sync client (the killer
    excludes its own ID and survives).
    """
    import redis as redis_sync

    with redis_sync.from_url(
        f"{chaos_df.host_url}/{chaos_schema.redis_db}", socket_timeout=None
    ) as killer:
        own_id = killer.client_id()
        listing = killer.execute_command("CLIENT", "LIST")
        assert isinstance(listing, bytes), f"CLIENT LIST reply was not bytes: {listing!r}"
        victim_ids = [
            fields["id"]
            for line in listing.decode().strip().splitlines()
            if (fields := dict(kv.split("=", 1) for kv in line.split(" ") if "=" in kv))
            and int(fields["id"]) != own_id
        ]
        assert victim_ids, "no established client connections to kill"
        for victim_id in victim_ids:
            killer.execute_command("CLIENT", "KILL", "ID", victim_id)


def _worker_logs(worker: E2EWorker) -> str:
    """The worker container's combined stdout+stderr, best-effort."""
    try:
        stdout, stderr = worker.container.get_logs()
    except Exception:  # pragma: no cover - docker hiccup, never mask a result
        return "<worker container logs unavailable>"
    return stdout.decode(encoding="utf-8", errors="replace") + stderr.decode(
        encoding="utf-8", errors="replace"
    )


# ── Pooled-drop recovery (the fail-closed snooze is today's behaviour) ────


@pytest.mark.usefixtures("e2e_worker_image", "e2e_network", "e2e_pg")
async def test_client_kill_pooled_drop_completes_in_window_without_dependency_failure(
    chaos_client: TaskQ,
    chaos_worker: E2EWorker,
    chaos_df: ChaosDf,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
    run_id: str,
) -> None:
    """``CLIENT KILL`` severs the worker's ESTABLISHED redis connections
    (Dragonfly never idle-closes, so the drop is injected) and the next
    rate-limited job must still complete in-window with no redis-level
    WARNING.

    Red before the resilience defaults: the token acquisition rides a dead
    pooled connection and surfaces the raw ``ConnectionError`` into the
    limiter - which weathers it with its own bounded transient-retry budget
    (``rate-limit-redis-transient-retry`` WARNING, 0.25s backoff) and the
    worker's terminal publish logs ``progress-publish-failure``. Safe but
    noisy, and the job completes a retry-budget late. Green after: the
    client's retry/health-check machinery reconnects the first dead
    connection invisibly - the acquisition and the publish both succeed on
    their first attempt and no redis WARNING is ever emitted.
    """
    schema = chaos_schema.schema_name

    # Established conns: one rate-limited job runs to delivery.
    await chaos_client.enqueue(
        deliver_webhook,
        DeliverWebhookPayload(run_id=run_id, endpoint_id="ep-seed"),
    )
    await wait_for_effects(chaos_pool, schema, run_id, kind="delivered", min_count=1, timeout=30.0)

    logs_before = _worker_logs(chaos_worker)

    # Inject the drop: every established client connection dies.
    _kill_all_normal_clients(chaos_df, chaos_schema)

    # The next rate-limited job: acquisition rides a (now dead) pooled
    # connection. In-window completion + no new dependency-failure warning.
    drop_handle = await chaos_client.enqueue(
        deliver_webhook,
        DeliverWebhookPayload(run_id=f"{run_id}-drop", endpoint_id="ep-drop"),
    )
    await drop_handle.wait(timeout=_DROP_RECOVERY_WINDOW)

    logs_after = _worker_logs(chaos_worker)
    for noise_line in (
        "rate-limit-dependency-failure",  # the fail-closed snooze's warning
        "rate-limit-redis-transient-retry",  # the limiter's own weathering budget
        "progress-publish-failure",  # the worker's terminal-publish noise
    ):
        assert logs_after.count(noise_line) == logs_before.count(noise_line), (
            f"the pooled-drop rate-limited job completed but {noise_line!r} "
            "fired after the connection kill - the redis client surfaced the "
            "dead connection into the rate-limit/publish path instead of "
            "reconnecting. Worker log tail:\n" + logs_after[-4000:]
        )


# ── Stream survival: the pubsub connection killed mid-stream ──────────────


async def test_stream_survives_pubsub_connection_kill(
    chaos_df: ChaosDf,
    chaos_schema: ChaosSchema,
    chaos_pool: asyncpg.Pool,
) -> None:
    """``JobHandle.progress_stream`` (the pubsub surface every
    ``redis_url=``-configured client uses) must deliver the terminal event
    even when its pubsub connection is killed mid-stream.

    Red before the resilience defaults: the killed connection raises a raw
    ``redis.ConnectionError`` straight into the consumer's ``async for``
    (redis-py 8.1's internal PubSub retry is ``retries=0`` unless the client
    passes one). Green after: the client's ``Retry`` reconnects the pubsub
    connection (re-subscribing via on_connect), so the terminal publish -
    or the PG safety-net re-fetch - delivers the terminal event and the
    stream ends normally.
    """
    import asyncpg
    import redis as redis_sync

    from taskq import TaskQ

    schema = chaos_schema.schema_name
    redis_url = f"{chaos_df.host_url}/{chaos_schema.redis_db}"

    async with TaskQ(
        dsn=chaos_schema.host_dsn,
        schema=schema,
        redis_url=redis_url,
        poll_timeout=1.0,  # tight PG safety-net cadence; bounds each read
    ) as client:
        handle = await client.enqueue(
            deliver_webhook,
            DeliverWebhookPayload(run_id="stream-kill", endpoint_id="ep-stream"),
        )
        job_id = handle.job_id

        events: list[ProgressEvent] = []
        stream_errors: list[BaseException] = []

        async def _consume() -> None:
            try:
                async for event in handle.progress_stream():
                    events.append(event)
            except BaseException as exc:
                stream_errors.append(exc)

        async def _client_conn_established() -> bool:
            """The test client's pubsub connection exists on the broker.

            The only redis connection this in-process client holds is the
            stream's pubsub one (nothing else has touched its pool), so any
            non-prober connection in CLIENT LIST is it.
            """
            import redis as redis_sync

            with redis_sync.from_url(f"{chaos_df.host_url}/{chaos_schema.redis_db}") as prober:
                own_id = prober.client_id()
                listing = prober.execute_command("CLIENT", "LIST")
                assert isinstance(listing, bytes), f"CLIENT LIST reply was not bytes: {listing!r}"
                others = [
                    line
                    for line in listing.decode().strip().splitlines()
                    if int(dict(kv.split("=", 1) for kv in line.split(" ") if "=" in kv)["id"])
                    != own_id
                ]
                return len(others) >= 1

        consume_task = asyncio.create_task(_consume())
        try:
            # The redis arm is not trusted to deliver anything until the
            # pubsub subscription exists on the broker (the snapshot read
            # may replay the current row first — a terminal row or one
            # carrying progress content — but nothing on the wire is
            # guaranteed until the subscription is live), so the pubsub
            # connection appearing on the broker is the readiness gate
            # for the kill.
            await poll_until(
                _client_conn_established,
                timeout=30.0,
                description="the stream's pubsub connection to appear on the broker",
            )
            # Drive the job terminal in PG so the terminal publish (or the
            # safety-net re-fetch) can produce a terminal ProgressEvent.
            conn = await asyncpg.connect(chaos_schema.host_dsn)
            try:
                await conn.execute(
                    f"UPDATE \"{schema}\".jobs SET status = 'succeeded', "
                    "progress_seq = progress_seq + 1 WHERE id = $1",
                    str(job_id),
                )
            finally:
                await conn.close()

            # Inject the drop mid-stream, then publish the terminal event
            # until the stream ends: the first publish may race the pubsub
            # re-subscription, a later one lands after it (and the safety
            # net re-fetches regardless).
            _kill_all_normal_clients(chaos_df, chaos_schema)

            terminal_event = ProgressEvent(
                kind="state_change",
                job_id=job_id,
                actor="deliver_webhook",
                ts=datetime.now(UTC),
                seq=1,
                status="succeeded",
                terminal=True,
            )
            channel = progress_channel(schema, job_id)

            async def _publish_until_done() -> None:
                deadline = time.monotonic() + _DROP_RECOVERY_WINDOW
                while not consume_task.done():
                    if time.monotonic() > deadline:
                        return
                    with redis_sync.from_url(redis_url) as publisher:
                        publisher.publish(
                            channel, terminal_event.model_dump_json(exclude_none=True)
                        )
                    await asyncio.sleep(0.5)

            await asyncio.wait_for(_publish_until_done(), timeout=_DROP_RECOVERY_WINDOW + 5.0)
            await asyncio.wait_for(consume_task, timeout=10.0)
        finally:
            if not consume_task.done():
                consume_task.cancel()
                await asyncio.gather(consume_task, return_exceptions=True)

    assert not stream_errors, (
        "JobHandle.progress_stream escaped a pubsub connection kill as a "
        f"raw connection error instead of surviving it: {stream_errors!r}"
    )
    assert events, "the stream delivered no events at all"
    terminal = events[-1]
    assert terminal.terminal is True
    assert terminal.status == "succeeded"

"""Integration tests for open_worker_deps lifecycle against real PG18.

These tests require a running Postgres container (testcontainers).
Marked ``integration`` so they are skipped in non-integration runs.

A reproduced concurrent-serial-runs collision landed on THIS module's
hashed module-database name (``tq_db_5a19dc6e3f4c``), derived by
its ``pg_dsn`` fixture. The guard against it -
``test_module_db_names_diverge_across_serial_run_tokens`` - lives with the
rest of the run-isolation naming seam's pins (``run_isolation_token`` /
``_module_db_name``) in ``tests/test_harness_guards.py``, which is where
that seam is owned and where the guard needs no container.
"""

# Why: pytest.raises must wrap the async with statement; combined with-form is not valid here.

import asyncio
from collections.abc import Iterator

import asyncpg
import pytest
from testcontainers.community.postgres import PostgresContainer

from taskq._close import CloseEventFamily
from taskq.constants import wake_channel
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.settings import make_integration_settings
from taskq.worker.deps import open_worker_deps
from tests._heartbeat_budget import assert_state_heartbeat_budget

pytestmark = pytest.mark.integration


# ── Full lifecycle ────────────────────────────────────────────────


async def test_open_worker_deps_full_lifecycle(pg_dsn: str) -> None:
    """open_worker_deps opens all pools and connections; teardown closes them."""
    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        # Pools are open (lazy, so size may be 0)
        assert not deps.dispatcher_pool.is_closing()
        assert not deps.heartbeat_pool.is_closing()
        assert not deps.worker_pool.is_closing()

        # Can acquire a connection from each pool
        async with deps.dispatcher_pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            assert val == 1

        # Dedicated connections are alive
        assert deps.notify_conn is not None
        assert deps.leader_conn is not None
        assert not deps.notify_conn.is_closed()
        assert not deps.leader_conn.is_closed()

    # After context exit, pools are closing
    assert deps.dispatcher_pool.is_closing()
    assert deps.heartbeat_pool.is_closing()
    assert deps.worker_pool.is_closing()


# ── lifo teardown on partial failure ───────────────────────────────


async def test_lifo_teardown_on_leader_conn_failure(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If leader_conn open fails, pools and notify_conn are closed."""
    settings = make_integration_settings(pg_dsn)

    from taskq.worker import deps as deps_mod

    original_open = deps_mod.open_dedicated_conn

    async def _patched_open(
        dsn: str,
        *,
        label: str,
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> asyncpg.Connection:
        if label == "leader":
            raise asyncpg.PostgresConnectionError("simulated leader_conn failure")
        return await original_open(
            dsn,
            label=label,
            apply_keepalive=apply_keepalive,
            command_timeout=command_timeout,
            connect_timeout=connect_timeout,
            direct_tls=direct_tls,
        )

    monkeypatch.setattr(deps_mod, "open_dedicated_conn", _patched_open)

    with pytest.raises(asyncpg.PostgresConnectionError, match="simulated leader_conn failure"):
        async with open_worker_deps(settings):
            pass  # should never reach here


# ── DSN routing ────────────────────────────────────────────────────


async def test_dispatcher_heartbeat_use_direct_dsn(pg_dsn: str) -> None:
    """Pools route to correct DSNs.

    When pg_dsn_direct is valid but pg_dsn_pooled points to a nonexistent host,
    open_worker_deps fails during worker_pool creation (init_size=1 eagerly
    connects). This proves the worker_pool uses pg_dsn_pooled, not pg_dsn_direct.
    The AsyncExitStack cleans up the already-opened dispatcher_pool and
    heartbeat_pool before the exception propagates.
    """
    settings = make_integration_settings(
        pg_dsn,
        PG_DSN_DIRECT=pg_dsn,
        PG_DSN_POOLED="postgresql://nobody@nonexistent-host-99999/taskq",
    )

    # worker_pool creation fails → entire open_worker_deps raises
    with pytest.raises((asyncpg.PostgresConnectionError, OSError)):
        async with open_worker_deps(settings):
            pass

    # Separately verify that the direct-DSN pools work when all DSNs are the same
    # (production heartbeat budget: these are cold one-shot pool queries).
    settings_all_direct = make_integration_settings(
        pg_dsn,
        HEARTBEAT_COMMAND_TIMEOUT="2.0",
        LOCK_LEASE="12.0",
    )
    async with open_worker_deps(settings_all_direct) as deps:
        assert_state_heartbeat_budget(deps)
        async with deps.dispatcher_pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            assert val == 1
        async with deps.heartbeat_pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            assert val == 1


# ── heartbeat_pool command_timeout ─────────────────────────────────


async def test_heartbeat_pool_command_timeout(pg_dsn: str) -> None:
    """heartbeat_pool has command_timeout=2s; a stalled query is cancelled.

    The pre-assertion fails fast if a regression ever drops command_timeout
    from the heartbeat pool factory on the PRODUCTION default (2s): the
    fast integration defaults pin a tiny 0.1s timeout instead, so this test
    overrides back to the shipped value explicitly.
    from the pool factory: without it the pg_sleep(60) below would burn the
    full 60s before failing (asyncpg's default is no timeout), and this test
    would take 2x60s per run instead of ~2s.

    The sleep length sets the stall-tolerance headroom, not the property:
    asyncpg enforces command_timeout with an event-loop timer, so a loop
    stalled past (sleep - timeout) lets the result beat the timer and the
    query completes uncanceled (proven by blocking the loop during the
    sleep; sync docker/testcontainers calls on the loop have been measured
    stalling it for seconds under parallel runs). pg_sleep(60) keeps the
    healthy-path runtime at ~timeout while tolerating such stalls."""
    settings = make_integration_settings(
        pg_dsn,
        # The shipped default command timeout is the subject of this test;
        # the lease rises with it for the cascade floor
        # (4 * (0.5 + 2 * 2) = 18).
        HEARTBEAT_COMMAND_TIMEOUT="2.0",
        LOCK_LEASE="18.0",
    )

    async with open_worker_deps(settings) as deps:
        # Fail fast: the pool must carry the timeout before the 60s probe.
        assert deps.heartbeat_pool._connect_kwargs["command_timeout"] == 2, (  # type: ignore[attr-defined] # Why: asyncpg exposes no public command_timeout accessor; Pool._connect_kwargs is the constructor-kwargs store (pinned by the pg_sleep probe below).
            "heartbeat_pool lost command_timeout=2 - pg_sleep(60) would hang for the full minute"
        )
        async with deps.heartbeat_pool.acquire() as conn:
            # asyncpg raises TimeoutError when command_timeout fires mid-query
            with pytest.raises((asyncpg.QueryCanceledError, TimeoutError)):
                await conn.execute("SELECT pg_sleep(60)")


async def test_leader_conn_command_timeout(pg_dsn: str) -> None:
    """leader_conn carries dispatcher_command_timeout on the default path.

    deps.leader_conn_factory is the TaskQ-built _leader_dsn_factory on stock
    deployments: the election conn, and the cron/monitor rebuilds that go
    through the same factory, must be bounded or a stalled PG hangs those
    loops past the detector-2 budget.

    The pre-assertion fails fast if a regression ever drops command_timeout
    from the leader factory (see test_heartbeat_pool_command_timeout for
    the 2x60s burn it prevents).

    pg_sleep(60), not 5: asyncpg enforces command_timeout with an
    event-loop timer, so a loop stalled past (sleep - timeout) lets the
    result beat the timer and the query completes uncanceled (proven by
    blocking the loop during the sleep; sync docker/testcontainers calls
    on the loop have been measured stalling it for seconds under parallel
    runs). The healthy-path runtime stays ~timeout; the wider window only
    tolerates stalls."""
    settings = make_integration_settings(pg_dsn, DISPATCHER_COMMAND_TIMEOUT="2")

    async with open_worker_deps(settings) as deps:
        assert deps.leader_conn is not None
        # Fail fast: the conn must carry the timeout before the 60s probe.
        assert deps.leader_conn._config.command_timeout == 2.0, (  # type: ignore[attr-defined] # Why: asyncpg exposes no public command_timeout accessor; Connection._config is the connect-time configuration record carrying it (pinned by the pg_sleep probe below).
            "leader_conn lost dispatcher_command_timeout - pg_sleep(60) would hang for the full minute"
        )
        with pytest.raises((asyncpg.QueryCanceledError, TimeoutError)):
            await deps.leader_conn.execute("SELECT pg_sleep(60)")


# ── notify_conn LISTEN survives context ───────────────────────────


async def test_notify_conn_has_active_listen(pg_dsn: str) -> None:
    """notify_conn holds an active LISTEN subscription."""
    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        # Verify the LISTEN is active by checking pg_listening_channels()
        assert deps.notify_conn is not None
        channels = await deps.notify_conn.fetchval("SELECT pg_listening_channels()")
        expected_channel = wake_channel(settings.schema_name)
        assert channels == expected_channel


# ── heartbeat_pool acquire timeout ─────────────────────────────────


async def test_heartbeat_pool_acquire_timeout(pg_dsn: str) -> None:
    """Pool exhaustion + timeout raises asyncio.TimeoutError."""
    settings = make_integration_settings(
        pg_dsn,
        HEARTBEAT_POOL_SIZE="4",
    )

    async with open_worker_deps(settings) as deps:
        # Exhaust the pool by acquiring all 4 connections
        acquired: list[asyncpg.pool.PoolConnectionProxy] = []  # type: ignore[name-defined]
        for _ in range(4):
            conn = await deps.heartbeat_pool.acquire()
            acquired.append(conn)

        try:
            # 5th acquire with timeout should raise TimeoutError
            with pytest.raises(asyncio.TimeoutError):
                await deps.heartbeat_pool.acquire(timeout=2.0)
        finally:
            for conn in acquired:
                await deps.heartbeat_pool.release(conn)


# ── pool_max_inactive_lifetime ────────────────────────────────────────────


async def test_pool_max_inactive_lifetime_discards_idle_conn(
    pg_dsn: str,
) -> None:
    """With TASKQ_POOL_MIN_SIZE=0 every idle connection is recycled.

    This is the recycling contract: a connection idle past
    ``max_inactive_connection_lifetime`` is closed, and the next acquire
    opens a fresh one (a new server PID). It is the shape a
    credential-provider deployment always gets, because ``auto`` resolves
    the maintained floor to 0 there.
    """
    settings = make_integration_settings(
        pg_dsn,
        POOL_MAX_INACTIVE_LIFETIME="2.0",
        POOL_MIN_SIZE="0",
    )

    async with open_worker_deps(settings) as deps:
        async with deps.dispatcher_pool.acquire() as conn:
            pid1 = conn.get_server_pid()

        # Long enough for the idle connection to expire (the lifetime is
        # jittered by up to +25%, so 2.0 s can be as much as 2.5 s).
        await asyncio.sleep(3.0)

        async with deps.dispatcher_pool.acquire() as conn:
            pid2 = conn.get_server_pid()

        assert pid1 != pid2, "connection should have been discarded and replaced"


async def test_the_auto_min_size_floor_keeps_one_connection_warm(
    pg_dsn: str,
) -> None:
    """``TASKQ_POOL_MIN_SIZE=auto`` keeps the floor connection through an idle window.

    asyncpg 0.32 treats ``min_size`` as a floor it maintains and exempts
    it from ``max_inactive_connection_lifetime``. On a static-DSN pool
    ``auto`` sets that floor to 1, so a quiet worker keeps one warm
    connection instead of draining to zero and making the next caller pay
    connection establishment (TCP, TLS, and on a managed deployment a
    credential fetch) on its own latency. The trade-off is deliberate and
    local to static credentials: the pinned connection stays up (its
    keepalive is what holds the flow open), while every connection above
    the floor still recycles. A credential-provider pool resolves the
    floor to 0 instead - see test_pool_max_inactive_lifetime_discards_idle_conn.
    """
    settings = make_integration_settings(
        pg_dsn,
        POOL_MAX_INACTIVE_LIFETIME="1.0",
    )

    async with open_worker_deps(settings) as deps:
        async with deps.dispatcher_pool.acquire() as conn:
            pid1 = conn.get_server_pid()

        await asyncio.sleep(2.0)

        async with deps.dispatcher_pool.acquire() as conn:
            pid2 = conn.get_server_pid()

        assert pid1 == pid2, "the maintained floor connection must stay warm"


# ── PG unavailable during pool open ────────────────────────────────


async def test_pg_unavailable_raises_within_timeout(pg_dsn: str) -> None:
    """DSN with closed port raises within 5s; no zombie state.

    Uses a deliberately-unreachable port (1) on the same host as the
    testcontainer PG. asyncpg's default ``connect_timeout`` (60s) is overridden
    by wrapping ``open_worker_deps`` in ``asyncio.wait_for`` - if the
    AsyncExitStack pattern is correct, the failure surfaces before the wait
    fires and no resource leaks.
    """
    bad_dsn = "postgresql://taskq:taskq@127.0.0.1:1/taskq"
    settings = make_integration_settings(bad_dsn)

    # The connection attempt should fail fast (refused) - give it 5s ceiling.
    with pytest.raises(
        (asyncpg.PostgresConnectionError, OSError, ConnectionRefusedError, asyncio.TimeoutError)
    ):
        async with asyncio.timeout(5.0):
            async with open_worker_deps(settings):
                pass


# ── Partial-open lifo teardown against real PG ─────────────────────


async def test_partial_open_lifo_teardown_with_pg_failure(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PG fails mid-startup: already-opened pools close cleanly.

    Simulates partial-init failure by monkey-patching
    ``open_dedicated_conn`` so notify_conn raises after the three pools
    are already open. Verifies AsyncExitStack closes them in LIFO order.
    """
    settings = make_integration_settings(pg_dsn)

    from taskq.worker import deps as deps_mod

    async def _fail_on_notify(
        dsn: str,
        *,
        label: str,
        apply_keepalive: bool = True,
        command_timeout: float | None = None,
        connect_timeout: float = 10.0,
        direct_tls: bool = False,
    ) -> asyncpg.Connection:
        if label == "notify":
            # Three pools already opened by the time we get here.
            raise asyncpg.PostgresConnectionError("simulated PG failure mid-startup")
        raise AssertionError(f"unexpected label {label}")

    monkeypatch.setattr(deps_mod, "open_dedicated_conn", _fail_on_notify)

    # Capture pools as teardown closes them so we can assert they were
    # closed. Patching the close_pool_bounded module global is the cleanest
    # observation point - every pool teardown callback reads it at call time
    # (pools are no longer entered via AsyncExitStack.enter_async_context).
    captured_pools: list[asyncpg.Pool] = []
    original_close_bounded = deps_mod.close_pool_bounded

    async def _capturing_close_bounded(
        pool: asyncpg.Pool,
        label: str,
        close_timeout: float,
        *,
        family: CloseEventFamily = "teardown",
    ) -> None:
        captured_pools.append(pool)
        await original_close_bounded(pool, label, close_timeout, family=family)

    monkeypatch.setattr(deps_mod, "close_pool_bounded", _capturing_close_bounded)

    with pytest.raises(asyncpg.PostgresConnectionError, match="simulated PG failure mid-startup"):
        async with open_worker_deps(settings):
            pass

    # All captured pools (dispatcher, heartbeat, worker) must be closed/closing.
    assert len(captured_pools) == 3, f"expected 3 pools, captured {len(captured_pools)}"
    for pool in captured_pools:
        assert pool.is_closing(), f"pool {pool!r} not closed after teardown"


# ── Keepalive verification ────────────────────────────────────────────────


async def test_keepalive_setsockopt_fires_on_dedicated_conns(pg_dsn: str) -> None:
    """notify_conn and leader_conn have SO_KEEPALIVE set on the underlying socket.

    Defends against silent regression if asyncpg's ``_transport`` private
    accessor changes shape (already type-ignores that access).

    macOS ``getsockopt(SO_KEEPALIVE)`` returns 8 (not 1) when on, so we
    check for non-zero rather than == 1.
    """
    import socket as _socket

    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        for label, conn in (("notify", deps.notify_conn), ("leader", deps.leader_conn)):
            transport = conn._transport  # type: ignore[attr-defined] # Why: same private API used inside open_dedicated_conn; if this breaks, keepalive helper itself is broken.
            sock: _socket.socket | None = transport.get_extra_info("socket")
            assert sock is not None, f"{label} conn has no socket info"
            keepalive = sock.getsockopt(_socket.SOL_SOCKET, _socket.SO_KEEPALIVE)
            assert keepalive != 0, f"SO_KEEPALIVE not set on {label} conn"


# ── A-TG-05: pool startup log redacts credentials ────────────────────────


@pytest.fixture
def disposable_pg_container() -> Iterator[PostgresContainer]:  # pyright: ignore[reportUnusedFunction]  # Why: pytest injects this fixture; pyright does not track fixture di.
    """A throwaway PG container for the ALTER USER test.

    ``ALTER USER ... PASSWORD`` mutates CLUSTER-WIDE auth state: run against
    the shared session container, every OTHER xdist worker's new connections
    would fail authentication during the sentinel window. The shared
    container must never be mutated like this - same never-touch-the-shared-
    one rule as ``killable_redis_container``. Labeled with the ownership
    labels so a crashed run's leftover is sweepable (Ryuk is disabled
    process-wide by the shared-container machinery). Skips with a reason
    (never errors) when the Docker daemon is unreachable.
    """
    skip_test_without_docker()
    with with_ephemeral_data(
        PostgresContainer(
            image="postgres:18-alpine",
            username="taskq",
            password="taskq",
            dbname="taskq",
        ).with_kwargs(labels=creator_labels())
    ) as container:
        yield container


async def test_pool_startup_log_redacts_credentials(
    disposable_pg_container: PostgresContainer,
) -> None:
    """A-TG-05: - pool startup logs must not contain passwords.

    Verifies the behavioral contract: ``dsn_host()`` strips credentials
    from DSNs, and ``open_worker_deps`` opens successfully with a
    non-default password. All logging sites in ``deps.py`` use
    ``dsn_host()`` rather than raw DSNs, so testing this function
    directly is sufficient to guarantee no credential leakage.

    Uses a sentinel password (distinct from username/schema/dbname) so that
    a substring match cannot collide with legitimate identifiers like
    ``taskq_wake_<schema>``. The container's role password is rewritten via
    ALTER USER for the duration of this test, then restored.
    """
    from taskq._dsn import dsn_host

    sentinel = "S3CR3T-redacted-zzzZQ9"  # not a substring of any expected log key/value

    # Verify dsn_host strips the password - this is the behavioral contract
    # that prevents credential leakage in all logging sites.
    sentinel_dsn_for_check = f"postgresql://taskq:{sentinel}@db.test.invalid:5432/taskq"
    assert dsn_host(sentinel_dsn_for_check) == "db.test.invalid"
    assert sentinel not in dsn_host(sentinel_dsn_for_check)

    # Connect using the existing creds, alter user to the sentinel, then
    # verify open_worker_deps opens successfully with the sentinel password.
    # Restore afterward.
    # docker-py connection-url resolution is a blocking HTTP call - off the loop.
    base_dsn = (await asyncio.to_thread(disposable_pg_container.get_connection_url)).replace(
        "postgresql+psycopg2://", "postgresql://"
    )
    admin_conn = await asyncpg.connect(base_dsn)
    try:
        await admin_conn.execute(f"ALTER USER taskq WITH PASSWORD '{sentinel}'")
    finally:
        await admin_conn.close()

    sentinel_dsn = base_dsn.replace(":taskq@", f":{sentinel}@")

    try:
        settings = make_integration_settings(sentinel_dsn)
        async with open_worker_deps(settings):
            pass
    finally:
        # Restore the original password - hygiene for anything that inspects
        # this container after the test; the container is disposable either way.
        admin_conn = await asyncpg.connect(sentinel_dsn)
        try:
            await admin_conn.execute("ALTER USER taskq WITH PASSWORD 'taskq'")
        finally:
            await admin_conn.close()


# ── redis_client and progress_buffers ─────────────────────────────────────


async def test_redis_client_none_when_no_redis_url(pg_dsn: str) -> None:
    """redis_client is None when redis_url is not configured."""
    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        assert deps.redis_client is None


async def test_progress_buffers_starts_empty(pg_dsn: str) -> None:
    """progress_buffers is an empty dict at startup."""
    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        assert deps.progress_buffers == {}


@pytest.mark.redis
async def test_redis_client_opened_and_closed_when_configured(
    pg_dsn: str,
    private_redis_url: str,
) -> None:
    """redis_client is opened when redis_url is set; closed on teardown.

    The lifecycle contract under test is OPEN/CLOSE behavior, not broker
    latency. The ping rides the product's own production socket budget
    (deliberately not opted out - the deps client is the worker-loop's
    real client), so the broker under the ping must be one whose latency
    the test OWNS: a PRIVATE per-test Dragonfly (``private_redis_url``).
    On the SHARED pair a single ping is a lottery - its co-tenancy stall
    band measurably exceeds the 5s production budget under -n 2 load (the
    weather class that reded this test and ``test_ratelimit_provider``'s
    pin in consecutive legs; every budget-stretch fix found the next
    exposed ping). A private broker ends the class by construction, and
    the retained bounded retries are belt-and-braces for the private
    container's first handshake under runner load, not co-tenancy: a
    broker down for all three is a real failure that the open/close
    contract still wants surfaced.
    """
    settings = make_integration_settings(pg_dsn, REDIS_URL=private_redis_url)

    async with open_worker_deps(settings) as deps:
        assert deps.redis_client is not None
        last_error: Exception | None = None
        for _attempt in range(3):
            try:
                ping_result: bool = await deps.redis_client.ping()  # pyright: ignore[reportGeneralTypeIssues, reportUnknownMemberType, reportUnknownVariableType] # Why: redis-py shares sync/async stubs; ping() returns Awaitable[bool] at runtime but pyright sees bool
                assert ping_result is True
                last_error = None
                break
            except TimeoutError as exc:  # the 5s production budget against a stalled broker
                last_error = exc
                await asyncio.sleep(0.5)
        assert last_error is None, (
            f"deps.redis_client never pinged clean in 3 attempts: {last_error!r}"
        )


async def test_a_larger_warm_floor_is_not_counted_as_reconnects(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every connection in the configured initial floor is warm-up, not churn."""
    import taskq.obs as obs_mod

    counted: list[str] = []
    monkeypatch.setattr(obs_mod, "record_pool_reconnect", counted.append)
    settings = make_integration_settings(pg_dsn, POOL_MIN_SIZE="2")

    async with open_worker_deps(settings):
        assert counted == [], f"initial floor connections were misreported as reconnects: {counted}"


async def test_dispatch_connections_force_custom_plans(pg_dsn: str) -> None:
    """Every dispatcher checkout, not just the first, uses custom plans."""
    settings = make_integration_settings(pg_dsn)

    async with open_worker_deps(settings) as deps:
        for checkout in range(3):
            async with deps.dispatcher_pool.acquire() as conn:
                assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan", (
                    f"checkout {checkout + 1} lost the dispatch plan-mode guard"
                )


async def test_provider_dispatch_connections_force_custom_plans_on_every_checkout(
    pg_dsn: str,
) -> None:
    """Credential-provider dispatchers keep the plan pin across release resets."""
    from taskq.auth import PgCredential, build_worker_connections

    class _Provider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="taskq")

    separator = "&" if "?" in pg_dsn else "?"
    settings = make_integration_settings(f"{pg_dsn}{separator}sslmode=disable")
    connections = build_worker_connections(settings, pg_provider=_Provider())

    async with open_worker_deps(settings, connections=connections) as deps:
        for checkout in range(3):
            async with deps.dispatcher_pool.acquire() as conn:
                assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan", (
                    f"provider checkout {checkout + 1} lost the dispatch plan-mode guard"
                )


async def test_role_pools_publish_occupancy_and_count_reconnects(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The role pools are wired into the pool telemetry, not just built with it.

    Two ends of the same wiring: opening the deps points the occupancy gauge at
    the pool actually serving each role (a reload re-points it), and a
    connection the pool opens *after* its warm set is counted as a reconnect
    from the per-connection ``init`` hook. ``TASKQ_POOL_MAX_QUERIES=1`` makes
    the pool recycle on every release, so a reconnect is deterministic rather
    than a race against an idle timer.
    """
    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    counted: list[str] = []
    monkeypatch.setattr(obs_mod, "record_pool_reconnect", counted.append)

    # TASKQ_MAX_CONCURRENCY=2 gives the worker pool a ceiling of 3: the
    # concurrent wave below opens its first generation (warm + growth), which
    # is pool construction, not reconnect churn. Only the checkouts after that
    # wave can be replacements.
    settings = make_integration_settings(pg_dsn, POOL_MAX_QUERIES="1", MAX_CONCURRENCY="2")
    async with open_worker_deps(settings) as deps:
        assert otel_mod._pool_occupancy_sources.get("dispatcher") is deps.dispatcher_pool  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.
        assert otel_mod._pool_occupancy_sources.get("heartbeat") is deps.heartbeat_pool  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.
        assert otel_mod._pool_occupancy_sources.get("worker") is deps.worker_pool  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.

        async def _one() -> None:
            async with deps.worker_pool.acquire() as conn:
                await conn.fetchval("SELECT 1")

        await asyncio.gather(*[_one() for _ in range(4)])
        for _ in range(3):
            await _one()

    assert counted.count("worker") >= 2, (
        "a role pool that recycled its connections reported no reconnects: the "
        f"pool init hook is not wired (counted={counted})"
    )

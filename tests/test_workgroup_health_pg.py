"""The supervisor's DB health-check pool: credentials, rotation, release.

Two blocks, because this pool carries two independent contracts.

**Auth, rotation and release** (driven over faked connections). The
supervisor's health pool authenticates like the rest of the fleet: the
``[supervisor].health_pg_credential_provider`` override wins, then the
deployment-wide ``TASKQ_PG_CREDENTIAL_PROVIDER``, then the static DSN - and
``taskq.auth:USE_STATIC_CREDENTIALS`` deliberately selects the static DSN for a
split endpoint. A provider-backed pool is rebuilt on SIGHUP and on its
``ReloadSchedule`` so a Vault-issued username-bearing pair is replaced before
the lease expires; the replacement is opened and floor-probed before it is
published, so a failed rotation leaves the live pool serving. Release is LIFO:
rotation, pool, provider.

**The health verdict itself** (against a real server). ``last_seen_at`` is
written by PG (``clock_timestamp()``), so only the server clock can measure its
age: a supervisor whose clock runs ahead must not read a healthy child as stale
and kill it.
"""

import asyncio
import time
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.auth import (
    USE_STATIC_CREDENTIALS_REF,
    CredentialProviderResolutionError,
    PgCredential,
)
from taskq.exceptions import UnsupportedPostgresVersionError
from taskq.settings import TaskQSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker import (
    workgroup as workgroup_mod,  # pyright: ignore[reportPrivateImportUsage]  # Why: the namespace whose time binding must carry the clock-skew tripwire (patch where it is looked up).
)
from taskq.worker._supervisor_health_pool import (
    SupervisorHealthPool,
    open_supervisor_health_pool,
)
from taskq.worker.workgroup import (
    WorkerHealthConfig,
    WorkerSpec,
    _child_health_check,
    _ChildState,
)
from tests._health_pool_double import HealthPoolDouble, HealthProviderDouble
from tests._ns_patch import module_ns_proxy
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM

_MODULE = "tests.test_workgroup_health_pg"

#: The pool's endpoint for the precedence matrix. Never dialled: every pool is
#: a double.
_EXPLICIT_HEALTH_DSN = "postgresql://health@db.invalid:5432/taskq"
#: The endpoint the inherited arm resolves through ``TASKQ_PG_DSN``.
_INHERITED_HEALTH_DSN = "postgresql://health:health@inherited.invalid:5432/taskq"

#: Module-level providers the supervisor resolves by ``module:attr``: two
#: distinct instances so a test can tell which precedence arm authenticated.
DEPLOYMENT_PROVIDER = HealthProviderDouble()
SUPERVISOR_PROVIDER = HealthProviderDouble()
_DEPLOYMENT_REF = f"{_MODULE}:DEPLOYMENT_PROVIDER"
_SUPERVISOR_REF = f"{_MODULE}:SUPERVISOR_PROVIDER"


def provider_factory_without_a_return() -> None:
    """A factory whose missing ``return`` resolves to ``None``.

    The shape the resolver must refuse: silently falling back to the static
    DSN here authenticates a managed-identity deployment with a password and
    looks healthy until the first reconnect after the deploy.
    """


_NO_RETURN_REF = f"{_MODULE}:provider_factory_without_a_return"

NOT_A_PROVIDER = 5
"""A ref that resolves, but to something without ``get_pg_credential()``."""

_NOT_A_PROVIDER_REF = f"{_MODULE}:NOT_A_PROVIDER"


@pytest.fixture(autouse=True)
def _isolated_health_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reset the module-level providers and the knobs the matrix sets."""
    for provider in (DEPLOYMENT_PROVIDER, SUPERVISOR_PROVIDER):
        provider.credential = PgCredential(password="managed-identity-token")
        provider.fetch_calls = 0
        provider.close_calls = 0
        provider.hang = False
        provider.fail = False
        provider.events = None
    for name in (
        "TASKQ_PG_CREDENTIAL_PROVIDER",
        "TASKQ_RELOAD_INTERVAL",
        "TASKQ_PG_CONNECT_TIMEOUT",
        "TASKQ_POOL_MIN_SIZE",
    ):
        monkeypatch.delenv(name, raising=False)


class _PoolRecorder:
    """``asyncpg.create_pool`` replacement: hands out fresh doubles and records.

    Records the pools it built, the kwargs each was built with, and (in
    ``events``) the pool-side closes and terminations, so a test can assert
    both the pool's shape at the asyncpg boundary and the order resources were
    released in without reaching into the owner.
    """

    def __init__(self, *, server_version_num: int = SUITE_PG_SERVER_VERSION_NUM) -> None:
        self.pools: list[HealthPoolDouble] = []
        self.calls: list[dict[str, Any]] = []
        self.events: list[str] = []
        self._server_version_num = server_version_num

    async def __call__(self, *args: Any, **kwargs: Any) -> HealthPoolDouble:
        pool = HealthPoolDouble(server_version_num=self._server_version_num, events=self.events)
        self.pools.append(pool)
        self.calls.append(kwargs)
        return pool


def _record_pools(
    monkeypatch: pytest.MonkeyPatch,
    *,
    server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
) -> _PoolRecorder:
    """Route every pool build (static or provider-backed) to a recorder."""
    recorder = _PoolRecorder(server_version_num=server_version_num)
    monkeypatch.setattr(asyncpg, "create_pool", recorder)
    return recorder


async def _open_health_pool(
    monkeypatch: pytest.MonkeyPatch,
    *,
    provider_ref: str | None = None,
    health_pg_dsn: str | None = _EXPLICIT_HEALTH_DSN,
    schema: str | None = None,
    max_size: int = 2,
    server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
) -> tuple[SupervisorHealthPool, _PoolRecorder]:
    """Open the supervisor's health pool over recorded fakes."""
    recorder = _record_pools(monkeypatch, server_version_num=server_version_num)
    # The provider's own close joins the same log, so the release order is
    # asserted across both resources rather than per-counter.
    DEPLOYMENT_PROVIDER.events = recorder.events
    SUPERVISOR_PROVIDER.events = recorder.events
    health_pool = await open_supervisor_health_pool(
        health_pg_dsn=health_pg_dsn,
        health_pg_schema=schema,
        health_pg_direct_tls=None,
        health_pg_credential_provider=provider_ref,
        max_size=max_size,
    )
    return health_pool, recorder


# ── Which credential the health pool authenticates with ────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("explicit_dsn", "provider_ref", "deployment_ref", "expected"),
    [
        pytest.param(
            True, _SUPERVISOR_REF, _DEPLOYMENT_REF, "supervisor", id="explicit-endpoint-override"
        ),
        pytest.param(True, None, _DEPLOYMENT_REF, "deployment", id="explicit-endpoint-environment"),
        pytest.param(
            False, _SUPERVISOR_REF, _DEPLOYMENT_REF, "supervisor", id="inherited-endpoint-override"
        ),
        pytest.param(
            False, None, _DEPLOYMENT_REF, "deployment", id="inherited-endpoint-environment"
        ),
        pytest.param(True, None, None, "static", id="explicit-endpoint-static"),
        pytest.param(False, None, None, "static", id="inherited-endpoint-static"),
    ],
)
async def test_health_pool_auth_precedence(
    monkeypatch: pytest.MonkeyPatch,
    explicit_dsn: bool,
    provider_ref: str | None,
    deployment_ref: str | None,
    expected: str,
) -> None:
    """``[supervisor]`` override > ``TASKQ_PG_CREDENTIAL_PROVIDER`` > static DSN.

    The precedence is identical whether the pool has its own endpoint
    (``health_pg_dsn``) or inherits the workers', which is what makes a split
    deployment and a shared one behave the same way.
    """
    if deployment_ref is not None:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", deployment_ref)
    if not explicit_dsn:
        monkeypatch.setenv("TASKQ_PG_DSN", _INHERITED_HEALTH_DSN)

    health_pool, _recorder = await _open_health_pool(
        monkeypatch,
        provider_ref=provider_ref,
        health_pg_dsn=_EXPLICIT_HEALTH_DSN if explicit_dsn else None,
    )
    try:
        assert health_pool.provider_backed is (expected != "static")
        assert SUPERVISOR_PROVIDER.fetch_calls == (1 if expected == "supervisor" else 0)
        assert DEPLOYMENT_PROVIDER.fetch_calls == (1 if expected == "deployment" else 0)
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_static_sentinel_keeps_a_split_health_endpoint_on_the_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``USE_STATIC_CREDENTIALS`` selects the static DSN despite the environment.

    A deployment can run its workers on a managed identity while the health
    endpoint stays a fixed role; the sentinel is the only way to say that, and
    the deliberate choice is reported (redacted) rather than silent.
    """
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", _DEPLOYMENT_REF)

    with structlog.testing.capture_logs() as captured:
        health_pool, recorder = await _open_health_pool(
            monkeypatch, provider_ref=USE_STATIC_CREDENTIALS_REF
        )
        try:
            assert health_pool.provider_backed is False
            assert DEPLOYMENT_PROVIDER.fetch_calls == 0
            assert recorder.calls, "the static arm must still build a pool"
        finally:
            await health_pool.aclose()

    fallbacks = [e for e in captured if e["event"] == "credential-provider-static-fallback"]
    assert fallbacks, "the deliberate static selection was not reported"
    assert fallbacks[0]["service"] == "postgresql"
    assert fallbacks[0]["ref"] == USE_STATIC_CREDENTIALS_REF


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "explicit_dsn", [True, False], ids=["explicit-endpoint", "inherited-endpoint"]
)
async def test_static_override_allows_a_pinned_floor_with_a_deployment_provider(
    monkeypatch: pytest.MonkeyPatch, explicit_dsn: bool
) -> None:
    """The supervisor's static selection also governs pool-floor validation.

    A split health database may deliberately keep both a static credential and
    a maintained connection floor while the deployment-wide provider serves
    the workers. Validating the deployment ref before applying the supervisor
    override would reject that supported configuration before the pool opens.
    """
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", _DEPLOYMENT_REF)
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "1")
    if not explicit_dsn:
        monkeypatch.setenv("TASKQ_PG_DSN", _INHERITED_HEALTH_DSN)

    health_pool, recorder = await _open_health_pool(
        monkeypatch,
        provider_ref=USE_STATIC_CREDENTIALS_REF,
        health_pg_dsn=_EXPLICIT_HEALTH_DSN if explicit_dsn else None,
    )
    try:
        assert health_pool.provider_backed is False
        assert DEPLOYMENT_PROVIDER.fetch_calls == 0
        assert recorder.calls[0]["min_size"] == 1
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "provider_ref",
    [
        pytest.param(_NO_RETURN_REF, id="factory-returning-none"),
        pytest.param(_NOT_A_PROVIDER_REF, id="not-a-provider"),
        pytest.param("no_such_module_anywhere:PROVIDER", id="unimportable-module"),
    ],
)
async def test_health_pool_refuses_a_ref_that_cannot_authenticate(
    monkeypatch: pytest.MonkeyPatch, provider_ref: str
) -> None:
    """An unusable ref is fatal and builds nothing.

    A health check that degraded to the static DSN would look healthy until the
    first rotation, so the failure has to happen at startup, naming the ref.
    """
    recorder = _record_pools(monkeypatch)
    with pytest.raises(CredentialProviderResolutionError):
        await open_supervisor_health_pool(
            health_pg_dsn=_EXPLICIT_HEALTH_DSN,
            health_pg_schema=None,
            health_pg_direct_tls=None,
            health_pg_credential_provider=provider_ref,
            max_size=2,
        )
    assert recorder.calls == [], "a pool was opened before the ref was validated"


@pytest.mark.asyncio
async def test_hung_credential_fetch_is_bounded_by_the_connect_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A credential source that never answers cannot park supervisor startup.

    The fetch runs inside the factory, before asyncpg parses the DSN, so the
    operator's ``TASKQ_PG_CONNECT_TIMEOUT`` is the only budget covering it. The
    failure names the budget, never the credential.
    """
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "1")
    SUPERVISOR_PROVIDER.hang = True
    recorder = _record_pools(monkeypatch)

    with pytest.raises(TimeoutError) as timed_out:
        await open_supervisor_health_pool(
            health_pg_dsn=_EXPLICIT_HEALTH_DSN,
            health_pg_schema=None,
            health_pg_direct_tls=None,
            health_pg_credential_provider=_SUPERVISOR_REF,
            max_size=2,
        )

    assert "did not complete within 1.0s" in str(timed_out.value)
    assert "TASKQ_PG_CONNECT_TIMEOUT" in str(timed_out.value)
    assert recorder.calls == [], "asyncpg was reached before the credential arrived"
    assert SUPERVISOR_PROVIDER.fetch_calls == 1
    assert SUPERVISOR_PROVIDER.close_calls == 1, (
        "the provider resolved for the failed startup must be released"
    )


# ── The pool the supervisor builds ─────────────────────────────────────


@pytest.mark.asyncio
async def test_provider_backed_pool_carries_the_supervisors_bounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Provider-backed pools keep the health pool's bounds, not asyncpg's.

    A rotation must not silently widen the query budget, drop the warm-up
    connection, or pin a maintained floor that could never rotate onto a fresh
    credential.
    """
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "7")
    health_pool, recorder = await _open_health_pool(
        monkeypatch, provider_ref=_SUPERVISOR_REF, max_size=3
    )
    try:
        (kwargs,) = recorder.calls
        assert kwargs["command_timeout"] == 5.0
        assert kwargs["init_size"] == 1
        assert kwargs["max_size"] == 3
        assert kwargs["min_size"] == 0
        assert kwargs["timeout"] == 7.0
        assert callable(kwargs["password"]), "the token must refresh per physical connection"
        assert "user" not in kwargs, "a token credential keeps the DSN's user"
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("provider_backed", [True, False], ids=["provider", "static"])
async def test_pinned_pool_floor_follows_the_authentication_mode(
    monkeypatch: pytest.MonkeyPatch, provider_backed: bool
) -> None:
    """``TASKQ_POOL_MIN_SIZE`` is honoured statically and refused with a provider.

    A maintained floor pins a connection that never expires, so it never
    re-authenticates with a freshly fetched credential - fatal on the
    provider-backed arm, and a warm connection on the static one. The refusal
    also releases the provider already resolved for the pool: a refused
    configuration must not leak the credential source.
    """
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "2")
    if provider_backed:
        recorder = _record_pools(monkeypatch)
        with pytest.raises(ValueError, match="TASKQ_POOL_MIN_SIZE"):
            await open_supervisor_health_pool(
                health_pg_dsn=_EXPLICIT_HEALTH_DSN,
                health_pg_schema=None,
                health_pg_direct_tls=None,
                health_pg_credential_provider=_SUPERVISOR_REF,
                max_size=3,
            )
        assert recorder.calls == []
        assert SUPERVISOR_PROVIDER.close_calls == 1, (
            "the provider resolved for the refused pool was never released"
        )
        return

    health_pool, recorder = await _open_health_pool(monkeypatch, max_size=3)
    try:
        (kwargs,) = recorder.calls
        assert kwargs["min_size"] == 2
        assert kwargs["init_size"] == 2, "the warm-up count meets the floor (asyncpg requires it)"
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_health_query_reads_the_supervisors_health_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``health_pg_schema`` reaches the pool's serving surface, not just the DSN."""
    health_pool, _recorder = await _open_health_pool(monkeypatch, schema="health_checks")
    try:
        assert health_pool.schema == "health_checks"
    finally:
        await health_pool.aclose()


# ── Rotation: swap on success, keep serving on failure ─────────────────


@pytest.mark.asyncio
async def test_static_pool_does_not_arm_a_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    """A static-DSN pool is never rebuilt on the reload interval or a trigger.

    There is no credential to rotate and the settings are frozen for the
    process's life, so a rebuild would only churn connections (and briefly run
    two pools) on every fleet-wide ``TASKQ_RELOAD_INTERVAL`` tick.
    """
    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "0.05")
    health_pool, recorder = await _open_health_pool(monkeypatch)
    try:
        health_pool.request_reload()
        # Nothing can signal "the rotation did not run", so the assertion is a
        # bounded settle; an armed loop would rebuild within a few intervals.
        with pytest.raises(AssertionError):
            await wait_for_condition(
                lambda: len(recorder.pools) > 1,
                description="a static pool rebuild",
                timeout=0.3,
            )
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_reload_trigger_publishes_the_replacement_and_closes_the_displaced_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rotation swaps a fully built pool in and drains the one it replaced.

    The configured ``TASKQ_RELOAD_INTERVAL`` is the rotation's cadence, which
    the reload event carries as ``next_interval`` - that is also the only
    externally visible proof the interval reached the schedule.
    """
    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "90")
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        first = recorder.pools[0]
        with structlog.testing.capture_logs() as captured:
            health_pool.request_reload()
            # The rotation's report lands after the pool is published and the
            # displaced one is closed, so the report is part of the settle
            # condition - asserting it straight after the pool swap races the
            # loop's own next step.
            await wait_for_condition(
                lambda: (
                    len(recorder.pools) == 2
                    and first.closed
                    and any(e["event"] == "credentials-reloaded" for e in captured)
                ),
                description="the rotation to publish and report its replacement pool",
            )

        assert health_pool.pool is recorder.pools[1]
        assert first.close_calls == 1
        assert first.terminated is False
        reloaded = [e for e in captured if e["event"] == "credentials-reloaded"]
        assert reloaded, "the rotation did not report its success"
        assert reloaded[0]["role"] == "workgroup-health"
        assert reloaded[0]["cause"] == "trigger"
        assert reloaded[0]["next_interval"] == 90.0
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_rotation_drain_emits_drain_lifecycle_events_distinct_from_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Displacing a live pool during rotation logs the ``drain`` event family
    (``pool-draining``, and ``pool-drain-timeout-terminating`` on timeout rather
    than ``pool-teardown-close-timeout-terminating``)."""
    import taskq.worker._supervisor_health_pool as health_pool_mod

    monkeypatch.setattr(health_pool_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        first = recorder.pools[0]
        with structlog.testing.capture_logs() as captured:
            health_pool.request_reload()
            await wait_for_condition(
                lambda: len(recorder.pools) == 2 and first.closed,
                description="the rotation to drain the displaced pool",
            )

        draining = [e for e in captured if e["event"] == "pool-draining"]
        assert len(draining) == 1
        assert draining[0]["pool"] == "workgroup-health"

        # A hung drain on the next rotation must classify as a drain timeout,
        # not a final-shutdown teardown timeout.
        second = recorder.pools[1]
        second.close_wait.clear()
        with structlog.testing.capture_logs() as timeout_logs:
            health_pool.request_reload()
            await wait_for_condition(
                lambda: len(recorder.pools) == 3 and second.terminated,
                description="the hung displaced pool to be terminated after drain timeout",
            )

        assert any(
            e["event"] == "pool-drain-timeout-terminating" and e["pool"] == "workgroup-health"
            for e in timeout_logs
        ), f"expected pool-drain-timeout-terminating, got {[e['event'] for e in timeout_logs]}"
        assert not any(
            e["event"] == "pool-teardown-close-timeout-terminating" for e in timeout_logs
        )
    finally:
        for pool in recorder.pools:
            pool.close_wait.set()
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_rotations_replace_one_active_schedule_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every rotation replaces the health factory's existing lease entry;
    rebuilding the factory itself would accumulate one dead entry per tick."""
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    # The private map is the resource being measured: its size must return to
    # one after every generation, not grow with the number of rotations.
    active_leases = health_pool._schedule._active_leases  # pyright: ignore[reportPrivateUsage]
    try:
        assert len(active_leases) == 1
        for generation in (2, 3):
            displaced = recorder.pools[-1]
            health_pool.request_reload()
            await wait_for_condition(
                lambda generation=generation, displaced=displaced: (
                    len(recorder.pools) == generation and displaced.closed
                ),
                description=f"health-pool generation {generation} to finish rotating",
            )
            assert len(active_leases) == 1
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_lease_schedule_rotates_the_health_pool_without_a_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Vault-style lease drives a fresh health-pool generation at half its TTL.

    This covers the scheduled path, not just the trigger: the factory must record
    the issued lease on the same schedule the supervisor's rotation loop reads.
    """
    SUPERVISOR_PROVIDER.credential = PgCredential(
        username="vault-generation-a", password="lease-a", lease_duration=0.2
    )
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        first = recorder.pools[0]
        SUPERVISOR_PROVIDER.credential = PgCredential(
            username="vault-generation-b", password="lease-b", lease_duration=0.2
        )
        with structlog.testing.capture_logs() as captured:
            await wait_for_condition(
                lambda: any(e["event"] == "credentials-reloaded" for e in captured),
                description="the lease-scheduled health-pool rotation to finish",
            )

        assert len(recorder.pools) == 2
        assert first.closed
        assert health_pool.pool is recorder.pools[1]
        assert recorder.calls[1]["user"] == "vault-generation-b"
        reloaded = [e for e in captured if e["event"] == "credentials-reloaded"]
        assert len(reloaded) == 1
        assert reloaded[0]["cause"] == "schedule"
        assert reloaded[0]["next_interval"] == pytest.approx(0.1)
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_failed_reload_keeps_the_live_pool_serving_and_the_next_one_recovers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed rotation must not leave health checks without a pool.

    The live pool keeps serving, the failure is reported with its cause, and
    the loop is still armed: the next trigger rotates successfully and drains
    the pool that served throughout the outage.
    """
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        first = recorder.pools[0]
        SUPERVISOR_PROVIDER.fail = True
        with structlog.testing.capture_logs() as captured:
            health_pool.request_reload()
            await wait_for_condition(
                lambda: any(e["event"] == "credentials-reload-failed" for e in captured),
                description="the failed rotation to be reported",
            )

        assert health_pool.pool is first, "a failed rotation displaced the serving pool"
        assert first.closed is False

        SUPERVISOR_PROVIDER.fail = False
        health_pool.request_reload()
        await wait_for_condition(
            lambda: len(recorder.pools) == 2 and first.closed,
            description="the next rotation to recover",
        )
        assert health_pool.pool is recorder.pools[1]

        failure = next(e for e in captured if e["event"] == "credentials-reload-failed")
        assert failure["role"] == "workgroup-health"
        assert failure["cause"] == "trigger"
        assert "credential source unavailable" in failure["error"]
    finally:
        await health_pool.aclose()


@pytest.mark.asyncio
async def test_failed_replacement_capability_check_closes_only_the_refused_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replacement that opens but fails its capability probe never serves.

    Opening and probing are separate failure boundaries: the refused
    replacement must be closed, while the pool that was already serving stays
    published and open for health checks.
    """
    import taskq.worker._supervisor_health_pool as health_pool_mod

    real_probe = health_pool_mod.probe_pg_capabilities
    probe_calls = 0

    async def fail_replacement_probe(*args: Any, **kwargs: Any) -> Any:
        nonlocal probe_calls
        probe_calls += 1
        if probe_calls == 2:
            raise RuntimeError("replacement endpoint cannot serve health checks")
        return await real_probe(*args, **kwargs)

    monkeypatch.setattr(health_pool_mod, "probe_pg_capabilities", fail_replacement_probe)
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        first = recorder.pools[0]
        with structlog.testing.capture_logs() as captured:
            health_pool.request_reload()
            await wait_for_condition(
                lambda: any(e["event"] == "credentials-reload-failed" for e in captured),
                description="the refused replacement to be reported",
            )

        assert len(recorder.pools) == 2
        replacement = recorder.pools[1]
        assert replacement.close_calls == 1
        assert replacement.closed is True
        assert health_pool.pool is first
        assert first.closed is False
        assert not any(e["event"] == "pool-draining" for e in captured), (
            "a refused replacement never served traffic and must not be logged as a live-pool drain"
        )
    finally:
        await health_pool.aclose()


# ── Release: LIFO, and held against cancellation ───────────────────────


@pytest.mark.asyncio
async def test_release_waits_for_an_interrupted_replacement_before_closing_the_live_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown during a rotation reaps that rotation before releasing its pool.

    The interrupted build owns a replacement that is not published yet. Its
    bounded close must finish before the live pool and provider are released;
    otherwise shutdown leaves an unreachable pool behind.
    """
    import taskq.worker._supervisor_health_pool as health_pool_mod

    real_probe = health_pool_mod.probe_pg_capabilities
    replacement_probe_started = asyncio.Event()
    probe_calls = 0
    recorder = _PoolRecorder()

    async def interruptible_probe(*args: Any, **kwargs: Any) -> Any:
        nonlocal probe_calls
        probe_calls += 1
        if probe_calls == 1:
            return await real_probe(*args, **kwargs)
        replacement = recorder.pools[1]
        replacement.close_wait.clear()
        replacement_probe_started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(health_pool_mod, "probe_pg_capabilities", interruptible_probe)
    monkeypatch.setattr(asyncpg, "create_pool", recorder)
    SUPERVISOR_PROVIDER.events = recorder.events
    health_pool = await open_supervisor_health_pool(
        health_pg_dsn=_EXPLICIT_HEALTH_DSN,
        health_pg_schema=None,
        health_pg_direct_tls=None,
        health_pg_credential_provider=_SUPERVISOR_REF,
        max_size=2,
    )
    first, replacement = recorder.pools[0], None
    release_task: asyncio.Task[None] | None = None
    try:
        health_pool.request_reload()
        await asyncio.wait_for(replacement_probe_started.wait(), timeout=5.0)
        replacement = recorder.pools[1]

        release_task = asyncio.create_task(health_pool.aclose())
        await wait_for_condition(
            lambda: replacement.close_calls == 1,
            description="the interrupted replacement to start closing",
        )
        assert first.close_calls == 0
        assert SUPERVISOR_PROVIDER.close_calls == 0

        replacement.close_wait.set()
        await asyncio.wait_for(release_task, timeout=5.0)
    finally:
        if replacement is not None:
            replacement.close_wait.set()
        if release_task is None:
            await health_pool.aclose()
        else:
            await asyncio.wait_for(release_task, timeout=5.0)

    assert replacement is not None
    assert replacement.closed
    assert first.closed
    assert SUPERVISOR_PROVIDER.close_calls == 1
    assert recorder.events == ["pool-close", "pool-close", "provider-close"]


@pytest.mark.asyncio
async def test_release_stops_the_rotation_then_closes_the_pool_then_the_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The release order is rotation, pool, provider - and it is idempotent.

    A surviving rotation would rebuild a pool teardown had already closed; a
    provider released before its pool would lose the session the connections
    authenticated with.
    """
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    assert recorder.events == []

    await health_pool.aclose()

    assert recorder.events == ["pool-close", "provider-close"]
    assert health_pool.pool is None
    assert SUPERVISOR_PROVIDER.close_calls == 1

    # Idempotent: a second release closes nothing again.
    await health_pool.aclose()
    assert recorder.events == ["pool-close", "provider-close"]

    # The rotation is gone. Nothing can signal "it did not run", so the
    # assertion is a bounded settle: a live loop would rebuild immediately on
    # the trigger this sets.
    health_pool.request_reload()
    with pytest.raises(AssertionError):
        await wait_for_condition(
            lambda: len(recorder.pools) > 1,
            description="a pool rebuild after release",
            timeout=0.2,
        )


@pytest.mark.asyncio
async def test_release_closes_resources_when_the_rotation_task_has_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed rotation task must not strand the live pool and provider.

    Reaping an already-failed task re-raises its exception. That failure still
    has to unwind the resources the supervisor owns before it reaches the
    caller; otherwise a reporting failure during rotation skips every close.
    """
    rotation_reported = asyncio.Event()

    def fail_success_report(event: str, **_fields: Any) -> None:
        assert event == "credentials-reloaded"
        rotation_reported.set()
        raise RuntimeError("rotation completion reporting failed")

    monkeypatch.setattr("taskq._reload_loop.logger", SimpleNamespace(info=fail_success_report))
    health_pool, recorder = await _open_health_pool(monkeypatch, provider_ref=_SUPERVISOR_REF)
    try:
        health_pool.request_reload()
        await asyncio.wait_for(rotation_reported.wait(), timeout=5.0)

        with pytest.raises(RuntimeError, match="rotation completion reporting failed"):
            await health_pool.aclose()

        assert recorder.events == ["pool-close", "pool-close", "provider-close"]
        assert all(pool.closed for pool in recorder.pools)
        assert health_pool.pool is None
        assert SUPERVISOR_PROVIDER.close_calls == 1
    finally:
        if health_pool.pool is not None:
            await health_pool.aclose()


@pytest.mark.asyncio
async def test_refused_startup_pool_is_released_before_its_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A below-floor endpoint refuses boot and leaks neither the pool nor the provider."""
    recorder = _record_pools(monkeypatch, server_version_num=SUITE_PG_SERVER_VERSION_NUM - 1)
    SUPERVISOR_PROVIDER.events = recorder.events

    with pytest.raises(UnsupportedPostgresVersionError):
        await open_supervisor_health_pool(
            health_pg_dsn=_EXPLICIT_HEALTH_DSN,
            health_pg_schema=None,
            health_pg_direct_tls=None,
            health_pg_credential_provider=_SUPERVISOR_REF,
            max_size=2,
        )

    assert recorder.events == ["pool-close", "provider-close"]
    assert recorder.pools[0].terminated is False
    assert SUPERVISOR_PROVIDER.close_calls == 1


@pytest.mark.asyncio
async def test_release_completes_while_the_caller_is_being_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled supervisor must still release the pool and its provider.

    Cancellation is delivered at the next await, so a release written as plain
    sequential awaits loses everything after the first one. The initial SIGHUP
    forward makes that concrete: cancelling the reload task raises
    ``CancelledError`` from the reap, and a release that let it escape would
    leave the pool and the provider open for the life of the interpreter.
    """
    health_pool, recorder = await _open_health_pool(
        monkeypatch, provider_ref=_SUPERVISOR_REF, max_size=1
    )

    async def release() -> None:
        await health_pool.aclose()

    release_task = asyncio.create_task(release())
    # One loop turn lets the release reach its first await, where the
    # cancellation can be absorbed instead of abandoning the teardown.
    await asyncio.sleep(0)
    release_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await release_task

    assert recorder.events == ["pool-close", "provider-close"]
    assert SUPERVISOR_PROVIDER.close_calls == 1


# ── The health verdict itself, against a real server ───────────────────


async def _seed_worker_row(
    pool: asyncpg.Pool, schema: str, *, age: timedelta
) -> tuple[int, str, UUID]:
    """Insert a workers row whose ``last_seen_at`` is *age* old by the SERVER
    clock, in its own fresh workgroup instance; return (pid, label, instance)."""
    wg_instance, label, pid = new_uuid(), "w1", 4242
    async with pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".workers '  # noqa: S608  # Why: schema validated against _IDENT_RE by the module fixtures.
            "(id, workgroup_instance, worker_label, pid, hostname, queues, last_seen_at) "
            "VALUES ($1, $2, $3, $4, 'supervisor-test', ARRAY['default'], clock_timestamp() - $5::interval)",
            new_uuid(),
            wg_instance,
            label,
            pid,
            age,
        )
    return pid, label, wg_instance


async def _verdict(
    pool: asyncpg.Pool,
    schema: str,
    pid: int,
    label: str,
    wg_instance: UUID,
    stale_after: float,
    monkeypatch: pytest.MonkeyPatch,
) -> bool:
    """Run one health check with the supervisor's Python clock skewed a full
    day ahead - unguarded this inflates the age by 86400 s and kills a healthy
    child."""
    real_time = time.time
    # Patch where the name is looked up - the workgroup module's own ``time``
    # binding (the supervisor clock a regression would read there) - not
    # through to the global time module (tests/_ns_patch.py).
    monkeypatch.setattr(
        workgroup_mod, "time", module_ns_proxy(time, time=lambda: real_time() + 86_400)
    )
    child = _ChildState(spec=WorkerSpec(name=label, queues=["q"]))
    # Why: _child_health_check reads child.process.pid for the identity check
    # (workgroup.py); a bare pid-carrying stub satisfies exactly that read.
    child.process = cast(asyncio.subprocess.Process, SimpleNamespace(pid=pid))
    return await _child_health_check(
        child, pool, schema, WorkerHealthConfig(enabled=True, stale_after=stale_after), wg_instance
    )


@pytest.mark.integration
async def test_healthy_child_survives_python_clock_skew(
    module_pg_pool: asyncpg.Pool,
    settings: TaskQSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A child whose server-side age (30 s) is well under stale_after (60 s)
    must read healthy even when the supervisor's clock is a day ahead."""
    pid, label, wg_instance = await _seed_worker_row(
        module_pg_pool, settings.schema_name, age=timedelta(seconds=30)
    )
    verdict = await _verdict(
        module_pg_pool,
        settings.schema_name,
        pid,
        label,
        wg_instance,
        stale_after=60.0,
        monkeypatch=monkeypatch,
    )
    assert verdict is True


@pytest.mark.integration
async def test_stale_child_flagged_with_python_clock_skew(
    module_pg_pool: asyncpg.Pool,
    settings: TaskQSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A child whose server-side age (90 s) exceeds stale_after (60 s) must
    be flagged unhealthy regardless of the supervisor's clock skew."""
    pid, label, wg_instance = await _seed_worker_row(
        module_pg_pool, settings.schema_name, age=timedelta(seconds=90)
    )
    verdict = await _verdict(
        module_pg_pool,
        settings.schema_name,
        pid,
        label,
        wg_instance,
        stale_after=60.0,
        monkeypatch=monkeypatch,
    )
    assert verdict is False


@pytest.mark.integration
async def test_provider_backed_health_pool_authenticates_and_reads_a_heartbeat(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The health pool authenticates with the credential the provider issues.

    The endpoint DSN carries no userinfo, and the provider returns the
    user/password pair the fixture's DSN had: a pool that quietly fell back to
    the DSN could not authenticate at all, so reading a seeded heartbeat
    through it proves the provider path end to end - resolution, the factory's
    kwargs, PG's own authentication, and the health query.
    """
    from urllib.parse import urlparse, urlunparse

    parsed = urlparse(module_pg_schema.pg_dsn)
    user = parsed.username or ""
    password = parsed.password or ""
    query = "sslmode=disable" if not parsed.query else f"{parsed.query}&sslmode=disable"
    dsn_without_credentials = urlunparse(
        parsed._replace(netloc=parsed.netloc.split("@")[-1], query=query)
    )

    health_provider = HealthProviderDouble()
    health_provider.credential = PgCredential(username=user, password=password)
    monkeypatch.setattr(f"{_MODULE}.PROVIDER_FOR_LIVE_ENDPOINT", health_provider, raising=False)
    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "300")

    health_pool = await open_supervisor_health_pool(
        health_pg_dsn=dsn_without_credentials,
        health_pg_schema=module_pg_schema.schema_name,
        health_pg_direct_tls=None,
        health_pg_credential_provider=f"{_MODULE}:PROVIDER_FOR_LIVE_ENDPOINT",
        max_size=2,
    )
    try:
        assert health_pool.provider_backed is True
        assert health_provider.fetch_calls >= 1

        pid, label, wg_instance = await _seed_worker_row(
            module_pg_pool, module_pg_schema.schema_name, age=timedelta(seconds=1)
        )
        pool = health_pool.pool
        assert pool is not None
        verdict = await _child_health_check(
            _ChildState(
                spec=WorkerSpec(name=label, queues=["default"]),
                process=cast(asyncio.subprocess.Process, SimpleNamespace(pid=pid)),
            ),
            pool,
            health_pool.schema,
            WorkerHealthConfig(enabled=True, stale_after=60.0),
            wg_instance,
        )
        assert verdict is True
    finally:
        await health_pool.aclose()

    assert health_provider.close_calls == 1

"""Tests for taskq.vault - HashiCorp Vault dynamic DB credential providers.

Uses a fake hvac client (no real Vault calls) to verify the provider
implementation. Requires the ``[vault]`` extra (hvac); skips when the
extra is not installed.
"""

from __future__ import annotations

import inspect
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import structlog

pytest.importorskip("hvac", reason="requires taskq[vault]")

import hvac.exceptions

from taskq.auth import (
    PgCredential,
    PgCredentialProvider,
    RedisCredential,
    RedisCredentialProvider,
    make_pg_pool_factory,
    make_redis_client_factory,
)
from taskq.vault import (
    VaultDynamicDbProvider,
    VaultDynamicProvider,
    VaultDynamicRedisProvider,
)

# ── Fake hvac client ───────────────────────────────────────────────────


pytestmark = [pytest.mark.vault]


def _fake_hvac_client(username: str = "v-root-dyn-user-abc", password: str = "dyn-pw-xyz") -> Any:  # noqa: S107  # Why: test fixture password, not a real credential.
    """Build a fake hvac client whose generate_credentials returns a canned pair."""
    client = MagicMock()
    client.secrets.database.generate_credentials.return_value = {
        "data": {"username": username, "password": password}
    }
    return client


# ── VaultDynamicDbProvider ─────────────────────────────────────────────


async def test_vault_provider_returns_dynamic_username_and_password() -> None:
    """VaultDynamicDbProvider returns a PgCredential with both username and password."""
    client = _fake_hvac_client(username="v-user-123", password="v-pw-456")
    provider = VaultDynamicDbProvider(client, role="taskq-readonly")
    result = await provider.get_pg_credential()
    assert isinstance(result, PgCredential)
    assert result.username == "v-user-123"
    assert result.password == "v-pw-456"


async def test_vault_provider_calls_generate_credentials_with_role() -> None:
    """The provider calls generate_credentials with the role name and mount_point."""
    client = _fake_hvac_client()
    provider = VaultDynamicDbProvider(client, role="my-role", mount_point="db")
    await provider.get_pg_credential()
    client.secrets.database.generate_credentials.assert_called_once_with(
        name="my-role", mount_point="db"
    )


async def test_vault_provider_default_mount_point() -> None:
    """The default mount_point is 'database'."""
    client = _fake_hvac_client()
    provider = VaultDynamicDbProvider(client, role="my-role")
    await provider.get_pg_credential()
    client.secrets.database.generate_credentials.assert_called_once_with(
        name="my-role", mount_point="database"
    )


async def test_vault_provider_fetches_fresh_creds_each_call() -> None:
    """Each call to get_pg_credential fetches a fresh credential pair."""
    client = _fake_hvac_client()
    provider = VaultDynamicDbProvider(client, role="my-role")
    await provider.get_pg_credential()
    await provider.get_pg_credential()
    assert client.secrets.database.generate_credentials.call_count == 2


def test_vault_provider_protocol_matching() -> None:
    """VaultDynamicDbProvider satisfies PgCredentialProvider at runtime."""
    provider = VaultDynamicDbProvider(_fake_hvac_client(), role="my-role")
    assert isinstance(provider, PgCredentialProvider)


# ── Error paths ────────────────────────────────────────────────────────


async def test_vault_provider_propagates_hvac_error() -> None:
    """An hvac error from generate_credentials propagates unchanged through
    asyncio.to_thread - callers must see the real Vault failure, not a wrapper -
    and emits a redacted ``vault-credential-fetch-failed`` event naming the
    service, role, and mount without the exception's text."""
    client = _fake_hvac_client()
    client.secrets.database.generate_credentials.side_effect = hvac.exceptions.VaultError(
        "permission denied for secret-vault-token-DO-NOT-LOG"
    )
    provider = VaultDynamicDbProvider(client, role="my-role", mount_point="custom-db")
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(hvac.exceptions.VaultError),
    ):
        await provider.get_pg_credential()

    failure_events = [
        log
        for log in logs
        if log.get("event") == "vault-credential-fetch-failed"
        and log.get("service") == "postgres"
        and log.get("role") == "my-role"
        and log.get("mount_point") == "custom-db"
        and log.get("error_type") == "VaultError"
    ]
    assert failure_events, f"expected a redacted vault-credential-fetch-failed event, got {logs!r}"
    assert "secret-vault-token-DO-NOT-LOG" not in repr(logs)


async def test_vault_provider_none_response_raises_contextual_error() -> None:
    """A ``None`` response from generate_credentials raises a contextual
    RuntimeError naming the service and the mount/creds/role path, with a
    redacted ``vault-credential-response-invalid`` event (reason
    ``empty_response``)."""
    client = _fake_hvac_client()
    client.secrets.database.generate_credentials.return_value = None
    provider = VaultDynamicDbProvider(client, role="my-role", mount_point="custom-db")
    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(RuntimeError, match=r"postgres.*custom-db/creds/my-role"),
    ):
        await provider.get_pg_credential()

    invalid_events = [
        log for log in logs if log.get("event") == "vault-credential-response-invalid"
    ]
    assert invalid_events and invalid_events[0]["reason"] == "empty_response"


# ── Pool factory integration (username+password are one lease) ────────


def _fake_hvac_client_with_distinct_leases() -> Any:
    """Fake hvac client issuing a NEW username/password lease per call -
    exactly what Vault's database secrets engine does."""
    client = MagicMock()
    counter = {"n": 0}

    def _generate(name: str, mount_point: str) -> dict[str, Any]:
        counter["n"] += 1
        n = counter["n"]
        return {
            "lease_id": f"database/creds/{name}/lease-{n}",
            "lease_duration": 3600,
            "renewable": True,
            "data": {"username": f"v-{name}-{n}", "password": f"pw-{n}"},
        }

    client.secrets.database.generate_credentials.side_effect = _generate
    return client


async def _resolve_password(value: Any) -> str:
    """Resolve ``password=`` the way asyncpg's ``_connect_addr`` does."""
    result = value() if callable(value) else value
    if inspect.isawaitable(result):
        result = await result
    return str(result)


async def test_pool_factory_hands_every_connection_the_pinned_lease_password() -> None:
    """A pool built on a Vault lease pins ``user=`` to that lease's username;
    every physical connection asyncpg opens must authenticate with THAT
    lease's password. Re-fetching per connection would burn a new lease
    each time and hand asyncpg a password for a username the pool was
    never built with."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicDbProvider(client, role="taskq")
    factory = make_pg_pool_factory("postgresql://ignored@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    kwargs = mock_create.call_args.kwargs
    assert kwargs["user"] == "v-taskq-1"
    # Pool creation, growth and idle-recycle replacement: three physical connections.
    for _ in range(3):
        assert await _resolve_password(kwargs["password"]) == "pw-1"
    assert client.secrets.database.generate_credentials.call_count == 1


async def test_pool_rebuild_takes_a_fresh_lease() -> None:
    """Rebuilding the pool (SIGHUP / reload_credentials re-invoking the factory)
    is the rotation point: it takes a fresh lease and pins its username."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicDbProvider(client, role="taskq")
    factory = make_pg_pool_factory("postgresql://ignored@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()
        await factory()

    first, second = (call.kwargs for call in mock_create.call_args_list)
    assert (first["user"], await _resolve_password(first["password"])) == ("v-taskq-1", "pw-1")
    assert (second["user"], await _resolve_password(second["password"])) == ("v-taskq-2", "pw-2")
    assert client.secrets.database.generate_credentials.call_count == 2


async def test_vault_provider_logs_issued_lease_without_password() -> None:
    """Each issued lease is reported with the TTL Vault granted and the
    username - the facts an operator needs to size the reload schedule and to
    trace a later auth failure to an expired lease - and never the password."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicDbProvider(client, role="taskq")
    with structlog.testing.capture_logs() as logs:
        await provider.get_pg_credential()
    entry = next(log for log in logs if log["event"] == "vault-lease-issued")
    assert entry["username"] == "v-taskq-1"
    assert entry["lease_id"] == "database/creds/taskq/lease-1"
    assert entry["lease_duration"] == 3600
    assert "pw-1" not in repr(entry)


# ── The granted lease rides on the credential ─────────────────────────


async def test_vault_credential_carries_the_granted_lease_duration() -> None:
    """The TTL Vault granted is reported on the credential itself, which is
    what a consumer's rebuild schedule is derived from; the provider keeps
    the same value as last_lease_duration for an operator's own checks."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicDbProvider(client, role="taskq")
    assert provider.last_lease_duration is None
    credential = await provider.get_pg_credential()
    assert credential.lease_duration == 3600.0
    assert provider.last_lease_duration == 3600.0


@pytest.mark.parametrize("raw", [0, None, "3600", True])
async def test_vault_credential_reports_no_lease_when_vault_granted_none(raw: object) -> None:
    """A ``lease_duration`` of 0 is Vault's "no lease" (a static role), an
    absent or malformed one is a response shape the provider does not know:
    neither is a TTL to schedule a rebuild from, so the credential carries
    none rather than a number it is not."""
    client = MagicMock()
    response: dict[str, Any] = {"data": {"username": "v-u", "password": "v-p"}}
    if raw is not None:
        response["lease_duration"] = raw
    client.secrets.database.generate_credentials.return_value = response
    provider = VaultDynamicDbProvider(client, role="taskq")
    credential = await provider.get_pg_credential()
    assert credential.lease_duration is None
    assert provider.last_lease_duration is None


async def test_pool_built_on_a_vault_lease_derives_its_rebuild_cadence() -> None:
    """End to end through the real provider and the real factory: the pool's
    schedule rebuilds at half the TTL Vault granted."""
    from taskq.auth import ReloadSchedule

    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicDbProvider(client, role="taskq")
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory(
        "postgresql://ignored:ignored@host/db", provider, reload_schedule=schedule
    )
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
    assert schedule.interval == 1800.0
    assert schedule.derived is True


# ── VaultDynamicRedisProvider & VaultDynamicProvider ───────────────────


async def test_vault_redis_provider_returns_dynamic_credential_and_logs_without_password() -> None:
    """VaultDynamicRedisProvider issues a RedisCredential carrying username, password,
    and lease_duration, tracks last_lease_duration, and logs without leaking password."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicRedisProvider(client, role="taskq-redis", mount_point="redis-db")
    assert isinstance(provider, RedisCredentialProvider)
    assert provider.last_lease_duration is None

    with structlog.testing.capture_logs() as logs:
        cred = await provider.get_redis_credential()

    assert cred == RedisCredential(
        username="v-taskq-redis-1",
        password="pw-1",
        lease_duration=3600.0,
    )
    assert provider.last_lease_duration == 3600.0
    client.secrets.database.generate_credentials.assert_called_once_with(
        name="taskq-redis", mount_point="redis-db"
    )
    entry = next(log for log in logs if log["event"] == "vault-lease-issued")
    assert entry["service"] == "redis"
    assert entry["role"] == "taskq-redis"
    assert entry["mount_point"] == "redis-db"
    assert entry["username"] == "v-taskq-redis-1"
    assert entry["lease_duration"] == 3600
    assert "pw-1" not in repr(entry)


async def test_vault_redis_provider_end_to_end_through_make_redis_client_factory() -> None:
    """make_redis_client_factory validates one Vault Redis lease at build time and
    adapts the provider so every reconnect fetches a fresh lease of its own."""
    client = _fake_hvac_client_with_distinct_leases()
    provider = VaultDynamicRedisProvider(client, role="taskq-redis")
    factory = make_redis_client_factory("rediss://redis.internal:6380/0", provider)

    with patch("redis.asyncio.Redis.from_url", return_value=MagicMock()) as mock_from_url:
        await factory()

    # Lease 1 was the build-time preflight; the connections fetch their own.
    adapter = mock_from_url.call_args.kwargs["credential_provider"]
    first = await adapter.get_credentials_async()
    second = await adapter.get_credentials_async()
    assert first == ("v-taskq-redis-2", "pw-2")
    assert second == ("v-taskq-redis-3", "pw-3")


async def test_vault_dynamic_provider_single_and_split_mounts_track_leases_independently() -> None:
    """VaultDynamicProvider satisfies both protocols, shares pg_mount_point by default,
    supports a separate redis_mount_point, and tracks PG and Redis lease TTLs separately."""
    client = MagicMock()

    def _generate(name: str, mount_point: str) -> dict[str, Any]:
        ttl = 3600 if name == "pg-role" else 900
        return {
            "lease_id": f"{mount_point}/creds/{name}/lease-1",
            "lease_duration": ttl,
            "renewable": True,
            "data": {"username": f"u-{name}-{mount_point}", "password": f"p-{name}"},
        }

    client.secrets.database.generate_credentials.side_effect = _generate

    single_mount = VaultDynamicProvider(
        client,
        pg_role="pg-role",
        redis_role="redis-role",
        pg_mount_point="shared-db",
    )
    assert isinstance(single_mount, PgCredentialProvider)
    assert isinstance(single_mount, RedisCredentialProvider)
    assert single_mount.last_pg_lease_duration is None
    assert single_mount.last_redis_lease_duration is None

    pg_cred = await single_mount.get_pg_credential()
    assert pg_cred == PgCredential(
        username="u-pg-role-shared-db", password="p-pg-role", lease_duration=3600.0
    )
    assert single_mount.last_pg_lease_duration == 3600.0
    assert single_mount.last_redis_lease_duration is None

    redis_cred = await single_mount.get_redis_credential()
    assert redis_cred == RedisCredential(
        username="u-redis-role-shared-db", password="p-redis-role", lease_duration=900.0
    )
    assert single_mount.last_pg_lease_duration == 3600.0
    assert single_mount.last_redis_lease_duration == 900.0

    split_mount = VaultDynamicProvider(
        client,
        pg_role="pg-role",
        redis_role="redis-role",
        pg_mount_point="pg-mount",
        redis_mount_point="redis-mount",
    )
    pg_split = await split_mount.get_pg_credential()
    redis_split = await split_mount.get_redis_credential()
    assert pg_split.username == "u-pg-role-pg-mount"
    assert redis_split.username == "u-redis-role-redis-mount"


@pytest.mark.parametrize("bad_value", ["", "   "])
def test_vault_providers_reject_empty_role_or_mount_point(bad_value: str) -> None:
    """Empty or whitespace-only role / mount_point names fail fast at construction."""
    client = _fake_hvac_client()
    with pytest.raises(ValueError, match="role"):
        VaultDynamicDbProvider(client, role=bad_value)
    with pytest.raises(ValueError, match="mount_point"):
        VaultDynamicDbProvider(client, role="ok", mount_point=bad_value)
    with pytest.raises(ValueError, match="role"):
        VaultDynamicRedisProvider(client, role=bad_value)
    with pytest.raises(ValueError, match="mount_point"):
        VaultDynamicRedisProvider(client, role="ok", mount_point=bad_value)
    with pytest.raises(ValueError, match="pg_role"):
        VaultDynamicProvider(client, pg_role=bad_value, redis_role="ok")
    with pytest.raises(ValueError, match="redis_role"):
        VaultDynamicProvider(client, pg_role="ok", redis_role=bad_value)
    with pytest.raises(ValueError, match="pg_mount_point"):
        VaultDynamicProvider(client, pg_role="ok", redis_role="ok", pg_mount_point=bad_value)
    with pytest.raises(ValueError, match="redis_mount_point"):
        VaultDynamicProvider(client, pg_role="ok", redis_role="ok", redis_mount_point=bad_value)


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1, -0.5, True, False, float("nan"), float("inf"), float("-inf")],
)
def test_vault_providers_reject_invalid_timeout(bad_timeout: Any) -> None:
    """Invalid acquisition timeouts are rejected at provider construction."""
    client = _fake_hvac_client()
    with pytest.raises(ValueError, match="acquisition timeout"):
        VaultDynamicDbProvider(client, role="ok", timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        VaultDynamicRedisProvider(client, role="ok", timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        VaultDynamicProvider(client, pg_role="ok", redis_role="ok", timeout=bad_timeout)


async def test_vault_providers_raise_runtime_error_when_response_is_none() -> None:
    """A None response from hvac raises RuntimeError naming mount_point/creds/role."""
    client = MagicMock()
    client.secrets.database.generate_credentials.return_value = None

    pg = VaultDynamicDbProvider(client, role="pg-role", mount_point="db-pg")
    with pytest.raises(RuntimeError, match="db-pg/creds/pg-role"):
        await pg.get_pg_credential()

    redis = VaultDynamicRedisProvider(client, role="redis-role", mount_point="db-redis")
    with pytest.raises(RuntimeError, match="db-redis/creds/redis-role"):
        await redis.get_redis_credential()


async def test_vault_redis_provider_propagates_hvac_error() -> None:
    """hvac.exceptions.VaultError propagates unchanged from VaultDynamicRedisProvider."""
    client = _fake_hvac_client()
    client.secrets.database.generate_credentials.side_effect = hvac.exceptions.VaultError(
        "permission denied"
    )
    provider = VaultDynamicRedisProvider(client, role="redis-role")
    with pytest.raises(hvac.exceptions.VaultError):
        await provider.get_redis_credential()


async def test_vault_providers_enforce_acquisition_timeout() -> None:
    """A stalled hvac call times out cleanly, logs vault-credential-fetch-timed-out,
    and releases its worker thread cleanly via an event."""
    release = threading.Event()
    client = MagicMock()

    def _blocked_generate(**_kwargs: Any) -> dict[str, Any]:
        release.wait(timeout=5.0)
        return {"data": {"username": "late-user", "password": "late-password-DO-NOT-LOG"}}

    client.secrets.database.generate_credentials.side_effect = _blocked_generate
    provider = VaultDynamicRedisProvider(
        client, role="slow-redis", mount_point="vault-db", timeout=0.05
    )

    try:
        with structlog.testing.capture_logs() as logs, pytest.raises(TimeoutError):
            await provider.get_redis_credential()
    finally:
        release.set()

    entry = next(log for log in logs if log["event"] == "vault-credential-fetch-timed-out")
    assert entry["service"] == "redis"
    assert entry["role"] == "slow-redis"
    assert entry["mount_point"] == "vault-db"
    assert entry["timeout_s"] == 0.05
    assert "late-password-DO-NOT-LOG" not in repr(entry)


@pytest.mark.parametrize("raw", [float("nan"), float("inf"), float("-inf")])
async def test_vault_non_finite_lease_duration_maps_to_none(raw: float) -> None:
    """Non-finite lease durations from Vault are treated as no lease instead of failing validation."""
    client = MagicMock()
    client.secrets.database.generate_credentials.return_value = {
        "lease_duration": raw,
        "data": {"username": "v-u", "password": "v-p"},
    }
    provider = VaultDynamicRedisProvider(client, role="taskq-redis")
    cred = await provider.get_redis_credential()
    assert cred.lease_duration is None
    assert provider.last_lease_duration is None


@pytest.mark.parametrize(
    "bad_response",
    [
        {"not_data": {"secret": "vault-secret-DO-NOT-LOG"}},
        {"data": "vault-secret-DO-NOT-LOG"},
        {"data": {"username": "only-user", "extra": "vault-secret-DO-NOT-LOG"}},
        {"data": {"username": "", "password": "vault-secret-DO-NOT-LOG"}},
    ],
    ids=["missing_data", "non_dict_data", "missing_password", "empty_username"],
)
async def test_vault_malformed_response_raises_contextual_error_and_logs_redacted_event(
    bad_response: dict[str, Any],
) -> None:
    """Malformed Vault responses raise a contextual RuntimeError naming service and mount/creds/role,
    and emit a redacted failure event carrying error_type without leaking response bodies."""
    client = MagicMock()
    client.secrets.database.generate_credentials.return_value = bad_response
    provider = VaultDynamicDbProvider(client, role="app-pg", mount_point="custom-db")

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(RuntimeError, match=r"postgres.*custom-db/creds/app-pg"),
    ):
        await provider.get_pg_credential()

    failure_events = [
        log
        for log in logs
        if log.get("service") == "postgres"
        and log.get("role") == "app-pg"
        and log.get("mount_point") == "custom-db"
        and "error_type" in log
    ]
    assert failure_events, f"expected redacted failure event with error_type, got {logs!r}"
    assert "vault-secret-DO-NOT-LOG" not in repr(logs)


async def test_vault_provider_originated_timeout_not_mislabeled_as_acquisition_deadline() -> None:
    """A TimeoutError raised by the underlying Vault client before TaskQ's acquisition deadline
    expires is logged as a provider failure (error_type='TimeoutError'), not as TaskQ's deadline."""
    client = MagicMock()
    client.secrets.database.generate_credentials.side_effect = TimeoutError(
        "upstream socket timed out with secret=vault-tok-DO-NOT-LOG"
    )
    provider = VaultDynamicDbProvider(client, role="app-pg", mount_point="custom-db", timeout=30.0)

    with structlog.testing.capture_logs() as logs, pytest.raises(TimeoutError):
        await provider.get_pg_credential()

    assert not any(log.get("event") == "vault-credential-fetch-timed-out" for log in logs)
    failure_events = [
        log
        for log in logs
        if log.get("service") == "postgres"
        and log.get("role") == "app-pg"
        and log.get("mount_point") == "custom-db"
        and log.get("error_type") == "TimeoutError"
    ]
    assert failure_events, f"expected redacted provider failure event, got {logs!r}"
    assert "vault-tok-DO-NOT-LOG" not in repr(logs)

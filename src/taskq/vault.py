"""HashiCorp Vault dynamic credential providers for Postgres and Redis.

This module is part of the **``taskq[vault]``** optional extra. It provides
:class:`~taskq.auth.PgCredentialProvider` and
:class:`~taskq.auth.RedisCredentialProvider` implementations backed by
Vault's database secrets engine (which supports both PostgreSQL and Redis
ACL plugins), issuing **dynamic** username + password pairs with a
configurable lease TTL. Install with::

    pip install 'taskq-py[vault]'

Usage
-----

::

    import hvac
    from taskq.auth import make_pg_pool_factory, make_redis_client_factory
    from taskq.vault import VaultDynamicDbProvider, VaultDynamicProvider

    client = hvac.Client(url="https://vault.example", token="...", timeout=10)
    provider = VaultDynamicProvider(
        client,
        pg_role="taskq-pg",
        redis_role="taskq-redis",
    )

    WorkerConnections(
        dispatcher_pool_factory=make_pg_pool_factory(
            settings.pg_dsn_direct, provider, max_size=settings.dispatcher_pool_size,
        ),
        redis_client_factory=make_redis_client_factory(settings.redis_url, provider),
    )

How Vault dynamic DB creds work
-------------------------------

Vault's database secrets engine generates a fresh user + password pair on
each ``generate_credentials`` call, scoped to a named role. The returned
lease has a TTL (configurable per role); when it expires Vault revokes the
user.

For Postgres, unlike token-as-password providers (AAD, AWS IAM RDS), Vault
issues a **fresh username** on each lease: ``PgCredential.username`` is
always set, and the pair is only valid together. The factory builders
therefore pin one lease per pool / dedicated connection: ``user=`` is the
lease's username and every physical connection asyncpg opens authenticates
with that lease's password (see :func:`~taskq.auth.make_pg_pool_factory`).
Rotation happens when the factory is re-invoked - the pool is rebuilt on a
fresh lease (see ``taskq.worker.deps.reload_credentials``); no restart
needed. The provider reports the TTL Vault granted as
``PgCredential.lease_duration``, and every consumer that rebuilds pools
(the worker, ``taskq ui serve``, :class:`taskq.TaskQ`) derives its rebuild
cadence from it when no ``TASKQ_RELOAD_INTERVAL`` is set (see
:class:`~taskq.auth.ReloadSchedule`).

For Redis, Vault's Redis database secrets plugin provisions dynamic ACL
users with a username, password, and lease TTL. :class:`VaultDynamicRedisProvider`
returns :class:`~taskq.auth.RedisCredential` (including ``lease_duration``)
and plugs into :func:`~taskq.auth.make_redis_client_factory`, where redis-py
re-fetches credentials on reconnect.

Each issued lease is logged (``vault-lease-issued``: ``service``, ``role``,
``mount_point``, ``username``, ``lease_id``, ``lease_duration``,
``renewable``) so a rebuild cadence can be checked against the TTL Vault
actually granted.

``hvac`` is synchronous; ``generate_credentials`` does network I/O, so the
provider offloads it to a thread via :func:`asyncio.to_thread` bounded by
``timeout`` (default :data:`~taskq.auth.DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`).
Configure ``timeout=`` on ``hvac.Client(...)`` as well so the underlying
socket in the worker thread closes promptly if Vault stops responding. This
module never imports ``hvac`` at module top level; the import is deferred so
``import taskq.vault`` is safe without the extra installed.

Prerequisites
-------------

* Enable the database secrets engine on the Vault server
  (``vault secrets enable database``).
* Configure connections and roles pointing at your Postgres and/or Redis
  instances (``vault write database/config/…`` and
  ``vault write database/roles/…``).
* The Postgres DSN / Redis URL must point at the server Vault provisions
  credentials for; credentials are supplied by the provider.
"""

from __future__ import annotations

import asyncio
import math
from typing import Any

from taskq.auth import (
    DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    PgCredential,
    PgCredentialProvider,
    RedisCredential,
    RedisCredentialProvider,
    _validate_acquisition_timeout,  # pyright: ignore[reportPrivateUsage]  # Why: shared internal acquisition-timeout validator owned by taskq.auth.
)
from taskq.obs import get_logger

logger = get_logger(__name__)

__all__ = [
    "VaultDynamicDbProvider",
    "VaultDynamicProvider",
    "VaultDynamicRedisProvider",
]


# ── Helpers ────────────────────────────────────────────────────────────


def _validate_non_empty(value: str, *, name: str) -> str:
    """Reject empty or whitespace-only Vault role / mount names at construction."""
    if not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _validated_credentials(
    response: object,
) -> tuple[dict[str, Any], str, str, float | None] | str:
    """Narrow a ``generate_credentials`` envelope to its credential fields.

    Returns ``(envelope, username, password, lease_duration)`` on a
    well-formed response (the envelope handed back so the caller's lease
    log can read ``lease_id`` / ``lease_duration`` / ``renewable`` without
    re-narrowing), or a safe structural *reason* code (``empty_response``
    / ``missing_data`` / ``invalid_credentials``) naming what was wrong.
    Direct ``isinstance`` checks at the boundary rather than a schema
    model: a Pydantic ``ValidationError`` embeds the raw offending values
    - potentially secret-bearing Vault payload - in its exception state
    and rendered message.
    """
    if response is None:
        return "empty_response"
    if not isinstance(response, dict) or not isinstance(response.get("data"), dict):
        return "missing_data"
    data: dict[str, Any] = response["data"]
    username: object = data.get("username")
    password: object = data.get("password")
    if (
        not isinstance(username, str)
        or not username.strip()
        or not isinstance(password, str)
        or not password
    ):
        return "invalid_credentials"
    return response, username, password, _lease_duration_seconds(response.get("lease_duration"))


async def _generate_dynamic_credentials(
    client: Any,
    *,
    role: str,
    mount_point: str,
    service: str,
    timeout: float,  # noqa: ASYNC109  # Why: explicit per-call deadline passed into asyncio.timeout() around Vault credential acquisition.
) -> tuple[str, str, float | None]:
    """Fetch a dynamic ``(username, password, lease_duration)`` tuple from Vault."""

    def _fetch() -> dict[str, Any] | None:
        response: dict[str, Any] | None = client.secrets.database.generate_credentials(
            name=role,
            mount_point=mount_point,
        )
        return response

    # Constructed before the ``try`` so the handler below can never see an
    # unbound name: ``asyncio.timeout()`` constructs without starting (a
    # not-yet-entered timeout answers ``expired()`` with False), the
    # ``async with`` entry inside starts it.
    deadline = asyncio.timeout(timeout)
    try:
        async with deadline:
            response = await asyncio.to_thread(_fetch)
    except TimeoutError as exc:
        if deadline.expired():
            logger.warning(
                "vault-credential-fetch-timed-out",
                service=service,
                role=role,
                mount_point=mount_point,
                timeout_s=timeout,
            )
        else:
            # A TimeoutError the provider/socket raised before TaskQ's own
            # acquisition deadline expired is a provider failure, not the
            # acquisition budget; log it with the failure event so the
            # operator does not chase a timeout that was never TaskQ's.
            logger.warning(
                "vault-credential-fetch-failed",
                service=service,
                role=role,
                mount_point=mount_point,
                error_type=type(exc).__name__,
            )
        raise
    except Exception as exc:
        # Redacted: never the response body or raw exception text - a Vault
        # error message can echo the request payload it rejected.
        logger.warning(
            "vault-credential-fetch-failed",
            service=service,
            role=role,
            mount_point=mount_point,
            error_type=type(exc).__name__,
        )
        raise

    # Validated outside the provider-call handler so a malformed response
    # is never caught and double-logged as a provider fetch failure.
    validated = _validated_credentials(response)
    if isinstance(validated, str):
        logger.warning(
            "vault-credential-response-invalid",
            service=service,
            role=role,
            mount_point=mount_point,
            error_type="RuntimeError",
            reason=validated,
        )
        raise RuntimeError(
            f"Vault returned malformed credentials for {service} ({validated}) "
            f"from {mount_point}/creds/{role}"
        )
    envelope, username, password, lease_duration = validated
    # The lease TTL is the bound the operator's reload schedule must beat;
    # logging it beside the identity Vault issued lets a later auth failure
    # be traced to an expired lease rather than a misconfigured role.
    logger.info(
        "vault-lease-issued",
        service=service,
        role=role,
        mount_point=mount_point,
        username=username,
        lease_id=envelope.get("lease_id"),
        lease_duration=envelope.get("lease_duration"),
        renewable=envelope.get("renewable"),
    )
    return username, password, lease_duration


# ── Provider implementations ───────────────────────────────────────────


class VaultDynamicDbProvider(PgCredentialProvider):
    """:class:`~taskq.auth.PgCredentialProvider` backed by Vault's database secrets engine.

    Fetches a dynamic ``(username, password)`` pair - a new Vault lease -
    from ``secrets.database.generate_credentials`` on each
    :meth:`get_pg_credential` call. The factory builders call it once per
    pool / connection build and pin the pair, so one lease is issued per
    build, not per physical connection. The ``hvac`` client is synchronous
    and the call does network I/O, so it is offloaded to a thread via
    :func:`asyncio.to_thread` under ``timeout``.

    ``client`` is an ``hvac.Client`` instance (caller-owned, you manage
    its lifecycle). ``role`` is the Vault database role name. ``mount_point``
    defaults to ``"database"`` (the standard engine mount path).
    """

    def __init__(
        self,
        client: Any,
        role: str,
        *,
        mount_point: str = "database",
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        self._client = client
        self._role = _validate_non_empty(role, name="role")
        self._mount_point = _validate_non_empty(mount_point, name="mount_point")
        self._timeout = _validate_acquisition_timeout(timeout)
        # The TTL of the lease this provider last issued, in seconds - the
        # same value the credential carries as lease_duration, kept here for
        # an operator's own checks; the rebuild cadence is derived from the
        # credential, not from this attribute (see taskq.auth.ReloadSchedule).
        self.last_lease_duration: float | None = None

    async def get_pg_credential(self) -> PgCredential:
        username, password, lease_duration = await _generate_dynamic_credentials(
            self._client,
            role=self._role,
            mount_point=self._mount_point,
            service="postgres",
            timeout=self._timeout,
        )
        self.last_lease_duration = lease_duration
        return PgCredential(username=username, password=password, lease_duration=lease_duration)


class VaultDynamicRedisProvider(RedisCredentialProvider):
    """:class:`~taskq.auth.RedisCredentialProvider` backed by Vault's database secrets engine.

    Fetches a dynamic Redis ACL ``(username, password)`` lease from Vault's
    Redis database secrets plugin via ``secrets.database.generate_credentials``
    and returns a :class:`~taskq.auth.RedisCredential` carrying the granted
    ``lease_duration``.
    """

    def __init__(
        self,
        client: Any,
        role: str,
        *,
        mount_point: str = "database",
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        self._client = client
        self._role = _validate_non_empty(role, name="role")
        self._mount_point = _validate_non_empty(mount_point, name="mount_point")
        self._timeout = _validate_acquisition_timeout(timeout)
        self.last_lease_duration: float | None = None

    async def get_redis_credential(self) -> RedisCredential:
        username, password, lease_duration = await _generate_dynamic_credentials(
            self._client,
            role=self._role,
            mount_point=self._mount_point,
            service="redis",
            timeout=self._timeout,
        )
        self.last_lease_duration = lease_duration
        return RedisCredential(username=username, password=password, lease_duration=lease_duration)


class VaultDynamicProvider(PgCredentialProvider, RedisCredentialProvider):
    """Vault provider implementing **both** Postgres and Redis credential Protocols.

    Composes a :class:`VaultDynamicDbProvider` and a
    :class:`VaultDynamicRedisProvider` sharing one caller-owned ``hvac.Client``.
    When ``redis_mount_point`` is omitted, both roles use ``pg_mount_point``.
    """

    def __init__(
        self,
        client: Any,
        *,
        pg_role: str,
        redis_role: str,
        pg_mount_point: str = "database",
        redis_mount_point: str | None = None,
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        resolved_pg_role = _validate_non_empty(pg_role, name="pg_role")
        resolved_redis_role = _validate_non_empty(redis_role, name="redis_role")
        resolved_pg_mount = _validate_non_empty(pg_mount_point, name="pg_mount_point")
        resolved_redis_mount = (
            resolved_pg_mount
            if redis_mount_point is None
            else _validate_non_empty(redis_mount_point, name="redis_mount_point")
        )
        resolved_timeout = _validate_acquisition_timeout(timeout)
        self._pg = VaultDynamicDbProvider(
            client,
            resolved_pg_role,
            mount_point=resolved_pg_mount,
            timeout=resolved_timeout,
        )
        self._redis = VaultDynamicRedisProvider(
            client,
            resolved_redis_role,
            mount_point=resolved_redis_mount,
            timeout=resolved_timeout,
        )

    @property
    def last_pg_lease_duration(self) -> float | None:
        """TTL in seconds of the most recent Postgres lease, or ``None``."""
        return self._pg.last_lease_duration

    @property
    def last_redis_lease_duration(self) -> float | None:
        """TTL in seconds of the most recent Redis lease, or ``None``."""
        return self._redis.last_lease_duration

    async def get_pg_credential(self) -> PgCredential:
        return await self._pg.get_pg_credential()

    async def get_redis_credential(self) -> RedisCredential:
        return await self._redis.get_redis_credential()


def _lease_duration_seconds(raw: object) -> float | None:
    """Vault's ``lease_duration`` as seconds, or ``None`` when it granted none.

    Vault reports the TTL as an integer number of seconds; ``0`` means the
    secret has no lease (a static role), which is "no TTL to schedule
    against", not a zero-second one. Anything else is a response shape this
    provider does not know, and is treated the same way rather than fed
    into a rebuild schedule as a number it is not.
    """
    if (
        isinstance(raw, bool)
        or not isinstance(raw, (int, float))
        or not math.isfinite(raw)
        or raw <= 0
    ):
        return None
    return float(raw)

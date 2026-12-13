"""Microsoft Entra ID (AAD) credential providers.

This module is part of the **``taskq[aad]``** optional extra. It provides
:class:`~taskq.auth.PgCredentialProvider` and
:class:`~taskq.auth.RedisCredentialProvider` implementations backed by
Microsoft Entra ID (Azure Active Directory) managed identities, plus the
raw token fetchers for users building their own providers. Install with::

    pip install 'taskq-py[aad]'

Usage
-----

::

    from azure.identity.aio import DefaultAzureCredential
    from taskq.auth import make_pg_pool_factory, make_redis_client_factory
    from taskq.aad import EntraIdProvider

    cred = DefaultAzureCredential()
    provider = EntraIdProvider(cred)

    WorkerConnections(
        dispatcher_pool_factory=make_pg_pool_factory(
            settings.pg_dsn_direct, provider, max_size=settings.dispatcher_pool_size,
        ),
        redis_client_factory=make_redis_client_factory(settings.redis_url, provider),
    )

The provider implements **both** Protocols, pass the same instance to
:func:`~taskq.auth.make_pg_pool_factory` and
:func:`~taskq.auth.make_redis_client_factory`. For PG-only or Redis-only
deployments, use :class:`EntraIdPgProvider` / :class:`EntraIdRedisProvider`
individually.

Credentials
-----------

The helpers accept any object exposing ``get_token(*scopes) -> AccessToken``
, i.e. :class:`azure.core.credentials.TokenCredential` (sync) **or** its
async counterpart from :mod:`azure.identity.aio` (e.g.
:class:`azure.identity.aio.DefaultAzureCredential`). See
:data:`AadCredential`. Sync credentials are offloaded to a thread so
their blocking HTTP never stalls the event loop; any enclosing timeout
bounds the ``await``, not an in-flight synchronous worker-thread call,
which may outlive the timeout and delay executor or process shutdown. An
explicit credential
is **caller-owned** by default: create it once per process (async
credentials are async context managers, close them in your lifespan),
or pass ``close_credential=True`` to hand its teardown to the provider.
Pass ``None`` to let the provider lazily create one async
``DefaultAzureCredential`` and reuse it for its lifetime (a per-fetch
credential would leak unclosed aiohttp sessions and cold-cache every
acquisition); that credential is the provider's own, released by
``await provider.aclose()`` (or by using the provider as an async
context manager), ``taskq ui serve`` closes the providers it loads at
shutdown, and an embedder closes the ones it constructs. Pass
``managed_identity_client_id=<client-id>`` to select a specific
user-assigned managed identity within the managed-identity stage of
``DefaultAzureCredential``'s normal credential chain (earlier stages such
as ``EnvironmentCredential`` still run first unless excluded; deployments
that must enforce one specific principal should construct an explicit
credential such as ``ManagedIdentityCredential`` or
``DefaultAzureCredential`` with ``exclude_*`` options and pass it via
``credential=``). The one-shot
helpers ``fetch_pg_access_token`` / ``fetch_redis_credentials`` called
without a credential create and close one per call.

This module never imports ``azure.identity`` at module top level, the
import is deferred to call time so ``import taskq.aad`` is safe without
the extra installed. Note ``import azure.identity`` alone does not make
``azure.identity.aio`` available, the subpackage must be imported
explicitly.
"""

from __future__ import annotations

import asyncio
import base64
from typing import Any, Final, Protocol, Self, runtime_checkable

from taskq._close import call_sync_or_async, close_sync_or_async
from taskq._json import loads as json_loads
from taskq.auth import (
    DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    PgCredential,
    PgCredentialProvider,
    RedisCredential,
    RedisCredentialProvider,
    _validate_acquisition_timeout,  # pyright: ignore[reportPrivateUsage]  # Why: shared internal acquisition-timeout validator owned by taskq.auth.
    _validate_non_empty_password,  # pyright: ignore[reportPrivateUsage]  # Why: shared internal secret-safe password validator owned by taskq.auth.
)
from taskq.obs import get_logger

logger = get_logger(__name__)

__all__ = [
    "PG_TOKEN_SCOPE",
    "REDIS_TOKEN_SCOPE",
    "AadCredential",
    "EntraIdPgProvider",
    "EntraIdProvider",
    "EntraIdRedisProvider",
    "fetch_pg_access_token",
    "fetch_redis_credentials",
]

# Azure resource scopes for aad token requests.
PG_TOKEN_SCOPE: Final[str] = "https://ossrdbms-aad.database.windows.net/.default"  # noqa: S105  # Why: Azure aad resource scope URI for PostgreSQL, not a password.
REDIS_TOKEN_SCOPE: Final[str] = "https://redis.azure.com/.default"  # noqa: S105  # Why: Azure aad resource scope URI for Redis, not a password.
_USER_ASSIGNED_IDENTITY_MARKER: Final[str] = "/userassignedidentities/"


# ── Credential protocol ────────────────────────────────────────────────


@runtime_checkable
class AadCredential(Protocol):
    """Structural protocol for an Azure credential with ``get_token``.

    Matches both the **sync** :class:`azure.core.credentials.TokenCredential`
    (``get_token`` returns :class:`~azure.core.credentials.AccessToken`)
    and the **async** credentials from :mod:`azure.identity.aio`
    (``get_token`` returns an awaitable). :func:`_get_token` await-detects
    the result so either form works.
    """

    def get_token(
        self,
        *scopes: str,
        claims: str | None = None,
        tenant_id: str | None = None,
        **kwargs: Any,
    ) -> Any:
        """Request an access token for *scopes* (sync or async)."""
        ...


# ── Credential / token helpers ─────────────────────────────────────────


def _require_azure_identity_aio() -> Any:
    """Import ``azure.identity.aio`` lazily and return the subpackage.

     The ``aio`` subpackage is not pulled in by ``import azure.identity``
    , accessing ``azure.identity.aio`` without an explicit import raises
     :class:`AttributeError`. Raises :class:`ImportError` with install
     instructions if the ``[aad]`` extra is not installed.
    """
    try:
        import azure.identity.aio  # type: ignore[import-not-found]  # Why: optional [aad] extra; deferred so the module is import-safe without it.
    except ImportError as exc:
        raise ImportError(
            "taskq[aad] is required for Microsoft Entra ID authentication. "
            "Install it with: pip install 'taskq-py[aad]'"
        ) from exc
    return azure.identity.aio


def _default_credential(managed_identity_client_id: str | None = None) -> AadCredential:
    """Return a default async ``DefaultAzureCredential``.

    ``managed_identity_client_id`` selects a user-assigned managed identity
    within the managed-identity stage of ``DefaultAzureCredential``'s normal
    credential chain (earlier stages such as ``EnvironmentCredential`` still
    run first unless excluded; callers that must enforce one specific
    principal should construct an explicit ``ManagedIdentityCredential`` or
    ``DefaultAzureCredential`` with ``exclude_*`` options and pass it via
    ``credential=``). When omitted, the credential is built with no arguments
    so the default chain stands unchanged.

    The async credentials perform HTTP over aiohttp; if aiohttp is
    missing, construction raises :class:`ImportError`, re-raised here
    with install instructions.
    """
    azure_identity_aio = _require_azure_identity_aio()
    arguments: dict[str, str] = {}
    if managed_identity_client_id is not None:
        arguments["managed_identity_client_id"] = managed_identity_client_id
    try:
        return azure_identity_aio.DefaultAzureCredential(**arguments)  # type: ignore[no-any-return]  # Why: azure.identity.aio has no stubs-exposed concrete return type; the instance satisfies AadCredential structurally.
    except ImportError as exc:
        raise ImportError(
            "azure.identity.aio credentials require aiohttp. "
            "Install it with: pip install 'taskq-py[aad]'"
        ) from exc


async def _close_credential(credential: AadCredential) -> None:
    """Release *credential*'s transport, sync or async.

    Credentials expose one of two release names - ``aclose`` (the asyncio
    idiom) or ``close`` (what ``azure.identity.aio`` uses) - and either may
    be sync or return an awaitable. Non-coroutine callables are offloaded
    to a thread so blocking teardown never stalls the event loop or defeats
    an enclosing timeout; any awaitable returned by a sync wrapper is then
    awaited on the event loop. A credential with neither (a fake, a token
    cache) has nothing to release.

    An enclosing timeout or cancellation bounds the ``await``, not an in-flight
    synchronous worker-thread call, which may outlive the timeout and delay
    default-executor or process shutdown.
    """
    await close_sync_or_async(credential)


class _LazyDefaultCredential:
    """Lazily creates and caches a single default credential.

    Creating one per token fetch would leak unclosed aiohttp sessions and
    cold-cache every acquisition (a full MSAL/IMDS round-trip each time) ,
    worst on the Redis path, where the redis-py adapter re-fetches on
    every reconnect. :meth:`aclose` releases the one it created; a later
    :meth:`get` creates a fresh one, so a provider closed early is not
    wedged.
    """

    def __init__(self, managed_identity_client_id: str | None = None) -> None:
        self._managed_identity_client_id = managed_identity_client_id
        self._instance: AadCredential | None = None

    def get(self) -> AadCredential:
        if self._instance is None:
            client_id = self._managed_identity_client_id
            self._instance = (
                _default_credential()
                if client_id is None
                else _default_credential(managed_identity_client_id=client_id)
            )
        return self._instance

    async def aclose(self) -> None:
        instance, self._instance = self._instance, None
        if instance is not None:
            await _close_credential(instance)


def _validate_optional_username(value: str | None, *, name: str) -> str | None:
    """Validate an optional Entra principal username."""
    if value is not None and not value.strip():
        raise ValueError(f"{name} must be a non-empty string when provided")
    return value


def _validate_managed_identity_client_id(value: object) -> str | None:
    """Validate an optional user-assigned managed identity client ID."""
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"managed_identity_client_id must be a non-empty string when provided, got {value!r}"
        )
    return value


def _validate_close_credential(value: object) -> bool:
    """Validate the provider's credential-ownership flag."""
    if not isinstance(value, bool):
        raise TypeError(f"close_credential must be a bool, got {value!r}")
    return value


async def _get_token(
    credential: AadCredential,
    scope: str,
    *,
    credential_type: str,
    timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,  # noqa: ASYNC109  # Why: explicit per-call deadline passed into asyncio.timeout() around token acquisition.
) -> str:
    """Call ``credential.get_token(scope)`` under a deadline and return ``.token``.

    Async credentials (:mod:`azure.identity.aio`) are awaited inline.
    Sync credentials (:mod:`azure.identity`) perform blocking HTTP
    (requests/MSAL), so they are offloaded to a thread, running them
    inline would stall the worker's event loop (heartbeat starvation).
    *credential_type* names the carrier the token becomes the password of
    (``PgCredential`` / ``RedisCredential``), so a malformed token fails
    closed with the same secret-safe :class:`ValueError` the carriers
    raise, before any JWT decoding or driver call can see it.
    """
    resolved_timeout = _validate_acquisition_timeout(timeout)
    get_token = credential.get_token
    # Constructed before the ``try`` so the handler below can never see an
    # unbound name (same pattern as vault._generate_dynamic_credentials).
    deadline = asyncio.timeout(resolved_timeout)
    try:
        async with deadline:
            result = await call_sync_or_async(get_token, scope)
    except TimeoutError as exc:
        if deadline.expired():
            logger.warning(
                "aad-token-fetch-timed-out",
                scope=scope,
                timeout_s=resolved_timeout,
            )
        else:
            # A TimeoutError the Azure SDK raised before TaskQ's own
            # acquisition deadline expired is a provider failure, not the
            # acquisition budget; log it as the failure so the operator
            # does not chase a deadline that never fired.
            logger.warning(
                "aad-token-fetch-failed",
                scope=scope,
                error_type=type(exc).__name__,
            )
        raise
    except Exception as exc:
        logger.warning(
            "aad-token-fetch-failed",
            scope=scope,
            error_type=type(exc).__name__,
        )
        raise
    _validate_non_empty_password(result.token, credential_type=credential_type)
    return result.token


async def fetch_pg_access_token(
    credential: AadCredential | None = None,
    *,
    timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,  # noqa: ASYNC109  # Why: public per-call deadline forwarded to asyncio.timeout() in _get_token.
) -> str:
    """Fetch a fresh AAD access token for Azure Database for PostgreSQL.

    ``credential`` defaults to a fresh async
    :class:`azure.identity.aio.DefaultAzureCredential` that is closed
    before this returns (a one-shot fetch must not leak its aiohttp
    session); pass your own (sync or async) to reuse a process-wide
    credential and its token cache. ``timeout`` bounds the acquisition in
    seconds (default :data:`~taskq.auth.DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`).

    A malformed token - empty, ``None``, or non-``str`` - raises
    :class:`ValueError` naming ``PgCredential.password``, the slot the token
    fills, rather than reaching a driver as a malformed password. The
    message never echoes the token.
    """
    resolved_timeout = _validate_acquisition_timeout(timeout)
    if credential is not None:
        return await _get_token(
            credential, PG_TOKEN_SCOPE, credential_type="PgCredential", timeout=resolved_timeout
        )
    default = _default_credential()
    try:
        return await _get_token(
            default, PG_TOKEN_SCOPE, credential_type="PgCredential", timeout=resolved_timeout
        )
    finally:
        await _close_credential(default)


async def fetch_redis_credentials(
    credential: AadCredential | None = None,
    *,
    username: str | None = None,
    timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,  # noqa: ASYNC109  # Why: public per-call deadline forwarded to asyncio.timeout() in _get_token.
) -> tuple[str, str]:
    """Fetch AAD credentials ``(username, password)`` for Azure Cache for Redis.

    The password is the AAD token. The username is the managed identity's
    **object ID**, decoded from the JWT ``oid`` claim, unless ``username``
    is passed explicitly (recommended in production: pass the object ID to
    avoid relying on JWT shape). ``timeout`` bounds the acquisition in
    seconds (default :data:`~taskq.auth.DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`).

    A malformed token - empty, ``None``, or non-``str`` - raises
    :class:`ValueError` naming ``RedisCredential.password`` before the
    ``oid`` claim is decoded, and a well-formed token whose ``oid`` cannot
    be decoded raises :class:`ValueError` asking for an explicit
    ``username=``. Neither message echoes the token.
    """
    resolved_timeout = _validate_acquisition_timeout(timeout)
    resolved_username = _validate_optional_username(username, name="username")
    if credential is not None:
        token = await _get_token(
            credential,
            REDIS_TOKEN_SCOPE,
            credential_type="RedisCredential",
            timeout=resolved_timeout,
        )
    else:
        default = _default_credential()
        try:
            token = await _get_token(
                default,
                REDIS_TOKEN_SCOPE,
                credential_type="RedisCredential",
                timeout=resolved_timeout,
            )
        finally:
            await _close_credential(default)
    if resolved_username is not None:
        return resolved_username, token
    oid = _decode_jwt_oid(token)
    if oid is None:
        raise ValueError(
            "Could not decode 'oid' claim from the AAD token. Pass username= "
            "explicitly with the managed identity's object ID."
        )
    return oid, token


def _decode_jwt_claim(jwt: object, claim: str) -> object:
    """Decode a JWT payload and return *claim*, or ``None`` if absent or malformed.

    A non-string *jwt* (a malformed token that slipped past a fetch) is
    malformed by definition and returns ``None`` instead of raising.
    """
    if not isinstance(jwt, str):
        return None
    parts = jwt.split(".")
    if len(parts) < 2:
        return None
    payload = parts[1]
    padding = "=" * (-len(payload) % 4)
    try:
        decoded = base64.urlsafe_b64decode(payload + padding)
        claims = json_loads(decoded)
    except ValueError:
        # binascii.Error (bad base64) and orjson.JSONDecodeError are both
        # ValueError subclasses. taskq._json.loads (orjson) depth-limits
        # its parse instead of recursing, so a pathologically nested
        # claims object raises JSONDecodeError here, not RecursionError.
        return None
    if not isinstance(claims, dict):
        return None
    return claims.get(claim)


def _decode_jwt_oid(jwt: str) -> str | None:
    """Decode a JWT's payload and return the ``oid`` claim, or ``None``."""
    oid = _decode_jwt_claim(jwt, "oid")
    return oid if isinstance(oid, str) else None


def _decode_jwt_identity_name(jwt: str) -> str | None:
    """Return the user-assigned managed identity name from a JWT's ``xms_mirid`` claim.

    User-assigned managed identity tokens carry an ARM resource ID in
    ``xms_mirid`` ending with ``/userAssignedIdentities/<name>``. System-assigned
    identities, sub-resources, and tokens without ``xms_mirid`` return ``None``
    so the DSN user is preserved.
    """
    mirid = _decode_jwt_claim(jwt, "xms_mirid")
    if not isinstance(mirid, str):
        return None
    idx = mirid.lower().find(_USER_ASSIGNED_IDENTITY_MARKER)
    if idx == -1:
        return None
    name = mirid[idx + len(_USER_ASSIGNED_IDENTITY_MARKER) :].strip("/")
    if not name.strip() or "/" in name:
        return None
    return name


# ── Provider implementations ───────────────────────────────────────────


class _EntraIdProviderBase:
    """Shared credential resolution for the Entra ID providers.

    An explicit credential is used as-is and is caller-owned unless
    ``close_credential=True`` transfers its teardown to this provider, in
    which case :meth:`aclose` releases it and a later fetch raises
    :class:`RuntimeError` rather than falling back to an ambient
    ``DefaultAzureCredential`` (which could authenticate as a different
    principal). Otherwise a single default async
    ``DefaultAzureCredential`` is created lazily and reused for the
    provider's lifetime, see :class:`_LazyDefaultCredential`, and released
    by :meth:`aclose`, which the provider's owner calls at shutdown (or
    uses the provider as an async context manager). A provider wired into a
    worker through a ``WorkerConnections`` factory has the worker as its
    owner: it closes at the end of that worker run, so the provider belongs
    to one run and must not be shared with a :class:`taskq.TaskQ` client or
    re-used by a second run (see
    :class:`~taskq.connections.WorkerConnections`).
    """

    def __init__(
        self,
        credential: AadCredential | None = None,
        *,
        managed_identity_client_id: str | None = None,
        close_credential: bool = False,
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        close_owned = _validate_close_credential(close_credential)
        client_id = _validate_managed_identity_client_id(managed_identity_client_id)
        if client_id is not None and credential is not None:
            raise ValueError(
                "managed_identity_client_id cannot be combined with an explicit credential; "
                "build the credential yourself as "
                "DefaultAzureCredential(managed_identity_client_id=...) and pass it instead"
            )
        self._credential = credential
        self._owns_credential = close_owned and credential is not None
        self._credential_closed = False
        self._default_credential = _LazyDefaultCredential(client_id)
        self._timeout = _validate_acquisition_timeout(timeout)

    def _resolve_credential(self) -> AadCredential:
        credential = self._credential
        if credential is not None:
            if self._credential_closed:
                raise RuntimeError(
                    "this provider's owned credential was released by aclose(); "
                    "construct a new provider instead of fetching another token, "
                    "because an ambient DefaultAzureCredential could authenticate "
                    "as a different principal"
                )
            return credential
        return self._default_credential.get()

    async def aclose(self) -> None:
        """Release the credential this provider owns, if any.

        The default credential is recreated on a later fetch; a released
        explicit credential is not, so a provider built around one serves
        exactly one lifecycle. Synchronous credential releases are offloaded to
        a worker thread; any enclosing timeout bounds the ``await``, not the
        underlying thread call, which may outlive it and delay executor or
        process shutdown.
        """
        credential = self._credential
        if credential is not None and self._owns_credential and not self._credential_closed:
            # Marked before awaiting: a concurrent or repeated aclose() must
            # not release the same credential twice.
            self._credential_closed = True
            await _close_credential(credential)
        await self._default_credential.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class EntraIdPgProvider(_EntraIdProviderBase, PgCredentialProvider):
    """:class:`~taskq.auth.PgCredentialProvider` backed by Microsoft Entra ID.

    Returns the AAD token as the Postgres password. Principal resolution order:

    1. Explicit ``username`` -> ``PgCredential(password=token, username=username,
       static_username=True)``: a configured principal **overrides** whatever
       user the DSN names (``override_dsn_username=True``).
    2. When ``derive_username=True`` (the default) and the token's ``xms_mirid``
       claim identifies a user-assigned managed identity -> that identity name
       with ``static_username=True, override_dsn_username=False``: it fills a
       DSN that names no user and yields to one that does, so a deployment
       authenticating with a managed identity while connecting as a distinct
       PostgreSQL group role keeps its role.
    3. Otherwise -> ``PgCredential(password=token)`` (preserves the DSN user).

    ``credential`` defaults to a lazily-created, provider-reused async
    ``DefaultAzureCredential``; pass a process-wide credential to own its
    lifecycle (recommended in production), or ``close_credential=True`` to
    let the provider close it. A provider declared by a
    ``WorkerConnections`` factory is closed by that worker when the run ends
    or startup fails after ownership transfers. An explicit per-slot
    ``pg_credential_provider`` transfers ownership only once the worker
    attempts that pool's open, and is released after the pool or during a
    failed open's unwind. With ``close_credential=True`` an explicit
    credential therefore cannot back a second worker run or a sibling
    :class:`taskq.TaskQ` client after that close (see
    :class:`~taskq.connections.WorkerConnections`).
    ``managed_identity_client_id`` selects a
    user-assigned managed identity within the managed-identity stage of the
    provider's default ``DefaultAzureCredential`` chain (pass an explicit
    credential such as ``ManagedIdentityCredential`` or
    ``DefaultAzureCredential`` with ``exclude_*`` via ``credential=`` when
    one principal must be enforced).
    """

    def __init__(
        self,
        credential: AadCredential | None = None,
        *,
        managed_identity_client_id: str | None = None,
        close_credential: bool = False,
        username: str | None = None,
        derive_username: bool = True,
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        super().__init__(
            credential,
            managed_identity_client_id=managed_identity_client_id,
            close_credential=close_credential,
            timeout=timeout,
        )
        self._pg_username = _validate_optional_username(username, name="username")
        self._derive_pg_username = derive_username

    async def get_pg_credential(self) -> PgCredential:
        token = await fetch_pg_access_token(self._resolve_credential(), timeout=self._timeout)
        if self._pg_username is not None:
            return PgCredential(
                password=token,
                username=self._pg_username,
                static_username=True,
                override_dsn_username=True,
            )
        if self._derive_pg_username and (derived := _decode_jwt_identity_name(token)):
            return PgCredential(
                password=token,
                username=derived,
                static_username=True,
                override_dsn_username=False,
            )
        return PgCredential(password=token)


class EntraIdRedisProvider(_EntraIdProviderBase, RedisCredentialProvider):
    """:class:`~taskq.auth.RedisCredentialProvider` backed by Microsoft Entra ID.

    Returns ``(managed-identity object ID, AAD token)``. Pass ``username``
    explicitly in production to avoid JWT decoding on every reconnect.
    ``credential``, ``managed_identity_client_id``, and ``close_credential``
    follow the ownership rules described on :class:`EntraIdPgProvider`.
    """

    def __init__(
        self,
        credential: AadCredential | None = None,
        *,
        managed_identity_client_id: str | None = None,
        close_credential: bool = False,
        username: str | None = None,
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        super().__init__(
            credential,
            managed_identity_client_id=managed_identity_client_id,
            close_credential=close_credential,
            timeout=timeout,
        )
        self._redis_username = _validate_optional_username(username, name="username")

    async def get_redis_credential(self) -> RedisCredential:
        username, token = await fetch_redis_credentials(
            self._resolve_credential(),
            username=self._redis_username,
            timeout=self._timeout,
        )
        return RedisCredential(username=username, password=token)


class EntraIdProvider(EntraIdPgProvider, EntraIdRedisProvider):
    """AAD provider implementing **both** PG and Redis Protocols.

    Convenience class for deployments that use AAD for both Postgres and
    Redis, pass one instance to :func:`~taskq.auth.make_pg_pool_factory`
    and :func:`~taskq.auth.make_redis_client_factory`.
    ``credential``, ``managed_identity_client_id``, and ``close_credential``
    follow the ownership rules described on :class:`EntraIdPgProvider`.
    """

    def __init__(
        self,
        credential: AadCredential | None = None,
        *,
        managed_identity_client_id: str | None = None,
        close_credential: bool = False,
        pg_username: str | None = None,
        derive_pg_username: bool = True,
        redis_username: str | None = None,
        timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    ) -> None:
        _EntraIdProviderBase.__init__(
            self,
            credential,
            managed_identity_client_id=managed_identity_client_id,
            close_credential=close_credential,
            timeout=timeout,
        )
        self._pg_username = _validate_optional_username(pg_username, name="pg_username")
        self._derive_pg_username = derive_pg_username
        self._redis_username = _validate_optional_username(redis_username, name="redis_username")

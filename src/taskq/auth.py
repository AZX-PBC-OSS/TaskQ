"""Vendor-neutral credential providers and connection factories.

This module provides the reusable primitives for **rotating-credential**
Postgres and Redis connections - the abstract interfaces that any auth
provider (Azure Entra ID, AWS IAM RDS, HashiCorp Vault, a custom OAuth
flow, a secrets manager, …) plugs into. Provider-specific implementations
live in the ``taskq[aad]``, ``taskq[aws]``, and ``taskq[vault]`` extras;
users with other providers implement :class:`PgCredentialProvider` /
:class:`RedisCredentialProvider` directly and get all the factory
builders for free.

See the managed-identities deployment guide (docs/guides/managed-identities.md).

Design
------

* :class:`PgCredentialProvider` - async Protocol returning a
  :class:`PgCredential` (a password, optionally a fresh username). AAD
  and AWS IAM RDS return a token-as-password; Vault dynamic DB creds
  return a fresh username + password pair.
* :class:`RedisCredentialProvider` - async Protocol returning a
  :class:`RedisCredential` (username + password). AAD returns the
  managed-identity object ID + token.
* :func:`make_pg_pool_factory` / :func:`make_dedicated_conn_factory` /
  :func:`make_redis_client_factory` - accept any provider implementing
  the Protocol and return the zero-arg async factories that
  :class:`~taskq.connections.WorkerConnections` consumes. Credentials
  are passed to asyncpg as ``user=`` / ``password=`` keyword arguments
  (which take precedence over both DSN userinfo and query parameters),
  so the token never appears in the DSN string. Whether the credential's
  username is applied at all is decided once, by
  :func:`_resolve_effective_pg_username`: a configured principal replaces
  the DSN's user, a token-derived one only fills a DSN that names none
  (see :attr:`PgCredential.override_dsn_username`).
* :func:`enrich_pg_dsn` - shared DSN helper for callers that need a
  self-contained DSN string: the credential is written into the DSN
  userinfo (the only slot asyncpg's resolver never shadows) and
  ``sslmode=require`` is added only when no sslmode is already set.

Credential refresh
------------------

Both transports re-fetch on every physical (re)connect, so no external
rotation schedule is needed:

* Postgres - ``password=`` is handed to asyncpg as an async callable,
  which asyncpg awaits once per physical connection (pool creation, pool
  growth, and replacements after ``max_inactive_connection_lifetime``
  recycles an idle connection).
* Redis - reconnects re-fetch via the redis-py ``CredentialProvider``
  adapter.

The one thing that cannot refresh in place is a **username-bearing
pair**: asyncpg resolves ``user=`` once per pool / connection and accepts
a callable only for ``password=``, and a dynamic username is only valid
with the password issued alongside it. Providers that issue a fresh
username per credential (Vault dynamic database credentials) therefore
pin the pair for the pool's life - the callable hands asyncpg the pair's
password - and rotate on the pool rebuild that ``SIGHUP`` /
``TASKQ_RELOAD_INTERVAL`` / ``taskq.worker.deps.reload_credentials``
performs. The rebuild cadence is a :class:`ReloadSchedule`: by default the
operator's explicit interval wins, otherwise it is derived from the lease
the provider granted (``PgCredential.lease_duration``) at
:data:`LEASE_RELOAD_FRACTION` of the TTL, so a pair is replaced with a
full half-life to spare. Every pool builder records the leases it is
issued on its schedule, and every consumer that rebuilds pools (the
worker, ``taskq ui serve``, :class:`taskq.TaskQ`, and the workgroup
supervisor's health pool) reads the interval from it. Under
``cap_by_lease=True``, a consumer that builds a replacement and then
refuses it rolls that active per-resource lease recording back
(:func:`rollback_unpublished_lease`), so the capped cadence keeps
describing the resources actually serving; default legacy mode
(``cap_by_lease=False``) deliberately retains its historical shortest
lease.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import warnings
from collections.abc import Awaitable, Callable, Generator, Iterable, Iterator
from dataclasses import dataclass, field
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast, runtime_checkable
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse, urlsplit, urlunparse

from taskq._forkguard import (
    guarded_or_own_connection_class,
    guarded_or_own_redis_connection_class,
)
from taskq._redis_client import (
    RedisProtocol,
    _redis_import_error,  # pyright: ignore[reportPrivateUsage]  # Why: the shared Redis builders use one actionable missing-extra error.
    build_redis_resilience_kwargs,
    validate_redis_protocol,
)
from taskq._refs import RefResolutionError, resolve_ref
from taskq.connections import (
    _ASYNCPG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,  # pyright: ignore[reportPrivateUsage]  # Why: the generic factory deliberately uses the driver's safe cap; TaskQ's role-aware builders opt into the raised cap explicitly.
    _CONNECTION_INIT_HOOK_ATTR,  # pyright: ignore[reportPrivateUsage]  # Why: the attribute name is owned by taskq.connections; the declaring writers share the single constant so the worker-side reader can never drift from them.
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_PG_CONNECT_TIMEOUT,
    DEFAULT_POOL_MAX_QUERIES,
    DEFAULT_STATEMENT_CACHE_SIZE,
    ConnFactory,
    PoolFactory,
    PoolLifecycleKwargs,
    RedisFactory,
    WorkerConnections,
    direct_tls_kwargs,
    dispatch_connection_class,
    dispatcher_command_timeout_secs,
    force_custom_plan,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    role_reaches_pooler,
    same_pg_endpoint,
    statement_cache_kwargs,
)
from taskq.constants import (
    USE_STATIC_CREDENTIALS_REF as _USE_STATIC_CREDENTIALS_REF,
)
from taskq.obs import get_logger

if TYPE_CHECKING:
    import asyncpg

    from taskq.settings import WorkerSettings

logger = get_logger(__name__)

__all__ = [
    "DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS",
    "LEASE_RELOAD_FRACTION",
    "USE_STATIC_CREDENTIALS",
    "USE_STATIC_CREDENTIALS_REF",
    "CredentialProviderResolutionError",
    "PgCredential",
    "PgCredentialProvider",
    "RedisCredential",
    "RedisCredentialProvider",
    "ReloadSchedule",
    "build_worker_connections",
    "credential_provider_of",
    "dedup_providers_by_identity",
    "enrich_pg_dsn",
    "ensure_sslmode_require",
    "make_dedicated_conn_factory",
    "make_pg_pool_factory",
    "make_redis_client_factory",
    "override_reload_schedule",
    "promote_lease_slot",
    "release_active_lease",
    "reload_schedule_of",
    "resolve_pg_credential_provider",
    "resolve_redis_credential_provider",
    "rollback_unpublished_lease",
    "with_lease_slot",
]


# --- Acquisition deadline and duration validation ---

DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS: Final[float] = 30.0
"""Default deadline in seconds for fetching a credential from an external issuer."""


def _validate_acquisition_timeout(timeout: float) -> float:
    """Validate a credential acquisition timeout and return it as a positive finite float."""
    if isinstance(timeout, bool) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(
            f"acquisition timeout must be a finite positive number of seconds, got {timeout!r}"
        )
    return float(timeout)


def _validate_lease_duration(lease_duration: float | None) -> None:
    """Validate an optional lease duration in seconds."""
    if lease_duration is None:
        return
    if isinstance(lease_duration, bool) or not math.isfinite(lease_duration) or lease_duration <= 0:
        raise ValueError(
            f"lease_duration must be a finite positive number of seconds, got {lease_duration!r}"
        )


def _validate_reload_interval(interval: object) -> None:
    """Validate an explicit rebuild interval, fail-closed.

    A ``bool``, a non-number, a non-finite value or a non-positive one is a
    misconfiguration, not a cadence: accepting it would silently rebuild
    constantly (``0``, tiny values) or never (``inf``), and ``nan`` compares
    false against every bound so the timer would never fire either.
    """
    if interval is None:
        return
    if (
        isinstance(interval, bool)
        or not isinstance(interval, (int, float))
        or not math.isfinite(interval)
        or interval <= 0
    ):
        raise ValueError(
            f"configured reload interval must be a finite positive number of seconds, "
            f"got {interval!r}"
        )


def _validate_non_empty_password(password: object, *, credential_type: str) -> None:
    """Reject a non-string or empty provider-issued password, fail-closed.

    The message never interpolates the value, not even via repr: a malformed
    provider response must not leak secret material into the error. Opaque
    non-empty strings - whitespace included - are secrets and pass verbatim.
    """
    if not isinstance(password, str) or password == "":
        raise ValueError(f"{credential_type}.password must be a non-empty string")


# --- Credential data carriers ---


@dataclass(frozen=True, slots=True)
class PgCredential:
    """A Postgres credential issued by a rotating-credential provider.

    ``password`` is always required (a token or dynamic password).
    ``username``, when set, is applied to the connection's ``user=`` slot by
    :func:`_resolve_effective_pg_username`, which decides **precedence** from
    ``override_dsn_username``: a provider-issued username replaces whatever
    user the DSN names (Vault dynamic DB creds, an explicitly configured
    principal), while a **fallback** username only fills in for a DSN that
    names no user at all. When ``None``, the DSN's existing user is
    preserved.

    ``lease_duration`` is how long, in seconds, the issuer will honour this
    credential - the Vault lease TTL. It is the bound a rebuild schedule
    has to beat for a username-bearing pair (see :class:`ReloadSchedule`),
    and ``None`` when the issuer does not say (token providers, whose
    tokens refresh per connection and never need one).

    ``static_username`` distinguishes a **stable principal** supplied with a
    rotating token (``True``) from a **dynamic lease pair** where username
    and password rotate together (``False``, the default). When ``True``,
    the resolved ``user=`` stays fixed, ``password=`` still refreshes on every
    physical connection, and no pinned-pair reload schedule is required.

    ``override_dsn_username`` says whether ``username`` replaces the DSN's
    user (``True``, the default and the only sensible meaning for a dynamic
    lease pair) or merely covers for a DSN that names none (``False``, used by
    a username *derived* from a token, such as the Entra ID ``xms_mirid``
    identity name). A fallback username must come with a rotating token, so
    ``False`` requires ``static_username=True``: the pair case issues a
    username and password that only authenticate together, and silently
    discarding the issued username would connect as a role the pair's
    password cannot authenticate.
    """

    # Why repr=False: the default dataclass repr embeds the token a provider
    # just fetched - the exact credential this module exists to keep out of
    # DSN strings (see make_pg_pool_factory); repr'd into a log or debugger
    # is the same leak. field() adds no default, so construction is
    # unchanged. username stays repr-able: a principal name, not a secret.
    password: str = field(repr=False)
    username: str | None = None
    lease_duration: float | None = None
    static_username: bool = False
    override_dsn_username: bool = True

    def __post_init__(self) -> None:
        _validate_non_empty_password(self.password, credential_type="PgCredential")
        _validate_lease_duration(self.lease_duration)
        if self.static_username and self.username is None:
            raise ValueError("static_username=True requires a non-None username")
        if not self.override_dsn_username and not self.static_username:
            raise ValueError("override_dsn_username=False requires static_username=True")


def _pins_username_pair(credential: PgCredential) -> bool:
    """Return True when *credential* is a dynamic username+password lease pair.

    Uses ``getattr`` for ``static_username`` so structurally compatible
    third-party ``PgCredential``-shaped objects without that attribute keep
    their existing pair-pinning semantics.
    """
    return credential.username is not None and not bool(
        getattr(credential, "static_username", False)
    )


@dataclass(frozen=True, slots=True)
class RedisCredential:
    """A Redis credential issued by a rotating-credential provider.

    ``lease_duration`` is how long, in seconds, the issuer will honour this
    credential (e.g. a Vault lease TTL), or ``None`` when not reported.
    """

    username: str
    # Why repr=False: same masking rationale as PgCredential.password - the
    # bearer token / password must not survive a repr; username (the
    # managed-identity object ID / principal) is not a credential.
    password: str = field(repr=False)
    lease_duration: float | None = None

    def __post_init__(self) -> None:
        _validate_non_empty_password(self.password, credential_type="RedisCredential")
        _validate_lease_duration(self.lease_duration)


# --- Provider protocols ---


@runtime_checkable
class PgCredentialProvider(Protocol):
    """Provides rotating Postgres credentials on demand.

    Implementations fetch a fresh token / dynamic username+password each
    call. Called by :func:`make_pg_pool_factory` /
    :func:`make_dedicated_conn_factory` once at pool / connection
    construction (to resolve ``user=`` and fail fast). A credential with
    ``username`` unset, or with ``static_username=True`` for a stable
    principal, is then re-fetched for every **physical** connection asyncpg
    opens thereafter - not on each ``acquire()``, which hands back an
    already-authenticated connection from the pool - so token providers are
    expected to cache and only hit the issuing service when the cached token
    is near expiry. A credential that carries a dynamic username with
    ``static_username=False`` is an issued pair used for the pool's life and
    is fetched again only when the pool is rebuilt.
    """

    async def get_pg_credential(self) -> PgCredential:
        """Return a fresh :class:`PgCredential`."""
        ...


@runtime_checkable
class RedisCredentialProvider(Protocol):
    """Provides rotating Redis credentials on demand.

    Implementations fetch a fresh (username, token/password) each call.
    Called by :func:`make_redis_client_factory` once when it builds a
    client - to validate the response before any connection is attempted -
    and again on every reconnect via the redis-py ``CredentialProvider``
    adapter, which is what a connection authenticates with.
    """

    async def get_redis_credential(self) -> RedisCredential:
        """Return a fresh :class:`RedisCredential`."""
        ...


# --- Selecting static credentials or a provider from a reference ---


#: The ``module:attr`` reference an operator writes to select static DSN/URL
#: authentication for one service deliberately. Resolves to
#: :data:`USE_STATIC_CREDENTIALS`; see :data:`taskq.constants.USE_STATIC_CREDENTIALS_REF`.
USE_STATIC_CREDENTIALS_REF: Final[str] = _USE_STATIC_CREDENTIALS_REF

_PROVIDER_REF_EXAMPLE: Final[str] = "myapp.auth:make_provider"

_SYNCHRONOUS_FACTORY_GUIDANCE: Final[str] = (
    "provider factories must be synchronous zero-arg callables: credentials "
    "resolve during synchronous startup, where an async factory cannot be "
    "awaited. Return the provider instance from a plain `def` factory, see "
    "docs/guides/managed-identities.md."
)


class CredentialProviderResolutionError(ValueError):
    """A credential-provider reference that cannot be used safely.

    Raised by :func:`resolve_pg_credential_provider` and
    :func:`resolve_redis_credential_provider`. A CLI translates it into an
    operator-facing stderr line and exit 1; a library or workgroup caller
    lets it propagate, because a credential path that degrades silently
    authenticates with a static password and looks healthy until the first
    reconnect after the deploy.
    """


class _UseStaticCredentials:
    """Identity-only marker type for :data:`USE_STATIC_CREDENTIALS`.

    Not an ``Enum`` or a string: a provider reference is compared with ``is``,
    so no equality-spoofed object and no unrelated instance of this class can
    opt an environment into static credentials.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "USE_STATIC_CREDENTIALS"


#: Returned by - or named as - a credential-provider reference to opt this
#: environment into the static DSN/URL path. Deliberately distinct from a
#: factory that accidentally returns ``None``, which fails closed.
USE_STATIC_CREDENTIALS: Final[_UseStaticCredentials] = _UseStaticCredentials()


type CredentialService = Literal["postgresql", "redis"]


def resolve_pg_credential_provider(ref: str) -> PgCredentialProvider | None:
    """Resolve a Postgres credential-provider reference, or ``None`` for static auth.

    Accepts the shapes an application naturally exports: a provider instance
    (``myapp.auth:PROVIDER``), a zero-arg factory returning one
    (``myapp.auth:make_provider``), the provider class itself when its
    constructor takes no required arguments, or :data:`USE_STATIC_CREDENTIALS`
    (directly or returned by the factory) to select the static DSN path.

    Every other shape is :class:`CredentialProviderResolutionError`: an
    invalid reference, a factory that raised, an object without an async
    ``get_pg_credential()``, and - most importantly - ``None``. A factory with
    a missing ``return`` must not silently downgrade a deployment to static
    passwords, so opting out is an explicit sentinel and never an accident.
    """
    provider = _resolve_credential_provider(ref, service="postgresql", method="get_pg_credential")
    return cast(PgCredentialProvider, provider) if provider is not None else None


def resolve_redis_credential_provider(ref: str) -> RedisCredentialProvider | None:
    """Resolve a Redis credential-provider reference, or ``None`` for static auth.

    Same contract as :func:`resolve_pg_credential_provider`, against async
    ``get_redis_credential()`` and reporting ``redis`` as the service.
    """
    provider = _resolve_credential_provider(ref, service="redis", method="get_redis_credential")
    return cast(RedisCredentialProvider, provider) if provider is not None else None


def dedup_providers_by_identity(providers: Iterable[object]) -> list[object]:
    """Deduplicate *providers* by ``is`` identity, preserving their order.

    One instance may serve several roles (an Entra ID provider behind both the
    Postgres and Redis reference) and must then be closed once. ``set`` /
    ``dict.fromkeys`` deduplication needs hashable objects, which a provider
    declared as a plain ``@dataclass(eq=True)`` is not; and equality is the
    wrong relation here anyway: two distinct instances that compare equal own
    two separate credential sessions, so each is released on its own. ``id`` is
    a safe key because the returned list keeps every provider alive, and
    therefore every id unique, for the duration of the call.
    """
    unique: list[object] = []
    seen: set[int] = set()
    for provider in providers:
        key = id(provider)
        if key in seen:
            continue
        seen.add(key)
        unique.append(provider)
    return unique


def _resolve_credential_provider(
    ref: str, *, service: CredentialService, method: str
) -> object | None:
    """Shared implementation of the two public resolvers.

    *method* is the async protocol method the resolved object must
    implement, and *service* is the field the static-credentials warning
    reports. Resolution is synchronous startup work, so a factory must be
    synchronous too: an ``async def`` factory cannot be awaited here (no
    event loop exists yet), and calling one anyway would leave its
    coroutine to be garbage-collected with a ``RuntimeWarning`` - the real
    misconfiguration buried under the noise.
    """
    try:
        obj: object = resolve_ref(ref, example=_PROVIDER_REF_EXAMPLE)
    except RefResolutionError as exc:
        raise CredentialProviderResolutionError(str(exc)) from exc

    if obj is USE_STATIC_CREDENTIALS:
        _warn_static_credentials(service, ref)
        return None

    if isinstance(obj, type) or (callable(obj) and not callable(getattr(obj, method, None))):
        # Dynamic dispatch at the configuration boundary: the class or
        # zero-arg factory shape is proven callable above, and its result is
        # protocol-checked below.
        if inspect.iscoroutinefunction(obj):
            raise CredentialProviderResolutionError(
                f"{ref} is an async factory; {_SYNCHRONOUS_FACTORY_GUIDANCE}"
            )
        factory = cast("Callable[[], object]", obj)
        try:
            obj = factory()
        except Exception as exc:
            raise CredentialProviderResolutionError(
                f"calling {ref} raised {type(exc).__name__}: {exc}"
            ) from exc
        if obj is USE_STATIC_CREDENTIALS:
            _warn_static_credentials(service, ref)
            return None
        if inspect.isawaitable(obj):
            # Close the coroutine instead of leaving it for the garbage
            # collector to warn about. Callable-instance async factories
            # (``async def __call__``) land here rather than at the
            # iscoroutinefunction gate, which does not see through
            # ``__call__``.
            awaitable_kind = type(obj).__name__
            if isinstance(obj, CoroutineType):
                obj.close()
            raise CredentialProviderResolutionError(
                f"the factory at {ref} returned an awaitable "
                f"({awaitable_kind}); {_SYNCHRONOUS_FACTORY_GUIDANCE}"
            )

    if obj is None:
        raise CredentialProviderResolutionError(
            f"{ref} resolved to None; a provider factory that forgets to return its "
            f"provider must not silently fall back to static {service} authentication. "
            f"Return the provider, or name {USE_STATIC_CREDENTIALS_REF} to select static "
            f"credentials deliberately."
        )
    if not inspect.iscoroutinefunction(getattr(obj, method, None)):
        raise CredentialProviderResolutionError(
            f"{ref} resolved to {type(obj).__name__}, which does not implement async "
            f"{method}(). Provide a credential provider instance, a zero-arg factory "
            "returning one, or the provider class, see docs/guides/managed-identities.md."
        )
    return obj


def _warn_static_credentials(service: CredentialService, ref: str) -> None:
    """Report a deliberate static-credentials selection, redacted.

    *ref* is a configuration value (``module:attr``), never a DSN or URL; the
    two fields are exactly what an operator needs to find the setting, and no
    credential material can reach the record.
    """
    logger.warning("credential-provider-static-fallback", service=service, ref=ref)


# --- DSN enrichment ---


def _encode_userinfo_at_signs(dsn: str) -> str:
    """Percent-encode raw ``@`` inside userinfo for asyncpg's first-``@`` split."""
    parsed = urlparse(str(dsn))
    userinfo, separator, hostspec = parsed.netloc.rpartition("@")
    if not separator or "@" not in userinfo:
        return str(dsn)
    netloc = f"{userinfo.replace('@', '%40')}@{hostspec}"
    return urlunparse(parsed._replace(netloc=netloc))


def ensure_sslmode_require(dsn: str) -> str:
    """Add ``sslmode=require`` to *dsn* unless an sslmode is already set.

    An explicit sslmode is never overridden - in particular stronger
    modes (``verify-ca`` / ``verify-full``) must not be downgraded:
    ``require`` skips certificate verification, which would expose the
    very token this module injects to a MITM.

    Public because anyone assembling a credential-bearing DSN by hand needs
    exactly this rule and must not re-derive it: a token path that silently
    connects without TLS puts the credential on the wire. The factory
    builders in this module apply it for you; reach for it directly only on
    the DSN paths they do not cover (a raw ``asyncpg.connect``, a migration
    connection, a DSN handed to another library).

    ``sslmode=disable`` is an explicit choice and is preserved - that is how
    a test container or a Unix-socket deployment opts out. Raw ``@`` characters
    inside userinfo are percent-encoded so a hand-written password cannot move
    the authority boundary asyncpg reads.

    Because an explicit ``verify-ca``/``verify-full`` is passed through
    untouched, it reaches asyncpg needing a CA bundle that this helper does
    not supply: asyncpg and libpq do not fall back to the system trust store
    for a verifying sslmode, they look for ``~/.postgresql/root.crt`` and
    raise ``ClientConfigurationError`` while *parsing connection arguments*
    (before any socket is opened) when it is absent - which is the normal
    case in a container. Such a DSN must carry its own ``sslrootcert=``
    (or set ``PGSSLROOTCERT``); see the *sslmode* note in
    ``docs/guides/managed-identities.md``. Deliberately not defaulted here:
    picking a trust root is a security decision and the correct bundle is
    environment-specific.
    """
    dsn = _encode_userinfo_at_signs(dsn)
    parsed = urlparse(str(dsn))
    query = parse_qs(parsed.query, keep_blank_values=True)
    if "sslmode" in query:
        return str(dsn)
    query["sslmode"] = ["require"]
    return urlunparse(parsed._replace(query=urlencode(query, doseq=True)))


def _dsn_has_username(dsn: str) -> bool:
    """Whether *dsn* already names a Postgres user of its own.

    Both slots asyncpg resolves count: the userinfo user (which wins when
    both are set) and a ``?user=`` query parameter. Empty values name nobody
    (asyncpg falls back to the OS user); whitespace-only values are treated
    as blank too, so a credential may fill the slot.
    """
    parsed = urlparse(str(dsn))
    if unquote(parsed.username or "").strip():
        return True
    query_users = parse_qs(parsed.query, keep_blank_values=True).get("user", ())
    return any(user.strip() for user in query_users)


def _resolve_effective_pg_username(dsn: str, credential: PgCredential, *, role: str) -> str | None:
    """The username that must win the connection's ``user=`` slot, if any.

    The one place that decides DSN-versus-credential precedence, shared by
    :func:`enrich_pg_dsn`, :func:`make_pg_pool_factory` and
    :func:`make_dedicated_conn_factory` so the three cannot disagree about
    who the connection authenticates as. ``None`` means "leave the DSN's own
    user alone".

    * an explicit override (``override_dsn_username=True``, the default) wins
      over both userinfo and ``?user=``: the provider was configured with a
      principal that is the one fact about who to authenticate as;
    * a fallback username (``False``, a name derived from the token) only
      fills a DSN that names nobody. When the DSN does name a role, that role
      is preserved - a deployment authenticating with a managed-identity
      token while connecting as a distinct PostgreSQL group role - and the
      yield is reported (``pg-credential-dsn-username-preserved``) so the
      operator can see that the DSN role won over the fallback principal.
    """
    if credential.username is not None and getattr(credential, "override_dsn_username", True):
        return credential.username

    parsed = urlparse(str(dsn))
    userinfo_user = parsed.username or ""
    query_user = None
    if userinfo_user and not unquote(userinfo_user).strip():
        # Asyncpg gives non-empty raw userinfo precedence over ?user=. Return the
        # query role explicitly so decoded-blank userinfo cannot shadow it.
        query_users = parse_qs(parsed.query, keep_blank_values=True).get("user", ())
        query_user = next((user for user in reversed(query_users) if user.strip()), None)

    if credential.username is None:
        return query_user
    if query_user is None and not _dsn_has_username(dsn):
        return credential.username
    logger.info(
        "pg-credential-dsn-username-preserved",
        role=role,
        credential_username=credential.username,
        reason=(
            "the credential's username is a fallback: it only fills a DSN that names "
            "no user, and this DSN names its own, which wins"
        ),
    )
    return query_user


def enrich_pg_dsn(dsn: str, credential: PgCredential) -> str:
    """Apply *credential* to *dsn* and return a self-contained DSN string.

    The credential is written into the DSN **userinfo** (percent-encoded),
    replacing any existing userinfo password - and replacing the userinfo
    user when :func:`_resolve_effective_pg_username` says the credential's
    username wins (an explicit principal, a Vault dynamic pair). A username
    that only fills a user-less DSN leaves an existing userinfo or
    ``?user=`` principal intact. This is the only slot that is guaranteed to
    take effect: asyncpg's resolver applies userinfo *before* query
    parameters (both behind
    ``if user is None`` / ``if password is None`` guards), so a
    query-string ``user=`` / ``password=`` is silently ignored whenever
    the DSN already carries userinfo. A stale ``password=`` query
    parameter is dropped (always shadowed by the userinfo password);
    a ``user=`` query parameter is dropped only when the userinfo
    carries a user to shadow it - a query-carried user with no userinfo
    user is the effective principal and is preserved.

    ``sslmode=require`` is added only when the DSN has no explicit
    sslmode, so stronger modes (``verify-full``) are never downgraded.

    Prefer the factory builders (:func:`make_pg_pool_factory` /
    :func:`make_dedicated_conn_factory`) where possible - they pass the
    credential as keyword arguments instead, keeping the token out of
    the DSN string entirely.
    """
    dsn = _encode_userinfo_at_signs(dsn)
    parsed = urlparse(str(dsn))
    query = parse_qs(parsed.query, keep_blank_values=True)
    query.pop("password", None)

    hostspec = parsed.netloc.rpartition("@")[2]
    effective_user = _resolve_effective_pg_username(dsn, credential, role="dsn")
    # A credential-supplied username (or a query role promoted past blank
    # userinfo) is percent-encoded; an existing userinfo role is kept exactly
    # as written so its already-encoded principal remains byte-identical.
    user = quote(effective_user, safe="") if effective_user is not None else (parsed.username or "")
    if user:
        # The userinfo will carry a user, which shadows any query user= in
        # asyncpg's resolver - drop the stale query copy. When the userinfo
        # has no user (credential.username unset, none in the DSN), a query
        # user= is the effective principal and must be preserved.
        query.pop("user", None)
    netloc = f"{user}:{quote(credential.password, safe='')}@{hostspec}"

    query.setdefault("sslmode", ["require"])
    new_query = urlencode(query, doseq=True)
    return urlunparse(parsed._replace(netloc=netloc, query=new_query))


# --- Per-connection credential refresh ---


def _make_pg_password_callable(
    provider: PgCredentialProvider,
    *,
    pinned: PgCredential,
    role: str,
) -> Callable[[], Awaitable[str]]:
    """Build the ``password=`` callable asyncpg invokes per physical connection.

    asyncpg resolves a callable ``password`` inside ``_connect_addr``, which
    runs for **every** physical connection - those opened when the pool is
    created, those opened later by pool growth, and the replacements opened
    after ``max_inactive_connection_lifetime`` recycles an idle connection. It
    awaits the result when the callable returns an awaitable, so an async
    provider is called directly with no thread bridge. asyncpg also retains the
    *original* parameters (callable intact) for its SSL-mode retry path, so the
    callable is never collapsed into a one-shot string.

    This is what makes rotating credentials work without external rotation.
    Postgres authenticates at connect time only, so a token baked in as a fixed
    string keeps working on already-open connections and fails on every new one
    roughly one token-lifetime after deploy - green at rollout, dead hours
    later.

    *pinned* is the credential the pool / connection was built with. Which of
    its shapes it has decides what the callable does per connection:

    * ``username is None`` or ``static_username=True`` (Entra ID, AWS IAM RDS):
      the principal is stable - the user the DSN names, or a static ``user=``
      supplied at pool build (a derived username only fills a DSN that names
      none) - and only the token rotates, so every physical
      connection re-fetches and authenticates with the current token. A later
      credential that changes whether a username is present, or changes its
      value, fails closed rather than sending one principal's token under the
      principal pinned at pool build. The comparison is on the credential's
      own username, so it holds even when the DSN's user, not the credential's,
      won the ``user=`` slot.
    * ``username`` set with ``static_username=False`` (Vault dynamic database
      credentials): the username and password were **issued together as one
      lease** and are only valid as a pair. asyncpg's ``user=`` is not
      callable - it is resolved once in ``_parse_connect_arguments`` - so the
      pool is pinned to that username for its life, and the only password that
      can ever authenticate it is the pair's. Re-fetching here would burn a
      fresh lease per physical connection and hand asyncpg a password for a
      username the pool was never built with. The callable therefore returns
      the pinned pair's password; the pair is replaced when the factory is
      re-invoked (``SIGHUP`` / ``reload_credentials`` rebuilding the pool),
      which is where a lease rotates.
    """
    if _pins_username_pair(pinned):
        pair_password = pinned.password

        async def _pinned_pair_password() -> str:
            return pair_password

        return _pinned_pair_password

    async def _fetch_password() -> str:
        try:
            credential = await provider.get_pg_credential()
        except Exception as exc:
            # Re-raised unchanged so the provider's own exception type and
            # traceback survive for the operator; asyncpg propagates it out of
            # create_pool()/connect() as a connection failure rather than
            # retrying or falling back to an unauthenticated connection.
            logger.error(
                "pg-credential-refresh-failed",
                role=role,
                error=str(exc),
                error_type=type(exc).__name__,
            )
            raise
        if credential.username != pinned.username:
            logger.error(
                "pg-credential-username-changed",
                role=role,
                pinned_username=pinned.username,
                refreshed_username=credential.username,
            )
            raise RuntimeError(
                f"PG credential provider changed username from {pinned.username!r} "
                f"to {credential.username!r} while the pool principal is pinned; "
                "refusing to authenticate a pinned principal with a different "
                "principal's token"
            )
        return credential.password

    return _fetch_password


# --- Reload schedule ---


LEASE_RELOAD_FRACTION: Final[float] = 0.5
"""Fraction of a granted lease TTL at which a pinned pair is rebuilt.

Half the TTL leaves a full half-life for the rebuild to fail and be retried
before the issuer revokes the pair: a rebuild that fails at ``T + TTL/2``
still has until ``T + TTL`` before every reconnect on the old pool starts
failing authentication - the renew-at-half-life rule lease-issuing
secret stores apply to their own renewals."""

_RELOAD_SCHEDULE_ATTR: Final[str] = "taskq_reload_schedule"

_RELOAD_SOURCE_ATTR: Final[str] = "taskq_reload_source"

_RELOAD_SLOT_ATTR: Final[str] = "taskq_reload_slot"

_SLOTTED_BASE_ATTR: Final[str] = "_taskq_slotted_base"
"""The factory a :func:`with_lease_slot` view wraps, so view-of-view re-slots."""

_PROVIDER_ATTR: Final[str] = "taskq_credential_provider"

_DEFAULT_SOURCE: Final[object] = object()
"""The source a direct :meth:`ReloadSchedule.record` call records under."""

_DEFAULT_SLOT: Final[object] = object()
"""The active-lease slot of a factory that serves one resource at a time."""

_UNSET_SLOT: Final[object] = object()
"""Sentinel indicating the caller omitted *slot* and should inherit any view slot."""

_ActiveLeaseKey = tuple[object, object]
"""``(source, slot)``: the factory that issued a lease and the resource it serves."""


@dataclass(frozen=True, slots=True)
class _ActiveLeaseState:
    """A copy of the active leases a schedule accounts for.

    Taken before a consumer invokes one of its factories: the factory
    records the lease it was issued as soon as the driver hands back a pool
    or connection, and a consumer that then refuses the replacement must put
    the lease of the resource still serving back (see
    :func:`rollback_unpublished_lease`). Full snapshots are recursive because
    a composed schedule's leases live on its sources; a scoped snapshot covers
    one factory's resource slots and protects every other entry from one
    rejected build's rollback.
    """

    active_leases: dict[_ActiveLeaseKey, tuple[float | None, bool]]
    sources: tuple[_ActiveLeaseState, ...] = ()
    scope: tuple[object, object | None] | None = None
    """``(source, slot)`` this snapshot covers; ``None`` covers the whole tree."""


def _in_scope(key: _ActiveLeaseKey, scope: tuple[object, object | None]) -> bool:
    """Whether an active lease *key* falls inside a snapshot *scope*.

    A scope names a factory and, when the consumer declared one, the resource
    slot inside it; a ``None`` slot covers every resource of that factory.
    Source tokens use identity, while resource labels use the same equality
    semantics as the active-lease dictionary keys.
    """
    source, slot = scope
    return key[0] is source and (slot is None or key[1] == slot)


@dataclass(slots=True, eq=False)
class ReloadSchedule:
    """How often pools built through a credential provider are rebuilt.

    A dynamic username+password lease pair pins its pool to that pair (see
    :func:`_make_pg_password_callable`), so the only rotation is a pool
    rebuild, and the rebuild has to happen before the issuer revokes the
    pair. This object is the single source of that cadence:

    * ``configured`` is the operator's explicit interval
      (``TASKQ_RELOAD_INTERVAL`` on the worker and ``taskq ui serve``,
      ``reload_interval=`` on :class:`taskq.TaskQ`). By default it always
      wins.
    * Otherwise the interval is **derived from the granted lease**: the
      pool builders record ``PgCredential.lease_duration`` here as each
      credential is issued, and :attr:`interval` is the shortest lease
      seen so far scaled by :data:`LEASE_RELOAD_FRACTION`. Shortest, not
      latest, because Vault caps a lease at the issuing token's remaining
      TTL - a lease that came back shorter than the last is the bound that
      now has to be beaten.
    * ``None`` when nothing is configured and no issued credential carried
      a lease - there is nothing to schedule, and a dynamic lease pair
      built against such a schedule warns at build time
      (``pg-lease-pair-pinned-without-reload``).

    ``cap_by_lease=True`` turns ``configured`` into a **ceiling** instead of
    an override: the cadence is the shorter of ``configured`` and the
    lease-derived interval of the pairs **currently in service**, so a lease
    granted shorter than the configured interval tightens the cadence and a
    later, longer grant relaxes it back up. Opt-in, because it reads leases
    by what each factory currently holds rather than by the shortest lease
    ever seen: a transiently short grant no longer shortens the cadence for
    the life of the process, and a factory that switches to a token
    credential stops contributing a cap at all. What it holds is per
    resource: a factory that serves several resources at once tracks each
    one's lease separately once the consumer names them
    (:func:`with_lease_slot`).

    ``sources`` composes schedules: a consumer that rebuilds several
    factories (the worker's role pools and dedicated connections) reads
    one schedule whose lease is the shortest across all of them, and whose
    ``configured`` is its own. The composite is live - a lease recorded on
    a source after composition is seen through it.

    One schedule is normally shared by every factory a consumer rebuilds
    (:func:`build_worker_connections` does this); a factory built without
    one declares its own, which :func:`reload_schedule_of` returns so a
    consumer handed an opaque factory can still adopt it.
    """

    configured: float | None = None
    sources: tuple[ReloadSchedule, ...] = ()
    cap_by_lease: bool = False
    _lease_duration: float | None = field(default=None, init=False)
    _pins_pair: bool = field(default=False, init=False)
    _active_leases: dict[_ActiveLeaseKey, tuple[float | None, bool]] = field(
        default_factory=dict[_ActiveLeaseKey, tuple[float | None, bool]], init=False
    )
    _change_listeners: list[Callable[[], None]] = field(
        default_factory=list[Callable[[], None]], init=False
    )

    def __post_init__(self) -> None:
        _validate_reload_interval(self.configured)

    def record(
        self,
        credential: PgCredential,
        *,
        source: object = _DEFAULT_SOURCE,
        slot: object = _DEFAULT_SLOT,
    ) -> None:
        """Note a credential a factory on this schedule was just issued.

        *source* identifies the factory that was issued it and *slot* the
        resource that factory built, so a schedule shared by several factories
        - or by one factory serving several resources at once - can tell their
        leases apart: each ``(source, slot)`` entry is replaced by its next
        credential, while the others keep the lease their pool / connection is
        still serving. A consumer that keeps several resources open from one
        factory gives each its own slot (see :func:`with_lease_slot`); the
        entry stands for a resource in service, so a consumer that builds and
        then refuses the replacement rolls the recording back
        (:func:`rollback_unpublished_lease`).
        """
        pins_pair = _pins_username_pair(credential)
        self._active_leases[(source, slot)] = (
            credential.lease_duration if pins_pair else None,
            pins_pair,
        )
        if pins_pair:
            self._pins_pair = True
        if credential.lease_duration is not None:
            self._lease_duration = (
                credential.lease_duration
                if self._lease_duration is None
                else min(self._lease_duration, credential.lease_duration)
            )
        self._notify_change()

    def release(self, *, source: object = _DEFAULT_SOURCE, slot: object = _DEFAULT_SLOT) -> None:
        """Forget the active lease of a resource that has been closed.

        The active entries describe the resources in service, so a consumer
        that closes one without building a replacement - the maintenance
        leader dropping its monitor and cron connections on demotion - releases
        its entry instead of leaving a closed connection capping the cadence.
        Keyed exactly like :meth:`record`, so it releases the resource the
        consumer names and no other. A slot the schedule never recorded is a
        no-op: nothing was capping the cadence.
        """
        if self._active_leases.pop((source, slot), None) is not None:
            self._notify_change()

    def _move_active_lease(self, *, source: object, from_slot: object, to_slot: object) -> None:
        """Move a staged active-lease entry into its published resource slot."""
        entry = self._active_leases.pop((source, from_slot), None)
        if entry is None:
            return
        previous = self._active_leases.get((source, to_slot))
        self._active_leases[(source, to_slot)] = entry
        if previous != entry:
            self._notify_change()

    @contextlib.contextmanager
    def on_change(self) -> Generator[asyncio.Event]:
        """An event that is set whenever this schedule's active leases change.

        :meth:`record`, :meth:`release` and a rollback of unpublished state set
        it, including when the change lands on a composed source, so a consumer
        parked on :attr:`interval` can re-arm its timer at the new cadence
        instead of waiting out the
        interval it read before the change. The worker's reload coordinator
        does exactly that for the leases a notify reconnect or leader open
        records while it sleeps.

        A change is not a reload request: the waiting consumer re-reads
        :attr:`interval` and re-arms. Each use gets its own event, so the next
        wait is edge-triggered and a change already acted on never re-fires.
        Use it from the event loop that owns the schedule: a listener sets an
        :class:`asyncio.Event`, and every factory build records from that loop.
        """
        event = asyncio.Event()
        watched = list(self._watched_schedules())
        for schedule in watched:
            schedule._change_listeners.append(event.set)
        try:
            yield event
        finally:
            for schedule in watched:
                schedule._change_listeners.remove(event.set)

    def _watched_schedules(self) -> Iterator[ReloadSchedule]:
        """This schedule and every composed source, recursively."""
        yield self
        for source in self.sources:
            yield from source._watched_schedules()

    def _notify_change(self) -> None:
        """Wake everyone watching this schedule for a lease change."""
        for listener in self._change_listeners:
            listener()

    def _snapshot_active_state(
        self, *, source: object | None = None, slot: object | None = None
    ) -> _ActiveLeaseState:
        """Copy active leases, recursively or for one factory's *source*.

        The legacy historical minimum (:attr:`_lease_duration`) is not part
        of it: that field deliberately keeps the shortest lease ever issued,
        while the active leases are what each factory's resource is serving
        right now. A scoped snapshot - one factory, or one factory's *slot* -
        lets a rejected replacement roll back without overwriting siblings
        published concurrently.
        """
        if source is not None:
            scope = (source, slot)
            return _ActiveLeaseState(
                active_leases={
                    key: entry
                    for key, entry in self._active_leases.items()
                    if _in_scope(key, scope)
                },
                scope=scope,
            )
        return _ActiveLeaseState(
            active_leases=dict(self._active_leases),
            sources=tuple(child._snapshot_active_state() for child in self.sources),
        )

    def _restore_active_state(self, state: _ActiveLeaseState) -> None:
        """Put active leases back to what *state* captured."""
        if state.scope is not None:
            changed = False
            for key in {
                key
                for key in (*self._active_leases, *state.active_leases)
                if _in_scope(key, state.scope)
            }:
                previous = state.active_leases.get(key)
                if self._active_leases.get(key) == previous:
                    continue
                changed = True
                if previous is None:
                    self._active_leases.pop(key, None)
                else:
                    self._active_leases[key] = previous
            if changed:
                self._notify_change()
            return
        changed = self._active_leases != state.active_leases
        self._active_leases = dict(state.active_leases)
        if changed:
            self._notify_change()
        for child, child_state in zip(self.sources, state.sources, strict=True):
            child._restore_active_state(child_state)

    def _active_entries(self) -> Iterator[tuple[float | None, bool]]:
        """Each resource's active lease and whether it pins a pair, recursively."""
        yield from self._active_leases.values()
        for source in self.sources:
            yield from source._active_entries()

    def _active_pair_lease(self) -> float | None:
        """Shortest lease among the pinned pairs currently in service."""
        leases = [
            lease for lease, pins_pair in self._active_entries() if pins_pair and lease is not None
        ]
        return min(leases) if leases else None

    def _lease_interval(self) -> float | None:
        """The cadence the accounted-for lease implies on its own, or ``None``."""
        lease = self.lease_duration
        return None if lease is None else lease * LEASE_RELOAD_FRACTION

    @property
    def lease_duration(self) -> float | None:
        """Shortest lease TTL this schedule accounts for, in seconds.

        In capped mode this is the shortest lease among the pinned pairs
        currently in service, so a recovered lease is reported at its new,
        longer TTL; otherwise it is the shortest lease ever recorded.
        """
        if self.cap_by_lease:
            return self._active_pair_lease()
        leases = [self._lease_duration, *(source.lease_duration for source in self.sources)]
        known = [lease for lease in leases if lease is not None]
        return min(known) if known else None

    @property
    def pins_pair(self) -> bool:
        """Whether a dynamic username+password pair needs a rebuild.

        Legacy mode retains any pair ever issued here or through a source.
        Capped mode counts only current entries, so a source that moved to a
        token credential stops reporting a pin.
        """
        if self.cap_by_lease:
            return any(pins_pair for _, pins_pair in self._active_entries())
        return self._pins_pair or any(source.pins_pair for source in self.sources)

    @property
    def interval(self) -> float | None:
        """Seconds between rebuilds.

        ``configured``, else the lease-derived interval, else ``None``. In
        capped mode, the shorter of ``configured`` and the lease-derived
        interval, so an active lease granted shorter than the configured
        interval tightens the cadence and a recovered one relaxes it.
        """
        if not self.cap_by_lease:
            if self.configured is not None:
                return self.configured
            return self._lease_interval()
        lease_interval = self._lease_interval()
        if self.configured is None:
            return lease_interval
        if lease_interval is None:
            return self.configured
        return min(self.configured, lease_interval)

    @property
    def derived(self) -> bool:
        """True when :attr:`interval` comes from a granted lease rather
        than an explicit setting.

        In capped mode that includes a lease short enough to tighten a
        configured interval, which is still a cadence the operator did not
        ask for.
        """
        if not self.cap_by_lease:
            return self.configured is None and self.lease_duration is not None
        lease_interval = self._lease_interval()
        return lease_interval is not None and (
            self.configured is None or lease_interval < self.configured
        )


def reload_schedule_of(factory: object) -> ReloadSchedule | None:
    """The :class:`ReloadSchedule` a pool / connection factory declares.

    Every factory :func:`make_pg_pool_factory` and
    :func:`make_dedicated_conn_factory` return declares the schedule it
    records leases on; a consumer handed an opaque factory (``TaskQ(
    pool_factory=...)``, a hand-assembled ``WorkerConnections``) reads it
    here to derive its rebuild cadence. ``None`` for a factory built some
    other way - such a factory has no lease to report.
    """
    schedule = getattr(factory, _RELOAD_SCHEDULE_ATTR, None)
    return schedule if isinstance(schedule, ReloadSchedule) else None


def override_reload_schedule(
    sources: tuple[ReloadSchedule, ...], override: float | None, *, role: str
) -> ReloadSchedule:
    """The schedule a consumer runs on when its explicit interval wins.

    *override* is the consumer-level interval (``reload_interval=`` on
    :class:`taskq.TaskQ`, ``TASKQ_RELOAD_INTERVAL`` on the worker;
    ``taskq ui serve`` always uses the default legacy
    ``ReloadSchedule(configured=settings.reload_interval)``). The wrapper's
    cadence is that interval alone: each
    declared schedule in *sources* stops contributing its own, so a capped
    declaration loses the ceiling it declared along with the lease
    tightening that ceiling stood for - the pair it pinned is now rebuilt
    only as often as *override* says, which is why every ceiling the wrap
    discards is warned about here instead of passing silently. A consumer with
    no *override* adopts a capped declaration directly (or composes several as
    capped) rather than wrapping it in a legacy parent that would ignore the
    cap.

    *role* names the consumer whose interval is doing the overriding.
    """
    if override is not None:
        for schedule in sources:
            if not schedule.cap_by_lease:
                continue
            logger.warning(
                "pg-lease-cap-overridden",
                role=role,
                reload_interval=override,
                configured_interval=schedule.configured,
                reason=(
                    "the explicit reload interval wins over the ceiling this "
                    "factory's schedule declared, so the cadence no longer "
                    "tightens to the active lease: a lease granted shorter "
                    "than the interval revokes the pinned pair before the "
                    "next rebuild, and every reconnect in between fails "
                    "authentication"
                ),
                remedy=(
                    "remove the explicit interval so the declared schedule "
                    "governs the cadence, or set it at or below half the "
                    "shortest lease the issuer grants"
                ),
            )
    return ReloadSchedule(configured=override, sources=sources)


def release_active_lease(factory: object, slot: object = _UNSET_SLOT) -> None:
    """Release the active lease *factory* recorded for resource *slot*.

    Call this where a consumer closes one of the factory's resources without
    building a replacement. The active entries describe what is in service, so
    a closed connection must stop capping the cadence: the maintenance leader
    closes its monitor and cron connections on demotion and only reopens them
    when it is elected again (which may never happen), and holding their leases
    would keep the whole worker rebuilding on their short cadence.

    When *slot* is omitted, a view returned by :func:`with_lease_slot`
    releases its own slot, and an unslotted factory releases its default slot.
    Release only inside the identity guard that already protects the attribute
    - a close suspended in ``await`` can be overtaken by a reopen of the same
    slot, whose fresh lease the late release would erase. Paired with
    :func:`with_lease_slot`, which names the resource on the recording side.
    No-op for a factory that declares no schedule or source identity: it
    recorded nothing.
    """
    schedule = reload_schedule_of(factory)
    source = getattr(factory, _RELOAD_SOURCE_ATTR, None)
    if schedule is None or source is None:
        return
    resolved_slot = (
        getattr(factory, _RELOAD_SLOT_ATTR, _DEFAULT_SLOT) if slot is _UNSET_SLOT else slot
    )
    schedule.release(source=source, slot=resolved_slot)


def promote_lease_slot(factory: object, target_slot: object) -> None:
    """Move an active-lease entry recorded on *factory*'s slot to *target_slot*.

    Used when a consumer builds a replacement connection under a temporary
    staging slot outside a state lock so a concurrent close or sibling build
    cannot collide with its lease entry, then promotes the staged entry into
    the live resource's *target_slot* atomically on publication. No-op when
    *factory* declares no schedule or source identity, or when no staged entry
    was recorded.
    """
    schedule = reload_schedule_of(factory)
    source = getattr(factory, _RELOAD_SOURCE_ATTR, None)
    if schedule is None or source is None:
        return
    from_slot = getattr(factory, _RELOAD_SLOT_ATTR, _DEFAULT_SLOT)
    if from_slot == target_slot:
        return
    schedule._move_active_lease(  # pyright: ignore[reportPrivateUsage]  # Why: this function is the single public promotion boundary for ReloadSchedule's active-lease map.
        source=source, from_slot=from_slot, to_slot=target_slot
    )


@contextlib.contextmanager
def rollback_unpublished_lease(factory: object) -> Generator[None]:
    """Undo the active per-resource lease *factory* records under ``cap_by_lease=True`` unless published.

    A factory records the lease of the credential it was issued as soon as
    the driver hands back a pool or connection, because a build that fails
    there must not touch the live resource's lease at all. A consumer that
    still has fallible work to do before the replacement is published (the
    PostgreSQL floor probe on the replacement, re-issuing ``LISTEN`` on a
    rebuilt notify connection) can still refuse it afterwards, and might be
    cancelled doing so; that recording then belongs to a resource nothing
    serves. Under ``cap_by_lease`` leaving it in place would relax the
    cadence of the pair still serving past its own expiry.

    Snapshot before the build, publish inside the block, and the recorded
    active lease is discarded on any ``BaseException`` before publication -
    including cancellation - while a published one is kept, because the block
    has already returned normally by then. Rollback covers the active
    per-resource entries only: legacy mode deliberately retains its historical
    shortest lease and pair pin. TaskQ's factories declare their source
    identity too, so rollback restores only that factory's entries - or only
    the slot a :func:`with_lease_slot` view serves - and cannot overwrite a
    sibling's concurrent publication. The companion of
    :func:`reload_schedule_of` for a consumer that owns its factories'
    lifecycle: a factory that declares no schedule recorded nothing, so the
    block publishes without any state to roll back.
    """
    schedule = reload_schedule_of(factory)
    if schedule is None:
        yield
        return
    source = getattr(factory, _RELOAD_SOURCE_ATTR, None)
    slot = getattr(factory, _RELOAD_SLOT_ATTR, None)
    # Outside factories can declare a schedule without a source identity;
    # retain their conservative recursive rollback. TaskQ's own factories
    # snapshot only their entries, preserving siblings' concurrent
    # publications down to the resource slot.
    snapshot = schedule._snapshot_active_state  # pyright: ignore[reportPrivateUsage]  # Why: the rollback is this class's own mechanism - this function is the one place every consumer reaches it through.
    state = snapshot(source=source, slot=slot) if source is not None else snapshot()
    try:
        yield
    except BaseException:
        schedule._restore_active_state(state)  # pyright: ignore[reportPrivateUsage]  # Why: the restore half of the same mechanism as the snapshot above.
        raise


def with_lease_slot[R](
    factory: Callable[[], Awaitable[R]], slot: object
) -> Callable[[], Awaitable[R]]:
    """A view of *factory* whose leases are recorded under resource *slot*.

    A factory's active-lease entry stands for the resource it built, which is
    what a rebuild replaces. A consumer that keeps several resources open from
    one factory at once - the maintenance leader's election, monitor and cron
    connections - names each one, so every live resource keeps its own entry
    and the capped cadence follows the shortest of them instead of whichever
    was built last. Pass the view to :func:`rollback_unpublished_lease` too: a
    refused build then rolls back that resource alone.

    The slot is part of the factory's call, because the factory is what
    records the lease. A factory TaskQ's builders did not build declares no
    source and records nothing, so it is returned unwrapped - there is no
    entry to slot. Slotting an existing view re-slots it (the newest slot
    wins) rather than wrapping one slot inside another.
    """
    base = getattr(factory, _SLOTTED_BASE_ATTR, factory)
    if getattr(base, _RELOAD_SOURCE_ATTR, None) is None:
        return factory
    # Why: the builders' factories take the slot as a keyword; the zero-argument
    # callable type a consumer holds (``ConnFactory``, ``PoolFactory``) does not
    # say so, and widening that public alias would change every fake and hand-
    # written factory in the ecosystem.
    builder = cast("Callable[..., Awaitable[R]]", base)

    async def slotted() -> R:
        return await builder(slot=slot)

    for name, value in vars(base).items():
        if name.startswith("taskq_"):
            setattr(slotted, name, value)
    setattr(slotted, _RELOAD_SLOT_ATTR, slot)
    setattr(slotted, _SLOTTED_BASE_ATTR, base)
    return slotted


def credential_provider_of(
    factory: object,
) -> PgCredentialProvider | RedisCredentialProvider | None:
    """The credential provider a pool / connection / Redis factory was built
    over, or ``None`` for a factory built some other way.

    Every factory :func:`make_pg_pool_factory`, :func:`make_dedicated_conn_factory`
    and :func:`make_redis_client_factory` return declares the provider it
    fetches credentials from. A consumer that owns the factory's resources
    (``open_worker_deps``) reads it here to release the provider at teardown
    once every pool and client built through it is closed - the provider's
    own resources (the Entra ID providers' lazily created credential session)
    must outlive the connections that authenticate with it. ``None`` for a
    factory built some other way: such a factory declares no provider, and
    its consumer has nothing to release.
    """
    provider = getattr(factory, _PROVIDER_ATTR, None)
    if provider is None or isinstance(provider, (PgCredentialProvider, RedisCredentialProvider)):
        return provider
    return None


def _declare_reload_schedule[F: Callable[..., Any]](
    factory: F, schedule: ReloadSchedule, *, source: object
) -> F:
    setattr(factory, _RELOAD_SCHEDULE_ATTR, schedule)
    setattr(factory, _RELOAD_SOURCE_ATTR, source)
    return factory


def _declare_provider[F: Callable[..., Any]](factory: F, provider: object) -> F:
    """Stamp *provider* on *factory* so the owner of the factory's consumer
    can release the provider at teardown (see :func:`credential_provider_of`)."""
    setattr(factory, _PROVIDER_ATTR, provider)
    return factory


def _record_issued_credential(
    schedule: ReloadSchedule,
    credential: PgCredential,
    *,
    source: object,
    slot: object = _DEFAULT_SLOT,
    role: str,
    warn_without_schedule: bool,
) -> None:
    """Record *credential* on *schedule* and report what that means for rotation.

    A dynamic credential that carries a ``username`` is one issued lease pair,
    and asyncpg resolves ``user=`` once per pool, so the pool is pinned to that
    pair for its life (see :func:`_make_pg_password_callable`): unlike a
    token credential it cannot refresh per connection, and every reconnect
    authenticates with the pair's password. If nothing rebuilds the pool
    the pair is never replaced, so reconnects fail authentication once the
    lease expires. Three outcomes, all visible to the operator:

    * an interval is configured and it wins (no interval cap, or a
      lease-derived interval at or above the cap) - nothing to say, the
      operator owns the cadence;
    * the cadence comes from the granted lease - the lease is logged as
      derived (``pg-lease-reload-derived``) with the TTL and the effective
      interval, so the 3am reader can see when the next rebuild is due and
      why;
    * the pair is pinned with nothing to rebuild it - the build warns
      (``pg-lease-pair-pinned-without-reload``) naming
      ``TASKQ_RELOAD_INTERVAL``. A warning, never a refusal: the operator
      may rotate the lease externally.

    *source* identifies the factory the credential was issued to, so a
    schedule shared by several factories tracks each one's lease separately.
    *warn_without_schedule* is False for a factory whose caller owns the
    resulting connection's whole life (a one-shot migration connection):
    there is no long-lived pool to rotate, so nothing to warn about.
    """
    schedule.record(credential, source=source, slot=slot)
    if not _pins_username_pair(credential):
        return
    if schedule.derived:
        if schedule.configured is None:
            reason = (
                "no reload interval is configured on this factory schedule, so its "
                f"local cadence is {LEASE_RELOAD_FRACTION:g} of the shortest lease "
                "TTL the provider has granted (unless superseded by a consumer-level "
                "override or composite schedule); set TASKQ_RELOAD_INTERVAL to override"
            )
        else:
            reason = (
                "the lease-derived reload interval is shorter than the configured "
                "reload interval on this factory schedule, so its local cadence is "
                f"{LEASE_RELOAD_FRACTION:g} of the shortest active lease TTL "
                "(unless superseded by a consumer-level override or composite schedule)"
            )
        logger.info(
            "pg-lease-reload-derived",
            role=role,
            lease_duration=schedule.lease_duration,
            reload_interval=schedule.interval,
            configured_interval=schedule.configured,
            cap_by_lease=schedule.cap_by_lease,
            reason=reason,
        )
        return
    if schedule.interval is not None or not warn_without_schedule:
        return
    logger.warning(
        "pg-lease-pair-pinned-without-reload",
        kind="lease_pair_without_reload",
        role=role,
        lease_ttl=None,
        reason=(
            "the credential provider issued a username-bearing credential with "
            "no lease duration: the username and password are one lease, so "
            "this pool is pinned to that pair for its life and every reconnect "
            "authenticates with the pair's password, which stops authenticating "
            "once the lease expires - and with no TTL reported, no rebuild can "
            "be scheduled from it"
        ),
        remedy=(
            "set TASKQ_RELOAD_INTERVAL below the lease TTL so the pool is "
            "rebuilt on a fresh pair, have the provider report "
            "PgCredential.lease_duration, or rotate the lease externally; this "
            "is a warning only, the process runs either way"
        ),
    )


# --- Factory builders ---
#
# All factories are zero-arg async callables matching the ``PoolFactory`` /
# ``ConnFactory`` / ``RedisFactory`` aliases in :mod:`taskq.connections`.
# Sizing and DSN are closed over at build time; the worker invokes them at
# the right point in its lifecycle and closes the result via AsyncExitStack.


def _resolve_init_size(init_size: int | None, min_size: int | None) -> int:
    """Resolve the deprecated ``min_size=`` spelling of ``init_size=``.

    Before asyncpg 0.32 a pool's ``min_size`` *was* "connections opened at
    build", so TaskQ's factory carried that name. The driver split the
    concepts: ``init_size`` warms the pool, ``min_size`` is a floor the
    pool maintains, and keeping the old keyword attached to the new floor
    semantics would silently pin connections that must keep expiring (and
    re-authenticating). The name therefore stays accepted but forwards to
    ``init_size``, warns so the caller can migrate, and refuses an
    ambiguous call rather than picking one of two numbers.

    Both arguments are ``None`` when omitted, so "explicitly 1" is still
    distinguishable from "did not say": a caller passing
    ``init_size=1, min_size=3`` gets the refusal, not a silent pick.
    """
    if min_size is None:
        return 1 if init_size is None else init_size
    if init_size is not None:
        raise TypeError(
            "make_pg_pool_factory accepts either 'init_size' or its deprecated "
            f"alias 'min_size', not both (init_size={init_size}, min_size={min_size})"
        )
    warnings.warn(
        "make_pg_pool_factory(min_size=...) is deprecated and now means the "
        "pool's warm-up size; pass init_size= instead. For asyncpg's maintained "
        "connection floor use pool_min_size= (see TASKQ_POOL_MIN_SIZE).",
        DeprecationWarning,
        stacklevel=3,
    )
    return min_size


def make_pg_pool_factory(
    dsn: str,
    provider: PgCredentialProvider,
    *,
    init_size: int | None = None,
    max_size: int = 4,
    min_size: int | None = None,
    pool_min_size: int = 0,
    max_inactive_connection_lifetime: float = 300.0,
    max_queries: int = DEFAULT_POOL_MAX_QUERIES,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    command_timeout: float | None = None,
    statement_cache_size: int = DEFAULT_STATEMENT_CACHE_SIZE,
    max_cached_statement_lifetime: int = DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    max_cacheable_statement_size: int = _ASYNCPG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
    init: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
    init_factory: Callable[[], Callable[[asyncpg.Connection], Awaitable[None]]] | None = None,
    setup: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
    reset: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
    server_settings: dict[str, str] | None = None,
    connection_class: type[asyncpg.Connection] | None = None,
    direct_tls: bool = False,
    reload_schedule: ReloadSchedule | None = None,
    lifecycle_kwargs: Callable[[], PoolLifecycleKwargs] | None = None,
) -> PoolFactory:
    """Build a :data:`~taskq.connections.PoolFactory` backed by *provider*.

    Each invocation fetches a fresh :class:`PgCredential` from *provider*
    and calls ``asyncpg.create_pool`` with the credential as keyword
    arguments - ``password=`` always, ``user=`` when the shared resolver
    must pin the effective role under the precedence described on
    :attr:`PgCredential.override_dsn_username`. Keyword arguments take
    precedence over both DSN userinfo and query parameters in asyncpg's
    resolver, so a stale
    credential baked into *dsn* can never shadow the fresh one, and the
    token never appears in the DSN string. The pool is owned by the
    worker (entered on its ``AsyncExitStack``).

    Token refresh: ``password=`` is passed as an **async callable**, which
    asyncpg invokes and awaits once per *physical* connection - the
    ``init_size`` connections opened at pool creation, those opened later
    by pool growth, and the replacements opened after
    ``max_inactive_connection_lifetime`` recycles an idle connection. By
    default the pool is built with ``min_size=0`` so recycling covers every
    idle connection (asyncpg 0.32 would otherwise maintain ``min_size``
    connections that never expire). ``pool_min_size`` is a static-credential
    option; provider-backed pools reject a nonzero floor. For a token credential
    (Entra ID or AWS IAM RDS, with or without a stable derived username), every new
    connection therefore
    authenticates with a freshly fetched token, and no external rotation is
    required. This matters because Postgres
    authenticates at connect time only: a credential resolved once and
    reused as a fixed string keeps working on already-open connections
    while every new connection fails, roughly one token-lifetime after
    deploy.

    A **dynamic username-bearing** credential (Vault dynamic database credentials)
    is one issued pair: asyncpg resolves ``user=`` once per pool, so the
    pool is pinned to that username and every physical connection
    authenticates with the pair's password - re-fetching would burn a
    lease per connection for a password the pinned user cannot use. Such
    a pool rotates when the factory is re-invoked: ``SIGHUP`` /
    ``TASKQ_RELOAD_INTERVAL`` (``taskq.worker.deps.reload_credentials``)
    rebuilds it on a fresh pair, on the cadence *reload_schedule* carries
    (below). Reload is also the way to force a full pool rebuild for a
    token credential (dropping sessions opened under a revoked token).

    Per-connection setup: *init* is forwarded verbatim to
    ``asyncpg.create_pool`` and runs **once per new physical connection**
    - on the connections opened at pool creation, on connections opened
    later by pool growth, and again on replacements opened after
    ``max_inactive_connection_lifetime`` recycles an idle connection.
    That lifecycle is exactly why this setup (registering type codecs -
    e.g. ``pgvector.asyncpg.register_vector`` - preparing statements,
    setting session GUCs) cannot be done correctly after pool creation:
    a connection configured by hand is silently replaced under load or
    after an idle period. The only per-connection work this factory does
    of its own is the credential refresh described above (an asyncpg
    ``password=`` callback, not an ``init`` hook), so a caller-supplied
    *init* is the only hook of its kind: it is passed through unwrapped
    and can never silently replace internal setup.

    *init_factory* is the per-build alternative to *init*: it returns the hook
    to install on this pool. Use it when the hook owns per-pool state (for
    example :func:`taskq.connections.pool_connection_init`'s first-generation
    reconnect counter), so a credential reload does not carry that state into
    the replacement pool and misreport its initial connections as reconnects.
    It is invoked once per factory build and is mutually exclusive with *init*.

    Per-acquire setup: *setup* is forwarded to ``asyncpg.create_pool``
    and runs **every time a connection is acquired from the pool**
    (via ``pool.acquire()``), not just on new-connection creation. Use
    it for per-checkout work that must run even when a pooled connection
    is reused - e.g. resetting ``search_path`` or verifying session
    state. Unlike *init*, *setup* runs on every acquire, so keep it
    lightweight. Both *init* and *setup* can be provided simultaneously.

    Per-release reset: *reset* is forwarded verbatim to
    ``asyncpg.create_pool`` and runs **every time a connection is
    returned to the pool**, replacing asyncpg's default
    ``Connection.reset()`` SQL query (asyncpg still rolls back open
    transactions and clears listeners beforehand). When omitted, ``reset``
    is not passed to ``create_pool`` so asyncpg uses its default reset.
    Pair *reset* with *init* when ``init`` configures session state such
    as ``search_path`` that asyncpg's default ``RESET ALL`` would
    otherwise clear on release: the hook can run
    ``f"{conn.get_reset_query()}\\nSET search_path TO app, public"`` in a
    single round trip so per-checkout session changes (like ``work_mem``)
    are still cleaned up while the pool's baseline ``search_path`` stays
    intact across release and reacquire.

    *server_settings* is forwarded to ``asyncpg.create_pool`` and applied
    as session-level GUCs on every new connection (e.g.
    ``{"statement_timeout": "30s", "search_path": "app"}``). Useful for
    per-pool configuration that must be set at connection time.

    *statement_cache_size* / *max_cached_statement_lifetime* /
    *max_cacheable_statement_size* are forwarded to
    ``asyncpg.create_pool``. The first two default to TaskQ's tuning (512
    entries and a 1 h lifetime). This generic factory deliberately keeps
    asyncpg's 15 KiB cacheable cap by default: it has no role or pooler
    topology argument, so raising the cap here could cache the large dispatch
    claim without the direct dispatcher's required custom-plan guard. TaskQ's
    role-aware builders pass the 128 KiB cap explicitly and install that guard
    on direct dispatchers. A standalone caller raising the cap for a dispatch
    pool must provide the same plan protection; a pooler-facing caller must
    keep the large claim below the driver's cap or disable caching.

    Call sites with a :class:`~taskq.settings.WorkerSettings` in scope pass
    the values resolved through :func:`taskq.connections.statement_cache_kwargs`
    so the ``TASKQ_STATEMENT_CACHE_SIZE`` /
    ``TASKQ_MAX_CACHED_STATEMENT_LIFETIME`` /
    ``TASKQ_MAX_CACHEABLE_STATEMENT_SIZE`` env vars apply to provider-backed
    pools too.

    *connection_class* is forwarded to ``asyncpg.create_pool`` and sets
    the :class:`asyncpg.Connection` subclass used by the pool. Use it to
    install custom codecs or override connection methods across the
    entire pool.

    *init_size* is how many connections the pool opens up front; *min_size*
    is the deprecated spelling of that argument (it meant "connections to
    open" when the pool was built) and is accepted only for backwards
    compatibility - it emits a :class:`DeprecationWarning` and is refused
    when combined with *init_size*. *pool_min_size* is asyncpg's
    maintained floor, independent of the warm-up count: ``0`` by default,
    because a maintained floor pins connections that then never rotate
    onto a fresh credential (see
    :func:`taskq.connections.resolve_pool_min_size` for the per-deployment
    resolution).

    *max_queries* and *connect_timeout* are forwarded to
    ``asyncpg.create_pool`` (``max_queries``/``timeout``): the query count
    after which a connection is recycled inline, and the per-host connect
    timeout. Asyncpg's own defaults (50 000 and 60 s) put a reconnect and a
    minute-long stall on the hot path; see
    :data:`taskq.connections.DEFAULT_POOL_MAX_QUERIES` and
    :data:`taskq.connections.DEFAULT_PG_CONNECT_TIMEOUT`.

    *direct_tls* forwards ``direct_tls=True`` to ``asyncpg.create_pool``
    when enabled (see :func:`taskq.connections.direct_tls_kwargs`, which
    validates *dsn* as the caller wrote it). Disabled it adds no keyword.

    *lifecycle_kwargs* is a zero-arg callable returning the pool's lifecycle
    kwargs (:func:`taskq.connections.pool_lifecycle_kwargs`). It supersedes
    the three scalar lifecycle parameters and is invoked per BUILD, not once
    at factory creation: the idle-lifetime jitter it carries is meant to
    spread a fleet's reconnect ticks, and a value frozen when the factory was
    built re-uses one draw for every reloaded replacement pool, recreating
    the synchronized burst the jitter exists to prevent.

    *reload_schedule* is the :class:`ReloadSchedule` this pool is rebuilt
    on. Each successful build records the credential it was issued there -
    its ``lease_duration`` when the issuer reports one - so a consumer with
    no explicit interval rebuilds at :data:`LEASE_RELOAD_FRACTION` of the
    granted TTL. The record lands only after ``asyncpg.create_pool``
    returns, under this factory's own source identity: a build that fails
    on the provider or the connection never replaces the active lease of
    the pool still serving, and a schedule shared by several factories
    tracks each one's lease separately. Pass one schedule to every factory a
    consumer rebuilds together (:func:`build_worker_connections` does) so
    they share the shortest lease; omitted, the factory declares a schedule
    of its own, readable with :func:`reload_schedule_of`. A dynamic
    lease-pair credential built against a schedule that can derive nothing
    (no configured interval, no reported lease) logs
    ``pg-lease-pair-pinned-without-reload`` naming
    ``TASKQ_RELOAD_INTERVAL``, because reconnects will fail authentication
    once the lease expires and nothing here can prevent it. It is a
    warning, never a refusal: an operator rotating the lease externally
    can ignore it.
    """
    import asyncpg  # Why: deferred so this module is import-safe without asyncpg at module load.

    schedule = reload_schedule if reload_schedule is not None else ReloadSchedule()
    # This factory's identity on the schedule: each build replaces this
    # factory's active lease without disturbing a sibling factory's.
    source = object()
    init_size = _resolve_init_size(init_size, min_size)
    if init is not None and init_factory is not None:
        raise ValueError("make_pg_pool_factory accepts 'init' or 'init_factory', not both")
    if pool_min_size > 0:
        raise ValueError(
            "pool_min_size must be 0 when a credential provider is active: "
            "a maintained floor pins a connection that cannot rotate onto a fresh credential"
        )
    # Validated against the DSN the caller wrote, BEFORE
    # ensure_sslmode_require can add `sslmode=require` to a bare DSN: that
    # rewrite is exactly what made direct TLS silently downgrade to
    # unverified TLS on provider-backed pools while the direct connection
    # paths refused the same configuration.
    tls_kwargs = direct_tls_kwargs(direct_tls, dsn=dsn)

    async def factory(*, slot: object = _DEFAULT_SLOT) -> asyncpg.Pool:
        # Fetched once here to resolve `user=` (not callable in asyncpg) and to
        # fail fast at pool construction on a broken provider, rather than
        # deferring the first failure to the first connection attempt. The
        # password goes in as a callable: re-fetched per physical connection
        # for a token credential, the pair's own for a username-bearing one.
        credential = await provider.get_pg_credential()
        # Decides who the pool authenticates as, once per build: asyncpg takes
        # `user=` as a plain value, so it cannot refresh per connection.
        effective_user = _resolve_effective_pg_username(dsn, credential, role="pool")
        resolved_lifecycle = lifecycle_kwargs() if lifecycle_kwargs is not None else None
        resolved_init = init_factory() if init_factory is not None else init
        kwargs: dict[str, Any] = {
            "dsn": ensure_sslmode_require(dsn),
            "password": _make_pg_password_callable(provider, pinned=credential, role="pool"),
            "max_inactive_connection_lifetime": (
                resolved_lifecycle["max_inactive_connection_lifetime"]
                if resolved_lifecycle is not None
                else max_inactive_connection_lifetime
            ),
            "max_queries": (
                resolved_lifecycle["max_queries"] if resolved_lifecycle is not None else max_queries
            ),
            "timeout": (
                resolved_lifecycle["timeout"] if resolved_lifecycle is not None else connect_timeout
            ),
            "statement_cache_size": statement_cache_size,
            "max_cached_statement_lifetime": max_cached_statement_lifetime,
            "max_cacheable_statement_size": max_cacheable_statement_size,
            **pool_size_kwargs(init_size, max_size, min_size=pool_min_size),
            **tls_kwargs,
        }
        if effective_user is not None:
            kwargs["user"] = effective_user
        if command_timeout is not None:
            kwargs["command_timeout"] = command_timeout
        if resolved_init is not None:
            kwargs["init"] = resolved_init
        if setup is not None:
            kwargs["setup"] = setup
        if reset is not None:
            kwargs["reset"] = reset
        if server_settings is not None:
            kwargs["server_settings"] = server_settings
        if connection_class is not None:
            kwargs["connection_class"] = connection_class
        else:
            # TaskQ owns this pool's connections; the fork guard rides on
            # them by default (a caller-supplied class is the caller's
            # wire, the guard does not silently wrap their choice).
            kwargs["connection_class"] = guarded_or_own_connection_class(None)
        pool = await asyncpg.create_pool(**kwargs)
        assert pool is not None  # asyncpg returns None only for record_class paths
        # Recorded only once the pool exists, with no await in between: a
        # build that fails (provider, authentication, connect) leaves the
        # active lease of the pool still serving untouched, and a cancelled
        # one records nothing at all.
        _record_issued_credential(
            schedule,
            credential,
            source=source,
            slot=slot,
            role="pool",
            warn_without_schedule=True,
        )
        return pool

    return _declare_provider(_declare_reload_schedule(factory, schedule, source=source), provider)


def make_dedicated_conn_factory(
    dsn: str,
    provider: PgCredentialProvider,
    *,
    command_timeout: float | None = None,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    statement_cache_size: int | None = None,
    max_cached_statement_lifetime: int | None = None,
    max_cacheable_statement_size: int | None = None,
    setup: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
    server_settings: dict[str, str] | None = None,
    connection_class: type[asyncpg.Connection] | None = None,
    direct_tls: bool = False,
    reload_schedule: ReloadSchedule | None = None,
) -> ConnFactory:
    """Build a :data:`~taskq.connections.ConnFactory` backed by *provider*.

    Used for the worker's ``notify_conn`` / ``leader_conn`` or
    :class:`taskq.TaskQ`'s ``pg_conn_factory``. Like
    :func:`make_pg_pool_factory`, the credential is passed as keyword
    arguments (precedence over userinfo and query params; the token
    never appears in the DSN string), the credential's username is applied
    by the same DSN-versus-credential rule, and ``password=`` is an async
    callable that asyncpg awaits per physical connection - a fresh token
    for a token credential, the issued pair's password for a
    username-bearing one.

    A dedicated connection is opened once and then held for the life of
    the worker, so the callable normally fires exactly once - but these
    are precisely the long-lived connections a credential expiry kills,
    and the callable is what makes a *re-open* by asyncpg (a LISTEN
    connection reconnecting after the server drops it) authenticate with
    the current token rather than the one captured when the factory was
    first invoked. ``reload_credentials`` re-invokes the factory itself,
    which is where a username-bearing pair is replaced.

    *command_timeout* is forwarded to ``asyncpg.connect`` as the default
    per-operation timeout. The worker's DSN-built ``notify_conn`` /
    ``leader_conn`` carry ``dispatcher_command_timeout``; pass it here too
    so a credential-provider deployment does not silently drop the bound
    that keeps a wedged query from stalling leader election.

    *connect_timeout* is forwarded as ``timeout=``, the per-host handshake
    bound. It matches the DSN path's ``TASKQ_PG_CONNECT_TIMEOUT``; without it
    a credential-backed connection keeps asyncpg's 60 s default and a
    black-holed endpoint stalls startup for a minute per host.

    *statement_cache_size*, *max_cached_statement_lifetime*, and
    *max_cacheable_statement_size* are forwarded to ``asyncpg.connect`` when
    explicitly provided (omitted otherwise, preserving asyncpg's defaults).
    Dedicated CLI connections pass values resolved through
    :func:`taskq.connections.statement_cache_kwargs` so pooled-fallback paths
    under ``TASKQ_PG_IS_POOLED=true`` disable prepared statements safely.

    *setup* runs once inside the factory, immediately after
    ``asyncpg.connect`` establishes the connection (e.g. registering type
    codecs, setting session GUCs) - ``asyncpg.connect`` takes no ``setup``
    parameter, so the factory applies the hook itself, and a hook failure
    terminates the connection rather than returning one half-configured.
    For a dedicated connection this is equivalent to
    *init* on a pool - there is no acquire/reuse cycle. The hook is also
    declared on the returned factory (see
    :func:`taskq.connections.with_connection_init`), so when this factory
    provides the worker's LOOP-scope ``asyncpg.Connection`` registration
    the per-slot transaction pool inherits it - the codec family that a
    bare ``set_type_codec`` on one live connection silently loses above
    ``max_concurrency = 1``.

    *server_settings* is forwarded to ``asyncpg.connect`` and applied as
    session-level GUCs at connect time (e.g.
    ``{"statement_timeout": "30s", "search_path": "app"}``).

    *connection_class* is forwarded to ``asyncpg.connect`` and sets the
    :class:`asyncpg.Connection` subclass for this connection. Use it to
    install custom codecs or override connection methods.

    *direct_tls* forwards ``direct_tls=True`` to ``asyncpg.connect`` when
    enabled, exactly as for :func:`make_pg_pool_factory` (validating the
    DSN's sslmode through :func:`taskq.connections.direct_tls_kwargs`).

    *reload_schedule* is the :class:`ReloadSchedule` the connection is
    rebuilt on, exactly as for :func:`make_pg_pool_factory`: pass the
    consumer's shared schedule for a connection that lives as long as the
    process (the worker's ``notify_conn`` / ``leader_conn``), so the lease
    it is issued counts toward the derived cadence, recorded once
    ``asyncpg.connect`` and the *setup* hook have both succeeded. A caller
    that keeps several connections open from one factory at once (the
    worker's election, monitor and cron connections) gives each its own
    :func:`with_lease_slot` view, so every live connection keeps its own
    active lease. Omitted,
    the factory is taken to be one-shot - a migration connection the caller
    opens, uses and closes - and records its lease on a schedule of its own
    without the pinned-pair warning, since there is no long-lived
    connection to rotate.
    """
    import asyncpg

    schedule = reload_schedule if reload_schedule is not None else ReloadSchedule()
    # This factory's identity on the schedule, exactly as in
    # make_pg_pool_factory.
    source = object()
    long_lived = reload_schedule is not None
    # Same ordering rule as make_pg_pool_factory: validate the caller's own
    # DSN before ensure_sslmode_require rewrites it, so a bare DSN is
    # refused rather than silently upgraded to unverified STARTTLS-grade TLS.
    tls_kwargs = direct_tls_kwargs(direct_tls, dsn=dsn)

    async def factory(*, slot: object = _DEFAULT_SLOT) -> asyncpg.Connection:
        # Fetched once to resolve `user=` and fail fast; see make_pg_pool_factory.
        credential = await provider.get_pg_credential()
        effective_user = _resolve_effective_pg_username(dsn, credential, role="dedicated_conn")
        kwargs: dict[str, Any] = {
            "dsn": ensure_sslmode_require(dsn),
            "password": _make_pg_password_callable(
                provider, pinned=credential, role="dedicated_conn"
            ),
            "timeout": connect_timeout,
            **tls_kwargs,
        }
        if effective_user is not None:
            kwargs["user"] = effective_user
        if command_timeout is not None:
            kwargs["command_timeout"] = command_timeout
        if statement_cache_size is not None:
            kwargs["statement_cache_size"] = statement_cache_size
        if max_cached_statement_lifetime is not None:
            kwargs["max_cached_statement_lifetime"] = max_cached_statement_lifetime
        if max_cacheable_statement_size is not None:
            kwargs["max_cacheable_statement_size"] = max_cacheable_statement_size
        if server_settings is not None:
            kwargs["server_settings"] = server_settings
        if connection_class is not None:
            kwargs["connection_class"] = connection_class
        else:
            # Same default as the pool factory above: TaskQ-owned dedicated
            # connections (notify/leader, the LISTEN wire included) carry
            # the fork guard.
            kwargs["connection_class"] = guarded_or_own_connection_class(None)
        conn = await asyncpg.connect(**kwargs)
        if setup is not None:
            # Why here, not forwarded: asyncpg.connect has no setup
            # parameter (0.32.0), so forwarding it raises TypeError on
            # every open. The hook runs once per (re)open, with the fresh
            # connection, the same lifecycle position as a pool's init.
            # A failed hook means no usable connection: terminate rather
            # than leak a half-configured connection (with_connection_init
            # applies the same rule to the loop-scope one).
            try:
                await setup(conn)
            except BaseException:
                conn.terminate()
                raise
        # Recorded only once the connection is fully set up, so neither a
        # connect failure nor a setup failure replaces the active lease of a
        # connection still serving.
        _record_issued_credential(
            schedule,
            credential,
            source=source,
            slot=slot,
            role="dedicated_conn",
            warn_without_schedule=long_lived,
        )
        return conn

    if setup is not None:
        # A dedicated connection's setup runs once per (re)open - the same
        # lifecycle position as a pool's init - so it is declared as the
        # inheritable init hook verbatim.
        setattr(factory, _CONNECTION_INIT_HOOK_ATTR, setup)
    return _declare_provider(_declare_reload_schedule(factory, schedule, source=source), provider)


# Matches redis-py's `redis.connection.parse_url` supported scheme set.
_REDIS_URL_SCHEMES: Final[tuple[str, ...]] = ("redis://", "rediss://", "unix://")


def _strip_redis_url_userinfo(url: str) -> tuple[str, bool]:
    """Return *url* without its authority userinfo and whether it had any.

    redis-py rejects a URL carrying ``username``/``password`` together with
    the ``CredentialProvider`` this factory installs, so a shared URL that
    still embeds static credentials must be cleaned before ``from_url``. The
    netloc splits on its last ``@`` (the RFC 3986 delimiter, matching
    ``urllib``'s own split), and the URL is rebuilt from components because
    ``urlunsplit`` drops the ``//`` authority marker for schemes outside
    ``uses_netloc`` - an empty-hostspec ``redis://user:pass@/0`` would become
    ``redis:/0`` and redis-py would refuse it. Only the Redis scheme set is
    rewritten; every other URL is returned verbatim so redis-py's own
    fail-closed validation remains the arbiter.
    """
    # Why str(): callers may pass a str subclass such as dotenvmodel.types.RedisDsn.
    raw = str(url)
    if not raw.lower().startswith(_REDIS_URL_SCHEMES):
        return raw, False
    parsed = urlsplit(raw)
    _userinfo, separator, hostspec = parsed.netloc.rpartition("@")
    if not separator:
        return raw, False
    cleaned = f"{parsed.scheme}://{hostspec}{parsed.path}"
    if parsed.query:
        cleaned = f"{cleaned}?{parsed.query}"
    if parsed.fragment:
        cleaned = f"{cleaned}#{parsed.fragment}"
    return cleaned, bool(parsed.username or parsed.password)


def make_redis_client_factory(
    url: str | None,
    provider: RedisCredentialProvider,
    *,
    protocol: RedisProtocol | None = None,
    acquisition_timeout: float = DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    **client_kwargs: Any,
) -> RedisFactory:
    """Build a :data:`~taskq.connections.RedisFactory` backed by *provider*.

    ``url`` is the Redis URL. When it still embeds static authority userinfo
    (``redis://user:password@host``), the factory strips it once because
    redis-py rejects a URL that carries ``username``/``password`` together
    with the ``CredentialProvider`` this factory installs, and logs
    ``redis-url-userinfo-stripped`` once with the scheme and static
    remediation guidance - never the URL or the removed material. The factory
    then attaches a redis-py ``CredentialProvider`` that delegates to
    *provider*, so reconnects re-fetch the credential automatically. Use a
    ``rediss://`` (TLS) URL - with a plain ``redis://`` URL the bearer token
    is sent unencrypted, and the factory logs a warning. Query-string
    credentials (``?username=``/``?password=``) and explicit
    ``username=``/``password=`` client kwargs are left untouched, so
    redis-py's own fail-closed ``DataError`` still reports those as a caller
    mistake.

    Every call acquires and validates one credential **before** it builds
    the client, so a provider that issues a malformed one (an empty or
    non-``str`` password, rejected by :class:`RedisCredential`) fails
    closed with that carrier's secret-safe :class:`ValueError` and no
    connection attempt. redis-py asks the provider only after it has
    opened the socket, so this preflight is the earliest point at which
    the response can be checked. It costs one extra
    ``provider.get_redis_credential()`` call per client build (for a
    dynamic issuer, one extra lease); the connection still
    fetches its own credential at AUTH time, which is what keeps a
    reconnect on a fresh lease.

    ``protocol`` optionally pins the Redis RESP wire protocol (``2`` for
    RESP2, ``3`` for RESP3, or ``None`` to leave URL ``?protocol=`` /
    redis-py defaults untouched). Invalid values are rejected eagerly with
    :class:`ValueError` at factory creation time, even when ``url`` is
    ``None``.

    ``acquisition_timeout`` bounds each ``provider.get_redis_credential()``
    call - the build-time preflight and every Redis connect/reconnect
    (default :data:`DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS`) - so a
    stalled custom provider cannot hang a build or a reconnect indefinitely.

    Each invocation starts from TaskQ's shared resilience defaults
    (:func:`taskq._redis_client.build_redis_resilience_kwargs`:
    ``health_check_interval``, ``socket_timeout``,
    ``socket_connect_timeout``, TCP ``socket_keepalive`` omitted on
    ``unix://``, and a fresh per-call 1-attempt ``Retry`` with
    ``retry_on_error``) plus ``decode_responses=False``. Explicit
    ``client_kwargs`` override those defaults cleanly and are never
    mutated, so the initial open and every credential reload see identical
    settings — an explicit ``connection_class=`` survives every reload,
    while omitting it resolves through the fork guard's scheme-aware
    class for ``url``.

    If ``url`` is ``None`` the factory raises :class:`RuntimeError` when
    called (matches the worker's "Redis not configured" contract).
    """
    validated_protocol = validate_redis_protocol(protocol)
    resolved_timeout = _validate_acquisition_timeout(acquisition_timeout)

    try:
        import redis.asyncio as redis_async  # type: ignore[import-not-found]  # Why: optional [redis] extra; required when the credential-backed factory is built.
        from redis.credentials import (
            CredentialProvider,  # type: ignore[import-not-found]  # Why: optional [redis] extra; required when the credential-backed factory is built.
        )
    except ImportError as exc:
        raise _redis_import_error(exc) from exc

    class _CredentialProviderAdapter(CredentialProvider):
        """redis-py ``CredentialProvider`` → TaskQ ``RedisCredentialProvider``.

        redis-py's async connection calls ``get_credentials_async`` (not
        ``get_credentials``) on every (re)connect - the base class's
        ``get_credentials_async`` only exists for backward compatibility
        and delegates to the *sync* ``get_credentials``, so it must be
        overridden here for the credential to actually rotate.
        """

        def get_credentials(self) -> tuple[str, str]:
            raise NotImplementedError(
                "_CredentialProviderAdapter only supports the async redis client; "
                "get_credentials_async is called instead."
            )

        async def get_credentials_async(self) -> tuple[str, str]:
            # Constructed before the ``try`` so the handler below can never
            # see an unbound name (same pattern as
            # vault._generate_dynamic_credentials).
            deadline = asyncio.timeout(resolved_timeout)
            try:
                async with deadline:
                    cred = await provider.get_redis_credential()
            except TimeoutError as exc:
                if deadline.expired():
                    logger.warning(
                        "redis-credential-fetch-timed-out",
                        timeout_s=resolved_timeout,
                    )
                else:
                    # A TimeoutError the provider raised before TaskQ's own
                    # acquisition deadline expired is a provider failure,
                    # not the acquisition budget.
                    logger.warning(
                        "redis-credential-fetch-failed",
                        error_type=type(exc).__name__,
                    )
                raise
            return cred.username, cred.password

    adapter = _CredentialProviderAdapter()

    effective_url: str | None = None
    stripped_static_userinfo = False
    if url is not None:
        effective_url, stripped_static_userinfo = _strip_redis_url_userinfo(url)
    warned_static_userinfo = False

    async def factory() -> Any:
        nonlocal warned_static_userinfo
        if effective_url is None:
            raise RuntimeError(
                "Redis URL is not configured but a Redis credential-provider "
                "factory was provided. Set TASKQ_REDIS_URL or pass url= explicitly."
            )
        effective_scheme = urlsplit(effective_url).scheme
        if stripped_static_userinfo and not warned_static_userinfo:
            warned_static_userinfo = True
            logger.warning(
                "redis-url-userinfo-stripped",
                scheme=effective_scheme,
                note=(
                    "static credentials embedded in the Redis URL were stripped "
                    "because a RedisCredentialProvider is configured; remove the "
                    "unused credentials from TASKQ_REDIS_URL or url=."
                ),
            )
        if effective_scheme == "redis":
            logger.warning(
                "redis-credential-over-plaintext",
                scheme="redis",
                note=(
                    "redis:// sends the credential provider's bearer token "
                    "unencrypted; use rediss:// (TLS) instead."
                ),
            )
        # Why here: redis-py requests the credential only in
        # AbstractConnection.on_connect_check_health, after _connect() has
        # opened the socket, so a broken provider would reach the wire first.
        # This is not the client's credential - the connection fetches its
        # own at AUTH time, which is what keeps a reconnect fresh.
        await adapter.get_credentials_async()
        # Fresh kwargs per call, never mutating client_kwargs: this factory
        # runs on initial open and every credential reload, so each reload
        # gets a fresh Retry instance and identical caller overrides.
        resilience_kwargs = build_redis_resilience_kwargs(
            effective_url, protocol=validated_protocol
        )
        caller_kwargs = {
            key: value for key, value in client_kwargs.items() if key != "connection_class"
        }
        per_call_kwargs: dict[str, Any] = {
            "decode_responses": False,
            **resilience_kwargs,
            **caller_kwargs,
        }
        return redis_async.Redis.from_url(  # noqa: TID251  # Why: the credential-backed factory must inject `credential_provider=adapter`, which build_redis_client does not expose; it resolves its own fork-guard connection class for the reload contract above.
            effective_url,
            credential_provider=adapter,
            # connection_class is excluded from the splat and resolved here:
            # passing it twice would be a TypeError, and the caller's class
            # must win over the guard's scheme-aware default either way.
            connection_class=guarded_or_own_redis_connection_class(
                client_kwargs.get("connection_class"), url=effective_url
            ),
            **per_call_kwargs,
        )

    return _declare_provider(factory, provider)


# --- Whole-worker wiring ---


def build_worker_connections(
    settings: WorkerSettings,
    *,
    pg_provider: PgCredentialProvider | None = None,
    redis_provider: RedisCredentialProvider | None = None,
    pg_dsn: str | None = None,
    pg_dsn_direct: str | None = None,
    pg_dsn_pooled: str | None = None,
    redis_url: str | None = None,
    reload_schedule: ReloadSchedule | None = None,
) -> WorkerConnections:
    """Build the full set of provider-backed factories for one worker.

    Every Postgres role the worker opens (dispatcher / heartbeat / worker
    pools, the ``notify_conn`` LISTEN connection and the ``leader_conn``
    advisory-lock connection) plus the Redis client, sized and timed out
    exactly as :func:`taskq.worker.deps.open_worker_deps` sizes its
    DSN-built equivalents - so switching a deployment to a credential
    provider changes *how it authenticates*, never its connection budget
    or its timeouts.

    This is what makes the credential path reachable from the ``taskq
    worker`` console script (``--pg-credential-provider`` /
    ``TASKQ_PG_CREDENTIAL_PROVIDER``): every role is factory-backed, so
    ``SIGHUP`` / ``TASKQ_RELOAD_INTERVAL`` rebuild all of them through the
    provider. A role left on the DSN fallback would be silently
    un-rotatable - ``reload_credentials`` skips roles with no factory - so
    this builder deliberately covers all of them or raises.

    Explicit endpoints
    ------------------

    *pg_dsn* / *pg_dsn_direct* / *pg_dsn_pooled* / *redis_url* override where
    the factories point, while every pool size and timeout still comes from
    *settings*. Pass *pg_dsn* to send all five Postgres roles at one server;
    pass the *_direct* / *_pooled* pair to keep a pgbouncer split. They are
    mutually exclusive - a call that sets both is ambiguous about which wins.

    Why this exists: an application that already knows where TaskQ's tables
    live otherwise had to restate that in ``TASKQ_PG_DSN`` purely to reach
    this builder, duplicating one fact across two config systems (the class
    of bug where the two copies disagree about the schema). The alternative
    it reached for instead - one hand-built ``make_pg_pool_factory`` passed
    to all three pool roles - silently discards the per-role budget this
    function exists to apply: TaskQ resolves each role separately, so every
    role gets a full ``pool_max``-sized pool rather than
    ``dispatcher_pool_size`` / ``heartbeat_pool_size`` / ``worker_pool_size``.
    Overriding the endpoint keeps the budget.

    Provider ownership
    ------------------

    The providers wired into the returned :class:`~taskq.connections.WorkerConnections`
    belong to the worker that runs it: each unique instance is closed once,
    after every pool, connection and Redis client built through it, on normal
    exit or on a startup failure after ownership transfers. Build one set per
    worker run; the same provider instance must not be shared with a
    :class:`taskq.TaskQ` client
    (caller-owned there unless ``close_pg_provider`` / ``close_redis_provider``
    opts in) or re-used by a second worker run.

    Shared reload cadence
    ---------------------

    *reload_schedule* is the one :class:`ReloadSchedule` every Postgres
    factory built here records leases on - pass
    ``ReloadSchedule(configured=..., cap_by_lease=True)`` to run the
    worker's rebuilds on the lease-capped cadence without hand-assembling
    the five roles and losing their per-role sizing, statement cache,
    keepalive and timeout wiring. The instance is adopted verbatim at build
    time (never copied, wrapped, or re-configured from
    ``settings.reload_interval``), so a consumer reading the cadence back with
    :func:`reload_schedule_of` sees exactly the schedule it handed in; at
    worker startup, a conflicting ``TASKQ_RELOAD_INTERVAL`` still overrides
    every declared schedule and warns (see :func:`override_reload_schedule`).
    Omitted, the builder behaves as it always has: one legacy
    ``ReloadSchedule(configured=settings.reload_interval)`` shared by all
    five roles.

    Raises ``ValueError`` when no provider is given, when *pg_dsn* is
    combined with *pg_dsn_direct* / *pg_dsn_pooled*, when
    *redis_provider* is set with no Redis URL available from either
    *redis_url* or ``settings``, or when *reload_schedule* is given
    without *pg_provider* (a Redis-only build has no Postgres factory to
    record leases on). Raises ``TypeError`` when *reload_schedule* is not
    a :class:`ReloadSchedule`.
    """
    # Same fail-closed shape as TaskQ's argument boundary: the schedule's
    # type is refused before any provider-presence check, and the error
    # names the type without echoing the value.
    if reload_schedule is not None and not isinstance(reload_schedule, ReloadSchedule):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: this is a public boundary: a caller ignoring the annotation must fail here with the bad type named, not deep inside a factory build.
        raise TypeError(
            "build_worker_connections 'reload_schedule' must be a taskq.auth.ReloadSchedule "
            f"or None, got {type(reload_schedule).__name__}"
        )
    if pg_provider is None and redis_provider is None:
        raise ValueError(
            "build_worker_connections requires at least one of pg_provider / redis_provider"
        )
    if reload_schedule is not None and pg_provider is None:
        raise ValueError(
            "build_worker_connections 'reload_schedule' requires 'pg_provider': a "
            "Redis-only build has no Postgres factory to record leases on"
        )
    if pg_dsn is not None and (pg_dsn_direct is not None or pg_dsn_pooled is not None):
        raise ValueError(
            "build_worker_connections accepts 'pg_dsn' or the "
            "'pg_dsn_direct'/'pg_dsn_pooled' pair, not both"
        )

    conns = WorkerConnections()

    if pg_provider is not None:
        direct = pg_dsn_direct or pg_dsn or str(settings.resolved_pg_dsn_direct)
        pooled = pg_dsn_pooled or pg_dsn or str(settings.resolved_pg_dsn_pooled)
        # Every pool built here is provider-backed, so 'auto' resolves the
        # maintained floor to 0 (#1323: a floor above 0 pins connections
        # that then never rotate onto a fresh credential).
        floor = resolve_pool_min_size(settings.pool_min_size, provider_backed=True)
        # Same statement-cache treatment as open_worker_deps' DSN-built
        # pools, switching authentication must not switch cache behaviour.
        # The kwargs are forwarded explicitly (not splatted) so pyright
        # traces types through make_pg_pool_factory's typed parameters.
        # Explicit endpoint arguments are authoritative about topology. A
        # single pg_dsn sends every role through the declared pooler. An
        # explicit pg_dsn_direct is a direct endpoint only when it actually
        # differs from the pooled one: an operator templating the same pooler
        # URL into both arguments has not split anything, and treating it as a
        # split would install the direct dispatcher's statement cache and
        # session GUC across a remapping pooler.
        if pg_dsn is not None:
            direct_reaches_pooler = settings.pg_is_pooled
        elif pg_dsn_direct is not None or pg_dsn_pooled is not None:
            direct_reaches_pooler = settings.pg_is_pooled and same_pg_endpoint(direct, pooled)
        else:
            direct_reaches_pooler = role_reaches_pooler(settings, direct_role=True)
        direct_stmt = statement_cache_kwargs(
            settings,
            direct_role=True,
            dispatch_role=True,
            pooler=direct_reaches_pooler,
        )
        pooled_stmt = statement_cache_kwargs(settings, direct_role=False)
        # The heartbeat role runs no large statement family: it keeps the
        # direct role's full cacheable cap, not the dispatcher's clamp.
        heartbeat_stmt = statement_cache_kwargs(
            settings, direct_role=True, pooler=direct_reaches_pooler
        )
        # One schedule for every role: the worker rebuilds them together, so
        # the cadence is the shortest lease any of them was granted, under
        # the operator's TASKQ_RELOAD_INTERVAL when that is set (see
        # ReloadSchedule). The reload coordinator reads it back off the
        # factories with reload_schedule_of. A caller-supplied schedule is
        # adopted verbatim: capping it by settings.reload_interval here
        # would silently drop the cap_by_lease ceiling it was chosen for.
        schedule = (
            reload_schedule
            if reload_schedule is not None
            else ReloadSchedule(configured=settings.reload_interval)
        )
        direct_tls = settings.pg_direct_tls

        pooled_reaches_pooler = settings.pg_is_pooled
        role_first_generation = {
            "dispatcher": settings.dispatcher_pool_size,
            "heartbeat": settings.heartbeat_pool_size,
            "worker": settings.worker_pool_size,
        }

        def _role_init(role: str) -> Callable[[asyncpg.Connection], CoroutineType[Any, Any, None]]:
            """The per-connection hook the DSN path installs on the same role.

            Switching authentication must not switch socket policy or
            telemetry: a provider-backed pool applies the worker's keepalive
            and counts its reconnects exactly like a DSN-built one. The
            per-connection PG floor check and the first-generation reconnect
            split are the same as the DSN path's, per role.
            """
            return pool_connection_init(
                label=role,
                keepalive=settings.pg_tcp_keepalive,
                reconnect_role=role,
                first_generation_connections=role_first_generation[role],
                pooler=direct_reaches_pooler if role != "worker" else pooled_reaches_pooler,
                probe_timeout=settings.pg_connect_timeout,
                inner=(
                    force_custom_plan
                    if role == "dispatcher"
                    and not direct_reaches_pooler
                    and direct_stmt["statement_cache_size"] > 0
                    else None
                ),
            )

        conns.dispatcher_pool_factory = make_pg_pool_factory(
            direct,
            pg_provider,
            init_size=1,
            max_size=settings.dispatcher_pool_size,
            pool_min_size=floor,
            command_timeout=dispatcher_command_timeout_secs(settings),
            lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
            statement_cache_size=direct_stmt["statement_cache_size"],
            max_cached_statement_lifetime=direct_stmt["max_cached_statement_lifetime"],
            max_cacheable_statement_size=direct_stmt["max_cacheable_statement_size"],
            init_factory=lambda: _role_init("dispatcher"),
            connection_class=(
                dispatch_connection_class()
                if not direct_reaches_pooler and direct_stmt["statement_cache_size"] > 0
                else guarded_or_own_connection_class(None)
            ),
            direct_tls=direct_tls,
            reload_schedule=schedule,
        )
        conns.heartbeat_pool_factory = make_pg_pool_factory(
            direct,
            pg_provider,
            init_size=1,
            max_size=settings.heartbeat_pool_size,
            pool_min_size=floor,
            command_timeout=settings.heartbeat_command_timeout,
            lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
            statement_cache_size=heartbeat_stmt["statement_cache_size"],
            max_cached_statement_lifetime=heartbeat_stmt["max_cached_statement_lifetime"],
            max_cacheable_statement_size=heartbeat_stmt["max_cacheable_statement_size"],
            init_factory=lambda: _role_init("heartbeat"),
            direct_tls=direct_tls,
            reload_schedule=schedule,
        )
        conns.worker_pool_factory = make_pg_pool_factory(
            pooled,
            pg_provider,
            init_size=1,
            max_size=settings.worker_pool_size,
            pool_min_size=floor,
            statement_cache_size=pooled_stmt["statement_cache_size"],
            max_cached_statement_lifetime=pooled_stmt["max_cached_statement_lifetime"],
            max_cacheable_statement_size=pooled_stmt["max_cacheable_statement_size"],
            init_factory=lambda: _role_init("worker"),
            direct_tls=direct_tls,
            lifecycle_kwargs=lambda: pool_lifecycle_kwargs(settings),
            reload_schedule=schedule,
        )
        conns.notify_conn_factory = make_dedicated_conn_factory(
            direct,
            pg_provider,
            command_timeout=settings.dispatcher_command_timeout,
            connect_timeout=settings.pg_connect_timeout,
            direct_tls=direct_tls,
            reload_schedule=schedule,
        )
        conns.leader_conn_factory = make_dedicated_conn_factory(
            direct,
            pg_provider,
            command_timeout=settings.dispatcher_command_timeout,
            connect_timeout=settings.pg_connect_timeout,
            direct_tls=direct_tls,
            reload_schedule=schedule,
        )

    if redis_provider is not None:
        resolved_redis = redis_url or (
            str(settings.redis_url) if settings.redis_url is not None else None
        )
        if resolved_redis is None:
            raise ValueError(
                "a Redis credential provider was configured but no Redis URL is set - "
                "pass redis_url=, set TASKQ_REDIS_URL, or drop the Redis provider."
            )
        conns.redis_client_factory = make_redis_client_factory(
            resolved_redis,
            redis_provider,
            protocol=settings.redis_protocol,
        )

    return conns

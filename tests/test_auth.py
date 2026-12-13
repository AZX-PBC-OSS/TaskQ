"""Tests for taskq.auth - vendor-neutral credential providers and factories.

Verifies the base interfaces (Protocols, credential carriers), the DSN
enrichment helper, and the factory builders using fake providers - no
real Postgres/Redis/Azure/AWS/Vault required.

DSN-semantics tests verify through asyncpg's own resolver
(``_parse_connect_dsn_and_args``) rather than string matching, because
asyncpg's precedence rules (userinfo beats query params, kwargs beat
both) are exactly what this module relies on.
"""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import inspect
import logging as logging_module
import os
import ssl as ssl_module
import subprocess
import sys
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlparse

import pytest
import structlog.testing
from asyncpg.connect_utils import (
    _parse_connect_dsn_and_args,  # pyright: ignore[reportAttributeAccessIssue]  # Why: private resolver - the only way to verify DSN semantics through asyncpg's real precedence rules; pinned to asyncpg 0.32.
)

from taskq import USE_STATIC_CREDENTIALS as TOP_LEVEL_USE_STATIC_CREDENTIALS
from taskq._redis_client import RedisProtocol
from taskq._refs import resolve_ref
from taskq.auth import (
    DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS,
    LEASE_RELOAD_FRACTION,
    USE_STATIC_CREDENTIALS,
    USE_STATIC_CREDENTIALS_REF,
    CredentialProviderResolutionError,
    PgCredential,
    PgCredentialProvider,
    RedisCredential,
    RedisCredentialProvider,
    ReloadSchedule,
    dedup_providers_by_identity,
    enrich_pg_dsn,
    make_dedicated_conn_factory,
    make_pg_pool_factory,
    make_redis_client_factory,
    release_active_lease,
    reload_schedule_of,
    resolve_pg_credential_provider,
    resolve_redis_credential_provider,
    rollback_unpublished_lease,
    with_lease_slot,
)
from taskq.connections import (
    DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
    DEFAULT_STATEMENT_CACHE_SIZE,
)


def _parse(dsn: str, **kwargs: Any) -> Any:
    """Run asyncpg's real DSN resolver and return ``(addresses, params)``."""
    return _parse_connect_dsn_and_args(
        dsn=dsn,
        host=None,
        port=None,
        user=kwargs.get("user"),
        password=kwargs.get("password"),
        passfile=None,
        database=None,
        ssl=None,
        service=None,
        servicefile=None,
        direct_tls=None,
        server_settings=None,
        target_session_attrs=None,
        krbsrvname=None,
        gsslib=None,
    )


def _resolve(dsn: str, **kwargs: Any) -> Any:
    """Run asyncpg's real DSN resolver and return the connection params."""
    _addrs, params = _parse(dsn, **kwargs)
    return params


async def _pw(value: Any) -> Any:
    """Resolve a ``password=`` kwarg the way asyncpg's ``_connect_addr`` does.

    The Postgres factories pass ``password=`` as an async callable so asyncpg
    re-fetches per physical connection; asyncpg calls it and awaits the result
    when it is awaitable. Tests assert on the resolved value through this
    helper so they check what actually reaches the server.
    """
    if callable(value):
        result = value()
        if inspect.isawaitable(result):
            return await result
        return result
    return value


# ---- Fake providers --------------------------------------------------------------------------------------------------------


class _FakePgProvider:
    """Fake PgCredentialProvider returning a canned credential."""

    def __init__(
        self,
        password: str = "tok-123",  # noqa: S107  # Why: test fixture password, not a real credential.
        username: str | None = None,
        lease_duration: float | None = None,
        *,
        static_username: bool = False,
        override_dsn_username: bool = True,
    ) -> None:
        self._password = password
        self._username = username
        self._lease_duration = lease_duration
        self._static_username = static_username
        self._override_dsn_username = override_dsn_username
        self.calls = 0

    def issue_lease(self, lease_duration: float | None) -> None:
        """Change the lease the next credential is issued with."""
        self._lease_duration = lease_duration

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(
            password=self._password,
            username=self._username,
            lease_duration=self._lease_duration,
            static_username=self._static_username,
            override_dsn_username=self._override_dsn_username,
        )


class _FakeRedisProvider:
    """Fake RedisCredentialProvider returning a canned credential."""

    def __init__(self, username: str = "redis-user", password: str = "redis-tok") -> None:  # noqa: S107  # Why: test fixture password, not a real credential.
        self._username = username
        self._password = password
        self.calls = 0

    def issue(self, password: str) -> None:
        """Change the password the next credential is issued with."""
        self._password = password

    async def get_redis_credential(self) -> RedisCredential:
        self.calls += 1
        return RedisCredential(username=self._username, password=self._password)


class _FakeDualProvider(_FakePgProvider, _FakeRedisProvider):
    """Implements both Protocols - one instance for PG + Redis."""

    def __init__(self) -> None:
        _FakePgProvider.__init__(self)
        _FakeRedisProvider.__init__(self)


# ---- Credential carriers ----------------------------------------------------------------------------------------------


def test_pg_credential_defaults_username_none() -> None:
    """PgCredential.username defaults to None (preserve DSN user)."""
    cred = PgCredential(password="tok")
    assert cred.password == "tok"
    assert cred.username is None


def test_pg_credential_frozen() -> None:
    """PgCredential is frozen (immutable)."""
    cred = PgCredential(password="tok")
    with pytest.raises(dataclasses.FrozenInstanceError):
        cred.password = "new"  # type: ignore[misc]


def test_redis_credential_frozen() -> None:
    """RedisCredential is frozen (immutable)."""
    cred = RedisCredential(username="u", password="p")
    with pytest.raises(dataclasses.FrozenInstanceError):
        cred.password = "new"  # type: ignore[misc]


def test_pg_credential_repr_masks_password() -> None:
    """repr(PgCredential) never embeds the password; username stays visible.

    The carriers are what a provider failure or debugger prints - the default
    dataclass repr would render the just-fetched token verbatim.
    """
    cred = PgCredential(password="pg-token-DO-NOT-PRINT", username="pg-principal")
    r = repr(cred)
    assert "pg-token-DO-NOT-PRINT" not in r
    assert "pg-principal" in r  # a principal name, not a credential
    assert "PgCredential" in r  # negative control: repr still identifies the class


def test_redis_credential_repr_masks_password() -> None:
    """repr(RedisCredential) never embeds the password; username stays visible."""
    cred = RedisCredential(username="redis-principal", password="redis-token-DO-NOT-PRINT")
    r = repr(cred)
    assert "redis-token-DO-NOT-PRINT" not in r
    assert "redis-principal" in r
    assert "RedisCredential" in r


# ---- Fail-closed non-empty password validation --------------------------------------------------------------------


class _SecretBearingPassword:
    """A non-str password whose repr/str carries a secret sentinel.

    Stands in for a malformed provider response whose only representation
    leaks secret material; the rejection path must never render it.
    """

    def __repr__(self) -> str:
        return "<client-secret-DO-NOT-PRINT>"

    def __str__(self) -> str:
        return "<client-secret-DO-NOT-PRINT>"


_CREDENTIAL_CARRIERS = (PgCredential, RedisCredential)


def _make_carrier(
    carrier_type: type[PgCredential | RedisCredential], password: Any
) -> PgCredential | RedisCredential:
    """Construct *carrier_type* with *password* (RedisCredential requires a username)."""
    username = "test-principal" if carrier_type is RedisCredential else None
    return carrier_type(username=username, password=password)  # type: ignore[arg-type]  # Why: deliberately constructing carriers with a malformed password is the behaviour under test.


@pytest.mark.parametrize("carrier_type", _CREDENTIAL_CARRIERS)
@pytest.mark.parametrize(
    "bad_password", ["", None, b"token-bytes", 42, True, _SecretBearingPassword()]
)
def test_credential_carriers_reject_empty_or_non_string_passwords(
    carrier_type: type[PgCredential | RedisCredential], bad_password: Any
) -> None:
    """A malformed provider password fails closed at construction, before any driver call.

    The message is a fixed constant, so it can never echo the rejected
    value - not even for an object whose repr carries secret material.
    """
    with pytest.raises(ValueError) as excinfo:
        _make_carrier(carrier_type, bad_password)
    assert str(excinfo.value) == f"{carrier_type.__name__}.password must be a non-empty string"


@pytest.mark.parametrize("carrier_type", _CREDENTIAL_CARRIERS)
def test_credential_carriers_never_echo_a_secret_bearing_rejected_password(
    carrier_type: type[PgCredential | RedisCredential],
) -> None:
    """The rejection of a repr-bearing secret object leaves no trace of it in the error."""
    with pytest.raises(ValueError) as excinfo:
        _make_carrier(carrier_type, _SecretBearingPassword())
    assert "client-secret-DO-NOT-PRINT" not in str(excinfo.value)
    assert "client-secret-DO-NOT-PRINT" not in repr(excinfo.value)


def test_password_validation_precedes_other_credential_validation() -> None:
    """A malformed password cannot be masked by another invalid carrier field."""
    with pytest.raises(ValueError) as pg_error:
        PgCredential(password=None, lease_duration=0, static_username=True)  # type: ignore[arg-type]  # Why: deliberately malformed password is the behaviour under test.
    assert str(pg_error.value) == "PgCredential.password must be a non-empty string"

    with pytest.raises(ValueError) as redis_error:
        RedisCredential(username="u", password=None, lease_duration=0)  # type: ignore[arg-type]  # Why: deliberately malformed password is the behaviour under test.
    assert str(redis_error.value) == "RedisCredential.password must be a non-empty string"


@pytest.mark.parametrize("carrier_type", _CREDENTIAL_CARRIERS)
@pytest.mark.parametrize("whitespace_password", [" ", "\t\n"])
def test_credential_carriers_accept_whitespace_only_passwords_verbatim(
    carrier_type: type[PgCredential | RedisCredential], whitespace_password: str
) -> None:
    """Whitespace-only strings are opaque secrets - accepted verbatim, never stripped."""
    cred = _make_carrier(carrier_type, whitespace_password)
    assert cred.password == whitespace_password


class _BrokenPasswordPgProvider:
    """Fake PgCredentialProvider whose issued credential fails closed on an invalid password."""

    def __init__(self, password: Any) -> None:
        self._password = password

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password=self._password)  # type: ignore[arg-type]  # Why: deliberately constructing with a malformed password is the behaviour under test.


class _BrokenPasswordRedisProvider:
    """Fake RedisCredentialProvider whose issued credential fails closed on an invalid password."""

    def __init__(self, password: Any) -> None:
        self._password = password

    async def get_redis_credential(self) -> RedisCredential:
        return RedisCredential(username="test-principal", password=self._password)  # type: ignore[arg-type]  # Why: deliberately constructing with a malformed password is the behaviour under test.


@pytest.mark.parametrize("bad_password", ["", None, b"token-bytes", 42])
async def test_pg_pool_factory_never_creates_a_pool_on_an_invalid_password(
    bad_password: Any,
) -> None:
    """A provider whose credential fails closed raises before asyncpg.create_pool runs."""
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", _BrokenPasswordPgProvider(bad_password)
    )
    with (
        patch("asyncpg.create_pool", new=AsyncMock()) as mock_create,
        pytest.raises(ValueError, match="PgCredential\\.password must be a non-empty string"),
    ):
        await factory()
    mock_create.assert_not_awaited()


@pytest.mark.parametrize("bad_password", ["", None, b"token-bytes", 42])
async def test_dedicated_conn_factory_never_connects_on_an_invalid_password(
    bad_password: Any,
) -> None:
    """A provider whose credential fails closed raises before asyncpg.connect runs."""
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", _BrokenPasswordPgProvider(bad_password)
    )
    with (
        patch("asyncpg.connect", new=AsyncMock()) as mock_connect,
        pytest.raises(ValueError, match="PgCredential\\.password must be a non-empty string"),
    ):
        await factory()
    mock_connect.assert_not_awaited()


@pytest.mark.parametrize("bad_password", ["", None, b"token-bytes", 42])
async def test_redis_client_factory_never_connects_on_an_invalid_password(
    bad_password: Any,
) -> None:
    """A malformed provider credential fails the build closed, before redis-py
    opens a socket.

    The factory is the only way to obtain a client, and redis-py asks the
    provider only after it has connected, so the credential has to be
    validated here for a broken provider to cost no connection attempt.
    """
    factory = make_redis_client_factory(
        "rediss://cache.test.invalid:6380/0", _BrokenPasswordRedisProvider(bad_password)
    )
    with (
        patch("asyncio.open_connection", new=AsyncMock()) as mock_open,
        pytest.raises(ValueError, match="RedisCredential\\.password must be a non-empty string"),
    ):
        await factory()
    mock_open.assert_not_awaited()


async def test_redis_connection_withholds_a_credential_that_turns_malformed() -> None:
    """A provider that degrades after the build transmits nothing: redis-py has
    opened its socket by the time it asks for the credential, so the carrier's
    ValueError ends the attempt before a HELLO/AUTH frame is written."""
    provider = _FakeRedisProvider(username="redis-user", password="redis-tok")
    factory = make_redis_client_factory("rediss://cache.test.invalid:6380/0", provider)
    client: Any = None
    with patch("asyncio.open_connection", new=AsyncMock()) as mock_open:
        reader = MagicMock()
        writer = MagicMock()
        writer.transport.get_extra_info.return_value = None
        # Why: redis-py refuses to write on a closing transport, so an
        # is_closing() left truthy by the double would withhold every frame
        # itself and "nothing was written" would prove nothing.
        writer.transport.is_closing.return_value = False
        mock_open.return_value = (reader, writer)
        try:
            client = await factory()
            provider.issue("")
            with pytest.raises(
                ValueError, match="RedisCredential\\.password must be a non-empty string"
            ):
                await client.ping()
            mock_open.assert_awaited_once()
            writer.writelines.assert_not_called()
        finally:
            if client is not None:
                await client.aclose()


# ---- Protocol structural matching ----------------------------------------------------------------------------


def test_pg_provider_protocol_runtime_checkable() -> None:
    """PgCredentialProvider is runtime-checkable and matches structural impls."""
    assert isinstance(_FakePgProvider(), PgCredentialProvider)
    assert isinstance(_FakeDualProvider(), PgCredentialProvider)


def test_redis_provider_protocol_runtime_checkable() -> None:
    """RedisCredentialProvider is runtime-checkable and matches structural impls."""
    assert isinstance(_FakeRedisProvider(), RedisCredentialProvider)
    assert isinstance(_FakeDualProvider(), RedisCredentialProvider)


# ---- Provider references and the static-credentials sentinel ----------------------------------

_RESOLUTION_PG_PROVIDER = _FakePgProvider()
_RESOLUTION_REDIS_PROVIDER = _FakeRedisProvider()

#: A second instance of the sentinel's type: distinct identity, same shape.
_UNRELATED_SENTINEL = type(USE_STATIC_CREDENTIALS)()

#: An attribute that exists and is ``None``, the shape a factory with a
#: missing ``return`` produces.
_NONE_PROVIDER: object = None


def make_pg_provider() -> _FakePgProvider:
    """Zero-arg factory shape, resolved by ``module:attr`` in the matrix below."""
    return _FakePgProvider()


def make_redis_provider() -> _FakeRedisProvider:
    return _FakeRedisProvider()


def make_static_pg_provider() -> object:
    return USE_STATIC_CREDENTIALS


def no_provider() -> object:
    return None


def raising_provider_factory() -> object:
    raise RuntimeError("vault is down")


@dataclasses.dataclass(eq=True)
class _UnhashableProvider:
    """A provider with a session identity, unhashable like a plain ``@dataclass(eq=True)``."""

    role: str

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="tok")


class _SentinelEqualityProvider:
    """A valid provider whose ``==`` claims equality with everything."""

    def __eq__(self, _other: object) -> bool:
        return True

    def __hash__(self) -> int:
        return 0

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="tok")


_SENTINEL_EQUALITY_PROVIDER = _SentinelEqualityProvider()


class _SyncMethodProvider:
    """A misconfigured provider whose credential methods are synchronous."""

    def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="tok")

    def get_redis_credential(self) -> RedisCredential:
        return RedisCredential(username="user", password="tok")


_SYNC_METHOD_PROVIDER = _SyncMethodProvider()


async def async_provider_factory() -> _FakePgProvider:
    return _FakePgProvider()


def sync_factory_returning_a_coroutine() -> object:
    """A plain factory that mistakenly returns an async factory's coroutine."""
    return async_provider_factory()


class _AsyncCallableFactory:
    """A callable object whose async ``__call__`` is another invalid factory shape."""

    async def __call__(self) -> object:
        return object()


_ASYNC_CALLABLE_FACTORY = _AsyncCallableFactory()


def test_the_static_credentials_sentinel_is_a_named_identity_token() -> None:
    assert repr(USE_STATIC_CREDENTIALS) == "USE_STATIC_CREDENTIALS"
    assert TOP_LEVEL_USE_STATIC_CREDENTIALS is USE_STATIC_CREDENTIALS
    # A second instance has the same shape but is not the sentinel's identity.
    assert _UNRELATED_SENTINEL is not USE_STATIC_CREDENTIALS


def test_auth_import_does_not_load_the_cli_framework() -> None:
    """The library resolver stays usable without importing Typer."""
    repo_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(repo_root / "src"), env.get("PYTHONPATH")) if part
    )

    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import taskq.auth; assert 'typer' not in sys.modules",
        ],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr


@pytest.mark.parametrize(
    ("service", "resolver", "instance_ref", "class_ref", "factory_ref", "method"),
    [
        (
            "postgresql",
            resolve_pg_credential_provider,
            f"{__name__}:_RESOLUTION_PG_PROVIDER",
            f"{__name__}:_FakePgProvider",
            f"{__name__}:make_pg_provider",
            "get_pg_credential",
        ),
        (
            "redis",
            resolve_redis_credential_provider,
            f"{__name__}:_RESOLUTION_REDIS_PROVIDER",
            f"{__name__}:_FakeRedisProvider",
            f"{__name__}:make_redis_provider",
            "get_redis_credential",
        ),
    ],
    ids=["postgresql", "redis"],
)
class TestCredentialProviderResolution:
    """The contract of the two Typer-free resolvers, per service."""

    def test_a_provider_instance_resolves_as_is(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        instance = resolve_ref(instance_ref, example=f"{__name__}:attr")
        with structlog.testing.capture_logs() as captured:
            assert resolver(instance_ref) is instance
        assert captured == [], "a real provider must not report a static fallback"

    def test_a_provider_class_resolves_an_instance(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        resolved = resolver(class_ref)
        assert resolved is not None
        assert callable(getattr(resolved, method))

    def test_a_zero_arg_factory_resolves_its_provider(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        resolved = resolver(factory_ref)
        assert resolved is not None
        assert callable(getattr(resolved, method))

    def test_the_published_static_ref_falls_back_with_one_redacted_warning(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        """The ref operators write selects the static path and says so once.

        The warning carries only the service and the reference: an operator can
        find the setting, and no DSN, URL, password, or token can travel in it.
        """
        with structlog.testing.capture_logs() as captured:
            assert resolver(USE_STATIC_CREDENTIALS_REF) is None

        records = [e for e in captured if e.get("event") == "credential-provider-static-fallback"]
        assert len(records) == 1
        record = records[0]
        assert record["service"] == service
        assert record["ref"] == USE_STATIC_CREDENTIALS_REF
        assert set(record) == {"event", "log_level", "service", "ref"}
        assert "://" not in repr(record)

    def test_a_factory_returning_none_fails_closed(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        with pytest.raises(CredentialProviderResolutionError, match=USE_STATIC_CREDENTIALS_REF):
            resolver(f"{__name__}:no_provider")

    def test_a_reference_to_none_fails_closed(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        with pytest.raises(CredentialProviderResolutionError, match="resolved to None"):
            resolver(f"{__name__}:_NONE_PROVIDER")

    def test_an_unrelated_sentinel_instance_fails_closed(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        """A second instance of the sentinel type is not the identity."""
        with pytest.raises(CredentialProviderResolutionError, match=method):
            resolver(f"{__name__}:_UNRELATED_SENTINEL")

    def test_a_factory_that_raises_carries_its_cause(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        with pytest.raises(CredentialProviderResolutionError, match="vault is down") as refusal:
            resolver(f"{__name__}:raising_provider_factory")
        assert isinstance(refusal.value.__cause__, RuntimeError)

    @pytest.mark.parametrize("ref", ["nocolon", "no.such.module:attr", f"{__name__}:MISSING"])
    def test_an_invalid_reference_is_refused(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
        ref: str,
    ) -> None:
        with pytest.raises(CredentialProviderResolutionError):
            resolver(ref)

    def test_a_provider_with_a_synchronous_method_fails_closed(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        """A synchronous credential method must fail at resolution, not on first await."""
        with pytest.raises(CredentialProviderResolutionError, match=f"async {method}"):
            resolver(f"{__name__}:_SYNC_METHOD_PROVIDER")

    def test_an_async_factory_fails_closed_without_leaking_a_coroutine(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
    ) -> None:
        """An ``async def`` factory cannot be awaited during sync resolution and
        must be refused cleanly without emitting an unawaited-coroutine warning."""
        gc.collect()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            with pytest.raises(CredentialProviderResolutionError, match=r"synchronous|async"):
                resolver(f"{__name__}:async_provider_factory")
            gc.collect()

        unawaited = [
            w
            for w in caught
            if issubclass(w.category, RuntimeWarning) and "was never awaited" in str(w.message)
        ]
        assert unawaited == [], (
            f"leaked unawaited coroutine warning: {[str(w.message) for w in unawaited]}"
        )

    @pytest.mark.parametrize(
        "awaitable_factory_ref",
        [
            f"{__name__}:sync_factory_returning_a_coroutine",
            f"{__name__}:_ASYNC_CALLABLE_FACTORY",
        ],
        ids=["synchronous-wrapper", "async-callable-instance"],
    )
    def test_a_factory_returning_a_coroutine_is_refused_without_leaking_it(
        self,
        service: str,
        resolver: Any,
        instance_ref: str,
        class_ref: str,
        factory_ref: str,
        method: str,
        awaitable_factory_ref: str,
    ) -> None:
        """The post-call factory guard closes coroutines returned through a
        synchronous wrapper or an async callable instance, not just a directly
        named ``async def`` factory."""
        gc.collect()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            with pytest.raises(CredentialProviderResolutionError, match="synchronous zero-arg"):
                resolver(awaitable_factory_ref)
            gc.collect()

        assert [
            str(w.message)
            for w in caught
            if issubclass(w.category, RuntimeWarning) and "was never awaited" in str(w.message)
        ] == []


def test_a_factory_returning_the_sentinel_selects_static_credentials() -> None:
    """A factory opts the service into static auth only by returning the sentinel."""
    with structlog.testing.capture_logs() as captured:
        assert resolve_pg_credential_provider(f"{__name__}:make_static_pg_provider") is None
    assert [
        e["service"] for e in captured if e.get("event") == "credential-provider-static-fallback"
    ] == ["postgresql"]


def test_an_equality_spoofed_provider_is_still_a_provider() -> None:
    """Strict identity: ``==`` never selects the static path."""
    with structlog.testing.capture_logs() as captured:
        resolved = resolve_pg_credential_provider(f"{__name__}:_SENTINEL_EQUALITY_PROVIDER")
    assert resolved is _SENTINEL_EQUALITY_PROVIDER
    assert captured == []


def test_dedup_keeps_distinct_unhashable_providers_that_compare_equal() -> None:
    """Two instances that compare equal own two sessions; both are released."""
    first = _UnhashableProvider(role="pg")
    second = _UnhashableProvider(role="pg")
    assert first == second, "premise: the two instances compare equal"
    with pytest.raises(TypeError):
        hash(first)  # proves a set/dict cannot serve this dedup

    unique = dedup_providers_by_identity([first, second])
    assert len(unique) == 2
    assert unique[0] is first
    assert unique[1] is second


def test_dedup_closes_one_shared_instance_once_in_first_seen_order() -> None:
    shared = _UnhashableProvider(role="shared")
    other = _FakePgProvider()

    unique = dedup_providers_by_identity([shared, other, shared])

    assert len(unique) == 2
    assert unique[0] is shared
    assert unique[1] is other


# ---- enrich_pg_dsn ----------------------------------------------------------------------------------------------------------


def test_enrich_pg_dsn_injects_password_and_forces_ssl() -> None:
    """The enriched DSN resolves (via asyncpg's resolver) to the credential."""
    cred = PgCredential(password="my-token")
    result = enrich_pg_dsn("postgresql://user@host:5432/db", cred)
    params = _resolve(result)
    assert params.user == "user"
    assert params.password == "my-token"
    # sslmode=require → TLS context that does not verify the certificate.
    assert isinstance(params.ssl, ssl_module.SSLContext)
    assert params.ssl.verify_mode == ssl_module.CERT_NONE
    assert "host:5432" in result


def test_enrich_pg_dsn_preserves_existing_params() -> None:
    """Existing query parameters are preserved when enriching."""
    cred = PgCredential(password="tok")
    result = enrich_pg_dsn("postgresql://user@host:5432/db?application_name=taskq", cred)
    assert "application_name=taskq" in result
    params = _resolve(result)
    assert params.password == "tok"
    assert isinstance(params.ssl, ssl_module.SSLContext)


def test_enrich_pg_dsn_credential_wins_over_userinfo_password() -> None:
    """A stale userinfo password MUST not shadow the injected credential.

    asyncpg applies userinfo before query params (both behind
    ``if password is None`` guards), so a query-string password loses -
    the credential must replace the userinfo password itself.
    """
    cred = PgCredential(password="fresh-token")
    result = enrich_pg_dsn("postgresql://olduser:oldpass@host/db", cred)
    params = _resolve(result)
    assert params.user == "olduser"
    assert params.password == "fresh-token"


def test_enrich_pg_dsn_overrides_user_when_username_set() -> None:
    """When credential.username is set, the resolved user is overridden (Vault dynamic creds)."""
    cred = PgCredential(password="dyn-pw", username="dyn-user-abc")
    result = enrich_pg_dsn("postgresql://old-user:old-pw@host:5432/db", cred)
    params = _resolve(result)
    assert params.user == "dyn-user-abc"
    assert params.password == "dyn-pw"


def test_enrich_pg_dsn_preserves_user_when_username_none() -> None:
    """When credential.username is None, the DSN user is preserved (AAD/AWS token auth)."""
    cred = PgCredential(password="tok")
    result = enrich_pg_dsn("postgresql://my-user@host:5432/db", cred)
    params = _resolve(result)
    assert params.user == "my-user"


def test_enrich_pg_dsn_preserves_query_carried_user() -> None:
    """A user carried in the QUERY string (no userinfo in the DSN) must
    survive enrichment - dropping it would silently fall back to the OS
    user at connect time."""
    cred = PgCredential(password="tok")
    result = enrich_pg_dsn("postgresql://host/db?user=principal%40tenant.onmicrosoft.com", cred)
    params = _resolve(result)
    assert params.user == "principal@tenant.onmicrosoft.com"
    assert params.password == "tok"


# ---- DSN-versus-credential username precedence --------------------------------------------------


def _derived_credential(password: str = "tok") -> PgCredential:  # noqa: S107  # Why: test fixture password.
    """A token-derived principal: fills a user-less DSN, yields to a named role."""
    return PgCredential(
        password=password,
        username="derived-uami",
        static_username=True,
        override_dsn_username=False,
    )


def test_enrich_pg_dsn_derived_username_fills_a_userless_dsn() -> None:
    """With no user in either DSN slot, the derived principal is the user."""
    result = enrich_pg_dsn("postgresql://host:5432/db", _derived_credential())
    params = _resolve(result)
    assert params.user == "derived-uami"
    assert params.password == "tok"
    assert isinstance(params.ssl, ssl_module.SSLContext)


def test_enrich_pg_dsn_derived_username_yields_to_the_userinfo_user() -> None:
    """A role in the DSN userinfo survives enrichment intact while the password
    is still replaced (a stale query password dropped) and TLS still enforced -
    and the yield is reported."""
    dsn = "postgresql://app_role@host:5432/db?password=stale"
    with structlog.testing.capture_logs() as captured:
        result = enrich_pg_dsn(dsn, _derived_credential(password="fresh-token"))

    params = _resolve(result)
    assert params.user == "app_role"
    assert params.password == "fresh-token"
    assert "password=stale" not in result
    assert isinstance(params.ssl, ssl_module.SSLContext)
    entry = next(log for log in captured if log["event"] == "pg-credential-dsn-username-preserved")
    assert entry["log_level"] == "info"
    assert set(entry) == {"event", "log_level", "role", "credential_username", "reason"}
    assert entry["role"] == "dsn"
    assert entry["credential_username"] == "derived-uami"
    assert "fresh-token" not in repr(entry)
    assert "stale" not in repr(entry)
    assert "app_role@host" not in repr(entry)


def test_enrich_pg_dsn_derived_username_yields_to_a_query_carried_user() -> None:
    """The other DSN slot wins too: a ``?user=`` role is neither displaced nor
    dropped, so the query-carried principal stays the effective one."""
    dsn = "postgresql://host:5432/db?user=app_role"
    with structlog.testing.capture_logs() as captured:
        result = enrich_pg_dsn(dsn, _derived_credential())

    params = _resolve(result)
    assert params.user == "app_role"
    assert params.password == "tok"
    assert any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize(
    "dsn",
    [
        "postgresql://host:5432/db?user=",
        "postgresql://@host:5432/db",
        "postgresql://%20@host:5432/db",
    ],
    ids=["blank_query_user", "blank_userinfo", "encoded_blank_userinfo"],
)
def test_enrich_pg_dsn_derived_username_fills_a_blank_user_slot(dsn: str) -> None:
    """Empty and whitespace-only user slots name nobody, so the derived
    principal fills them rather than inheriting the blank."""
    with structlog.testing.capture_logs() as captured:
        result = enrich_pg_dsn(dsn, _derived_credential())

    assert _resolve(result).user == "derived-uami"
    assert not any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize(
    "credential",
    [
        pytest.param(_derived_credential(), id="derived_username"),
        pytest.param(PgCredential(password="tok"), id="no_credential_username"),
    ],
)
@pytest.mark.parametrize("userinfo", ["%20", ""], ids=["encoded_blank", "empty"])
def test_enrich_pg_dsn_query_role_survives_blank_userinfo(
    credential: PgCredential, userinfo: str
) -> None:
    """Blank userinfo must not shadow the query role, with or without a fallback name."""
    result = enrich_pg_dsn(
        f"postgresql://{userinfo}@host:5432/db?user=app_role",
        credential,
    )

    assert _resolve(result).user == "app_role"


def test_enrich_pg_dsn_explicit_username_overrides_a_query_carried_user() -> None:
    """An explicitly configured principal replaces the DSN's role in either slot."""
    cred = PgCredential(password="tok", username="explicit-role")
    result = enrich_pg_dsn("postgresql://host:5432/db?user=dsn_role", cred)
    assert _resolve(result).user == "explicit-role"


def test_enrich_pg_dsn_splits_userinfo_at_the_last_at_sign() -> None:
    """An unencoded ``@`` in a hand-written userinfo password must not be read
    as the userinfo/host boundary - the role and host both survive."""
    result = enrich_pg_dsn("postgresql://app_role:p@ss@pg.internal:5432/db", PgCredential("tok"))
    addrs, params = _parse(result)
    assert params.user == "app_role"
    assert [host for host, _port in addrs] == ["pg.internal"]
    assert params.password == "tok"


@pytest.mark.parametrize("mode", ["verify-ca", "verify-full"])
def test_enrich_pg_dsn_does_not_downgrade_stronger_sslmode(mode: str) -> None:
    """An explicit sslmode must survive enrichment - require skips
    certificate verification, so downgrading verify-* would expose the
    injected token to a MITM. (Asserted on the query param directly:
    resolving verify-* would need a root cert on disk.)"""
    cred = PgCredential(password="tok")
    result = enrich_pg_dsn(f"postgresql://user@host/db?sslmode={mode}", cred)
    assert parse_qs(urlparse(result).query)["sslmode"] == [mode]


def test_enrich_pg_dsn_special_char_password_round_trips() -> None:
    """AWS IAM tokens contain &=/%:+ - they must survive userinfo encoding."""
    cred = PgCredential(password="X-Amz-Sig=a+b/c==&x%y:z")
    result = enrich_pg_dsn("postgresql://user@host/db", cred)
    params = _resolve(result)
    assert params.password == "X-Amz-Sig=a+b/c==&x%y:z"


def test_enrich_pg_dsn_preserves_blank_and_multi_valued_params() -> None:
    """Blank-valued and repeated query params must not be silently dropped."""
    cred = PgCredential(password="tok")
    result = enrich_pg_dsn("postgresql://user@host/db?options=&x=1&x=2", cred)
    assert "options=" in result
    assert result.count("x=") == 2


# ---- make_pg_pool_factory --------------------------------------------------------------------------------------------


async def test_make_pg_pool_factory_fetches_credential_and_creates_pool() -> None:
    """The factory fetches a credential from the provider then calls create_pool."""
    provider = _FakePgProvider(password="tok-999")
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, max_size=8, command_timeout=5
    )

    fake_pool = MagicMock()
    fake_pool.close = AsyncMock()

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        pool = await factory()

    assert pool is fake_pool
    # One fetch at construction to resolve `user=` and fail fast; the
    # password callable accounts for every later fetch.
    assert provider.calls == 1
    mock_create.assert_awaited_once()
    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["max_size"] == 8
    assert call_kwargs["command_timeout"] == 5
    # The credential travels as kwargs (which beat userinfo and query
    # params in asyncpg's resolver) - not embedded in the DSN string.
    assert await _pw(call_kwargs["password"]) == "tok-999"
    assert "tok-999" not in call_kwargs["dsn"]
    assert "sslmode=require" in call_kwargs["dsn"]


async def test_make_pg_pool_factory_with_username_override() -> None:
    """When the provider returns a username, it's passed as the user kwarg."""
    provider = _FakePgProvider(password="pw", username="vault-user")
    factory = make_pg_pool_factory("postgresql://old@host:5432/db", provider)

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["user"] == "vault-user"
    assert await _pw(call_kwargs["password"]) == "pw"
    assert "pw" not in call_kwargs["dsn"]


async def test_make_pg_pool_factory_forwards_statement_cache_defaults() -> None:
    """Provider-backed pools get TaskQ's cache size/lifetime defaults.

    The generic factory's cacheable cap is covered separately below: it stays
    at asyncpg's safe default unless a role-aware caller explicitly raises it.
    """
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["statement_cache_size"] == DEFAULT_STATEMENT_CACHE_SIZE
    assert call_kwargs["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME


async def test_make_pg_pool_factory_keeps_large_statements_unprepared_by_default() -> None:
    """The generic factory must not create an unguarded cached dispatch claim.

    Role-aware TaskQ builders pass the raised cap together with the direct
    dispatcher's plan pin. A standalone factory has no role/topology argument,
    so its safe default is asyncpg's own cap: the ~20 KB rendered claim (still
    above that 15 KiB cap) remains an unnamed, custom-planned statement instead
    of reaching PostgreSQL's generic-plan cliff.
    """
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    assert mock_create.call_args.kwargs["max_cacheable_statement_size"] == 15360


async def test_make_pg_pool_factory_forwards_statement_cache_overrides() -> None:
    """Explicit statement-cache kwargs beat the factory defaults - the shape
    a settings-aware caller (statement_cache_kwargs) forwards, so
    TASKQ_STATEMENT_CACHE_SIZE / TASKQ_MAX_CACHED_STATEMENT_LIFETIME can
    reach a provider-backed pool."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db",
        provider,
        statement_cache_size=0,
        max_cached_statement_lifetime=7200,
    )

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["statement_cache_size"] == 0
    assert call_kwargs["max_cached_statement_lifetime"] == 7200


async def test_make_pg_pool_factory_kwargs_beat_stale_userinfo() -> None:
    """End-to-end through asyncpg's resolver: a DSN carrying stale
    userinfo credentials must not shadow the provider's fresh credential."""
    provider = _FakePgProvider(password="fresh-tok", username="fresh-user")
    factory = make_pg_pool_factory("postgresql://olduser:oldpass@host/db", provider)

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    params = _resolve(
        call_kwargs["dsn"],
        user=call_kwargs.get("user"),
        password=await _pw(call_kwargs.get("password")),
    )
    assert params.user == "fresh-user"
    assert params.password == "fresh-tok"


async def test_make_pg_pool_factory_refetches_credential_per_invocation() -> None:
    """Each factory invocation fetches a fresh credential - the SIGHUP rotation contract."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
        await factory()

    assert provider.calls == 2


async def test_make_pg_pool_factory_forwards_init_hook_verbatim() -> None:
    """init= reaches asyncpg.create_pool as-is, alongside the factory's own
    kwargs - the per-connection hook for e.g. pgvector codec registration."""
    provider = _FakePgProvider(password="tok-555")

    async def init(conn: Any) -> None:
        await conn.set_type_codec("vector", encoder=lambda v: v, decoder=lambda v: v, format="text")

    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, command_timeout=5, init=init
    )

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    # Identity - the caller's coroutine function itself, never a wrapper.
    assert call_kwargs["init"] is init
    # Composition: the factory's own kwargs are untouched by the hook.
    assert await _pw(call_kwargs["password"]) == "tok-555"
    assert call_kwargs["command_timeout"] == 5
    assert "sslmode=require" in call_kwargs["dsn"]

    # Drive the hook the way asyncpg does - once per new physical
    # connection - and verify it registers a codec on that connection
    # (the pgvector use case), not merely that a callable was passed.
    conn = MagicMock()
    conn.set_type_codec = AsyncMock()
    await call_kwargs["init"](conn)
    conn.set_type_codec.assert_awaited_once()
    assert conn.set_type_codec.call_args.args[0] == "vector"


async def test_make_pg_pool_factory_omits_init_when_not_provided() -> None:
    """Without init=, no init kwarg reaches create_pool - existing callers
    are byte-for-byte unaffected (same forwarding contract as command_timeout)."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    assert "init" not in mock_create.call_args.kwargs


# ---- make_pg_pool_factory - server_settings / connection_class / setup ----


async def test_make_pg_pool_factory_forwards_server_settings() -> None:
    """server_settings reaches asyncpg.create_pool kwargs verbatim."""
    provider = _FakePgProvider(password="tok")
    settings = {"statement_timeout": "30s", "search_path": "app"}

    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, server_settings=settings
    )

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["server_settings"] is settings


async def test_make_pg_pool_factory_forwards_connection_class() -> None:
    """connection_class reaches asyncpg.create_pool kwargs verbatim."""

    class CustomConnection:  # stand-in for an asyncpg.Connection subclass
        pass

    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, connection_class=CustomConnection
    )

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["connection_class"] is CustomConnection


async def test_make_pg_pool_factory_forwards_setup() -> None:
    """setup reaches asyncpg.create_pool kwargs verbatim - the per-acquire hook."""
    provider = _FakePgProvider(password="tok")

    async def setup(conn: Any) -> None:
        await conn.execute("SET search_path TO app")

    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider, setup=setup)

    fake_pool = MagicMock()
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=fake_pool)) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["setup"] is setup


async def test_make_pg_pool_factory_omits_new_params_when_not_provided() -> None:
    """Without the new params, none reach create_pool - backward-compat guard.

    Amended by the fork-guard campaign: ``connection_class`` now always
    reaches create_pool. A pool the factory builds is TaskQ-owned wire, and
    TaskQ-owned wire carries the fork guard by default (the caller's own
    class still wins, see the resolver pin in
    tests/test_attack_fork_inherit.py). The other optional params keep the
    omit-when-absent contract.
    """
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert "server_settings" not in call_kwargs
    assert "setup" not in call_kwargs
    from taskq._forkguard import guarded_connection_class

    assert call_kwargs["connection_class"] is guarded_connection_class(), (
        "a TaskQ-owned factory pool must carry the fork guard's connection "
        "class by default: the guard is the one thing standing between a "
        "forked child and the pool's sockets"
    )


# ---- ReloadSchedule ------------------------------------------------------------------------------------------------


def test_pg_credential_rejects_a_non_positive_lease() -> None:
    """A lease of zero or negative seconds is not a TTL a rebuild can be
    scheduled from; it is rejected where the credential is made."""
    with pytest.raises(ValueError, match="lease_duration"):
        PgCredential(password="pw", username="u", lease_duration=0)


def test_reload_schedule_is_empty_until_something_is_configured_or_issued() -> None:
    schedule = ReloadSchedule()
    assert schedule.interval is None
    assert schedule.lease_duration is None
    assert schedule.pins_pair is False
    assert schedule.derived is False


@pytest.mark.parametrize(
    "interval",
    [
        0,
        -1,
        float("nan"),
        float("inf"),
        float("-inf"),
        True,
        False,
        "600",
    ],
)
def test_reload_schedule_rejects_an_invalid_configured_interval(interval: object) -> None:
    with pytest.raises(ValueError, match="configured reload interval"):
        ReloadSchedule(configured=interval)  # type: ignore[arg-type]  # Why: deliberately malformed interval is the behaviour under test.


def test_reload_schedule_derives_the_interval_from_the_granted_lease() -> None:
    """With no explicit interval, a pinned pair is rebuilt at half its lease
    TTL: a full half-life is left for a failed rebuild to be retried before
    the issuer revokes the pair."""
    schedule = ReloadSchedule()
    schedule.record(PgCredential(password="pw", username="v-lease-1", lease_duration=3600))
    assert schedule.interval == 3600 * LEASE_RELOAD_FRACTION == 1800.0
    assert schedule.derived is True
    assert schedule.pins_pair is True


def test_reload_schedule_configured_interval_always_wins() -> None:
    schedule = ReloadSchedule(configured=600.0)
    schedule.record(PgCredential(password="pw", username="v-lease-1", lease_duration=3600))
    assert schedule.interval == 600.0
    assert schedule.derived is False


def test_reload_schedule_keeps_the_shortest_lease_it_has_seen() -> None:
    """Vault caps a lease at the issuing token's remaining TTL, so a lease
    can come back shorter than the last one; the cadence follows the
    shortest, never a later, longer grant."""
    schedule = ReloadSchedule()
    schedule.record(PgCredential(password="pw", username="a", lease_duration=3600))
    schedule.record(PgCredential(password="pw", username="b", lease_duration=600))
    schedule.record(PgCredential(password="pw", username="c", lease_duration=7200))
    assert schedule.lease_duration == 600
    assert schedule.interval == 300.0


def test_reload_schedule_composes_its_sources_live() -> None:
    """A consumer rebuilding several factories reads one schedule whose lease
    is the shortest across them and whose configured interval is its own;
    a lease recorded on a source after composition is seen through it."""
    pool_schedule = ReloadSchedule()
    conn_schedule = ReloadSchedule()
    composite = ReloadSchedule(sources=(pool_schedule, conn_schedule))
    assert composite.interval is None
    pool_schedule.record(PgCredential(password="pw", username="a", lease_duration=3600))
    assert composite.lease_duration == 3600
    assert composite.pins_pair is True
    conn_schedule.record(PgCredential(password="pw", username="b", lease_duration=1200))
    assert composite.interval == 600.0
    explicit = ReloadSchedule(configured=90.0, sources=(pool_schedule,))
    assert explicit.interval == 90.0


def test_token_credentials_never_pin_and_never_schedule() -> None:
    """A token credential refreshes per physical connection, so it neither
    pins a pair nor contributes a lease to the cadence."""
    schedule = ReloadSchedule()
    schedule.record(PgCredential(password="tok"))
    assert schedule.pins_pair is False
    assert schedule.interval is None


def test_legacy_reload_schedule_keeps_historical_state_after_a_token_replacement() -> None:
    """Only capped mode clears active pair state; the default remains historical."""
    schedule = ReloadSchedule()
    source = object()
    schedule.record(
        PgCredential(password="pw", username="dynamic", lease_duration=120), source=source
    )

    schedule.record(PgCredential(password="tok"), source=source)

    assert schedule.pins_pair is True
    assert schedule.lease_duration == 120
    assert schedule.interval == 60.0


def test_capped_reload_schedule_treats_the_configured_interval_as_a_ceiling() -> None:
    """With ``cap_by_lease``, a lease long enough to sit above the configured
    interval leaves the operator's cadence alone."""
    schedule = ReloadSchedule(configured=1800.0, cap_by_lease=True)
    schedule.record(PgCredential(password="pw", username="a", lease_duration=7200))
    assert schedule.interval == 1800.0
    assert schedule.derived is False


def test_capped_reload_schedule_tightens_when_the_lease_is_below_the_ceiling() -> None:
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    schedule.record(PgCredential(password="pw", username="a", lease_duration=1200))
    assert schedule.lease_duration == 1200
    assert schedule.interval == 600.0
    assert schedule.derived is True


def test_capped_reload_schedule_relaxes_as_the_lease_recovers() -> None:
    """The active lease, not the shortest ever seen: a recovered grant
    relaxes the cadence back up, and the configured interval caps it."""
    schedule = ReloadSchedule(configured=7200.0, cap_by_lease=True)
    schedule.record(PgCredential(password="pw", username="a", lease_duration=1200))
    assert schedule.interval == 600.0
    schedule.record(PgCredential(password="pw", username="a", lease_duration=8000))
    assert schedule.lease_duration == 8000
    assert schedule.interval == 4000.0
    schedule.record(PgCredential(password="pw", username="a", lease_duration=20000))
    assert schedule.interval == 7200.0
    assert schedule.derived is False


def test_capped_reload_schedule_without_a_configuration_or_lease_schedules_nothing() -> None:
    schedule = ReloadSchedule(cap_by_lease=True)
    assert schedule.interval is None
    assert schedule.derived is False
    assert schedule.pins_pair is False

    schedule.record(PgCredential(password="pw", username="a", lease_duration=120))
    assert schedule.interval == 60.0

    # A replacement pair that reports no TTL still pins, but its unknown lease
    # must not leave the previous pair's short cap behind.
    schedule.record(PgCredential(password="pw", username="b"))
    assert schedule.lease_duration is None
    assert schedule.interval is None
    assert schedule.derived is False
    assert schedule.pins_pair is True


def test_capped_reload_schedule_clears_a_stale_cap_when_a_source_switches_to_a_token() -> None:
    """A source that rebuilds with a static-username token credential holds
    no lease any more, so its short pinned-pair lease stops capping the
    cadence - the token refreshes per physical connection. A token lifetime
    reported as a lease duration must not become a new pair cap either."""
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    schedule.record(PgCredential(password="pw", username="a", lease_duration=120), source="pool")
    assert schedule.interval == 60.0
    schedule.record(
        PgCredential(password="tok", username="a", static_username=True, lease_duration=30),
        source="pool",
    )
    assert schedule.lease_duration is None
    assert schedule.interval == 3600.0
    assert schedule.derived is False
    assert schedule.pins_pair is False


def test_capped_reload_schedule_reads_the_shortest_active_lease_across_sources() -> None:
    """A composed capped schedule follows the shortest lease its sources
    currently hold, so tightening or recovering one source alone moves it."""
    pool_schedule = ReloadSchedule()
    conn_schedule = ReloadSchedule()
    composite = ReloadSchedule(cap_by_lease=True, sources=(pool_schedule, conn_schedule))
    pool_schedule.record(
        PgCredential(password="pw", username="p", lease_duration=3600), source="pool"
    )
    assert composite.interval == 1800.0
    conn_schedule.record(
        PgCredential(password="pw", username="c", lease_duration=900), source="conn"
    )
    assert composite.interval == 450.0
    pool_schedule.record(
        PgCredential(password="pw", username="p", lease_duration=20000), source="pool"
    )
    assert composite.interval == 450.0, "the other source's lease still binds"
    conn_schedule.record(
        PgCredential(password="pw", username="c", lease_duration=4000), source="conn"
    )
    assert composite.interval == 2000.0


def test_capped_reload_schedule_follows_a_sources_recovered_lease() -> None:
    """A capped composite reads its sources' active leases, so a source that
    recovered keeps its own legacy historical minimum while the composite
    relaxes back up."""
    source = ReloadSchedule()
    source.record(PgCredential(password="pw", username="a", lease_duration=600))
    composite = ReloadSchedule(cap_by_lease=True, sources=(source,))
    assert composite.interval == 300.0
    source.record(PgCredential(password="pw", username="a", lease_duration=3600))
    assert source.lease_duration == 600
    assert composite.interval == 1800.0


# ---- The lease a factory is issued, and the pinned-pair warning -------------------------------------------------


def _lease_events(captured: list[Any]) -> tuple[list[Any], list[Any]]:
    warnings = [e for e in captured if e["event"] == "pg-lease-pair-pinned-without-reload"]
    derived = [e for e in captured if e["event"] == "pg-lease-reload-derived"]
    return warnings, derived


async def _run_pool_factory(
    provider: _FakePgProvider, **kwargs: Any
) -> tuple[list[Any], list[Any]]:
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider, **kwargs)
    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())),
    ):
        await factory()
    return _lease_events(captured)


_FACTORY_BUILDERS = (
    pytest.param(make_pg_pool_factory, "create_pool", id="pool"),
    pytest.param(make_dedicated_conn_factory, "connect", id="dedicated_conn"),
)


async def test_pool_factory_records_the_granted_lease_on_its_schedule() -> None:
    """Each build records the credential it was issued on the factory's
    schedule, so a consumer with no explicit interval rebuilds at half the
    granted TTL - and reports the derived cadence so an operator can see
    when the next rebuild is due and what it was derived from."""
    schedule = ReloadSchedule()
    provider = _FakePgProvider(password="pw", username="v-lease", lease_duration=3600)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    assert reload_schedule_of(factory) is schedule
    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())),
    ):
        await factory()
    warnings, derived = _lease_events(captured)
    assert schedule.interval == 1800.0
    assert warnings == []
    assert len(derived) == 1
    assert derived[0]["lease_duration"] == 3600
    assert derived[0]["reload_interval"] == 1800.0
    assert derived[0]["role"] == "pool"
    assert derived[0]["configured_interval"] is None
    assert derived[0]["cap_by_lease"] is False
    assert "no reload interval is configured" in derived[0]["reason"]
    assert "factory schedule" in derived[0]["reason"]
    assert "local cadence" in derived[0]["reason"]
    assert "consumer-level override or composite schedule" in derived[0]["reason"]


async def test_pool_factory_built_without_a_schedule_declares_one() -> None:
    """A consumer handed an opaque factory can still adopt the cadence the
    factory derives: the factory declares a schedule of its own."""
    provider = _FakePgProvider(password="pw", username="v-lease", lease_duration=600)
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)
    schedule = reload_schedule_of(factory)
    assert schedule is not None
    assert schedule.interval is None
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
    assert schedule.interval == 300.0


async def test_pool_factory_warns_when_a_lease_pair_has_no_ttl_and_no_reload() -> None:
    """A username-bearing credential is one lease pair pinned to the pool's
    life. With no reload configured and no TTL reported there is nothing to
    derive a rebuild from, so building the pool warns that reconnects fail
    authentication once the lease expires, naming TASKQ_RELOAD_INTERVAL."""
    warnings, derived = await _run_pool_factory(
        _FakePgProvider(password="pw", username="lease-user")
    )
    assert len(warnings) == 1
    assert warnings[0]["role"] == "pool"
    assert warnings[0]["lease_ttl"] is None
    # And the pool was still built (factory() returned above): a warning,
    # never a refusal.
    assert "TASKQ_RELOAD_INTERVAL" in warnings[0]["remedy"]
    assert derived == []


async def test_pool_factory_stays_silent_when_a_reload_is_configured() -> None:
    """A username-bearing credential with an explicit reload interval is the
    operator's own cadence: neither the warning nor the derived line."""
    warnings, derived = await _run_pool_factory(
        _FakePgProvider(password="pw", username="lease-user", lease_duration=3600),
        reload_schedule=ReloadSchedule(configured=300.0),
    )
    assert warnings == []
    assert derived == []


async def test_pool_factory_stays_silent_for_a_token_only_provider() -> None:
    """A token credential (username None) re-fetches per physical
    connection, so no reload schedule is required and nothing is logged."""
    warnings, derived = await _run_pool_factory(_FakePgProvider(password="tok-123"))
    assert warnings == []
    assert derived == []


async def test_dedicated_conn_factory_on_a_shared_schedule_counts_and_warns_like_a_pool() -> None:
    """A long-lived dedicated connection (the worker's notify/leader conns)
    is pinned to its pair exactly as a pool is: on the consumer's shared
    schedule its lease counts toward the cadence, and with nothing to
    derive from it warns."""
    schedule = ReloadSchedule()
    with_ttl = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db",
        _FakePgProvider(password="pw", username="v", lease_duration=1000),
        reload_schedule=schedule,
    )
    no_ttl = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db",
        _FakePgProvider(password="pw", username="v"),
        reload_schedule=ReloadSchedule(),
    )
    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())),
    ):
        await with_ttl()
        await no_ttl()
    warnings, derived = _lease_events(captured)
    assert schedule.interval == 500.0
    assert [e["role"] for e in derived] == ["dedicated_conn"]
    assert [e["role"] for e in warnings] == ["dedicated_conn"]


async def test_one_shot_dedicated_conn_factory_records_but_never_warns() -> None:
    """A dedicated-connection factory built without a schedule is a one-shot
    connection its caller opens and closes (a migration); there is no
    long-lived connection to rotate, so no pinned-pair warning - but the
    lease is still recorded on the schedule it declares."""
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", _FakePgProvider(password="pw", username="v")
    )
    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())),
    ):
        await factory()
    warnings, _derived = _lease_events(captured)
    assert warnings == []
    declared = reload_schedule_of(factory)
    assert declared is not None and declared.pins_pair is True


_LEASE_SCHEDULES = (
    pytest.param(ReloadSchedule, id="legacy"),
    pytest.param(lambda: ReloadSchedule(configured=3600.0, cap_by_lease=True), id="capped"),
)


async def test_capped_pool_factory_reports_a_lease_that_tightens_the_configured_interval() -> None:
    """A lease shorter than the configured ceiling tightens the cadence and
    says so, naming the configured interval, the lease it was derived from
    and why - an operator seeing an earlier rebuild than the one they asked
    for needs to know the lease did it, not a bug."""
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    warnings, derived = await _run_pool_factory(
        _FakePgProvider(password="pw", username="v", lease_duration=1200),
        reload_schedule=schedule,
    )
    assert schedule.interval == 600.0
    assert warnings == []
    assert len(derived) == 1
    assert derived[0]["lease_duration"] == 1200
    assert derived[0]["reload_interval"] == 600.0
    assert derived[0]["configured_interval"] == 3600.0
    assert derived[0]["cap_by_lease"] is True
    assert "shorter than the configured reload interval" in derived[0]["reason"]
    assert "factory schedule" in derived[0]["reason"]
    assert "local cadence" in derived[0]["reason"]
    assert "consumer-level override or composite schedule" in derived[0]["reason"]


async def test_capped_pool_factory_accurately_explains_a_ttl_above_the_raw_ceiling() -> None:
    """The lease-derived interval, not the raw TTL, is compared with the ceiling.

    A 1000-second TTL with a 600-second ceiling still tightens the cadence to
    500 seconds; saying the TTL itself is below 600 would misdiagnose why.
    """
    _warnings, derived = await _run_pool_factory(
        _FakePgProvider(password="pw", username="v", lease_duration=1000),
        reload_schedule=ReloadSchedule(configured=600.0, cap_by_lease=True),
    )

    assert len(derived) == 1
    assert derived[0]["lease_duration"] == 1000
    assert derived[0]["reload_interval"] == 500.0
    assert (
        "the lease-derived reload interval is shorter than the configured reload interval"
        in derived[0]["reason"]
    )


@pytest.mark.parametrize(
    "lease_duration",
    [1200.0, 3600.0, None],
    ids=["at_ceiling", "above_ceiling", "no_lease"],
)
async def test_capped_pool_factory_stays_silent_when_the_configured_interval_wins(
    lease_duration: float | None,
) -> None:
    """A lease-derived interval at or above the ceiling leaves the operator's
    interval in charge. With no reported lease the configured interval supplies a cadence,
    so neither case emits a derived line or a missing-cadence warning."""
    schedule = ReloadSchedule(configured=600.0, cap_by_lease=True)
    warnings, derived = await _run_pool_factory(
        _FakePgProvider(password="pw", username="v", lease_duration=lease_duration),
        reload_schedule=schedule,
    )
    assert schedule.interval == 600.0
    assert schedule.derived is False
    assert warnings == []
    assert derived == []


@pytest.mark.parametrize(
    "second_builder",
    [
        pytest.param(make_pg_pool_factory, id="two_pools"),
        pytest.param(make_dedicated_conn_factory, id="pool_and_dedicated_connection"),
    ],
)
async def test_two_factories_on_one_capped_schedule_track_their_leases_independently(
    second_builder: Any,
) -> None:
    """Each factory records under its own source identity, so one factory's
    build cannot stand in for another's: the short lease a sibling's resource
    still holds keeps binding until that resource is rebuilt too."""
    schedule = ReloadSchedule(cap_by_lease=True)
    pool_provider = _FakePgProvider(password="pw", username="p", lease_duration=3600)
    second_provider = _FakePgProvider(password="pw", username="c", lease_duration=900)
    pool_factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", pool_provider, reload_schedule=schedule
    )
    second_factory = second_builder(
        "postgresql://user@host:5432/db", second_provider, reload_schedule=schedule
    )

    with (
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())),
        patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())),
    ):
        await pool_factory()
        await second_factory()
        assert schedule.interval == 450.0

        pool_provider.issue_lease(20000)
        await pool_factory()
        assert schedule.interval == 450.0, "the second factory's lease still binds"

        second_provider.issue_lease(4000)
        await second_factory()
        assert schedule.interval == 2000.0


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
@pytest.mark.parametrize("make_schedule", _LEASE_SCHEDULES)
async def test_a_failed_build_never_replaces_the_live_lease(
    builder: Any, target: str, make_schedule: Callable[[], ReloadSchedule]
) -> None:
    """Neither a failed connect nor a provider outage may record the
    credential a build half-fetched: the lease on the schedule has to keep
    describing the resource still serving. Otherwise a rejected build
    tightens a capped cadence - or, in legacy mode, drags the historical
    minimum down for the life of the process."""
    schedule = make_schedule()
    provider = _FakePgProvider(password="pw", username="v", lease_duration=3600)
    factory = builder("postgresql://user@host:5432/db", provider, reload_schedule=schedule)
    with patch(f"asyncpg.{target}", new=AsyncMock(return_value=MagicMock())):
        await factory()
    assert schedule.interval == 1800.0

    provider.issue_lease(120)
    with (
        structlog.testing.capture_logs() as captured,
        patch(f"asyncpg.{target}", new=AsyncMock(side_effect=OSError("connection refused"))),
        pytest.raises(OSError, match="connection refused"),
    ):
        await factory()
    assert schedule.interval == 1800.0
    assert schedule.lease_duration == 3600
    assert _lease_events(captured) == ([], [])

    provider.issue_lease(60)
    with (
        patch.object(
            provider,
            "get_pg_credential",
            new=AsyncMock(side_effect=TimeoutError("token endpoint unreachable")),
        ),
        pytest.raises(TimeoutError, match="token endpoint unreachable"),
    ):
        await factory()
    assert schedule.interval == 1800.0
    assert schedule.lease_duration == 3600


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
@pytest.mark.parametrize("make_schedule", _LEASE_SCHEDULES)
async def test_cancelling_a_build_before_the_driver_returns_preserves_the_live_lease(
    builder: Any, target: str, make_schedule: Callable[[], ReloadSchedule]
) -> None:
    """Cancellation during the driver await is not a successful build and
    must not replace either the capped active lease or the legacy minimum."""
    schedule = make_schedule()
    provider = _FakePgProvider(password="pw", username="v", lease_duration=3600)
    factory = builder("postgresql://user@host:5432/db", provider, reload_schedule=schedule)
    with patch(f"asyncpg.{target}", new=AsyncMock(return_value=MagicMock())):
        await factory()
    assert schedule.interval == 1800.0

    provider.issue_lease(120)
    driver_started = asyncio.Event()

    async def wait_for_cancellation(**_kwargs: Any) -> None:
        driver_started.set()
        await asyncio.Event().wait()

    with patch(f"asyncpg.{target}", new=AsyncMock(side_effect=wait_for_cancellation)):
        build = asyncio.create_task(factory())
        await asyncio.wait_for(driver_started.wait(), timeout=5.0)
        build.cancel()
        with pytest.raises(asyncio.CancelledError):
            await build

    assert schedule.interval == 1800.0
    assert schedule.lease_duration == 3600


@pytest.mark.parametrize("make_schedule", _LEASE_SCHEDULES)
async def test_dedicated_conn_setup_failure_leaves_the_live_lease_in_place(
    make_schedule: Callable[[], ReloadSchedule],
) -> None:
    """A setup hook that fails terminates the connection, so the build
    produced nothing: the lease of the connection still serving stays."""
    schedule = make_schedule()
    provider = _FakePgProvider(password="pw", username="v", lease_duration=3600)
    applied = 0

    async def setup(conn: Any) -> None:
        nonlocal applied
        applied += 1
        if applied == 2:
            raise RuntimeError("register_vector failed")

    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, setup=setup, reload_schedule=schedule
    )
    fake_conn = MagicMock()
    with patch("asyncpg.connect", new=AsyncMock(return_value=fake_conn)):
        await factory()
        assert schedule.interval == 1800.0
        provider.issue_lease(120)
        with pytest.raises(RuntimeError, match="register_vector failed"):
            await factory()

    assert schedule.interval == 1800.0
    fake_conn.terminate.assert_called_once()


async def test_a_build_the_consumer_never_publishes_leaves_the_live_lease_in_place() -> None:
    """A replacement the driver handed back and the consumer then refused
    (a below-floor probe, a failed LISTEN) was never published: the lease on
    the schedule has to keep describing the resource still serving, which
    under ``cap_by_lease`` is what keeps its renewal inside its own TTL."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
        assert schedule.interval == 60.0

        provider.issue_lease(7200)
        with (
            pytest.raises(RuntimeError, match="below the floor"),
            rollback_unpublished_lease(factory),
        ):
            await factory()
            raise RuntimeError("the replacement is below the floor")

    assert schedule.interval == 60.0
    assert schedule.lease_duration == 120


async def test_rejecting_the_first_build_leaves_the_schedule_empty() -> None:
    """An unpublished initial resource must not arm a lease timer or pair pin."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )

    with (
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())),
        pytest.raises(RuntimeError, match="below the floor"),
        rollback_unpublished_lease(factory),
    ):
        await factory()
        raise RuntimeError("below the floor")

    assert schedule.interval is None
    assert schedule.lease_duration is None
    assert schedule.pins_pair is False


async def test_a_published_build_replaces_the_live_lease() -> None:
    """The other half of the rollback contract: a block that returns has
    published its resource, so its lease stays in effect."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
        assert schedule.interval == 60.0
        provider.issue_lease(7200)
        with rollback_unpublished_lease(factory):
            await factory()

    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200


async def test_a_build_cancelled_before_publication_leaves_the_live_lease_in_place() -> None:
    """Cancellation is refused-work too: a rebuild interrupted between the
    driver returning and publication must not outlive itself on the schedule."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    built = asyncio.Event()

    async def build_and_never_publish() -> None:
        with rollback_unpublished_lease(factory):
            await factory()
            built.set()
            await asyncio.Event().wait()

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
        assert schedule.interval == 60.0

        provider.issue_lease(7200)
        unpublished = asyncio.create_task(build_and_never_publish())
        await asyncio.wait_for(built.wait(), timeout=5.0)
        assert schedule.interval == 3600.0
        unpublished.cancel()
        with pytest.raises(asyncio.CancelledError):
            await unpublished

    assert schedule.interval == 60.0


async def test_a_rejected_build_preserves_a_siblings_concurrent_publication() -> None:
    """A refused pool probe can overlap a notify or leader reconnect on the
    same capped schedule. Rolling back the pool must not restore the sibling's
    old lease over the connection that reconnect just published."""
    schedule = ReloadSchedule(cap_by_lease=True)
    pool_provider = _FakePgProvider(password="pw", username="pool", lease_duration=120)
    notify_provider = _FakePgProvider(password="pw", username="notify", lease_duration=600)
    pool_factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", pool_provider, reload_schedule=schedule
    )
    notify_factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", notify_provider, reload_schedule=schedule
    )
    replacement_built = asyncio.Event()
    reject_replacement = asyncio.Event()

    async def build_then_refuse_pool() -> None:
        with rollback_unpublished_lease(pool_factory):
            await pool_factory()
            replacement_built.set()
            await reject_replacement.wait()
            raise RuntimeError("below the floor")

    with (
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())),
        patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())),
    ):
        await pool_factory()
        await notify_factory()
        assert schedule.interval == 60.0

        pool_provider.issue_lease(7200)
        refused_pool = asyncio.create_task(build_then_refuse_pool())
        await asyncio.wait_for(replacement_built.wait(), timeout=5.0)

        try:
            notify_provider.issue_lease(60)
            with rollback_unpublished_lease(notify_factory):
                await notify_factory()
            assert schedule.interval == 30.0
        finally:
            reject_replacement.set()
            with pytest.raises(RuntimeError, match="below the floor"):
                await refused_pool

    assert schedule.interval == 30.0
    assert schedule.lease_duration == 60


async def test_a_slotted_factory_keeps_one_live_lease_per_resource() -> None:
    """A consumer that keeps several resources open from one factory (the
    maintenance leader's election, monitor and cron connections) names each
    one, so the schedule follows the shortest lease among them rather than
    whichever was built last."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    election = with_lease_slot(factory, "leader")
    monitor = with_lease_slot(factory, "leader_monitor_conn")
    assert reload_schedule_of(election) is schedule

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        await election()
        assert schedule.interval == 60.0

        provider.issue_lease(7200)
        await monitor()

    assert schedule.interval == 60.0
    assert schedule.lease_duration == 120


async def test_re_slotting_a_view_moves_it_to_the_new_slot() -> None:
    """Slotting an existing view re-slots it instead of nesting one slot in
    another, so the slot it came from keeps the lease it was issued."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=7200)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    cron = with_lease_slot(factory, "cron_conn")
    re_slotted = with_lease_slot(cron, "cron_conn_retry")

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        provider.issue_lease(60)
        await cron()
        assert schedule.interval == 30.0

        provider.issue_lease(7200)
        await re_slotted()

    # A nested view would have re-recorded the cron slot at 7200 s.
    assert schedule.interval == 30.0


async def test_releasing_a_closed_resource_stops_it_capping_the_cadence() -> None:
    """A consumer that closes one of a factory's resources without building a
    replacement releases its lease, so the cadence describes what is still in
    service - the maintenance leader closes its monitor and cron connections on
    demotion."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        await with_lease_slot(factory, "leader")()
        provider.issue_lease(7200)
        await with_lease_slot(factory, "leader_monitor_conn")()
    assert schedule.interval == 60.0

    release_active_lease(factory, "leader")
    assert schedule.interval == 3600.0

    # Releasing a slot nothing recorded is a no-op, not a KeyError.
    release_active_lease(factory, "leader")
    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200.0


async def test_releasing_a_slotted_view_without_an_explicit_slot_releases_that_slot() -> None:
    """Passing a with_lease_slot() view directly to release_active_lease()
    inherits the view's own slot so the remaining active slot governs cadence."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    election = with_lease_slot(factory, "leader")
    monitor = with_lease_slot(factory, "leader_monitor_conn")

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        await election()
        provider.issue_lease(7200)
        await monitor()
    assert schedule.interval == 60.0

    release_active_lease(election)
    assert schedule.interval == 3600.0
    assert schedule.lease_duration == 7200.0


async def test_lease_lifecycle_helpers_are_safe_no_ops_on_an_opaque_factory() -> None:
    """Custom factories that declare no schedule or source identity pass
    through with_lease_slot, rollback_unpublished_lease, and release_active_lease."""
    calls = 0

    async def opaque_factory() -> str:
        nonlocal calls
        calls += 1
        return "resource"

    slotted = with_lease_slot(opaque_factory, "slot")
    assert slotted is opaque_factory
    assert await slotted() == "resource"
    assert calls == 1

    with rollback_unpublished_lease(opaque_factory):
        assert await opaque_factory() == "resource"
    assert calls == 2

    with (
        pytest.raises(RuntimeError, match="refused"),
        rollback_unpublished_lease(opaque_factory),
    ):
        raise RuntimeError("refused")

    release_active_lease(opaque_factory)
    release_active_lease(opaque_factory, "slot")


def test_sourceless_scheduled_factory_rolls_back_the_whole_tree_and_ignores_release() -> None:
    """An external factory declaring taskq_reload_schedule without a source
    identity restores both parent and child active leases on failure, preserves
    them on normal exit, and treats release_active_lease as a safe no-op."""
    child = ReloadSchedule(cap_by_lease=True)
    parent = ReloadSchedule(cap_by_lease=True, sources=(child,))
    child.record(PgCredential(password="pw", username="c1", lease_duration=200), source="child")
    parent.record(PgCredential(password="pw", username="p1", lease_duration=400), source="parent")
    assert parent.interval == 100.0

    class _ExternalFactory:
        taskq_reload_schedule = parent

    factory = _ExternalFactory()

    # Release on a source-less scheduled factory is a safe no-op that never
    # disturbs unrelated active entries.
    release_active_lease(factory)
    release_active_lease(factory, "slot")
    assert parent.interval == 100.0
    assert child.interval == 100.0

    # Exception rolls back both parent and child active leases.
    with (
        pytest.raises(RuntimeError, match="rejected"),
        rollback_unpublished_lease(factory),
    ):
        child.record(
            PgCredential(password="pw", username="c2", lease_duration=7200), source="child"
        )
        parent.record(
            PgCredential(password="pw", username="p2", lease_duration=7200), source="parent"
        )
        assert parent.interval == 3600.0
        raise RuntimeError("rejected")

    assert child.interval == 100.0
    assert parent.interval == 100.0

    # Normal exit preserves both parent and child updates.
    with rollback_unpublished_lease(factory):
        child.record(
            PgCredential(password="pw", username="c3", lease_duration=1200), source="child"
        )
        parent.record(
            PgCredential(password="pw", username="p3", lease_duration=2400), source="parent"
        )

    assert child.interval == 600.0
    assert parent.interval == 600.0


async def test_on_change_wakes_a_waiter_for_either_direction_and_its_sources() -> None:
    """A consumer parked on the schedule is woken by a record and by a release,
    including when the change lands on a composed source, and the listener is
    gone once the wait ends."""
    child = ReloadSchedule(cap_by_lease=True)
    composite = ReloadSchedule(sources=(child,))
    credential = PgCredential(password="pw", username="v", lease_duration=120)

    with composite.on_change() as recorded:
        child.record(credential, source="worker")
        assert recorded.is_set()
        assert composite.interval == 60.0

    assert not composite._change_listeners  # pyright: ignore[reportPrivateUsage]  # Why: a listener outliving its wait would fire into a cancelled task; ownership of both is this module's.
    assert not child._change_listeners  # pyright: ignore[reportPrivateUsage]  # Why: the leak this asserts is the composed source's own list.

    with composite.on_change() as released:
        assert not released.is_set()
        child.release(source="worker")
        assert released.is_set()
        assert composite.interval is None


async def test_a_rejected_build_preserves_a_sibling_slots_concurrent_publication() -> None:
    """One factory, two live resources: when the election connection's rebuild
    is refused, the monitor's lease published while it was in flight stays - a
    whole-factory rollback would restore the lease that reconnect replaced."""
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    election = with_lease_slot(factory, "leader")
    monitor = with_lease_slot(factory, "leader_monitor_conn")
    replacement_built = asyncio.Event()
    reject_replacement = asyncio.Event()

    async def build_then_refuse_election_conn() -> None:
        with rollback_unpublished_lease(election):
            await election()
            replacement_built.set()
            await reject_replacement.wait()
            raise RuntimeError("below the floor")

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        await election()
        await monitor()
        assert schedule.interval == 60.0

        provider.issue_lease(7200)
        refused = asyncio.create_task(build_then_refuse_election_conn())
        await asyncio.wait_for(replacement_built.wait(), timeout=5.0)

        try:
            provider.issue_lease(60)
            with rollback_unpublished_lease(monitor):
                await monitor()
            assert schedule.interval == 30.0
        finally:
            reject_replacement.set()
            with pytest.raises(RuntimeError, match="below the floor"):
                await refused

    assert schedule.interval == 30.0
    assert schedule.lease_duration == 60


async def test_a_rollback_matches_equal_labels_across_slot_views() -> None:
    """Equal resource labels denote one slot even when they are distinct objects.

    Recording uses dictionary-key equality, so rollback must find that same entry
    when a later view was built with an equal dynamically constructed label.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=schedule
    )
    initial_slot = "".join(("leader", "_monitor_conn"))
    replacement_slot = "".join(("leader_monitor", "_conn"))
    assert initial_slot == replacement_slot and initial_slot is not replacement_slot
    initial = with_lease_slot(factory, initial_slot)
    replacement = with_lease_slot(factory, replacement_slot)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())):
        await initial()
        assert schedule.interval == 60.0

        provider.issue_lease(7200)
        with (
            pytest.raises(RuntimeError, match="below the floor"),
            rollback_unpublished_lease(replacement),
        ):
            await replacement()
            raise RuntimeError("below the floor")

    assert schedule.interval == 60.0
    assert schedule.lease_duration == 120


async def test_a_rollback_reaches_the_live_leases_of_a_composed_schedule() -> None:
    """A consumer's schedule is often a composite over its factories' own, so
    the rollback has to reach the sources the leases are actually recorded on."""
    source = ReloadSchedule(cap_by_lease=True)
    composite = ReloadSchedule(cap_by_lease=True, sources=(source,))
    provider = _FakePgProvider(password="pw", username="v", lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db", provider, reload_schedule=source
    )
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())):
        await factory()
        assert composite.interval == 60.0

        provider.issue_lease(7200)
        with (
            pytest.raises(RuntimeError, match="below the floor"),
            rollback_unpublished_lease(factory),
        ):
            await factory()
            raise RuntimeError("the replacement is below the floor")

    assert composite.interval == 60.0


# ---- make_dedicated_conn_factory ------------------------------------------------------------------------------


async def test_make_pg_pool_factory_forwards_direct_tls() -> None:
    """``direct_tls=True`` reaches create_pool when the DSN asks for TLS."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory(
        "postgresql://user@host:5432/db?sslmode=verify-full", provider, direct_tls=True
    )

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["direct_tls"] is True
    assert call_kwargs["init_size"] == 1
    assert call_kwargs["min_size"] == 0
    assert "sslmode=verify-full" in call_kwargs["dsn"]


async def test_make_pg_pool_factory_refuses_direct_tls_on_a_bare_dsn() -> None:
    """A DSN with no sslmode is refused, not silently upgraded to STARTTLS.

    The factory rewrites a bare DSN to ``sslmode=require`` for its own
    reasons (a provider credential must never travel in the clear). That
    rewrite used to run FIRST, so validating direct TLS against the
    rewritten DSN always passed and ``direct_tls=True`` silently downgraded
    to unverified TLS on exactly the pools a managed-identity deployment
    uses, while ``isolate_self`` and the direct connection paths refused
    the same configuration. Validation now runs against the caller's DSN.
    """
    provider = _FakePgProvider(password="tok")

    with pytest.raises(ValueError, match="TASKQ_PG_DIRECT_TLS"):
        make_pg_pool_factory("postgresql://user@host:5432/db", provider, direct_tls=True)
    with pytest.raises(ValueError, match="TASKQ_PG_DIRECT_TLS"):
        make_dedicated_conn_factory("postgresql://user@host:5432/db", provider, direct_tls=True)


async def test_make_pg_pool_factory_rejects_direct_tls_on_an_explicit_disable() -> None:
    """An explicit ``sslmode=disable`` is refused at build time.

    The conflict surfaces when the factory is built, naming the setting,
    rather than at the first connection attempt.
    """
    provider = _FakePgProvider(password="tok")

    with pytest.raises(ValueError, match="TASKQ_PG_DIRECT_TLS"):
        make_pg_pool_factory(
            "postgresql://user@host:5432/db?sslmode=disable", provider, direct_tls=True
        )


async def test_make_pg_pool_factory_deprecated_min_size_alias_still_warms_the_pool() -> None:
    """``min_size=`` keeps working, warns, and means the warm-up size.

    Before asyncpg 0.32 a pool's ``min_size`` *was* "connections opened at
    build", so TaskQ's factory carried that name and callers still pass it.
    The driver split the concepts, so the old keyword now forwards to
    ``init_size`` - never to the maintained floor, which would silently pin
    connections that must keep rotating.
    """
    provider = _FakePgProvider(password="tok")

    with pytest.warns(DeprecationWarning, match="min_size"):
        factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider, min_size=3)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    kwargs = mock_create.call_args.kwargs
    assert kwargs["init_size"] == 3
    assert kwargs["min_size"] == 0


def test_make_pg_pool_factory_refuses_a_maintained_provider_floor() -> None:
    """The public provider factory cannot bypass the credential-rotation guard."""
    provider = _FakePgProvider(password="tok")

    with pytest.raises(ValueError, match="credential provider"):
        make_pg_pool_factory("postgresql://user@host:5432/db", provider, pool_min_size=1)


def test_make_pg_pool_factory_refuses_min_size_alongside_init_size() -> None:
    """Two numbers for one concept is ambiguous, not a preference.

    Including the case where ``init_size`` carries the shipped default: an
    explicitly-passed 1 is still an explicit answer, so it is the caller's
    to reconcile rather than the factory's to silently discard.
    """
    provider = _FakePgProvider(password="tok")
    for init_size in (2, 1):
        with pytest.raises(TypeError, match="init_size"):
            make_pg_pool_factory(
                "postgresql://user@host:5432/db", provider, init_size=init_size, min_size=3
            )


@pytest.mark.parametrize(
    ("direct_tls", "expected_prefix", "expected_bytes"),
    [
        # A TLS ClientHello record: content type 0x16 (handshake), version 0x03.
        (True, b"\x16\x03", "a TLS ClientHello"),
        # PostgreSQL's SSLRequest: length 8, request code 80877103 (0x04d2162f).
        (False, b"\x00\x00\x00\x08\x04\xd2\x16\x2f", "the SSLRequest preamble"),
    ],
    ids=["direct-tls", "starttls"],
)
async def test_direct_tls_reaches_the_wire_through_the_pool_factory(
    direct_tls: bool, expected_prefix: bytes, expected_bytes: str
) -> None:
    """``direct_tls`` changes what the first bytes on the socket are.

    A passthrough kwarg is only worth anything if it reaches the socket:
    with direct TLS the client speaks TLS immediately, with STARTTLS it
    first sends PostgreSQL's 8-byte SSLRequest and upgrades afterwards. The
    listener below is not a Postgres server - it records the first bytes and
    hangs up - so the assertion is on the wire, not on a driver attribute.
    """
    first_bytes: list[bytes] = []
    connected = asyncio.Event()

    async def _record(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            first_bytes.append(await reader.readexactly(len(expected_prefix)))
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            connected.set()
            writer.close()

    server = await asyncio.start_server(_record, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory(
        f"postgresql://user@127.0.0.1:{port}/db?sslmode=require",
        provider,
        direct_tls=direct_tls,
    )
    try:
        with pytest.raises(Exception):  # noqa: B017  # Why: any failure means "the listener is not a server"; the wire bytes are the assertion.
            await asyncio.wait_for(factory(), timeout=5.0)
        await asyncio.wait_for(connected.wait(), timeout=5.0)
    finally:
        server.close()
        await server.wait_closed()

    assert first_bytes, "the factory never opened a socket"
    assert first_bytes[0] == expected_prefix, (
        f"expected {expected_bytes} as the first bytes, got {first_bytes[0]!r}"
    )


async def test_make_pg_pool_factory_omits_direct_tls_when_disabled() -> None:
    """Disabled adds no keyword: existing callers and test doubles are untouched."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    assert "direct_tls" not in mock_create.call_args.kwargs


async def test_make_dedicated_conn_factory_forwards_direct_tls() -> None:
    """The dedicated LISTEN / advisory-lock connection rides the same TLS mode."""
    provider = _FakePgProvider(password="tok")
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db?sslmode=require", provider, direct_tls=True
    )

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["direct_tls"] is True


async def test_make_dedicated_conn_factory_omits_direct_tls_when_disabled() -> None:
    provider = _FakePgProvider(password="tok")
    factory = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    assert "direct_tls" not in mock_connect.call_args.kwargs


async def test_make_dedicated_conn_factory_fetches_credential_and_connects() -> None:
    """The factory fetches a credential then calls asyncpg.connect with kwargs."""
    provider = _FakePgProvider(password="conn-tok")
    factory = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider)

    fake_conn = MagicMock()
    with patch("asyncpg.connect", new=AsyncMock(return_value=fake_conn)) as mock_connect:
        conn = await factory()

    assert conn is fake_conn
    assert provider.calls == 1
    call_kwargs = mock_connect.call_args.kwargs
    assert await _pw(call_kwargs["password"]) == "conn-tok"
    assert "conn-tok" not in call_kwargs["dsn"]
    assert "sslmode=require" in call_kwargs["dsn"]


async def test_make_dedicated_conn_factory_with_username_override() -> None:
    """The user kwarg is passed only when the provider returns a username."""
    provider = _FakePgProvider(password="pw", username="dyn-user")
    factory = make_dedicated_conn_factory("postgresql://old:oldpw@host/db", provider)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["user"] == "dyn-user"
    params = _resolve(
        call_kwargs["dsn"],
        user=call_kwargs.get("user"),
        password=await _pw(call_kwargs.get("password")),
    )
    assert params.user == "dyn-user"
    assert params.password == "pw"


# ---- DSN-versus-credential username precedence across both factories ----
#
# The regression these cover: a username *derived* from a token (Entra ID
# ``xms_mirid``) used to be applied as ``user=`` unconditionally, silently
# replacing the PostgreSQL role the DSN declares - a deployment that
# authenticates with a managed-identity token while connecting as a distinct
# group role connected as the identity name instead.


def _derived_username_provider() -> _FakePgProvider:
    """A fallback principal: fills a user-less DSN, yields to a named role."""
    return _FakePgProvider(
        password="tok-derived",
        username="derived-uami",
        static_username=True,
        override_dsn_username=False,
    )


async def _build_and_capture(
    builder: Any, target: str, dsn: str, provider: Any
) -> tuple[dict[str, Any], list[Any]]:
    """Build one factory against *dsn* and return the asyncpg kwargs it passed."""
    factory = builder(dsn, provider)
    with (
        structlog.testing.capture_logs() as captured,
        patch(f"asyncpg.{target}", new=AsyncMock(return_value=MagicMock())) as mock_open,
    ):
        await factory()
    return dict(mock_open.call_args.kwargs), captured


def _resolved_user(call_kwargs: dict[str, Any]) -> str:
    return str(_resolve(call_kwargs["dsn"], user=call_kwargs.get("user"), password="ignored").user)


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_derived_username_fills_a_userless_dsn(builder: Any, target: str) -> None:
    """With no user in either DSN slot, the derived principal is the user."""
    call_kwargs, captured = await _build_and_capture(
        builder, target, "postgresql://host:5432/db", _derived_username_provider()
    )

    assert call_kwargs["user"] == "derived-uami"
    assert _resolved_user(call_kwargs) == "derived-uami"
    assert not any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_derived_username_yields_to_a_userinfo_role(builder: Any, target: str) -> None:
    """A role declared in the DSN userinfo keeps the user= slot, and the yield
    is reported with the principal and role labels only - never the token."""
    call_kwargs, captured = await _build_and_capture(
        builder, target, "postgresql://app_role@host:5432/db", _derived_username_provider()
    )

    assert "user" not in call_kwargs
    assert _resolved_user(call_kwargs) == "app_role"
    entry = next(log for log in captured if log["event"] == "pg-credential-dsn-username-preserved")
    assert entry["role"] == ("pool" if target == "create_pool" else "dedicated_conn")
    assert entry["credential_username"] == "derived-uami"
    assert "tok-derived" not in repr(entry)
    assert "app_role@host" not in repr(entry)


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_derived_username_yields_to_a_query_carried_role(builder: Any, target: str) -> None:
    """The query slot wins too: ``?user=`` is neither shadowed nor stripped."""
    call_kwargs, captured = await _build_and_capture(
        builder,
        target,
        "postgresql://host:5432/db?user=app_role",
        _derived_username_provider(),
    )

    assert "user" not in call_kwargs
    assert _resolved_user(call_kwargs) == "app_role"
    assert any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
@pytest.mark.parametrize(
    "provider_factory",
    [
        pytest.param(_derived_username_provider, id="derived_username"),
        pytest.param(_FakePgProvider, id="no_credential_username"),
    ],
)
async def test_query_role_survives_blank_userinfo(
    builder: Any, target: str, provider_factory: Any
) -> None:
    """Blank userinfo must not shadow the query role, with or without a fallback name."""
    call_kwargs, _captured = await _build_and_capture(
        builder,
        target,
        "postgresql://%20@host:5432/db?user=app_role",
        provider_factory(),
    )

    assert _resolved_user(call_kwargs) == "app_role"


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_factory_tolerates_a_raw_at_sign_in_stale_userinfo_password(
    builder: Any, target: str
) -> None:
    """A stale hand-written password cannot move the userinfo/host boundary."""
    call_kwargs, _captured = await _build_and_capture(
        builder,
        target,
        "postgresql://app_role:p@ss@pg.internal:5432/db",
        _FakePgProvider(password="fresh-token"),
    )

    addrs, params = _parse(
        call_kwargs["dsn"],
        user=call_kwargs.get("user"),
        password=await _pw(call_kwargs["password"]),
    )
    assert [host for host, _port in addrs] == ["pg.internal"]
    assert params.user == "app_role"
    assert params.password == "fresh-token"


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_explicit_username_overrides_a_dsn_role(builder: Any, target: str) -> None:
    """A configured principal replaces the DSN's role in either slot."""
    provider = _FakePgProvider(password="tok", username="explicit-role", static_username=True)
    call_kwargs, captured = await _build_and_capture(
        builder, target, "postgresql://app_role@host:5432/db?user=other_role", provider
    )

    assert call_kwargs["user"] == "explicit-role"
    assert _resolved_user(call_kwargs) == "explicit-role"
    assert not any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize(("builder", "target"), _FACTORY_BUILDERS)
async def test_third_party_credential_without_the_override_flag_still_overrides(
    builder: Any, target: str
) -> None:
    """A structurally compatible credential written before the flag existed
    keeps its behaviour: it overrides the DSN user."""

    @dataclasses.dataclass(frozen=True)
    class _PreFlagStaticCredential:
        password: str
        username: str | None = None
        lease_duration: float | None = None
        static_username: bool = True

    class _Provider:
        async def get_pg_credential(self) -> Any:
            return _PreFlagStaticCredential(password="tok", username="third-party-role")

    call_kwargs, _captured = await _build_and_capture(
        builder, target, "postgresql://app_role@host:5432/db", _Provider()
    )

    assert call_kwargs["user"] == "third-party-role"


async def test_token_refresh_fails_closed_on_drift_when_the_dsn_user_won() -> None:
    """A pool pinned to the DSN's role must still refuse a later token that
    names a different principal: the DSN user winning the user= slot hides
    nothing about which principal the token belongs to."""

    class _DriftingFallbackNameProvider:
        def __init__(self) -> None:
            self.username = "derived-uami"

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(
                password="tok",
                username=self.username,
                static_username=True,
                override_dsn_username=False,
            )

    provider = _DriftingFallbackNameProvider()
    call_kwargs, _captured = await _build_and_capture(
        make_pg_pool_factory,
        "create_pool",
        "postgresql://app_role@host:5432/db",
        provider,
    )
    assert "user" not in call_kwargs

    provider.username = "other-uami"
    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RuntimeError, match=r"derived-uami.*other-uami"),
    ):
        await _pw(call_kwargs["password"])

    entry = next(log for log in captured if log["event"] == "pg-credential-username-changed")
    assert entry["role"] == "pool"
    assert entry["pinned_username"] == "derived-uami"
    assert entry["refreshed_username"] == "other-uami"


# ---- make_dedicated_conn_factory - server_settings / connection_class / setup --


async def test_make_dedicated_conn_factory_forwards_server_settings() -> None:
    """server_settings reaches asyncpg.connect kwargs verbatim."""
    provider = _FakePgProvider(password="tok")
    settings = {"statement_timeout": "30s", "search_path": "app"}

    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, server_settings=settings
    )

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["server_settings"] is settings


async def test_make_dedicated_conn_factory_forwards_connection_class() -> None:
    """connection_class reaches asyncpg.connect kwargs verbatim."""

    class CustomConnection:  # stand-in for an asyncpg.Connection subclass
        pass

    provider = _FakePgProvider(password="tok")
    factory = make_dedicated_conn_factory(
        "postgresql://user@host:5432/db", provider, connection_class=CustomConnection
    )

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["connection_class"] is CustomConnection


async def test_make_dedicated_conn_factory_applies_setup_inside_the_factory() -> None:
    """setup is applied by the factory itself to the fresh connection -
    asyncpg.connect has no setup parameter (0.32.0), so forwarding it
    there raises TypeError on every open. The hook still runs once per
    (re)open, with the connection asyncpg.connect returned."""
    provider = _FakePgProvider(password="tok")

    applied: list[Any] = []

    async def setup(conn: Any) -> None:
        applied.append(conn)
        await conn.execute("SET search_path TO app")

    factory = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider, setup=setup)

    fake_conn = MagicMock()
    fake_conn.execute = AsyncMock()
    with patch("asyncpg.connect", new=AsyncMock(return_value=fake_conn)) as mock_connect:
        conn = await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert "setup" not in call_kwargs
    assert applied == [fake_conn]
    assert conn is fake_conn
    fake_conn.execute.assert_any_call("SET search_path TO app")


async def test_make_dedicated_conn_factory_omits_new_params_when_not_provided() -> None:
    """Without the new params, none reach connect - backward-compat guard.

    Amended by the fork-guard campaign: ``connection_class`` now always
    reaches connect (the factory's dedicated connections - the LISTEN wire
    included - are TaskQ-owned and carry the guard by default); the other
    optional params keep the omit-when-absent contract.
    """
    provider = _FakePgProvider(password="tok")
    factory = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert "server_settings" not in call_kwargs
    assert "setup" not in call_kwargs
    assert "statement_cache_size" not in call_kwargs
    assert "max_cached_statement_lifetime" not in call_kwargs
    assert "max_cacheable_statement_size" not in call_kwargs
    from taskq._forkguard import guarded_connection_class

    assert call_kwargs["connection_class"] is guarded_connection_class(), (
        "a TaskQ-owned dedicated connection (notify/leader, the LISTEN wire) "
        "must carry the fork guard's connection class by default"
    )


async def test_make_dedicated_conn_factory_forwards_statement_cache_kwargs() -> None:
    """Explicit statement-cache kwargs reach asyncpg.connect unchanged."""
    provider = _FakePgProvider(password="tok")
    factory = make_dedicated_conn_factory(
        "postgresql://user@pooler:6432/db",
        provider,
        statement_cache_size=0,
        max_cached_statement_lifetime=0,
        max_cacheable_statement_size=15360,
    )

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["statement_cache_size"] == 0
    assert call_kwargs["max_cached_statement_lifetime"] == 0
    assert call_kwargs["max_cacheable_statement_size"] == 15360


async def test_make_dedicated_conn_factory_declares_setup_as_the_inheritable_init_hook() -> None:
    """A dedicated connection's ``setup`` is its per-connection setup, so
    the factory DECLARES it: a worker building a shadow connection
    family (the per-slot pool, when this factory provides the LOOP-scope
    registration) reads the hook back off the factory and replays it.
    Without a ``setup`` the factory declares nothing - the worker then
    warns rather than guessing."""
    from taskq.connections import connection_init_hook

    provider = _FakePgProvider(password="tok")

    async def setup(conn: Any) -> None:
        await conn.execute("SET search_path TO app")

    with_hook = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider, setup=setup)
    without_hook = make_dedicated_conn_factory("postgresql://user@host:5432/db", provider)

    assert connection_init_hook(with_hook) is setup
    assert connection_init_hook(without_hook) is None


# ---- Per-connection credential refresh ----
#
# The regression these cover: factories resolving the credential
# once and handing asyncpg a fixed `password=` string. asyncpg reuses that string
# for every physical connection it opens later, so with a finite-lifetime token
# (Entra ID, aws iam rds) the pool works at deploy and then, roughly one token
# lifetime later, every new physical connection fails to authenticate while the
# already-open ones keep working. `max_inactive_connection_lifetime` (300s by
# default) recycles idle connections continuously, so the pool degrades to
# unusable. A test that only checks the first connection succeeds passes
# against the bug and is worthless - these drive the callable asyncpg would.


class _RotatingPgProvider:
    """Provider whose credential can be changed between fetches."""

    def __init__(self, password: str = "tok-1", username: str | None = None) -> None:  # noqa: S107  # Why: test fixture password, not a real credential.
        self.password = password
        self.username = username
        self.calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(password=self.password, username=self.username)


async def test_pool_password_is_callable_refetched_per_physical_connection() -> None:
    """asyncpg gets a callable, and each call yields the CURRENT credential.

    Drives the callable the way ``asyncpg.connect_utils._connect_addr`` does
    (call, then await when awaitable) once per simulated physical connection.
    """
    provider = _RotatingPgProvider(password="tok-1")
    factory = make_pg_pool_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    password_arg = mock_create.call_args.kwargs["password"]
    assert callable(password_arg), "password must be a callable, not a resolved string"
    calls_after_construction = provider.calls

    # Physical connection 1 (opened at pool creation).
    assert await _pw(password_arg) == "tok-1"
    # The token rotates while the pool is alive.
    provider.password = "tok-2"
    # Physical connection 2 (pool growth) and 3 (idle-recycle replacement)
    # both pick up the new credential - this is what the old code could not do.
    assert await _pw(password_arg) == "tok-2"
    assert await _pw(password_arg) == "tok-2"

    assert provider.calls == calls_after_construction + 3


async def test_dedicated_conn_password_is_callable_refetched_per_connection() -> None:
    """The LISTEN/advisory-lock connection factory refreshes on re-open too."""
    provider = _RotatingPgProvider(password="conn-1")
    factory = make_dedicated_conn_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    password_arg = mock_connect.call_args.kwargs["password"]
    assert callable(password_arg)
    assert await _pw(password_arg) == "conn-1"
    provider.password = "conn-2"
    assert await _pw(password_arg) == "conn-2"


async def test_dedicated_conn_password_pins_a_username_bearing_pair() -> None:
    """A LISTEN / advisory-lock connection built on a Vault lease re-opens
    with that lease's password: asyncpg re-invokes the callable on a
    re-open, and the pinned username has no other valid password."""
    provider = _RotatingPgProvider(password="lease-pw-1", username="v-lease-1")
    factory = make_dedicated_conn_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect:
        await factory()

    kwargs = mock_connect.call_args.kwargs
    assert kwargs["user"] == "v-lease-1"
    provider.username = "v-lease-2"
    provider.password = "lease-pw-2"
    assert await _pw(kwargs["password"]) == "lease-pw-1"
    assert provider.calls == 1


async def test_password_callable_propagates_provider_failure() -> None:
    """A failing token fetch surfaces as a connection error, never a silent
    hang or an unauthenticated fallback - and the provider's own exception
    type survives for the operator."""

    class _BrokenProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            if self.calls == 1:
                return PgCredential(password="ok")
            raise TimeoutError("IMDS token endpoint unreachable")

    provider = _BrokenProvider()
    factory = make_pg_pool_factory("postgresql://user@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    password_arg = mock_create.call_args.kwargs["password"]
    with pytest.raises(TimeoutError, match="IMDS token endpoint unreachable"):
        await _pw(password_arg)


async def test_password_callable_logs_provider_failure() -> None:
    """The refresh failure is observable, with the role named and no token."""

    class _BrokenProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            if self.calls == 1:
                return PgCredential(password="ok")
            raise TimeoutError("boom")

    factory = make_pg_pool_factory("postgresql://user@host/db", _BrokenProvider())
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()
    password_arg = mock_create.call_args.kwargs["password"]

    with structlog.testing.capture_logs() as logs, pytest.raises(TimeoutError):
        await _pw(password_arg)

    entry = next(log for log in logs if log["event"] == "pg-credential-refresh-failed")
    assert entry["role"] == "pool"
    assert entry["error_type"] == "TimeoutError"
    assert entry["log_level"] == "error"


async def test_password_callable_pins_a_username_bearing_pair() -> None:
    """A credential that carries a username is one issued pair (Vault dynamic
    database credentials). asyncpg resolves `user=` once per pool, so every
    physical connection must authenticate with THAT pair's password - never
    with a re-fetched password belonging to a different username - and the
    provider is not consulted again until the pool is rebuilt."""
    provider = _RotatingPgProvider(password="pw-1", username="vault-user-a")
    factory = make_pg_pool_factory("postgresql://old@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["user"] == "vault-user-a"
    password_arg = call_kwargs["password"]
    assert await _pw(password_arg) == "pw-1"

    # Vault issues a brand-new username/password pair on the next fetch; the
    # live pool is still pinned to vault-user-a and keeps that pair's password.
    provider.username = "vault-user-b"
    provider.password = "pw-2"
    assert await _pw(password_arg) == "pw-1"
    assert await _pw(password_arg) == "pw-1"
    assert provider.calls == 1

    # The pool rebuild (SIGHUP / reload_credentials) is where the pair rotates.
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_rebuild:
        await factory()
    rebuilt = mock_rebuild.call_args.kwargs
    assert rebuilt["user"] == "vault-user-b"
    assert await _pw(rebuilt["password"]) == "pw-2"


async def test_password_callable_allows_username_none_providers() -> None:
    """Providers that never issue a username (AAD, AWS IAM RDS: the DSN user
    is fixed and only the token rotates) refresh without tripping the guard."""
    provider = _RotatingPgProvider(password="tok-1", username=None)
    factory = make_pg_pool_factory("postgresql://static-user@host/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert "user" not in call_kwargs
    provider.password = "tok-2"
    assert await _pw(call_kwargs["password"]) == "tok-2"


# ---- make_redis_client_factory ----------------------------------------------------------------------------------


def test_make_redis_client_factory_without_extra_names_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Building a credential-backed Redis factory without the extra fails
    with the same actionable install hint as the static-URL builder."""
    for module_name in list(sys.modules):
        if module_name == "redis" or module_name.startswith("redis."):
            monkeypatch.setitem(sys.modules, module_name, None)

    with pytest.raises(ImportError, match=r"taskq-py\[redis\]"):
        make_redis_client_factory("rediss://cache.test.invalid:6380", _FakeRedisProvider())


async def test_make_redis_client_factory_raises_when_url_none() -> None:
    """The factory raises RuntimeError when url is None and called."""
    provider = _FakeRedisProvider()
    factory = make_redis_client_factory(None, provider)
    with pytest.raises(RuntimeError, match="Redis URL is not configured"):
        await factory()


async def test_make_redis_client_factory_builds_with_credential_provider() -> None:
    """The factory attaches a credential_provider that delegates to the provider."""
    provider = _FakeRedisProvider(username="my-oid", password="redis-tok")
    factory = make_redis_client_factory("rediss://cache.redis.cache.windows.net:6380", provider)

    fake_redis = MagicMock()
    with patch("redis.asyncio.Redis.from_url", return_value=fake_redis) as mock_from_url:
        client = await factory()

    assert client is fake_redis
    mock_from_url.assert_called_once()
    call_kwargs = mock_from_url.call_args.kwargs
    assert "credential_provider" in call_kwargs
    assert call_kwargs["decode_responses"] is False
    # Building the client validates one credential before the client exists,
    # and that credential is not reused: the connection fetches its own.
    assert provider.calls == 1

    # redis-py's async connection calls get_credentials_async on every
    # (re)connect - not get_credentials - so that's the method that must
    # actually delegate to the provider.
    adapter = call_kwargs["credential_provider"]
    username, password = await adapter.get_credentials_async()
    assert username == "my-oid"
    assert password == "redis-tok"
    assert provider.calls == 2

    # The sync get_credentials is intentionally unsupported (async-only client).
    with pytest.raises(NotImplementedError):
        adapter.get_credentials()


async def test_make_redis_client_factory_warns_on_plaintext_scheme() -> None:
    """redis:// sends the bearer token unencrypted - the factory must warn."""
    provider = _FakeRedisProvider()
    factory = make_redis_client_factory("redis://cache.test.invalid:6379", provider)

    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()),
        structlog.testing.capture_logs() as captured,
    ):
        await factory()

    warnings = [e for e in captured if e.get("log_level") == "warning"]
    assert any("plaintext" in str(e.get("event", "")) for e in warnings)


async def test_make_redis_client_factory_no_warning_on_tls_scheme() -> None:
    """rediss:// encrypts the token - no plaintext warning."""
    provider = _FakeRedisProvider()
    factory = make_redis_client_factory("rediss://cache.test.invalid:6380", provider)

    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()),
        structlog.testing.capture_logs() as captured,
    ):
        await factory()

    warnings = [e for e in captured if e.get("log_level") == "warning"]
    assert not any("plaintext" in str(e.get("event", "")) for e in warnings)


async def test_make_redis_client_factory_preserves_tls_for_rediss_url() -> None:
    """rediss:// selects a TLS-capable connection class on initial open and reload."""
    from redis.asyncio import SSLConnection

    provider = _FakeRedisProvider()
    factory = make_redis_client_factory("rediss://cache.test.invalid:6380/0", provider)

    first = await factory()
    second = await factory()
    try:
        assert issubclass(first.connection_pool.connection_class, SSLConnection)
        assert issubclass(second.connection_pool.connection_class, SSLConnection)
    finally:
        await first.aclose()
        await second.aclose()


async def test_make_redis_client_factory_preserves_explicit_connection_class_across_reloads() -> (
    None
):
    """Repeated factory calls preserve an explicit connection_class.

    The factory runs on the initial open AND on every credential reload, so
    its closed-over kwargs must be read-only: a ``pop`` here made the second
    call lose the caller's class and fall back to the guard's default.
    """
    from redis.asyncio import SSLConnection

    class _CustomSSLConnection(SSLConnection):
        pass

    provider = _FakeRedisProvider()
    factory = make_redis_client_factory(
        "rediss://cache.test.invalid:6380/0", provider, connection_class=_CustomSSLConnection
    )

    first = await factory()
    second = await factory()
    try:
        assert first.connection_pool.connection_class is _CustomSSLConnection
        assert second.connection_pool.connection_class is _CustomSSLConnection
        assert first.connection_pool.connection_kwargs["decode_responses"] is False
        assert second.connection_pool.connection_kwargs["decode_responses"] is False
    finally:
        await first.aclose()
        await second.aclose()


def _userinfo_strip_warnings(captured: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The ``redis-url-userinfo-stripped`` entries in a ``capture_logs()`` result."""
    return [entry for entry in captured if entry.get("event") == "redis-url-userinfo-stripped"]


@pytest.mark.parametrize(
    ("url", "expected_url", "connection_class_name", "endpoint"),
    [
        pytest.param(
            "redis://user:pass@cache.test.invalid:6379/0",
            "redis://cache.test.invalid:6379/0",
            "Connection",
            {"host": "cache.test.invalid", "port": 6379, "db": 0},
            id="tcp",
        ),
        pytest.param(
            "rediss://user:pass@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="tls",
        ),
        pytest.param(
            "rediss://:pass@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="password_only",
        ),
        pytest.param(
            "rediss://user@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="username_only",
        ),
        pytest.param(
            "REDISS://user:pass@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="uppercase_scheme",
        ),
        pytest.param(
            "rediss://user:pass@[::1]:6380/0",
            "rediss://[::1]:6380/0",
            "SSLConnection",
            {"host": "::1", "port": 6380, "db": 0},
            id="ipv6",
        ),
        pytest.param(
            "rediss://user:pass@[fe80::1%25eth0]:6380/0",
            "rediss://[fe80::1%25eth0]:6380/0",
            "SSLConnection",
            {"host": "fe80::1%eth0", "port": 6380, "db": 0},
            id="scoped_ipv6",
        ),
        pytest.param(
            "redis://user:p@ss@cache.test.invalid:6379/0",
            "redis://cache.test.invalid:6379/0",
            "Connection",
            {"host": "cache.test.invalid", "port": 6379, "db": 0},
            id="raw_at_in_password",
        ),
        pytest.param(
            "redis://us@er:pass@cache.test.invalid:6379/0",
            "redis://cache.test.invalid:6379/0",
            "Connection",
            {"host": "cache.test.invalid", "port": 6379, "db": 0},
            id="raw_at_in_username",
        ),
        pytest.param(
            "rediss://%20@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="encoded_whitespace_userinfo",
        ),
        pytest.param(
            "rediss://user:pass\t@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="tab_in_userinfo",
        ),
        pytest.param(
            "rediss://user:pass\r@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="carriage_return_in_userinfo",
        ),
        pytest.param(
            "rediss://user:pass\n@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="newline_in_userinfo",
        ),
        pytest.param(
            "unix://user@/var/run/redis/redis.sock?db=2",
            "unix:///var/run/redis/redis.sock?db=2",
            "UnixDomainSocketConnection",
            {"path": "/var/run/redis/redis.sock", "db": 2},
            id="unix_empty_hostspec",
        ),
        pytest.param(
            "unix://user:p%40ss@/var/run/taskq/redis%20sock?db=3&protocol=2",
            "unix:///var/run/taskq/redis%20sock?db=3&protocol=2",
            "UnixDomainSocketConnection",
            {"path": "/var/run/taskq/redis sock", "db": 3, "protocol": 2},
            id="unix_encoded_userinfo",
        ),
        pytest.param(
            "unix://user@//var/run/redis/redis.sock?db=0",
            "unix:////var/run/redis/redis.sock?db=0",
            "UnixDomainSocketConnection",
            {"path": "//var/run/redis/redis.sock", "db": 0},
            id="unix_absolute_double_slash_path",
        ),
        pytest.param(
            "unix://user:p@ss@/var/run/dir@1/redis;1.sock?db=1",
            "unix:///var/run/dir@1/redis;1.sock?db=1",
            "UnixDomainSocketConnection",
            {"path": "/var/run/dir@1/redis;1.sock", "db": 1},
            id="unix_at_signs_in_path",
        ),
        pytest.param(
            "redis://user:pass@/4",
            "redis:///4",
            "Connection",
            {"host": "localhost", "port": 6379, "db": 4},
            id="tcp_empty_hostspec",
        ),
        pytest.param(
            "rediss://:pass@?db=1",
            "rediss://?db=1",
            "SSLConnection",
            {"host": "localhost", "port": 6379, "db": 1},
            id="tls_empty_hostspec",
        ),
        pytest.param(
            "rediss://user:pass@cache.test.invalid:6380/0?protocol=2#fragment",
            "rediss://cache.test.invalid:6380/0?protocol=2#fragment",
            "SSLConnection",
            {"host": "cache.test.invalid", "port": 6380, "db": 0, "protocol": 2},
            id="query_and_fragment_preserved",
        ),
    ],
)
async def test_make_redis_client_factory_strips_static_url_userinfo(
    url: str,
    expected_url: str,
    connection_class_name: str,
    endpoint: dict[str, Any],
) -> None:
    """Static authority userinfo is removed before redis-py sees the URL, so the
    installed CredentialProvider is the only credential source while the scheme,
    host, port, path, query, fragment and wire protocol survive verbatim.

    ``make_connection()`` is the assertion boundary: redis-py raises DataError
    there, not in ``from_url``, so calling the factory alone proves nothing.
    """
    import redis.asyncio as redis_async
    from redis.asyncio import Connection, SSLConnection, UnixDomainSocketConnection

    provider = _FakeRedisProvider(username="url-user", password="url-token")
    factory = make_redis_client_factory(url, provider)

    with (
        patch("redis.asyncio.Redis.from_url", wraps=redis_async.Redis.from_url) as mock_from_url,
        structlog.testing.capture_logs() as captured,
    ):
        client = await factory()
        try:
            connection = client.connection_pool.make_connection()
            assert mock_from_url.call_args.args[0] == expected_url
            connection_class = type(connection)
            if connection_class_name == "SSLConnection":
                assert issubclass(connection_class, SSLConnection)
            elif connection_class_name == "UnixDomainSocketConnection":
                assert issubclass(connection_class, UnixDomainSocketConnection)
            else:
                assert issubclass(connection_class, Connection)
                assert not issubclass(connection_class, SSLConnection)
                assert not issubclass(connection_class, UnixDomainSocketConnection)
            for attribute, value in endpoint.items():
                assert getattr(connection, attribute) == value
            assert connection.username is None
            assert connection.password is None
            assert connection.credential_provider is not None
            assert await connection.credential_provider.get_credentials_async() == (
                "url-user",
                "url-token",
            )
            events = _userinfo_strip_warnings(captured)
            assert len(events) == 1
            assert events[0]["scheme"] == expected_url.split("://", 1)[0]
        finally:
            await client.aclose()


@pytest.mark.parametrize(
    ("url", "endpoint"),
    [
        pytest.param(
            "rediss://cache.test.invalid:6380/0",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="clean_tls",
        ),
        pytest.param(
            "unix:///var/run/redis/redis.sock?db=0",
            {"path": "/var/run/redis/redis.sock", "db": 0},
            id="clean_unix",
        ),
        pytest.param(
            "rediss://cache.test.invalid:6380/0?client_name=app@prod",
            {"host": "cache.test.invalid", "port": 6380, "db": 0},
            id="at_sign_in_query",
        ),
        pytest.param(
            "unix:///var/run/dir@1/redis.sock?db=0",
            {"path": "/var/run/dir@1/redis.sock", "db": 0},
            id="at_sign_in_unix_path",
        ),
        pytest.param(
            "rediss://user%40host:6380/0",
            {"host": "user@host", "port": 6380, "db": 0},
            id="percent_encoded_at_in_host",
        ),
    ],
)
async def test_make_redis_client_factory_leaves_urls_without_static_userinfo_untouched(
    url: str, endpoint: dict[str, Any]
) -> None:
    """A URL with no authority userinfo (a clean URL, or an ``@`` that is not a
    userinfo delimiter: query, unix path, percent-encoded in the host) reaches
    redis-py verbatim and no strip warning fires."""
    import redis.asyncio as redis_async

    factory = make_redis_client_factory(url, _FakeRedisProvider())

    with (
        patch("redis.asyncio.Redis.from_url", wraps=redis_async.Redis.from_url) as mock_from_url,
        structlog.testing.capture_logs() as captured,
    ):
        client = await factory()
        try:
            connection = client.connection_pool.make_connection()
            assert mock_from_url.call_args.args[0] == url
            for attribute, value in endpoint.items():
                assert getattr(connection, attribute) == value
            assert connection.username is None
            assert connection.password is None
            assert _userinfo_strip_warnings(captured) == []
        finally:
            await client.aclose()


@pytest.mark.parametrize(
    ("url", "expected_url"),
    [
        pytest.param(
            "rediss://@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            id="empty_userinfo",
        ),
        pytest.param(
            "rediss://:@cache.test.invalid:6380/0",
            "rediss://cache.test.invalid:6380/0",
            id="empty_delimiters",
        ),
        pytest.param(
            "unix://@/var/run/redis/redis.sock?db=0",
            "unix:///var/run/redis/redis.sock?db=0",
            id="unix_empty_userinfo",
        ),
    ],
)
async def test_make_redis_client_factory_strips_empty_userinfo_delimiters_silently(
    url: str, expected_url: str
) -> None:
    """An empty ``@`` delimiter carries no credential material, so the URL is
    cleaned without a false-positive removal warning."""
    import redis.asyncio as redis_async

    factory = make_redis_client_factory(url, _FakeRedisProvider())

    with (
        patch("redis.asyncio.Redis.from_url", wraps=redis_async.Redis.from_url) as mock_from_url,
        structlog.testing.capture_logs() as captured,
    ):
        client = await factory()
        try:
            connection = client.connection_pool.make_connection()
            assert mock_from_url.call_args.args[0] == expected_url
            assert connection.username is None
            assert connection.password is None
            assert _userinfo_strip_warnings(captured) == []
        finally:
            await client.aclose()


async def test_make_redis_client_factory_warns_once_about_stripped_static_userinfo() -> None:
    """The first client build warns once (the worker and client re-invoke the
    same factory on credential reload) with only the scheme and a static remedy,
    never the URL or the removed material."""
    username = "sentinel-user-value"
    password = "sentinel-pass-value"
    host = "stripped-host.invalid"
    factory = make_redis_client_factory(
        f"rediss://{username}:{password}@{host}:6380/7", _FakeRedisProvider()
    )

    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()),
        structlog.testing.capture_logs() as captured,
    ):
        await factory()
        await factory()

    events = _userinfo_strip_warnings(captured)
    assert len(events) == 1
    assert set(events[0]) == {"event", "log_level", "scheme", "note"}
    assert events[0]["log_level"] == "warning"
    assert events[0]["scheme"] == "rediss"
    assert "TASKQ_REDIS_URL" in events[0]["note"]
    rendered = repr(captured)
    for secret in (username, password, host, "://"):
        assert secret not in rendered


async def test_make_redis_client_factory_stripped_userinfo_still_warns_over_plaintext() -> None:
    """Stripping does not hide the separate plaintext-transport warning: a
    ``redis://`` URL emits both events on the first build."""
    factory = make_redis_client_factory(
        "redis://user:pass@cache.test.invalid:6379/0", _FakeRedisProvider()
    )

    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()),
        structlog.testing.capture_logs() as captured,
    ):
        await factory()

    warnings = [entry["event"] for entry in captured if entry.get("log_level") == "warning"]
    assert "redis-url-userinfo-stripped" in warnings
    assert "redis-credential-over-plaintext" in warnings


async def test_stripped_userinfo_warning_is_secret_free_through_the_real_log_chain(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The strip warning goes through the real processor chain, so what a vendor
    handler and TaskQ's own stderr read carries neither the removed credentials
    nor the endpoint."""
    from taskq.obs import setup_logging

    username = "chain-sentinel-user"
    password = "chain-sentinel-pass"
    host = "chain-sentinel-host.invalid"
    setup_logging(level="INFO", log_format="json")
    foreign = _ForeignHandler()
    logging_module.root.handlers.insert(0, foreign)
    try:
        factory = make_redis_client_factory(
            f"rediss://{username}:{password}@{host}:6380/0", _FakeRedisProvider()
        )
        with patch("redis.asyncio.Redis.from_url", return_value=MagicMock()):
            await factory()
    finally:
        logging_module.root.removeHandler(foreign)

    rendered = "\n".join(foreign.seen)
    assert "redis-url-userinfo-stripped" in rendered
    own_output = capsys.readouterr().err
    for secret in (username, password, host, "://"):
        assert secret not in rendered
        assert secret not in own_output


@pytest.mark.parametrize(
    ("url", "client_kwargs"),
    [
        pytest.param(
            "rediss://cache.test.invalid:6380/0?password=query-secret",
            {},
            id="query_password",
        ),
        pytest.param(
            "rediss://cache.test.invalid:6380/0?username=query-user",
            {},
            id="query_username",
        ),
        pytest.param(
            "rediss://cache.test.invalid:6380/0",
            {"password": "kwarg-secret"},
            id="kwarg_password",
        ),
        pytest.param(
            "rediss://cache.test.invalid:6380/0",
            {"username": "kwarg-user"},
            id="kwarg_username",
        ),
    ],
)
async def test_make_redis_client_factory_leaves_query_and_kwarg_credentials_fail_closed(
    url: str, client_kwargs: dict[str, Any]
) -> None:
    """Query-string and explicit-kwarg credentials are a different input channel:
    they are passed through untouched and keep redis-py's own DataError, so the
    strip never masks a caller's mistake."""
    import redis.asyncio as redis_async
    from redis.exceptions import DataError

    factory = make_redis_client_factory(url, _FakeRedisProvider(), **client_kwargs)

    with (
        patch("redis.asyncio.Redis.from_url", wraps=redis_async.Redis.from_url) as mock_from_url,
        structlog.testing.capture_logs() as captured,
    ):
        client = await factory()
        try:
            with pytest.raises(DataError):
                client.connection_pool.make_connection()
            assert mock_from_url.call_args.args[0] == url
            assert _userinfo_strip_warnings(captured) == []
        finally:
            await client.aclose()


@pytest.mark.parametrize(
    "url",
    [
        pytest.param("http://user:pass@cache.test.invalid:6379/0", id="non_redis_scheme"),
        pytest.param("//user:pass@cache.test.invalid:6379/0", id="scheme_less"),
    ],
)
async def test_make_redis_client_factory_preserves_redis_py_scheme_rejection(url: str) -> None:
    """A URL outside the Redis scheme set is returned untouched, so redis-py's
    own ValueError remains the fail-closed answer and no strip warning fires."""
    import redis.asyncio as redis_async

    factory = make_redis_client_factory(url, _FakeRedisProvider())

    with (
        patch("redis.asyncio.Redis.from_url", wraps=redis_async.Redis.from_url) as mock_from_url,
        structlog.testing.capture_logs() as captured,
        pytest.raises(ValueError, match="schemes"),
    ):
        await factory()

    assert mock_from_url.call_args.args[0] == url
    assert _userinfo_strip_warnings(captured) == []


async def test_build_worker_connections_strips_static_userinfo_from_the_settings_url() -> None:
    """The worker entry point reaches the strip through the settings layer: a
    TASKQ_REDIS_URL that still carries static credentials builds a client whose
    only credential source is the provider, warning once across reloads."""
    from taskq.auth import build_worker_connections
    from taskq.settings import WorkerSettings

    username = "worker-static-user"
    password = "worker-static-pass"
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
            "TASKQ_REDIS_URL": f"rediss://{username}:{password}@cache.test.invalid:6380/0",
        }
    )

    connections = build_worker_connections(settings, redis_provider=_FakeRedisProvider())
    assert connections.redis_client_factory is not None
    with structlog.testing.capture_logs() as captured:
        first = await connections.redis_client_factory()
        second = None
        try:
            second = await connections.redis_client_factory()
            connection = first.connection_pool.make_connection()
            assert connection.username is None
            assert connection.password is None
            assert connection.host == "cache.test.invalid"
            assert first.connection_pool.connection_kwargs["port"] == 6380
            assert connection.credential_provider is not None
        finally:
            await first.aclose()
            if second is not None:
                await second.aclose()

    events = _userinfo_strip_warnings(captured)
    assert len(events) == 1
    assert events[0]["scheme"] == "rediss"
    rendered = repr(captured)
    assert username not in rendered
    assert password not in rendered


async def test_taskq_redis_provider_strips_static_userinfo_from_the_settings_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The client entry point reaches the strip through the same factory: TaskQ's
    redis_provider sugar builds a client whose only credential source is the
    provider, even when the settings URL still carries static credentials."""
    from taskq.client._taskq import TaskQ
    from taskq.settings import TaskQSettings
    from tests.test_taskq_programmatic_settings import _record_create_pool

    _record_create_pool(monkeypatch)
    username = "client-static-user"
    password = "client-static-pass"
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
            "TASKQ_REDIS_URL": f"rediss://{username}:{password}@cache.test.invalid:6380/0",
        }
    )

    with structlog.testing.capture_logs() as captured:
        async with TaskQ(settings=settings, redis_provider=_FakeRedisProvider()) as taskq:
            client = taskq.redis_client
            assert client is not None
            connection = client.connection_pool.make_connection()
            assert connection.username is None
            assert connection.password is None
            assert connection.host == "cache.test.invalid"
            assert client.connection_pool.connection_kwargs["port"] == 6380
            assert connection.credential_provider is not None

    events = _userinfo_strip_warnings(captured)
    assert len(events) == 1
    assert events[0]["scheme"] == "rediss"
    rendered = repr(captured)
    assert username not in rendered
    assert password not in rendered


class _HttpResponseShapedError(Exception):
    """Mimics azure.core's ``HttpResponseError``: ``str(exc)`` appends the
    HTTP response body, which is where a managed-identity token lives.

    This is the shape the refresh failure actually sees on the Entra ID
    path, and the shape issue #317 leaked through ``error=str(exc)``.
    """

    def __init__(self, body: str) -> None:
        super().__init__("ManagedIdentityCredential authentication failed")
        self._body = body

    def __str__(self) -> str:
        return f"{self.args[0]}\nContent: {self._body}"


class _ForeignHandler(logging_module.Handler):
    """First root handler in line: snapshots the rendered record exactly as
    a vendor handler (Azure Monitor's ``LoggingHandler``) would see it."""

    def __init__(self) -> None:
        super().__init__()
        self.seen: list[str] = []

    def emit(self, record: logging_module.LogRecord) -> None:
        self.seen.append(record.getMessage())


async def test_password_callable_failure_never_ships_a_response_body_token(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The #317 leak, end to end: a provider failure whose ``str(exc)``
    carries a raw access token goes through the real refresh-failure log
    call and the REAL processor chain (``structlog.testing.capture_logs``
    bypasses processors, so it cannot be the assertion channel here), and
    the token must reach neither the record a vendor handler reads nor
    TaskQ's own stderr output."""
    from taskq.obs import setup_logging

    token = (
        "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9"
        ".eyJhdWQiOiJkYi1jbGllbnQiLCJpc3MiOiJodHRwczovL3N0cy5uZXQifQ"
        ".KmZ0Y2hfNFJlNGxseV9zZWNyZXRfc2lnbmF0dXJlX2J5dGVz"
    )
    # DSN control: the URI mask predates this fix and must keep working.
    dsn = "postgresql://taskq:hunter2@db.internal:5432/taskq"

    class _BrokenProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            if self.calls == 1:
                return PgCredential(password="ok")
            raise _HttpResponseShapedError(f'{{"access_token": "{token}"}}')

    setup_logging(level="INFO", log_format="json")
    foreign = _ForeignHandler()
    logging_module.root.handlers.insert(0, foreign)
    try:
        factory = make_pg_pool_factory(dsn, _BrokenProvider())
        with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
            await factory()
        password_arg = mock_create.call_args.kwargs["password"]

        with pytest.raises(_HttpResponseShapedError):
            await _pw(password_arg)
    finally:
        logging_module.root.removeHandler(foreign)

    rendered = "\n".join(foreign.seen)
    assert token not in rendered, f"access token reached a vendor handler:\n{rendered}"
    assert "pg-credential-refresh-failed" in rendered
    # The diagnostic survives: the provider failure itself is still readable.
    assert "ManagedIdentityCredential" in rendered
    # DSN control: the pool's DSN must not appear in the record in any form,
    # raw or (the unit tests pin this) masked.
    assert "hunter2" not in rendered
    assert "postgresql://" not in rendered

    own_output = capsys.readouterr().err
    assert token not in own_output
    assert "hunter2" not in own_output


async def test_password_callable_failure_never_ships_an_opaque_body_token(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The same #317 route with an OPAQUE (non-JWT) access token in the body:
    the JWT-shape mask cannot see it, so the name-based OAuth token mask has
    to. Same channel discipline as the JWT variant above: the real
    processor chain and root handlers, the token must reach neither a
    vendor handler nor TaskQ's own stderr."""
    from taskq.obs import setup_logging

    token = "smQ7_wJ8mP2xLk9ZhR4tNvBc3dF6gH1jY0pQ5sV2eT8o"
    assert "." not in token  # Why: opaque means the JWT-shape pass is blind to it.
    dsn = "postgresql://taskq:hunter2@db.internal:5432/taskq"

    class _BrokenOpaqueProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            if self.calls == 1:
                return PgCredential(password="ok")
            raise _HttpResponseShapedError(
                f'{{"error": "invalid_client", "access_token": "{token}", "token_type": "mac"}}'
            )

    setup_logging(level="INFO", log_format="json")
    foreign = _ForeignHandler()
    logging_module.root.handlers.insert(0, foreign)
    try:
        factory = make_pg_pool_factory(dsn, _BrokenOpaqueProvider())
        with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
            await factory()
        password_arg = mock_create.call_args.kwargs["password"]

        with pytest.raises(_HttpResponseShapedError):
            await _pw(password_arg)
    finally:
        logging_module.root.removeHandler(foreign)

    rendered = "\n".join(foreign.seen)
    assert token not in rendered, f"opaque token reached a vendor handler:\n{rendered}"
    assert "pg-credential-refresh-failed" in rendered
    assert "ManagedIdentityCredential" in rendered
    assert "hunter2" not in rendered

    own_output = capsys.readouterr().err
    assert token not in own_output
    assert "hunter2" not in own_output


# ---- static_username, RedisCredential.lease_duration, reset=, acquisition timeout ----


def test_pg_credential_rejects_static_username_without_username() -> None:
    """static_username=True is meaningless without a username and fails fast."""
    with pytest.raises(ValueError, match="static_username"):
        PgCredential(password="tok", username=None, static_username=True)


def test_pg_credential_rejects_a_fallback_username_on_a_dynamic_lease_pair() -> None:
    """A dynamic lease pair issues a username and password that only
    authenticate together, so it can never be told to yield its username to
    the DSN: that would connect as a role the issued password cannot
    authenticate."""
    with pytest.raises(
        ValueError, match="override_dsn_username=False requires static_username=True"
    ):
        PgCredential(
            password="pw",
            username="v-lease",
            static_username=False,
            override_dsn_username=False,
        )


def test_pg_credential_lets_a_static_principal_yield_to_the_dsn_user() -> None:
    """A stable principal paired with a rotating token may be a fallback name
    that only fills a user-less DSN."""
    cred = PgCredential(
        password="tok",
        username="my-uami",
        static_username=True,
        override_dsn_username=False,
    )
    assert cred.override_dsn_username is False
    assert cred.static_username is True


def test_pg_credential_overrides_the_dsn_user_by_default() -> None:
    """Both a dynamic pair and a static principal override the DSN by default,
    so adding the flag changed no existing provider's behaviour."""
    assert PgCredential(password="tok").override_dsn_username is True
    assert PgCredential(password="tok", username="u").override_dsn_username is True
    assert (
        PgCredential(password="tok", username="u", static_username=True).override_dsn_username
        is True
    )


@pytest.mark.parametrize(
    "bad_duration",
    [0, -1, -0.5, True, False, float("nan"), float("inf"), float("-inf")],
)
def test_credential_carriers_reject_invalid_lease_duration(bad_duration: Any) -> None:
    """Both PgCredential and RedisCredential reject non-positive, boolean, and non-finite leases."""
    with pytest.raises(ValueError, match="lease_duration"):
        PgCredential(password="pw", username="u", lease_duration=bad_duration)
    with pytest.raises(ValueError, match="lease_duration"):
        RedisCredential(username="u", password="pw", lease_duration=bad_duration)


def test_redis_credential_accepts_optional_positive_lease_duration() -> None:
    """RedisCredential defaults lease_duration to None and preserves positive values."""
    assert RedisCredential(username="u", password="p").lease_duration is None
    with_lease = RedisCredential(username="u", password="p", lease_duration=1800)
    assert with_lease.lease_duration == 1800


async def test_static_username_sets_user_refreshes_per_connection_without_pin_warning() -> None:
    """A static_username=True credential (Entra UAMI) sets user= on asyncpg,
    re-fetches tokens per physical connection, and does not trigger pinned-pair
    reload warnings or mark ReloadSchedule.pins_pair."""

    class _StaticUserRotatingProvider:
        def __init__(self) -> None:
            self.token = "uami-tok-1"
            self.calls = 0

        async def get_pg_credential(self) -> PgCredential:
            self.calls += 1
            return PgCredential(
                password=self.token,
                username="my-app-uami",
                static_username=True,
            )

    provider = _StaticUserRotatingProvider()
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory(
        "postgresql://ignored@host:5432/db",
        provider,
        reload_schedule=schedule,
    )

    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create,
    ):
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["user"] == "my-app-uami"
    assert schedule.pins_pair is False
    assert schedule.interval is None
    warnings, derived = _lease_events(captured)
    assert warnings == []
    assert derived == []

    password_arg = call_kwargs["password"]
    assert await _pw(password_arg) == "uami-tok-1"
    provider.token = "uami-tok-2"
    assert await _pw(password_arg) == "uami-tok-2"
    assert provider.calls == 3


async def test_static_username_dedicated_conn_refreshes_per_connection() -> None:
    """Dedicated connections with static_username=True pass user= and refresh tokens."""

    class _StaticUserRotatingProvider:
        def __init__(self) -> None:
            self.token = "conn-uami-1"

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(
                password=self.token,
                username="my-app-uami",
                static_username=True,
            )

    provider = _StaticUserRotatingProvider()
    schedule = ReloadSchedule()
    factory = make_dedicated_conn_factory(
        "postgresql://ignored@host:5432/db",
        provider,
        reload_schedule=schedule,
    )

    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.connect", new=AsyncMock(return_value=MagicMock())) as mock_connect,
    ):
        await factory()

    call_kwargs = mock_connect.call_args.kwargs
    assert call_kwargs["user"] == "my-app-uami"
    warnings, derived = _lease_events(captured)
    assert warnings == []
    assert derived == []
    assert schedule.pins_pair is False

    provider.token = "conn-uami-2"
    assert await _pw(call_kwargs["password"]) == "conn-uami-2"


async def test_static_username_fails_closed_when_refreshed_username_changes() -> None:
    """If a static_username=True provider later returns a different principal name,
    the password callable fails closed rather than sending principal B's token
    under principal A's user=, and never logs the token."""

    class _DriftingPrincipalProvider:
        def __init__(self) -> None:
            self.username = "principal-a"
            self.token = "secret-token-principal-a"

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(
                password=self.token,
                username=self.username,
                static_username=True,
            )

    provider = _DriftingPrincipalProvider()
    factory = make_pg_pool_factory("postgresql://ignored@host:5432/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    password_arg = mock_create.call_args.kwargs["password"]
    assert await _pw(password_arg) == "secret-token-principal-a"

    provider.username = "principal-b"
    provider.token = "secret-token-principal-b-DO-NOT-LOG"
    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RuntimeError, match=r"principal-a.*principal-b"),
    ):
        await _pw(password_arg)

    entry = next(log for log in captured if log["event"] == "pg-credential-username-changed")
    assert entry["role"] == "pool"
    assert entry["pinned_username"] == "principal-a"
    assert entry["refreshed_username"] == "principal-b"
    assert "secret-token-principal-b-DO-NOT-LOG" not in repr(entry)


@pytest.mark.parametrize(
    ("pinned_username", "refreshed_username"),
    [("principal-a", None), (None, "principal-b")],
    ids=["principal_disappears", "principal_appears"],
)
async def test_token_refresh_fails_closed_when_principal_shape_changes(
    pinned_username: str | None,
    refreshed_username: str | None,
) -> None:
    """A pool's principal is fixed at construction in both directions.

    Losing a derived UAMI claim on a later token, or gaining a username on a
    previously DSN-backed token, must not authenticate the refreshed token
    under the principal the pool happened to pin.
    """

    class _ChangingPrincipalProvider:
        def __init__(self) -> None:
            self.username = pinned_username

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(
                password="refreshed-token",
                username=self.username,
                static_username=self.username is not None,
            )

    provider = _ChangingPrincipalProvider()
    factory = make_pg_pool_factory("postgresql://dsn-user@host/db", provider)
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    password_arg = mock_create.call_args.kwargs["password"]
    provider.username = refreshed_username
    with (
        structlog.testing.capture_logs() as captured,
        pytest.raises(RuntimeError, match="changed username"),
    ):
        await _pw(password_arg)

    entry = next(log for log in captured if log["event"] == "pg-credential-username-changed")
    assert entry["pinned_username"] == pinned_username
    assert entry["refreshed_username"] == refreshed_username
    assert "refreshed-token" not in repr(entry)


async def test_third_party_credential_without_static_username_attr_still_pins_pair() -> None:
    """A structurally compatible credential lacking static_username keeps pair-pinning."""

    @dataclasses.dataclass(frozen=True)
    class _LegacyShapeCredential:
        password: str
        username: str | None = None
        lease_duration: float | None = None

    class _LegacyProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_pg_credential(self) -> Any:
            self.calls += 1
            return _LegacyShapeCredential(
                password=f"pw-{self.calls}",
                username=f"user-{self.calls}",
                lease_duration=600,
            )

    provider = _LegacyProvider()
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory(
        "postgresql://ignored@host:5432/db",
        provider,
        reload_schedule=schedule,
    )

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["user"] == "user-1"
    assert await _pw(call_kwargs["password"]) == "pw-1"
    assert provider.calls == 1
    assert schedule.pins_pair is True
    assert schedule.interval == 300.0


async def test_make_pg_pool_factory_forwards_reset_verbatim_and_survives_reloads() -> None:
    """reset= reaches asyncpg.create_pool verbatim on initial build and every reload."""
    provider = _FakePgProvider(password="tok")

    async def reset(conn: Any) -> None:
        await conn.execute(f"{conn.get_reset_query()}\nSET search_path TO app, public")

    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider, reset=reset)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()
        await factory()

    assert mock_create.await_count == 2
    for call in mock_create.call_args_list:
        assert call.kwargs["reset"] is reset


async def test_make_pg_pool_factory_omits_reset_when_not_provided() -> None:
    """Without reset=, no reset kwarg reaches create_pool so asyncpg uses default reset."""
    provider = _FakePgProvider(password="tok")
    factory = make_pg_pool_factory("postgresql://user@host:5432/db", provider)

    with patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create:
        await factory()

    assert "reset" not in mock_create.call_args.kwargs


async def test_make_redis_client_factory_enforces_acquisition_timeout() -> None:
    """A stalled custom RedisCredentialProvider times out cleanly instead of hanging reconnects."""
    never_set = asyncio.Event()

    class _HangingRedisProvider:
        async def get_redis_credential(self) -> RedisCredential:
            await never_set.wait()
            return RedisCredential(username="u", password="p")

    factory = make_redis_client_factory(
        "rediss://cache.test.invalid:6380/0",
        _HangingRedisProvider(),
        acquisition_timeout=0.05,
    )
    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()) as mock_from_url,
        structlog.testing.capture_logs() as captured,
        pytest.raises(TimeoutError),
    ):
        await factory()

    entry = next(log for log in captured if log["event"] == "redis-credential-fetch-timed-out")
    assert entry["timeout_s"] == 0.05
    mock_from_url.assert_not_called()


async def test_make_redis_client_factory_provider_timeout_not_mislabeled_as_acquisition_deadline() -> (
    None
):
    """A TimeoutError the provider itself raises before TaskQ's acquisition
    deadline expires is logged as redis-credential-fetch-failed
    (error_type='TimeoutError'), not as TaskQ's own acquisition deadline."""

    class _ProviderTimeoutRedisProvider:
        async def get_redis_credential(self) -> RedisCredential:
            raise TimeoutError("cache endpoint connect timed out token=secret-DO-NOT-LOG")

    factory = make_redis_client_factory(
        "rediss://cache.test.invalid:6380/0",
        _ProviderTimeoutRedisProvider(),
        acquisition_timeout=30.0,
    )
    with (
        patch("redis.asyncio.Redis.from_url", return_value=MagicMock()) as mock_from_url,
        structlog.testing.capture_logs() as captured,
        pytest.raises(TimeoutError, match="cache endpoint connect timed out"),
    ):
        await factory()

    assert not any(log.get("event") == "redis-credential-fetch-timed-out" for log in captured)
    entry = next(log for log in captured if log.get("event") == "redis-credential-fetch-failed")
    assert entry["error_type"] == "TimeoutError"
    assert "secret-DO-NOT-LOG" not in repr(captured)
    mock_from_url.assert_not_called()


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1, -0.1, True, False, float("nan"), float("inf"), float("-inf")],
)
def test_make_redis_client_factory_rejects_invalid_acquisition_timeout(bad_timeout: Any) -> None:
    """Invalid acquisition_timeout values fail fast at factory construction."""
    assert DEFAULT_CREDENTIAL_ACQUISITION_TIMEOUT_SECS == 30.0
    with pytest.raises(ValueError, match="acquisition timeout"):
        make_redis_client_factory(
            "rediss://cache.test.invalid:6380/0",
            _FakeRedisProvider(),
            acquisition_timeout=bad_timeout,
        )


@pytest.mark.parametrize(
    ("url", "expect_keepalive"),
    [
        ("redis://cache.test.invalid:6379/0", True),
        ("rediss://cache.test.invalid:6380/0", True),
        ("unix:///var/run/redis/redis.sock", False),
    ],
    ids=["redis", "rediss", "unix"],
)
async def test_make_redis_client_factory_applies_shared_resilience_defaults(
    url: str,
    expect_keepalive: bool,
) -> None:
    """Credential-provider Redis factories inherit TaskQ's shared resilience defaults
    with a fresh Retry and retry_on_error list on every reload call."""
    from redis.asyncio import Connection, SSLConnection, UnixDomainSocketConnection
    from redis.asyncio.retry import Retry
    from redis.backoff import ExponentialBackoff
    from redis.exceptions import ConnectionError as RedisConnectionError
    from redis.exceptions import TimeoutError as RedisTimeoutError

    from taskq._redis_client import (
        HEALTH_CHECK_INTERVAL_SECS,
        RETRY_BACKOFF_BASE_SECS,
        RETRY_BACKOFF_CAP_SECS,
        RETRY_RETRIES,
        SOCKET_CONNECT_TIMEOUT_SECS,
        SOCKET_TIMEOUT_SECS,
    )

    provider = _FakeRedisProvider()
    factory = make_redis_client_factory(url, provider)

    first = await factory()
    second = await factory()
    try:
        first_kwargs = first.connection_pool.connection_kwargs
        second_kwargs = second.connection_pool.connection_kwargs

        for kwargs in (first_kwargs, second_kwargs):
            assert kwargs["decode_responses"] is False
            assert kwargs["health_check_interval"] == HEALTH_CHECK_INTERVAL_SECS == 30.0
            assert kwargs["socket_timeout"] == SOCKET_TIMEOUT_SECS == 5.0
            assert kwargs["socket_connect_timeout"] == SOCKET_CONNECT_TIMEOUT_SECS == 5.0
            if expect_keepalive:
                assert kwargs["socket_keepalive"] is True
            else:
                assert "socket_keepalive" not in kwargs

            retry = kwargs["retry"]
            assert isinstance(retry, Retry)
            assert retry == Retry(
                ExponentialBackoff(
                    cap=RETRY_BACKOFF_CAP_SECS,
                    base=RETRY_BACKOFF_BASE_SECS,
                ),
                retries=RETRY_RETRIES,
            )
            assert set(kwargs["retry_on_error"]) == {RedisConnectionError, RedisTimeoutError}

        assert first_kwargs["retry"] is not second_kwargs["retry"]
        assert first_kwargs["retry_on_error"] is not second_kwargs["retry_on_error"]

        conn_cls = first.connection_pool.connection_class
        if url.startswith("rediss://"):
            assert issubclass(conn_cls, SSLConnection)
        elif url.startswith("unix://"):
            assert issubclass(conn_cls, UnixDomainSocketConnection)
        else:
            assert issubclass(conn_cls, Connection)
            assert not issubclass(conn_cls, SSLConnection)
            assert not issubclass(conn_cls, UnixDomainSocketConnection)
    finally:
        await first.aclose()
        await second.aclose()


async def test_make_redis_client_factory_caller_overrides_without_mutating_kwargs() -> None:
    """Caller kwargs override resilience defaults cleanly across reloads without mutation."""
    from redis.asyncio import SSLConnection
    from redis.asyncio.retry import Retry
    from redis.backoff import NoBackoff
    from redis.exceptions import TimeoutError as RedisTimeoutError

    custom_retry = Retry(NoBackoff(), retries=3)
    custom_errors = [RedisTimeoutError]
    caller_kwargs: dict[str, Any] = {
        "decode_responses": True,
        "health_check_interval": 15.0,
        "socket_timeout": 12.0,
        "socket_connect_timeout": 8.0,
        "socket_keepalive": False,
        "retry": custom_retry,
        "retry_on_error": custom_errors,
    }
    snapshot = dict(caller_kwargs)

    provider = _FakeRedisProvider()
    factory = make_redis_client_factory(
        "rediss://cache.test.invalid:6380/0",
        provider,
        **caller_kwargs,
    )

    first = await factory()
    second = await factory()
    try:
        assert caller_kwargs == snapshot
        for client in (first, second):
            assert issubclass(client.connection_pool.connection_class, SSLConnection)
            kwargs = client.connection_pool.connection_kwargs
            assert kwargs["decode_responses"] is True
            assert kwargs["health_check_interval"] == 15.0
            assert kwargs["socket_timeout"] == 12.0
            assert kwargs["socket_connect_timeout"] == 8.0
            assert kwargs["socket_keepalive"] is False
            assert kwargs["retry"] is custom_retry
            assert kwargs["retry_on_error"] is custom_errors
    finally:
        await first.aclose()
        await second.aclose()


@pytest.mark.parametrize(
    ("url", "protocol", "expected_protocol", "expect_in_kwargs"),
    [
        ("rediss://cache.test.invalid:6380/0", None, None, False),
        ("rediss://cache.test.invalid:6380/0?protocol=2", None, 2, False),
        ("rediss://cache.test.invalid:6380/0", 2, 2, True),
        ("rediss://cache.test.invalid:6380/0", 3, 3, True),
    ],
    ids=["default_none", "url_query_preserved", "explicit_resp2", "explicit_resp3"],
)
async def test_make_redis_client_factory_protocol_handling(
    url: str,
    protocol: RedisProtocol | None,
    expected_protocol: int | None,
    expect_in_kwargs: bool,
) -> None:
    """make_redis_client_factory supports protocol=2|3|None and preserves URL query when None."""
    factory = make_redis_client_factory(url, _FakeRedisProvider(), protocol=protocol)
    client = await factory()
    try:
        kwargs = client.connection_pool.connection_kwargs
        if expected_protocol is None:
            assert "protocol" not in kwargs
        else:
            if expect_in_kwargs:
                assert kwargs["protocol"] == expected_protocol
            conn = client.connection_pool.make_connection()
            assert conn.protocol == expected_protocol
    finally:
        await client.aclose()


@pytest.mark.parametrize("url", ["rediss://cache.test.invalid:6380/0", None], ids=["url", "none"])
@pytest.mark.parametrize("invalid", [True, False, 0, 1, 4, -1, 2.0, "2"])
def test_make_redis_client_factory_rejects_invalid_protocol_eagerly(
    url: str | None,
    invalid: object,
) -> None:
    """Invalid protocol values raise ValueError eagerly at factory creation even when url=None."""
    with pytest.raises(ValueError, match="redis protocol"):
        make_redis_client_factory(
            url,
            _FakeRedisProvider(),
            protocol=invalid,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize("redis_protocol", [None, 2, 3], ids=["unset", "resp2", "resp3"])
async def test_build_worker_connections_forwards_redis_protocol(
    redis_protocol: int | None,
) -> None:
    """build_worker_connections forwards settings.redis_protocol to make_redis_client_factory."""
    from taskq.auth import build_worker_connections
    from taskq.settings import WorkerSettings

    env: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
        "TASKQ_REDIS_URL": "rediss://cache.test.invalid:6380/0",
    }
    if redis_protocol is not None:
        env["TASKQ_REDIS_PROTOCOL"] = str(redis_protocol)
    settings = WorkerSettings.load_from_dict(env)

    connections = build_worker_connections(settings, redis_provider=_FakeRedisProvider())
    assert connections.redis_client_factory is not None
    client = await connections.redis_client_factory()
    try:
        kwargs = client.connection_pool.connection_kwargs
        if redis_protocol is None:
            assert "protocol" not in kwargs
        else:
            assert kwargs["protocol"] == redis_protocol
            assert client.connection_pool.make_connection().protocol == redis_protocol
    finally:
        await client.aclose()


@pytest.mark.integration
@pytest.mark.redis
async def test_make_redis_client_factory_live_acl_auth_and_pubsub_resp2(
    private_redis_url: str,
) -> None:
    """Real Redis/Dragonfly integration: temporary ACL user authenticates via
    make_redis_client_factory with RESP2, passes PING, and completes pubsub."""
    import redis.asyncio as redis_async

    from taskq._ids import new_base62

    username = f"taskq_acl_{new_base62(8).lower()}"
    password = f"pw_{new_base62(16)}"

    admin = redis_async.from_url(private_redis_url, decode_responses=False)
    client: Any = None
    try:
        await admin.execute_command(
            "ACL",
            "SETUSER",
            username,
            "on",
            f">{password}",
            "~*",
            "&*",
            "+@all",
        )
        provider = _FakeRedisProvider(username=username, password=password)
        factory = make_redis_client_factory(private_redis_url, provider, protocol=2)
        client = await factory()

        assert await client.ping() is True
        assert provider.calls >= 1

        conn = await client.connection_pool.get_connection()
        try:
            assert conn.protocol == 2
        finally:
            await client.connection_pool.release(conn)

        channel = f"taskq:test:auth:resp2:{new_base62(8)}"
        pubsub = client.pubsub()
        try:
            await pubsub.subscribe(channel)
            # Wait for Redis to confirm the subscription before publishing on a
            # second connection so publish never races ahead of SUBSCRIBE.
            subscribed = False
            async with asyncio.timeout(5.0):
                while not subscribed:
                    ack = await pubsub.get_message(ignore_subscribe_messages=False, timeout=1.0)
                    if ack is not None and ack.get("type") == "subscribe":
                        subscribed = True
            receivers = await client.publish(channel, b"acl-resp2-payload")
            assert receivers >= 1
            received: dict[str, Any] | None = None
            async with asyncio.timeout(2.0):
                async for msg in pubsub.listen():
                    if msg.get("type") == "message":
                        received = msg
                        break
            assert received is not None
            assert received["data"] == b"acl-resp2-payload"
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
    finally:
        if client is not None:
            await client.aclose()
        await admin.aclose()

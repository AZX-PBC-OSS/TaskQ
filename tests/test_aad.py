"""Tests for taskq.aad - Microsoft Entra ID credential providers.

Uses fake credentials (no real Azure calls) to verify the provider
implementations satisfy the Protocols and return the right credential
carriers. Requires the ``[aad]`` extra (azure-identity + aiohttp); skips
when the extra is not installed.
"""

from __future__ import annotations

import asyncio
import base64
import functools
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, ClassVar
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import structlog.testing

pytest.importorskip("azure.identity.aio", reason="requires taskq[aad]")
pytest.importorskip("aiohttp", reason="requires taskq[aad]")

from taskq._close import close_provider_bounded
from taskq.aad import (
    PG_TOKEN_SCOPE,
    REDIS_TOKEN_SCOPE,
    AadCredential,
    EntraIdPgProvider,
    EntraIdProvider,
    EntraIdRedisProvider,
    _close_credential,
    _decode_jwt_claim,
    _decode_jwt_identity_name,
    _default_credential,
    fetch_pg_access_token,
    fetch_redis_credentials,
)
from taskq.auth import (
    PgCredential,
    PgCredentialProvider,
    RedisCredential,
    RedisCredentialProvider,
    ReloadSchedule,
    make_pg_pool_factory,
)

# ── Fake credential ────────────────────────────────────────────────────


pytestmark = [pytest.mark.aad]


class _FakeAccessToken:
    def __init__(self, token: str) -> None:
        self.token = token


class _FakeCredential:
    """Fake credential returning a canned token for any scope."""

    def __init__(self, token: str = "fake-token-123") -> None:  # noqa: S107  # Why: test fixture token, not a real password.
        self.token = token
        self.calls: list[str] = []

    def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        self.calls.append(",".join(scopes))
        return _FakeAccessToken(self.token)


class _FakeAsyncCredential:
    """Fake async credential - get_token returns an awaitable."""

    def __init__(self, token: str = "fake-async-token-456") -> None:  # noqa: S107  # Why: test fixture token, not a real password.
        self.token = token
        self.calls: list[str] = []

    async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        self.calls.append(",".join(scopes))
        return _FakeAccessToken(self.token)


def _make_jwt(oid: str | None = "obj-id-abc", **extra_claims: Any) -> str:
    """Build a minimal JWT with an optional ``oid`` and extra claims (header.payload.sig)."""
    header = base64.urlsafe_b64encode(json.dumps({"alg": "none"}).encode()).rstrip(b"=")
    payload_dict: dict[str, Any] = {"iss": "test", "aud": "test", **extra_claims}
    if oid is not None:
        payload_dict["oid"] = oid
    payload = base64.urlsafe_b64encode(json.dumps(payload_dict).encode()).rstrip(b"=")
    sig = b""
    return f"{header.decode()}.{payload.decode()}.{sig.decode()}"


# ── Token fetchers ─────────────────────────────────────────────────────


async def test_fetch_pg_access_token_sync_credential() -> None:
    """fetch_pg_access_token works with a sync credential."""
    cred = _FakeCredential()
    token = await fetch_pg_access_token(cred)
    assert token == "fake-token-123"
    assert cred.calls == [PG_TOKEN_SCOPE]


async def test_fetch_pg_access_token_async_credential() -> None:
    """fetch_pg_access_token works with an async credential."""
    cred = _FakeAsyncCredential()
    token = await fetch_pg_access_token(cred)
    assert token == "fake-async-token-456"
    assert cred.calls == [PG_TOKEN_SCOPE]


async def test_fetch_redis_credentials_decodes_oid_from_jwt() -> None:
    """fetch_redis_credentials decodes the username from the JWT oid claim."""
    jwt = _make_jwt(oid="my-oid-999")
    cred = _FakeCredential(token=jwt)
    username, password = await fetch_redis_credentials(cred)
    assert username == "my-oid-999"
    assert password == jwt


async def test_fetch_redis_credentials_explicit_username_skips_jwt_decode() -> None:
    """Passing username= avoids JWT decoding."""
    cred = _FakeCredential(token="tok")
    username, password = await fetch_redis_credentials(cred, username="explicit-user")
    assert username == "explicit-user"
    assert password == "tok"


async def test_fetch_redis_credentials_raises_when_oid_missing() -> None:
    """When the JWT has no oid claim and no username is given, raise ValueError."""
    jwt = _make_jwt(oid=None)
    cred = _FakeCredential(token=jwt)
    with pytest.raises(ValueError, match="oid"):
        await fetch_redis_credentials(cred)


# ── Provider implementations ───────────────────────────────────────────


async def test_entra_id_pg_provider_returns_token_as_password() -> None:
    """EntraIdPgProvider returns a PgCredential with the AAD token as password."""
    cred = _FakeCredential(token="pg-tok")
    provider = EntraIdPgProvider(cred)
    result = await provider.get_pg_credential()
    assert isinstance(result, PgCredential)
    assert result.password == "pg-tok"
    assert result.username is None  # DSN user preserved


async def test_entra_id_redis_provider_returns_username_and_token() -> None:
    """EntraIdRedisProvider returns a RedisCredential with oid + token."""
    jwt = _make_jwt(oid="my-oid")
    cred = _FakeCredential(token=jwt)
    provider = EntraIdRedisProvider(cred)
    result = await provider.get_redis_credential()
    assert isinstance(result, RedisCredential)
    assert result.username == "my-oid"
    assert result.password == jwt


async def test_entra_id_redis_provider_explicit_username() -> None:
    """EntraIdRedisProvider with username= skips JWT decode."""
    cred = _FakeCredential(token="tok")
    provider = EntraIdRedisProvider(cred, username="explicit")
    result = await provider.get_redis_credential()
    assert result.username == "explicit"
    assert result.password == "tok"


async def test_entra_id_provider_implements_both_protocols() -> None:
    """EntraIdProvider implements both PG and Redis Protocols."""
    cred = _FakeCredential(token="tok")
    provider = EntraIdProvider(cred, redis_username="my-oid")

    # Both Protocol methods work
    pg_cred = await provider.get_pg_credential()
    redis_cred = await provider.get_redis_credential()
    assert pg_cred.password == "tok"
    assert redis_cred.username == "my-oid"
    assert redis_cred.password == "tok"

    # Runtime-checkable Protocol matching
    assert isinstance(provider, PgCredentialProvider)
    assert isinstance(provider, RedisCredentialProvider)


# ── AadCredential protocol ─────────────────────────────────────────────


def test_aad_credential_protocol_matches_sync_and_async() -> None:
    """AadCredential is runtime-checkable and matches both sync and async credentials."""
    assert isinstance(_FakeCredential(), AadCredential)
    assert isinstance(_FakeAsyncCredential(), AadCredential)


# ── Default credential (azure.identity.aio) ────────────────────────────


async def test_default_credential_constructs_aio_default_azure_credential() -> None:
    """_default_credential must reach azure.identity.aio - a plain
    ``import azure.identity`` does not pull in the ``aio`` subpackage,
    so the import must be explicit."""
    cred = _default_credential()
    try:
        assert hasattr(cred, "get_token")
    finally:
        await cred.close()  # type: ignore[attr-defined]  # Why: aio credentials hold an aiohttp session; close to avoid leaks in the test process.


async def test_pg_provider_reuses_one_default_credential_across_calls() -> None:
    """With credential=None the provider must create one default credential
    and reuse it - per-call construction leaks unclosed aiohttp sessions
    and cold-caches every token fetch."""
    fake = _FakeAsyncCredential(token="cached-tok")
    with patch("taskq.aad._default_credential", return_value=fake) as mock_default:
        provider = EntraIdPgProvider()
        first = await provider.get_pg_credential()
        second = await provider.get_pg_credential()

    assert first.password == second.password == "cached-tok"
    assert mock_default.call_count == 1


async def test_entra_id_provider_shares_one_default_credential_for_pg_and_redis() -> None:
    """The combined provider must use a single default credential for both
    PG and Redis token fetches."""
    jwt = _make_jwt(oid="shared-oid")
    fake = _FakeAsyncCredential(token=jwt)
    with patch("taskq.aad._default_credential", return_value=fake) as mock_default:
        provider = EntraIdProvider()
        await provider.get_pg_credential()
        await provider.get_redis_credential()

    assert mock_default.call_count == 1


async def test_explicit_credential_never_touches_default() -> None:
    """An explicit caller-owned credential is used as-is; no default is built."""
    explicit = _FakeCredential(token="explicit-tok")
    with patch("taskq.aad._default_credential") as mock_default:
        provider = EntraIdPgProvider(explicit)
        result = await provider.get_pg_credential()

    assert result.password == "explicit-tok"
    mock_default.assert_not_called()


# ── Sync credentials must not block the event loop ─────────────────────


async def test_get_token_sync_credential_runs_off_the_event_loop() -> None:
    """A sync credential's get_token performs blocking HTTP (requests/MSAL);
    it must be offloaded to a thread, not run inline on the loop."""
    import threading

    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    class _ThreadRecordingCredential:
        def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            seen_threads.append(threading.get_ident())
            return _FakeAccessToken("off-loop-tok")

    token = await fetch_pg_access_token(_ThreadRecordingCredential())

    assert token == "off-loop-tok"
    assert seen_threads and all(t != loop_thread for t in seen_threads)


async def test_get_token_async_credential_stays_on_the_event_loop() -> None:
    """Async credentials await inline - no thread offload needed."""
    import threading

    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    class _AsyncThreadRecordingCredential:
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            seen_threads.append(threading.get_ident())
            return _FakeAccessToken("on-loop-tok")

    token = await fetch_pg_access_token(_AsyncThreadRecordingCredential())

    assert token == "on-loop-tok"
    assert seen_threads == [loop_thread]


# ── JWT oid decode robustness ──────────────────────────────────────────


@pytest.mark.parametrize("payload_json", ['"just-a-string"', "[1, 2]", "123", "null"])
async def test_fetch_redis_credentials_non_object_jwt_payload_raises_valueerror(
    payload_json: str,
) -> None:
    """A JWT payload that decodes to valid non-object JSON must produce the
    helpful ValueError, not an AttributeError from claims.get."""
    header = base64.urlsafe_b64encode(b"{}").rstrip(b"=")
    payload = base64.urlsafe_b64encode(payload_json.encode()).rstrip(b"=")
    jwt = f"{header.decode()}.{payload.decode()}."
    cred = _FakeCredential(token=jwt)
    with pytest.raises(ValueError, match="oid"):
        await fetch_redis_credentials(cred)


# ── Malformed-token fail-closed validation ────────────────────────────────────────────


class _SecretBearingToken:
    """A non-str token whose repr/str carries a secret sentinel.

    Stands in for a malformed provider response whose only representation
    leaks secret material; the rejection path must never render it.
    """

    def __repr__(self) -> str:
        return "<access-token-secret-DO-NOT-PRINT>"

    def __str__(self) -> str:
        return "<access-token-secret-DO-NOT-PRINT>"


class _AnyTokenCredential:
    """Sync credential returning a canned token of any shape - the malformed-token fixture."""

    def __init__(self, token: Any) -> None:
        self._access_token = _FakeAccessToken(token)  # type: ignore[arg-type]  # Why: _FakeAccessToken is typed str; the malformed-token fixture deliberately hands over non-str values.

    def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        return self._access_token


_MALFORMED_TOKENS = (None, "", b"token-bytes", 42, _SecretBearingToken())


@pytest.mark.parametrize("malformed_token", _MALFORMED_TOKENS)
async def test_fetch_pg_access_token_fails_closed_on_malformed_token(malformed_token: Any) -> None:
    """An empty/None/non-str token raises the secret-safe ValueError, never an AttributeError."""
    with pytest.raises(ValueError) as excinfo:
        await fetch_pg_access_token(_AnyTokenCredential(malformed_token))
    assert str(excinfo.value) == "PgCredential.password must be a non-empty string"


@pytest.mark.parametrize("malformed_token", _MALFORMED_TOKENS)
async def test_fetch_redis_credentials_fails_closed_on_malformed_token(
    malformed_token: Any,
) -> None:
    """An empty/None/non-str token fails closed before any JWT decoding runs."""
    with pytest.raises(ValueError) as excinfo:
        await fetch_redis_credentials(_AnyTokenCredential(malformed_token), username="explicit-oid")
    assert str(excinfo.value) == "RedisCredential.password must be a non-empty string"


@pytest.mark.parametrize("fetcher", [fetch_pg_access_token, fetch_redis_credentials])
async def test_malformed_token_rejection_never_echoes_the_token_value(fetcher: Any) -> None:
    """Even a repr-bearing secret token leaves no trace of it in the raised error."""
    with pytest.raises(ValueError) as excinfo:
        await fetcher(_AnyTokenCredential(_SecretBearingToken()))
    assert "access-token-secret-DO-NOT-PRINT" not in str(excinfo.value)
    assert "access-token-secret-DO-NOT-PRINT" not in repr(excinfo.value)


@pytest.mark.parametrize("malformed_token", _MALFORMED_TOKENS)
async def test_entra_id_pg_provider_fails_closed_on_malformed_token(malformed_token: Any) -> None:
    """EntraIdPgProvider surfaces the token validation instead of building a carrier."""
    provider = EntraIdPgProvider(_AnyTokenCredential(malformed_token))
    with pytest.raises(ValueError, match="PgCredential\\.password must be a non-empty string"):
        await provider.get_pg_credential()


@pytest.mark.parametrize("malformed_token", _MALFORMED_TOKENS)
async def test_entra_id_redis_provider_fails_closed_on_malformed_token(
    malformed_token: Any,
) -> None:
    """EntraIdRedisProvider surfaces the token validation instead of building a carrier."""
    provider = EntraIdRedisProvider(_AnyTokenCredential(malformed_token))
    with pytest.raises(ValueError, match="RedisCredential\\.password must be a non-empty string"):
        await provider.get_redis_credential()


@pytest.mark.parametrize("malformed_token", _MALFORMED_TOKENS)
async def test_entra_id_provider_fails_closed_on_malformed_token_for_both_services(
    malformed_token: Any,
) -> None:
    """The combined provider preserves each service's carrier-specific rejection."""
    provider = EntraIdProvider(_AnyTokenCredential(malformed_token))

    with pytest.raises(ValueError) as pg_error:
        await provider.get_pg_credential()
    assert str(pg_error.value) == "PgCredential.password must be a non-empty string"

    with pytest.raises(ValueError) as redis_error:
        await provider.get_redis_credential()
    assert str(redis_error.value) == "RedisCredential.password must be a non-empty string"


@pytest.mark.parametrize("non_string_jwt", [None, b"header.payload.sig", 42, ["header", "payload"]])
def test_decode_jwt_claim_returns_none_for_non_string_jwt(non_string_jwt: Any) -> None:
    """A non-str JWT is malformed by definition - None, never an AttributeError."""
    assert _decode_jwt_claim(non_string_jwt, "oid") is None


# ── Missing extra ──────────────────────────────────────────────────────


async def test_aad_missing_extra_raises_importerror(monkeypatch: pytest.MonkeyPatch) -> None:
    """When azure.identity is not importable, fetch_pg_access_token raises ImportError."""
    import builtins

    real_import = builtins.__import__

    def _fail_import(name: str, *args: object, **kwargs: object) -> object:
        if name == "azure.identity" or name.startswith("azure.identity."):
            raise ImportError("simulated missing extra")
        return real_import(name, *args, **kwargs)  # type: ignore[no-any-return]

    monkeypatch.setattr(builtins, "__import__", _fail_import)

    with pytest.raises(ImportError, match=r"taskq\[aad\]"):
        await fetch_pg_access_token()


# ── Default credential lifecycle ───────────────────────────────────────


class _CountingCredential:
    """An async credential that counts its constructions and closes."""

    constructed = 0
    closed = 0

    def __init__(self) -> None:
        type(self).constructed += 1

    async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        return _FakeAccessToken(_make_jwt())

    async def close(self) -> None:
        type(self).closed += 1


@pytest.fixture
def counting_credential(monkeypatch: pytest.MonkeyPatch) -> type[_CountingCredential]:
    _CountingCredential.constructed = 0
    _CountingCredential.closed = 0
    monkeypatch.setattr("taskq.aad._default_credential", _CountingCredential)
    return _CountingCredential


async def test_provider_closes_the_default_credential_it_created(
    counting_credential: type[_CountingCredential],
) -> None:
    """One default credential for the provider's life, released once by
    aclose(); a provider that never fetched has nothing to close."""
    provider = EntraIdProvider()
    await provider.get_pg_credential()
    await provider.get_redis_credential()
    assert counting_credential.constructed == 1
    await provider.aclose()
    assert counting_credential.closed == 1

    idle = EntraIdPgProvider()
    await idle.aclose()
    assert counting_credential.constructed == 1
    assert counting_credential.closed == 1


async def test_provider_is_an_async_context_manager(
    counting_credential: type[_CountingCredential],
) -> None:
    async with EntraIdPgProvider() as provider:
        await provider.get_pg_credential()
    assert counting_credential.constructed == 1
    assert counting_credential.closed == 1


async def test_a_provider_closed_early_recreates_its_credential_on_the_next_fetch(
    counting_credential: type[_CountingCredential],
) -> None:
    provider = EntraIdPgProvider()
    await provider.get_pg_credential()
    await provider.aclose()
    await provider.get_pg_credential()
    assert counting_credential.constructed == 2
    assert counting_credential.closed == 1
    await provider.aclose()
    assert counting_credential.closed == 2


async def test_provider_never_closes_a_caller_owned_credential(
    counting_credential: type[_CountingCredential],
) -> None:
    explicit = _FakeAsyncCredential()
    provider = EntraIdPgProvider(explicit)
    await provider.get_pg_credential()
    await provider.aclose()
    assert counting_credential.constructed == 0
    assert counting_credential.closed == 0


async def test_one_shot_fetchers_close_the_default_credential_per_call(
    counting_credential: type[_CountingCredential],
) -> None:
    """Without a credential the helpers create one and release it before
    returning: no aiohttp session outlives the call."""
    await fetch_pg_access_token()
    await fetch_redis_credentials()
    assert counting_credential.constructed == 2
    assert counting_credential.closed == 2


async def test_one_shot_fetcher_closes_the_default_credential_when_the_fetch_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Failing(_CountingCredential):
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            raise RuntimeError("IMDS unreachable")

    _Failing.constructed = 0
    _Failing.closed = 0
    monkeypatch.setattr("taskq.aad._default_credential", _Failing)
    with pytest.raises(RuntimeError, match="IMDS"):
        await fetch_pg_access_token()
    assert _Failing.closed == 1


# ── Managed identity selection & credential ownership ─────────────────

_PROVIDER_CASES = pytest.mark.parametrize(
    ("provider_factory", "fetch_method"),
    [
        (EntraIdPgProvider, "get_pg_credential"),
        (EntraIdRedisProvider, "get_redis_credential"),
        (EntraIdProvider, "get_pg_credential"),
        (EntraIdProvider, "get_redis_credential"),
    ],
    ids=["pg", "redis", "combined-pg", "combined-redis"],
)


class _ClosableCredential:
    """Explicit credential whose close method's shape the subclasses vary."""

    def __init__(self) -> None:
        self.close_calls = 0

    def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        return _FakeAccessToken(_make_jwt())


class _SyncCloseCredential(_ClosableCredential):
    def close(self) -> None:
        self.close_calls += 1


class _AsyncCloseCredential(_ClosableCredential):
    async def close(self) -> None:
        self.close_calls += 1


class _SyncAcloseCredential(_ClosableCredential):
    def aclose(self) -> None:
        self.close_calls += 1


class _AsyncAcloseCredential(_ClosableCredential):
    async def aclose(self) -> None:
        self.close_calls += 1


class _RecordingDefaultAzureCredential(_FakeAsyncCredential):
    """Records the keyword arguments the provider builds its default credential with."""

    constructions: ClassVar[list[dict[str, Any]]] = []

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(token=_make_jwt())
        type(self).constructions.append(kwargs)

    async def close(self) -> None:
        return None


@pytest.fixture
def recording_default_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> type[_RecordingDefaultAzureCredential]:
    import azure.identity.aio

    _RecordingDefaultAzureCredential.constructions = []
    monkeypatch.setattr(
        azure.identity.aio, "DefaultAzureCredential", _RecordingDefaultAzureCredential
    )
    return _RecordingDefaultAzureCredential


@_PROVIDER_CASES
async def test_provider_builds_its_default_credential_with_the_managed_identity_client_id(
    provider_factory: Any,
    fetch_method: str,
    recording_default_credential: type[_RecordingDefaultAzureCredential],
) -> None:
    """A client ID selects the user-assigned identity on the one lazily built default credential."""
    provider = provider_factory(managed_identity_client_id="client-id-1234")
    assert recording_default_credential.constructions == []

    await getattr(provider, fetch_method)()
    await getattr(provider, fetch_method)()

    assert recording_default_credential.constructions == [
        {"managed_identity_client_id": "client-id-1234"}
    ]


async def test_managed_identity_client_id_is_retained_when_default_credential_is_recreated(
    recording_default_credential: type[_RecordingDefaultAzureCredential],
) -> None:
    """Closing early must not drop the selected identity on the provider's next lifecycle."""
    provider = EntraIdPgProvider(managed_identity_client_id="client-id-1234", close_credential=True)

    await provider.get_pg_credential()
    await provider.aclose()
    await provider.get_pg_credential()
    await provider.aclose()

    assert recording_default_credential.constructions == [
        {"managed_identity_client_id": "client-id-1234"},
        {"managed_identity_client_id": "client-id-1234"},
    ]


@_PROVIDER_CASES
async def test_provider_without_a_client_id_builds_the_default_credential_with_no_arguments(
    provider_factory: Any,
    fetch_method: str,
    recording_default_credential: type[_RecordingDefaultAzureCredential],
) -> None:
    """Omitting the client ID keeps the zero-argument DefaultAzureCredential() call."""
    provider = provider_factory()

    await getattr(provider, fetch_method)()

    assert recording_default_credential.constructions == [{}]


@pytest.mark.parametrize(
    "bad_close_credential",
    [1, 0, "true", None],
    ids=["one", "zero", "string", "none"],
)
def test_entra_providers_reject_a_non_bool_close_credential(bad_close_credential: Any) -> None:
    """Ownership is a flag: a truthy stand-in must not silently enable teardown."""
    with pytest.raises(TypeError, match="close_credential"):
        EntraIdPgProvider(_FakeAsyncCredential(), close_credential=bad_close_credential)
    with pytest.raises(TypeError, match="close_credential"):
        EntraIdRedisProvider(_FakeAsyncCredential(), close_credential=bad_close_credential)
    with pytest.raises(TypeError, match="close_credential"):
        EntraIdProvider(_FakeAsyncCredential(), close_credential=bad_close_credential)


@pytest.mark.parametrize(
    "bad_client_id",
    [b"client-id", 42, "", "   ", "\t\n"],
    ids=["bytes", "int", "empty", "blank", "whitespace"],
)
def test_entra_providers_reject_an_invalid_managed_identity_client_id(bad_client_id: Any) -> None:
    """A blank or non-string client ID would select the wrong identity silently."""
    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdPgProvider(managed_identity_client_id=bad_client_id)
    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdRedisProvider(managed_identity_client_id=bad_client_id)
    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdProvider(managed_identity_client_id=bad_client_id)


def test_entra_providers_reject_a_client_id_alongside_an_explicit_credential() -> None:
    """The client ID configures the provider's own credential only; two sources must not compete."""
    credential = _FakeAsyncCredential()

    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdPgProvider(credential, managed_identity_client_id="client-id")
    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdRedisProvider(credential, managed_identity_client_id="client-id")
    with pytest.raises(ValueError, match="managed_identity_client_id"):
        EntraIdProvider(credential, managed_identity_client_id="client-id")


def test_entra_providers_accept_close_credential_with_a_client_id() -> None:
    """The default credential is provider-owned, so close_credential neither conflicts nor matters."""
    EntraIdPgProvider(managed_identity_client_id="client-id", close_credential=True)
    EntraIdRedisProvider(managed_identity_client_id="client-id", close_credential=True)
    EntraIdProvider(managed_identity_client_id="client-id", close_credential=True)


@pytest.mark.parametrize(
    "credential_type",
    [_SyncCloseCredential, _AsyncCloseCredential, _SyncAcloseCredential, _AsyncAcloseCredential],
    ids=["sync-close", "async-close", "sync-aclose", "async-aclose"],
)
async def test_aclose_releases_an_owned_explicit_credential_exactly_once(
    credential_type: type[_ClosableCredential],
) -> None:
    """close_credential=True transfers teardown: done at most once, whatever shape close takes."""
    credential = credential_type()

    async with EntraIdPgProvider(credential, close_credential=True) as provider:
        await provider.get_pg_credential()
    await provider.aclose()

    assert credential.close_calls == 1


async def test_concurrent_aclose_calls_close_the_owned_credential_once() -> None:
    """A second aclose() arriving mid-close returns without releasing the credential again."""

    class _SlowCloseCredential(_ClosableCredential):
        def __init__(self) -> None:
            super().__init__()
            self.closing = asyncio.Event()
            self.release = asyncio.Event()

        async def close(self) -> None:
            self.close_calls += 1
            self.closing.set()
            await self.release.wait()

    credential = _SlowCloseCredential()
    provider = EntraIdPgProvider(credential, close_credential=True)
    await provider.get_pg_credential()

    first = asyncio.create_task(provider.aclose())
    await credential.closing.wait()
    second = asyncio.create_task(provider.aclose())
    try:
        await asyncio.wait_for(second, timeout=5.0)
    finally:
        # Released on the failure path too, so a regression leaves no task
        # parked on the credential past the end of this test.
        credential.release.set()
    await first

    assert credential.close_calls == 1


@_PROVIDER_CASES
async def test_fetch_after_close_of_an_owned_credential_fails_closed(
    provider_factory: Any, fetch_method: str
) -> None:
    """A closed owned credential must never degrade to an ambient default credential."""
    credential = _ClosableCredential()
    with patch("taskq.aad._default_credential") as mock_default:
        provider = provider_factory(credential, close_credential=True)
        await getattr(provider, fetch_method)()
        await provider.aclose()

        with pytest.raises(RuntimeError, match="released by aclose"):
            await getattr(provider, fetch_method)()

    mock_default.assert_not_called()


@_PROVIDER_CASES
async def test_aclose_leaves_a_caller_owned_credential_open_and_usable(
    provider_factory: Any, fetch_method: str
) -> None:
    """Without close_credential=True the credential stays the caller's to close."""
    credential = _AsyncCloseCredential()
    provider = provider_factory(credential)
    await getattr(provider, fetch_method)()

    await provider.aclose()
    await getattr(provider, fetch_method)()

    assert credential.close_calls == 0


async def test_close_credential_true_with_a_default_credential_closes_it_once(
    counting_credential: type[_CountingCredential],
) -> None:
    """close_credential=True is accepted with credential=None and closes that credential once."""
    provider = EntraIdPgProvider(close_credential=True)

    await provider.get_pg_credential()
    await provider.aclose()
    await provider.aclose()

    assert counting_credential.closed == 1


# ── Sync release offload (credential close/aclose teardown) ───────────


class _CloseShapeCredential:
    """Token-bearing credential whose release shape the subclasses vary."""

    def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        return _FakeAccessToken(_make_jwt())


class _SyncCloseOffLoop(_CloseShapeCredential):
    """Sync ``close`` recording the thread it ran on."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = threading.Event()

    def close(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.released.set()


class _SyncAcloseOffLoop(_CloseShapeCredential):
    """The same sync release, under the ``aclose`` name."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = threading.Event()

    aclose = _SyncCloseOffLoop.close


class _AsyncCloseOnLoop(_CloseShapeCredential):
    """Async ``close`` recording the thread its body ran on."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = asyncio.Event()

    async def close(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.released.set()


class _AsyncAcloseOnLoop(_CloseShapeCredential):
    """The same async release, under the ``aclose`` name."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = asyncio.Event()

    aclose = _AsyncCloseOnLoop.close


class _PartialSyncCloseOffLoop(_CloseShapeCredential):
    """``close`` is ``functools.partial`` around a sync function."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = threading.Event()
        self.close = functools.partial(self._release)

    def _release(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.released.set()


class _PartialAsyncCloseOnLoop(_CloseShapeCredential):
    """``aclose`` is ``functools.partial`` around an async function."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = asyncio.Event()
        self.aclose = functools.partial(self._release)

    async def _release(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.released.set()


class _SyncWrapperClose(_CloseShapeCredential):
    """Sync ``close`` returning an awaitable, like some transport wrappers."""

    def __init__(self) -> None:
        self.call_thread_id: int | None = None
        self.body_thread_id: int | None = None
        self.released = asyncio.Event()

    def close(self) -> Any:
        self.call_thread_id = threading.get_ident()
        return self._release_async()

    async def _release_async(self) -> None:
        self.body_thread_id = threading.get_ident()
        self.released.set()


class _AsyncCallableRelease:
    """Callable object whose ``__call__`` is a coroutine function."""

    def __init__(self) -> None:
        self.body_thread_id: int | None = None
        self.released = asyncio.Event()

    async def __call__(self) -> None:
        self.body_thread_id = threading.get_ident()
        self.released.set()


class _AsyncCallableCloseCredential(_CloseShapeCredential):
    """Releases through an async ``__call__`` object rather than a method."""

    def __init__(self) -> None:
        self.close = _AsyncCallableRelease()


class _BothReleaseNames(_CloseShapeCredential):
    """Exposes both release names; ``aclose`` must win."""

    def __init__(self) -> None:
        self.aclose_calls = 0
        self.close_calls = 0

    def aclose(self) -> None:
        self.aclose_calls += 1

    def close(self) -> None:
        self.close_calls += 1


class _NonCallableAclose(_CloseShapeCredential):
    """``aclose`` exists but is not callable, so ``close`` must be used."""

    def __init__(self) -> None:
        self.release_thread_id: int | None = None
        self.released = threading.Event()
        self.aclose: None = None

    def close(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.released.set()


class _ReleaseLessCredential:
    """A fake or token-cache credential with no release name at all."""

    def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
        return _FakeAccessToken(_make_jwt())


class _ParkedSyncClose(_CloseShapeCredential):
    """Sync ``close`` parking on an event so its worker thread stays busy.

    The park is bounded so a regression can never wedge the suite; tests
    set ``park`` in a ``finally:`` block.
    """

    def __init__(self) -> None:
        self.park = threading.Event()
        self.parked = threading.Event()
        self.returned = threading.Event()
        self.release_thread_id: int | None = None

    def close(self) -> None:
        self.release_thread_id = threading.get_ident()
        self.parked.set()
        self.park.wait(timeout=10.0)
        self.returned.set()


class _RecordingExecutor(ThreadPoolExecutor):
    """Executor that records whether anything was dispatched to it."""

    def __init__(self) -> None:
        super().__init__()
        self.dispatched = threading.Event()

    def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Any:
        self.dispatched.set()
        return super().submit(fn, *args, **kwargs)


async def _await_worker_signal(signal: threading.Event) -> None:
    """Await a worker-thread signal from off the loop thread, bounded."""
    assert await asyncio.to_thread(signal.wait, 5.0)


@pytest.mark.parametrize(
    "credential_type",
    [_SyncCloseOffLoop, _SyncAcloseOffLoop],
    ids=["sync-close", "sync-aclose"],
)
async def test_sync_release_runs_off_the_event_loop(credential_type: Any) -> None:
    """Blocking sync teardown must never occupy the event loop thread."""
    credential = credential_type()
    loop_thread = threading.get_ident()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.released.is_set()
    assert credential.release_thread_id != loop_thread


@pytest.mark.parametrize(
    "credential_type",
    [_AsyncCloseOnLoop, _AsyncAcloseOnLoop],
    ids=["async-close", "async-aclose"],
)
async def test_async_release_runs_inline_on_the_event_loop(credential_type: Any) -> None:
    """Coroutine releases run on the loop thread with no executor hop."""
    credential = credential_type()
    loop_thread = threading.get_ident()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.released.is_set()
    assert credential.release_thread_id == loop_thread


async def test_partial_wrappers_route_like_their_underlying_function() -> None:
    """functools.partial keeps the wrapped function's routing: async inline, sync off-loop."""
    loop_thread = threading.get_ident()

    sync_partial = _PartialSyncCloseOffLoop()
    await asyncio.wait_for(_close_credential(sync_partial), timeout=5.0)
    assert sync_partial.released.is_set()
    assert sync_partial.release_thread_id != loop_thread

    async_partial = _PartialAsyncCloseOnLoop()
    await asyncio.wait_for(_close_credential(async_partial), timeout=5.0)
    assert async_partial.released.is_set()
    assert async_partial.release_thread_id == loop_thread


async def test_sync_wrapper_returning_awaitable_offloads_call_then_awaits_on_loop() -> None:
    """The wrapper call itself is offloaded; the awaitable it hands back is awaited on the loop."""
    credential = _SyncWrapperClose()
    loop_thread = threading.get_ident()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.released.is_set()
    assert credential.call_thread_id != loop_thread
    assert credential.body_thread_id == loop_thread


async def test_async_callable_object_release_completes_with_body_on_loop() -> None:
    """An async ``__call__`` object is not a coroutine function, so its call is
    dispatched to a worker thread and the returned coroutine is awaited on the loop."""
    credential = _AsyncCallableCloseCredential()
    loop_thread = threading.get_ident()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.close.released.is_set()
    assert credential.close.body_thread_id == loop_thread


async def test_callable_aclose_takes_precedence_over_close() -> None:
    credential = _BothReleaseNames()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.aclose_calls == 1
    assert credential.close_calls == 0


async def test_non_callable_aclose_falls_back_to_callable_close() -> None:
    credential = _NonCallableAclose()

    await asyncio.wait_for(_close_credential(credential), timeout=5.0)

    assert credential.released.is_set()
    assert credential.release_thread_id != threading.get_ident()


def test_release_less_credential_returns_without_touching_an_executor() -> None:
    """A credential with neither release name is a clean no-op with zero executor hops."""

    async def exercise_release_less_credential() -> None:
        loop = asyncio.get_running_loop()
        executor = _RecordingExecutor()
        loop.set_default_executor(executor)

        await asyncio.wait_for(_close_credential(_ReleaseLessCredential()), timeout=5.0)

        assert not executor.dispatched.is_set()

    asyncio.run(exercise_release_less_credential())


async def test_parked_sync_close_keeps_the_event_loop_responsive() -> None:
    """While a blocking sync close is parked on a worker thread, a sibling
    coroutine completes and an outer wait_for deadline still fires."""
    credential = _ParkedSyncClose()
    loop_thread = threading.get_ident()
    sibling_done = asyncio.Event()

    async def sibling() -> None:
        sibling_done.set()

    close_task = asyncio.create_task(_close_credential(credential))
    try:
        await _await_worker_signal(credential.parked)
        await asyncio.wait_for(sibling(), timeout=5.0)
        assert sibling_done.is_set()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(close_task, timeout=0.05)
    finally:
        credential.park.set()
    await _await_worker_signal(credential.returned)

    assert credential.release_thread_id != loop_thread


async def test_close_provider_bounded_times_out_a_parked_sync_close_and_logs_it() -> None:
    """The bounded teardown deadline fires while the sync close stays parked
    on its worker thread, and the timeout is logged for the label."""
    credential = _ParkedSyncClose()
    provider = EntraIdPgProvider(credential, close_credential=True)

    with structlog.testing.capture_logs() as logs:
        teardown = asyncio.create_task(close_provider_bounded(provider, "client", 0.05))
        try:
            await _await_worker_signal(credential.parked)
            await asyncio.wait_for(teardown, timeout=5.0)
        finally:
            credential.park.set()
        await _await_worker_signal(credential.returned)

    entry = next(e for e in logs if e["event"] == "provider-teardown-close-timeout")
    assert entry["label"] == "client"
    assert entry["close_timeout"] == 0.05
    assert entry["offloaded"] is True


async def test_sync_close_exception_propagates_unchanged() -> None:
    """A sync close that raises fails the teardown loudly, never silently."""

    class _FailingSyncClose(_CloseShapeCredential):
        def close(self) -> None:
            raise RuntimeError("session transport is already gone")

    with pytest.raises(RuntimeError, match="session transport is already gone"):
        await asyncio.wait_for(_close_credential(_FailingSyncClose()), timeout=5.0)


async def test_sync_close_cancellation_propagates_unchanged() -> None:
    """A sync close raising CancelledError surfaces it to the caller."""

    class _CancellingSyncClose(_CloseShapeCredential):
        def close(self) -> None:
            raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(_close_credential(_CancellingSyncClose()), timeout=5.0)


async def test_one_shot_fetchers_close_a_sync_default_credential_off_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """fetch_pg_access_token and fetch_redis_credentials release their one-shot
    default credential in the finally path, off the event loop thread."""
    loop_thread = threading.get_ident()
    created: list[Any] = []

    class _SyncCloseDefaultCredential(_CloseShapeCredential):
        def __init__(self) -> None:
            self.release_thread_id: int | None = None
            self.released = threading.Event()
            created.append(self)

        def close(self) -> None:
            self.release_thread_id = threading.get_ident()
            self.released.set()

    monkeypatch.setattr("taskq.aad._default_credential", _SyncCloseDefaultCredential)

    await fetch_pg_access_token()
    await fetch_redis_credentials(username="service-principal")

    assert len(created) == 2
    for credential in created:
        assert credential.released.is_set()
        assert credential.release_thread_id != loop_thread


# ── User-assigned managed identity PG username derivation ──────────────


@pytest.mark.parametrize(
    ("token", "expected"),
    [
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourcegroups/rg-1/providers/Microsoft.ManagedIdentity/userAssignedIdentities/my-uami"
            ),
            "my-uami",
        ),
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourceGroups/rg-1/providers/Microsoft.ManagedIdentity/UserAssignedIdentities/My-Mixed-UAMI"
            ),
            "My-Mixed-UAMI",
        ),
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourcegroups/rg-1/providers/Microsoft.ManagedIdentity/userAssignedIdentities/trailing-slash/"
            ),
            "trailing-slash",
        ),
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourcegroups/rg-1/providers/Microsoft.ManagedIdentity/userAssignedIdentities/"
            ),
            None,
        ),
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourcegroups/rg-1/providers/Microsoft.ManagedIdentity/userAssignedIdentities/my-uami/federatedIdentityCredentials/fic-1"
            ),
            None,
        ),
        (
            _make_jwt(
                xms_mirid="/subscriptions/sub-1/resourcegroups/rg-1/providers/Microsoft.Compute/virtualMachines/vm-1"
            ),
            None,
        ),
        (_make_jwt(), None),
        (_make_jwt(xms_mirid=12345), None),
        (_make_jwt(xms_mirid=["my-uami"]), None),
        (_make_jwt(xms_mirid=None), None),
        ("opaque-non-jwt-token", None),
        ("bad.!!!not-base64!!!.", None),
    ],
)
def test_decode_jwt_identity_name_handles_uami_and_edge_cases(
    token: str, expected: str | None
) -> None:
    """_decode_jwt_identity_name extracts only a direct user-assigned identity segment."""
    assert _decode_jwt_identity_name(token) == expected


async def test_entra_id_pg_provider_derives_uami_username_with_static_username_true() -> None:
    """When xms_mirid identifies a UAMI, EntraIdPgProvider derives username with
    static_username=True and override_dsn_username=False (fill a user-less DSN only)."""
    jwt = _make_jwt(
        xms_mirid="/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/taskq-worker-uami"
    )
    provider = EntraIdPgProvider(_FakeAsyncCredential(token=jwt))
    result = await provider.get_pg_credential()
    assert result == PgCredential(
        password=jwt,
        username="taskq-worker-uami",
        static_username=True,
        override_dsn_username=False,
    ), "a derived name fills a user-less DSN; it never overrides a DSN role"


async def test_entra_id_pg_provider_explicit_username_beats_derived_uami() -> None:
    """Explicit username= overrides JWT derivation, sets static_username=True,
    and overrides any DSN user (the configured principal wins)."""
    jwt = _make_jwt(
        xms_mirid="/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/derived-name"
    )
    provider = EntraIdPgProvider(_FakeAsyncCredential(token=jwt), username="explicit-pg-role")
    result = await provider.get_pg_credential()
    assert result == PgCredential(
        password=jwt,
        username="explicit-pg-role",
        static_username=True,
        override_dsn_username=True,
    )


async def test_entra_id_pg_provider_derive_username_false_preserves_dsn_user() -> None:
    """derive_username=False skips xms_mirid extraction and leaves username=None."""
    jwt = _make_jwt(
        xms_mirid="/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/derived-name"
    )
    provider = EntraIdPgProvider(_FakeAsyncCredential(token=jwt), derive_username=False)
    result = await provider.get_pg_credential()
    assert result == PgCredential(password=jwt, username=None, static_username=False)


async def test_entra_id_provider_pg_and_redis_usernames_stay_independent() -> None:
    """EntraIdProvider resolves pg_username/derive_pg_username and redis_username independently."""
    jwt = _make_jwt(
        oid="redis-oid-123",
        xms_mirid="/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/uami-pg",
    )
    cred = _FakeAsyncCredential(token=jwt)

    derived = EntraIdProvider(cred, redis_username="explicit-redis-oid")
    pg_cred = await derived.get_pg_credential()
    redis_cred = await derived.get_redis_credential()
    assert pg_cred == PgCredential(
        password=jwt, username="uami-pg", static_username=True, override_dsn_username=False
    )
    assert redis_cred == RedisCredential(username="explicit-redis-oid", password=jwt)

    explicit = EntraIdProvider(
        cred,
        pg_username="explicit-pg-role",
        derive_pg_username=False,
        redis_username="explicit-redis-role",
    )
    assert await explicit.get_pg_credential() == PgCredential(
        password=jwt, username="explicit-pg-role", static_username=True
    )
    assert await explicit.get_redis_credential() == RedisCredential(
        username="explicit-redis-role", password=jwt
    )

    disabled = EntraIdProvider(cred, derive_pg_username=False)
    assert await disabled.get_pg_credential() == PgCredential(
        password=jwt, username=None, static_username=False
    )
    assert await disabled.get_redis_credential() == RedisCredential(
        username="redis-oid-123", password=jwt
    )


async def test_entra_id_uami_pool_factory_fills_a_userless_dsn_and_refreshes_tokens() -> None:
    """End-to-end EntraIdPgProvider + make_pg_pool_factory: a UAMI-derived name
    fills the user= slot of a DSN that names no user, refreshes tokens per
    physical connection, and emits zero pinned-pair warnings."""
    mirid = "/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/app-uami"
    jwt1 = _make_jwt(xms_mirid=mirid, jti="tok-1")
    jwt2 = _make_jwt(xms_mirid=mirid, jti="tok-2")
    cred = _FakeAsyncCredential(token=jwt1)
    provider = EntraIdPgProvider(cred)
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory("postgresql://host:5432/db", provider, reload_schedule=schedule)

    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create,
    ):
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert call_kwargs["user"] == "app-uami"
    assert schedule.pins_pair is False
    assert not any(log["event"] == "pg-lease-pair-pinned-without-reload" for log in captured)
    assert not any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)

    cred.token = jwt2
    password_callable = call_kwargs["password"]
    assert await password_callable() == jwt2


async def test_entra_id_uami_pool_factory_preserves_a_role_the_dsn_names() -> None:
    """A derived managed-identity name must not displace the PostgreSQL role the
    DSN declares: a deployment can authenticate with a managed-identity token
    while connecting as a distinct group role. The yield is reported at INFO
    with the principal and role only - never the token."""
    mirid = "/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/app-uami"
    jwt = _make_jwt(xms_mirid=mirid)
    provider = EntraIdPgProvider(_FakeAsyncCredential(token=jwt))
    factory = make_pg_pool_factory("postgresql://app_role@host:5432/db", provider)

    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create,
    ):
        await factory()

    call_kwargs = mock_create.call_args.kwargs
    assert "user" not in call_kwargs, "the DSN's own role must win the user= slot"
    assert "app_role@host:5432" in call_kwargs["dsn"]
    entry = next(log for log in captured if log["event"] == "pg-credential-dsn-username-preserved")
    assert entry["role"] == "pool"
    assert entry["credential_username"] == "app-uami"
    assert jwt not in repr(entry)
    assert "app_role@host" not in repr(entry)


async def test_entra_id_explicit_pg_username_pool_factory_beats_a_dsn_role() -> None:
    """A configured pg_username is the principal the operator asked for, so it
    replaces the DSN's role and nothing is reported as preserved."""
    jwt = _make_jwt(
        xms_mirid="/subscriptions/sub/resourcegroups/rg/providers/Microsoft.ManagedIdentity/userAssignedIdentities/derived-name"
    )
    provider = EntraIdPgProvider(_FakeAsyncCredential(token=jwt), username="explicit-role")
    factory = make_pg_pool_factory("postgresql://dsn_role@host:5432/db", provider)

    with (
        structlog.testing.capture_logs() as captured,
        patch("asyncpg.create_pool", new=AsyncMock(return_value=MagicMock())) as mock_create,
    ):
        await factory()

    assert mock_create.call_args.kwargs["user"] == "explicit-role"
    assert not any(log["event"] == "pg-credential-dsn-username-preserved" for log in captured)


@pytest.mark.parametrize("bad_username", ["", "   "])
async def test_entra_providers_reject_empty_usernames(bad_username: str) -> None:
    """Empty or whitespace-only usernames are rejected immediately."""
    with pytest.raises(ValueError, match="username"):
        EntraIdPgProvider(_FakeAsyncCredential(), username=bad_username)
    with pytest.raises(ValueError, match="username"):
        EntraIdRedisProvider(_FakeAsyncCredential(), username=bad_username)
    with pytest.raises(ValueError, match="pg_username"):
        EntraIdProvider(_FakeAsyncCredential(), pg_username=bad_username)
    with pytest.raises(ValueError, match="redis_username"):
        EntraIdProvider(_FakeAsyncCredential(), redis_username=bad_username)
    with pytest.raises(ValueError, match="username"):
        await fetch_redis_credentials(_FakeAsyncCredential(), username=bad_username)


# ── Acquisition deadlines & error logging ──────────────────────────────


async def test_get_token_enforces_deadline_for_async_credential() -> None:
    """A stalled async credential times out cleanly and logs aad-token-fetch-timed-out."""
    never_set = asyncio.Event()

    class _HangingAsyncCredential:
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            await never_set.wait()
            return _FakeAccessToken("unreachable")

    with structlog.testing.capture_logs() as captured, pytest.raises(TimeoutError):
        await fetch_pg_access_token(_HangingAsyncCredential(), timeout=0.05)

    entry = next(log for log in captured if log["event"] == "aad-token-fetch-timed-out")
    assert entry["scope"] == PG_TOKEN_SCOPE
    assert entry["timeout_s"] == 0.05


async def test_get_token_enforces_deadline_for_sync_credential() -> None:
    """A stalled sync credential in a thread times out cleanly without leaking threads."""
    release = threading.Event()

    class _BlockingSyncCredential:
        def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            release.wait(timeout=5.0)
            return _FakeAccessToken("late-token")

    try:
        with structlog.testing.capture_logs() as captured, pytest.raises(TimeoutError):
            await fetch_redis_credentials(
                _BlockingSyncCredential(),
                username="oid-1",
                timeout=0.05,
            )
    finally:
        release.set()

    entry = next(log for log in captured if log["event"] == "aad-token-fetch-timed-out")
    assert entry["scope"] == REDIS_TOKEN_SCOPE
    assert entry["timeout_s"] == 0.05


async def test_get_token_enforces_single_deadline_for_sync_wrapper_returning_awaitable() -> None:
    """A sync get_token wrapper returning a hanging awaitable shares the same timeout budget."""
    never_set = asyncio.Event()

    async def _slow() -> _FakeAccessToken:
        await never_set.wait()
        return _FakeAccessToken("never")

    class _SyncReturningAwaitableCredential:
        def get_token(self, *scopes: str, **_kw: object) -> Any:
            return _slow()

    provider = EntraIdPgProvider(_SyncReturningAwaitableCredential(), timeout=0.05)
    with structlog.testing.capture_logs() as captured, pytest.raises(TimeoutError):
        await provider.get_pg_credential()

    entry = next(log for log in captured if log["event"] == "aad-token-fetch-timed-out")
    assert entry["scope"] == PG_TOKEN_SCOPE
    assert entry["timeout_s"] == 0.05


async def test_get_token_logs_error_type_without_raw_exception_body() -> None:
    """Provider failures log only scope and error_type, never raw exception text or tokens."""
    secret = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJzZWNyZXQifQ.sig-DO-NOT-LOG"

    class _LeakyErrorCredential:
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            raise RuntimeError(f"IMDS error body: access_token={secret}")

    with structlog.testing.capture_logs() as captured, pytest.raises(RuntimeError):
        await fetch_pg_access_token(_LeakyErrorCredential())

    entry = next(log for log in captured if log["event"] == "aad-token-fetch-failed")
    assert entry["scope"] == PG_TOKEN_SCOPE
    assert entry["error_type"] == "RuntimeError"
    assert secret not in repr(entry)
    assert "IMDS error body" not in repr(entry)


async def test_get_token_never_swallows_cancellation() -> None:
    """Task cancellation propagates directly and is not logged as a token fetch failure."""
    started = asyncio.Event()
    never_set = asyncio.Event()

    class _CancellableCredential:
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            started.set()
            await never_set.wait()
            return _FakeAccessToken("never")

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(fetch_pg_access_token(_CancellableCredential(), timeout=10.0))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert not any(log["event"] == "aad-token-fetch-failed" for log in captured)


async def test_one_shot_fetchers_close_default_credential_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lazy default credentials in one-shot fetchers are closed even when acquisition times out."""
    never_set = asyncio.Event()

    class _HangingDefault(_CountingCredential):
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            await never_set.wait()
            return _FakeAccessToken("never")

    _HangingDefault.constructed = 0
    _HangingDefault.closed = 0
    monkeypatch.setattr("taskq.aad._default_credential", _HangingDefault)

    with pytest.raises(TimeoutError):
        await fetch_pg_access_token(timeout=0.05)
    with pytest.raises(TimeoutError):
        await fetch_redis_credentials(username="oid", timeout=0.05)

    assert _HangingDefault.constructed == 2
    assert _HangingDefault.closed == 2


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1, -0.5, True, False, float("nan"), float("inf"), float("-inf")],
)
async def test_aad_apis_reject_invalid_timeout(bad_timeout: Any) -> None:
    """Invalid timeout values fail fast before constructing or invoking any credential."""
    with pytest.raises(ValueError, match="acquisition timeout"):
        await fetch_pg_access_token(_FakeAsyncCredential(), timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        await fetch_redis_credentials(_FakeAsyncCredential(), username="oid", timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        EntraIdPgProvider(_FakeAsyncCredential(), timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        EntraIdRedisProvider(_FakeAsyncCredential(), timeout=bad_timeout)
    with pytest.raises(ValueError, match="acquisition timeout"):
        EntraIdProvider(_FakeAsyncCredential(), timeout=bad_timeout)


async def test_aad_provider_originated_timeout_not_mislabeled_as_acquisition_deadline() -> None:
    """A TimeoutError raised by the Azure SDK before TaskQ's acquisition deadline expires
    is logged as aad-token-fetch-failed (error_type='TimeoutError'), not aad-token-fetch-timed-out."""

    class _ProviderTimeoutCredential:
        async def get_token(self, *scopes: str, **_kw: object) -> _FakeAccessToken:
            raise TimeoutError("imds connect timed out token=secret-DO-NOT-LOG")

    with structlog.testing.capture_logs() as captured, pytest.raises(TimeoutError):
        await fetch_pg_access_token(_ProviderTimeoutCredential(), timeout=30.0)

    assert not any(log.get("event") == "aad-token-fetch-timed-out" for log in captured)
    entry = next(
        (log for log in captured if log.get("event") == "aad-token-fetch-failed"),
        None,
    )
    assert entry is not None, f"expected aad-token-fetch-failed, got {captured!r}"
    assert entry["scope"] == PG_TOKEN_SCOPE
    assert entry["error_type"] == "TimeoutError"
    assert "secret-DO-NOT-LOG" not in repr(entry)

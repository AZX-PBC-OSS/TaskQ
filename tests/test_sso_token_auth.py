"""Tests for the bearer-token auth dependency (token_auth)."""

from __future__ import annotations

from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient

from taskq.web.admin.auth.token import token_auth

pytestmark = [pytest.mark.fastapi]
_TOKEN = "test-secret-token-12345"


def _make_app(expected_token: str) -> FastAPI:
    dep = token_auth(expected_token)
    app = FastAPI()

    @app.get("/protected")  # pyright: ignore[reportUnusedFunction]  # Why: registered via decorator.
    async def protected(_user: str = Depends(dep)) -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]  # Why: registered via decorator.
        return {"status": "ok"}

    return app


def test_valid_token_passes() -> None:
    app = _make_app(_TOKEN)
    client = TestClient(app)
    resp = client.get(
        "/protected",
        headers={"Authorization": f"Bearer {_TOKEN}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_missing_token_returns_401() -> None:
    app = _make_app(_TOKEN)
    client = TestClient(app)
    resp = client.get("/protected")
    assert resp.status_code == 401


def test_wrong_token_returns_401() -> None:
    app = _make_app(_TOKEN)
    client = TestClient(app)
    resp = client.get(
        "/protected",
        headers={"Authorization": "Bearer wrong-token"},
    )
    assert resp.status_code == 401


def test_empty_expected_token_raises_value_error() -> None:
    with pytest.raises(ValueError, match="non-empty ASCII"):
        token_auth("")


def test_non_ascii_expected_token_raises_value_error() -> None:
    with pytest.raises(ValueError, match="ASCII"):
        token_auth("pässwörd")


@pytest.mark.parametrize(
    ("bad_token", "expected_pattern"),
    [
        pytest.param("secret-token\n", "control", id="trailing-newline"),
        pytest.param("secret-token\r", "control", id="trailing-cr"),
        pytest.param("secret-token\x00", "control", id="embedded-nul"),
        pytest.param("secret-token\x7f", "control", id="del-char"),
        pytest.param("secret-token ", "spaces or tabs", id="trailing-space"),
        pytest.param("secret token", "spaces or tabs", id="embedded-space"),
        pytest.param("secret\ttoken", "spaces or tabs", id="embedded-tab"),
    ],
)
def test_unpresentable_expected_token_raises_value_error(
    bad_token: str,
    expected_pattern: str,
) -> None:
    """Secrets with whitespace or ASCII control chars fail fast without echoing the secret."""
    with pytest.raises(ValueError, match=expected_pattern) as exc_info:
        token_auth(bad_token)
    assert "expected_token" in str(exc_info.value)
    assert "secret" not in str(exc_info.value)


def test_token_auth_custom_field_name_appears_in_validation_error() -> None:
    """Callers can name the operator-facing env var in startup validation errors."""
    with pytest.raises(ValueError, match="TASKQ_HEALTH_TOKEN") as exc_info:
        token_auth("my-secret\n", field_name="TASKQ_HEALTH_TOKEN")
    assert "my-secret" not in str(exc_info.value)


def test_openapi_schema_documents_http_bearer_security() -> None:
    """Protected routes advertise HTTPBearer in the generated OpenAPI schema."""
    client = TestClient(_make_app(_TOKEN))
    resp = client.get("/openapi.json")
    assert resp.status_code == 200
    schema = resp.json()
    assert schema["components"]["securitySchemes"]["HTTPBearer"] == {
        "type": "http",
        "scheme": "bearer",
    }
    assert {"HTTPBearer": []} in schema["paths"]["/protected"]["get"]["security"]


@pytest.mark.parametrize(
    "auth_headers",
    [
        pytest.param(
            [
                ("authorization", f"Bearer {_TOKEN}"),
                ("authorization", f"Bearer {_TOKEN}"),
            ],
            id="both-valid",
        ),
        pytest.param(
            [
                ("authorization", "Bearer wrong-token"),
                ("authorization", f"Bearer {_TOKEN}"),
            ],
            id="invalid-then-valid",
        ),
        pytest.param(
            [
                ("authorization", f"Bearer {_TOKEN}"),
                ("authorization", "Bearer wrong-token"),
            ],
            id="valid-then-invalid",
        ),
    ],
)
def test_duplicate_authorization_headers_rejected_with_401(
    auth_headers: list[tuple[str, str]],
) -> None:
    """Duplicate Authorization headers fail closed with 401 + WWW-Authenticate: Bearer."""
    client = TestClient(_make_app(_TOKEN))
    resp = client.get("/protected", headers=auth_headers)
    assert resp.status_code == 401
    assert resp.json() == {"detail": "invalid or missing bearer token"}
    assert resp.headers.get("www-authenticate") == "Bearer"


async def test_non_ascii_bearer_token_returns_401_not_500() -> None:
    """Raw non-ASCII bearer credentials (latin-1 header bytes) must be refused
    with 401 instead of raising TypeError inside hmac.compare_digest."""
    app = _make_app(_TOKEN)
    statuses: list[int] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            statuses.append(int(message["status"]))

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/protected",
        "raw_path": b"/protected",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"authorization", b"Bearer caf\xe9")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }
    await app(scope, receive, send)
    assert statuses == [401]


# ── Session re-check exposed for long-lived SSE streams ──────────────────


def _request_with_bearer(token: str | None) -> Request:
    headers: list[tuple[bytes, bytes]] = []
    if token is not None:
        headers.append((b"authorization", f"Bearer {token}".encode()))
    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "headers": headers,
        "query_string": b"",
    }
    return Request(scope)


def test_token_auth_exposes_session_verifier_attribute() -> None:
    """The dependency carries the re-check SSE streams derive from it."""
    dep = token_auth(_TOKEN)
    assert getattr(dep, "session_verifier", None) is not None


async def test_session_verifier_accepts_the_live_token() -> None:
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]  # Why: pinned by the test above.
    assert await verifier(_request_with_bearer(_TOKEN)) is True


async def test_session_verifier_rejects_revoked_token() -> None:
    """A token that no longer matches (rotation) fails the re-check."""
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]
    assert await verifier(_request_with_bearer("rotated-away-token")) is False


async def test_session_verifier_rejects_missing_authorization() -> None:
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]
    assert await verifier(_request_with_bearer(None)) is False


async def test_session_verifier_rejects_wrong_scheme() -> None:
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]
    assert await verifier(_request_with_bearer("Basic " + _TOKEN)) is False


async def test_session_verifier_rejects_non_ascii_bearer_token() -> None:
    """Non-ASCII bearer bytes return False cleanly instead of raising TypeError."""
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]
    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "headers": [(b"authorization", b"Bearer caf\xe9")],
        "query_string": b"",
    }
    assert await verifier(Request(scope)) is False


@pytest.mark.parametrize(
    "auth_headers",
    [
        pytest.param(
            [
                (b"authorization", f"Bearer {_TOKEN}".encode()),
                (b"authorization", f"Bearer {_TOKEN}".encode()),
            ],
            id="both-valid",
        ),
        pytest.param(
            [
                (b"authorization", b"Bearer wrong-token"),
                (b"authorization", f"Bearer {_TOKEN}".encode()),
            ],
            id="invalid-then-valid",
        ),
    ],
)
async def test_session_verifier_rejects_duplicate_authorization_headers(
    auth_headers: list[tuple[bytes, bytes]],
) -> None:
    """SSE session_verifier fails closed on duplicate Authorization headers."""
    dep = token_auth(_TOKEN)
    verifier = dep.session_verifier  # pyright: ignore[reportFunctionMemberAccess]
    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "headers": auth_headers,
        "query_string": b"",
    }
    assert await verifier(Request(scope)) is False

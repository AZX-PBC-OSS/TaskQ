"""Session-cookie scoping and the empty-allowlist warning on the SSO backends."""

from collections.abc import Sequence
from typing import Any

import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import structlog.types
from fastapi.responses import Response
from starlette.datastructures import UploadFile

from taskq.web.admin.auth._session import (  # pyright: ignore[reportPrivateUsage]  # Why: SessionManager's cookie flags are the behaviour under test and are not re-exported.
    IdentityClaims,
    SessionManager,
)

_CLAIMS = IdentityClaims(subject="u1", email=None, groups=frozenset(), raw={})


def _cookie_line(response: Response, name: str) -> str:
    for line in response.raw_headers:
        if line[0].lower() == b"set-cookie" and line[1].startswith(name.encode()):
            return line[1].decode()
    raise AssertionError(f"no Set-Cookie for {name!r}")


@pytest.mark.fastapi
def test_session_cookie_defaults_to_root_path() -> None:
    manager = SessionManager(secret="s" * 32)
    response = Response()
    manager.set_session_cookie(response, _CLAIMS)
    assert "Path=/" in _cookie_line(response, "taskq_session")


@pytest.mark.fastapi
def test_session_cookie_is_scoped_to_the_mount_path() -> None:
    """A cookie sent to every path on the host app is handed to unrelated
    routes that have no business seeing an admin session."""
    manager = SessionManager(secret="s" * 32, cookie_path="/admin")
    response = Response()
    manager.set_session_cookie(response, _CLAIMS)
    assert "Path=/admin" in _cookie_line(response, "taskq_session")


@pytest.mark.fastapi
def test_session_cookie_is_cleared_on_the_same_path() -> None:
    """A delete_cookie on a different path does not clear the cookie at all,
    so logout would leave a live session behind."""
    manager = SessionManager(secret="s" * 32, cookie_path="/admin")
    response = Response()
    manager.clear_session_cookie(response)
    assert "Path=/admin" in _cookie_line(response, "taskq_session")


def _oidc_config(**overrides: Any) -> Any:
    from taskq.web.admin.auth import OIDCAuthConfig

    kwargs: dict[str, Any] = {
        "issuer": "https://issuer.example/v2.0",
        "client_id": "cid",
        "client_secret": "sec",
        "redirect_uri": "https://app.example/admin/callback",
        "session_secret": "s" * 32,
    }
    kwargs.update(overrides)
    return OIDCAuthConfig(**kwargs)


@pytest.mark.oidc
def test_oidc_warns_when_any_authenticated_tenant_user_gets_admin(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """``allowed_groups`` empty means completing SSO against the tenant is the
    whole authorization check - intentional, but the operator must be told."""
    pytest.importorskip("authlib")
    from taskq.web.admin.auth import create_oidc_auth

    create_oidc_auth(_oidc_config(), base_path="/admin")

    events = [e for e in structlog_capture if e.get("event") == "admin-sso-no-group-allowlist"]
    assert events, [e.get("event") for e in structlog_capture]
    assert events[0]["log_level"] == "warning"


@pytest.mark.oidc
def test_oidc_does_not_warn_when_an_allowlist_is_configured(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    pytest.importorskip("authlib")
    from taskq.web.admin.auth import create_oidc_auth

    create_oidc_auth(
        _oidc_config(group_claim="groups", allowed_groups=frozenset({"admins"})),
        base_path="/admin",
    )

    events = [e for e in structlog_capture if e.get("event") == "admin-sso-no-group-allowlist"]
    assert not events, events


def _saml_config(**overrides: Any) -> Any:
    from taskq.web.admin.auth import SAMLAuthConfig

    kwargs: dict[str, Any] = {
        "entity_id": "sp",
        "acs_url": "https://app.example/admin/callback",
        "idp_entity_id": "idp",
        "idp_sso_url": "https://idp.example/sso",
        "idp_x509_cert": "cert",
        "session_secret": "s" * 32,
    }
    kwargs.update(overrides)
    return SAMLAuthConfig(**kwargs)


@pytest.mark.saml
def test_saml_warns_when_any_authenticated_tenant_user_gets_admin(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    pytest.importorskip("onelogin.saml2")
    from taskq.web.admin.auth import create_saml_auth

    create_saml_auth(_saml_config(), base_path="/admin")

    events = [e for e in structlog_capture if e.get("event") == "admin-sso-no-group-allowlist"]
    assert events, [e.get("event") for e in structlog_capture]


@pytest.mark.oidc
def test_sso_session_cookie_is_scoped_to_the_admin_mount(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """End-to-end: the backend factory must propagate ``base_path`` into the
    session cookie's ``Path``."""
    pytest.importorskip("authlib")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin.auth import create_oidc_auth
    from taskq.web.admin.auth._session import (  # pyright: ignore[reportPrivateUsage]  # Why: the token derivation is the behaviour under test and is not re-exported.
        logout_csrf_token,
    )

    bundle = create_oidc_auth(_oidc_config(), base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    client = TestClient(app)
    session_cookie = _crafted_session_cookie()
    client.cookies.set("taskq_session", session_cookie)

    response = client.post(
        "/admin/logout",
        data={"csrf_token": logout_csrf_token("s" * 32, session_cookie)},
        follow_redirects=False,
    )

    lines = [line for line in response.headers.get_list("set-cookie") if "taskq_session" in line]
    assert lines, response.headers.get_list("set-cookie")
    assert "Path=/admin" in lines[0], lines[0]


# ── logout is a POST with a session-bound CSRF token, on both backends ────


def _crafted_session_cookie() -> str:
    """A valid signed session-cookie value for the shared test secret."""
    manager = SessionManager(secret="s" * 32)
    response = Response()
    manager.set_session_cookie(response, _CLAIMS)
    value = next(
        (line for line in response.raw_headers if line[0].lower() == b"set-cookie"),
        (b"", b""),
    )[1].decode()
    return value.split(";", 1)[0].split("=", 1)[1]


def _logout_pins_for(
    app: Any,
    *,
    base_path: str = "/admin",
) -> None:
    """Shared logout hardening assertions for one backend's mounted router.

    A forced top-level navigation is a GET and would clear the admin
    session on both backends without the CSRF gate; the pins below hold
    either backend to the same
    contract, which is why they live with the shared session machinery's
    tests rather than in one backend's family.
    """
    from fastapi.testclient import TestClient

    from taskq.web.admin.auth._session import (  # pyright: ignore[reportPrivateUsage]  # Why: the token derivation is the behaviour under test and is not re-exported.
        logout_csrf_token,
    )

    client = TestClient(app)
    session_cookie = _crafted_session_cookie()
    client.cookies.set("taskq_session", session_cookie)

    # GET, the shape a forced top-level navigation produces, is refused.
    got = client.get(f"{base_path}/logout", follow_redirects=False)
    assert got.status_code == 405, got.status_code
    assert not any("taskq_session=" in header for header in got.headers.get_list("set-cookie")), (
        "the refused GET still cleared the session cookie"
    )

    # POST without the token, with an empty/wrong token, or with non-ASCII
    # input is refused with 403 (never a 500 from hmac.compare_digest).
    client = TestClient(app, raise_server_exceptions=False)
    client.cookies.set("taskq_session", session_cookie)
    for data in ({}, {"csrf_token": ""}, {"csrf_token": "0" * 64}, {"csrf_token": "café"}):
        posted = client.post(f"{base_path}/logout", data=data, follow_redirects=False)
        assert posted.status_code == 403, (data, posted.status_code)
        assert not any(
            "taskq_session=" in header for header in posted.headers.get_list("set-cookie")
        ), f"POST with {data or 'no token'} still cleared the session cookie"

    # POST with the token derived from the live session clears it, on the
    # session cookie's own path.
    token = logout_csrf_token("s" * 32, session_cookie)
    posted = client.post(
        f"{base_path}/logout",
        data={"csrf_token": token},
        follow_redirects=False,
    )
    assert posted.status_code == 302, posted.status_code
    cleared = [
        header
        for header in posted.headers.get_list("set-cookie")
        if header.startswith("taskq_session=")
    ]
    assert cleared, "the accepted POST cleared no session cookie"
    line = cleared[0].lower()
    assert "max-age=0" in line or "expires=" in line, cleared[0]
    assert f"path={base_path}" in line, cleared[0]


@pytest.mark.oidc
def test_oidc_logout_is_post_with_a_session_bound_csrf_token() -> None:
    pytest.importorskip("authlib")
    from fastapi import FastAPI

    from taskq.web.admin.auth import create_oidc_auth

    bundle = create_oidc_auth(_oidc_config(), base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    _logout_pins_for(app)


@pytest.mark.saml
def test_saml_logout_is_post_with_a_session_bound_csrf_token() -> None:
    pytest.importorskip("onelogin.saml2")
    from fastapi import FastAPI

    from taskq.web.admin.auth import create_saml_auth

    bundle = create_saml_auth(_saml_config(), base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    _logout_pins_for(app)


# ── logout body bounds and deterministic form closure, on both backends ──


class _TrackingChunkStream(httpx.AsyncByteStream):
    """Chunked request body that records how many chunks the server pulled."""

    def __init__(self, chunks: Sequence[bytes]) -> None:
        self._chunks = list(chunks)
        self._index = 0

    @property
    def chunks_read(self) -> int:
        return self._index

    def __aiter__(self) -> "_TrackingChunkStream":
        return self

    async def __anext__(self) -> bytes:
        if self._index >= len(self._chunks):
            raise StopAsyncIteration
        chunk = self._chunks[self._index]
        self._index += 1
        return chunk

    async def aclose(self) -> None:
        return None


def _oversized_urlencoded_body() -> bytes:
    """Four 512 KiB fields (~2 MiB total) so Starlette's per-part default does not trigger."""
    field = "a" * (512 * 1024)
    return "&".join(f"f{i}={field}" for i in range(4)).encode("ascii")


def _oversized_chunked_urlencoded() -> list[bytes]:
    """Thirty-two 64 KiB chunks (~2 MiB total) without Content-Length."""
    chunk = b"a" * (64 * 1024)
    return [b"f0=" + chunk, *(f"&f{i}=".encode("ascii") + chunk for i in range(1, 32))]


def _oversized_multipart_body() -> tuple[str, bytes]:
    """Multipart upload carrying a 2 MiB file part."""
    boundary = "----taskqlogoutboundary"
    body = (
        (
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="file"; filename="oversized.bin"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode("ascii")
        + (b"x" * (2 * 1024 * 1024))
        + f"\r\n--{boundary}--\r\n".encode("ascii")
    )
    return f"multipart/form-data; boundary={boundary}", body


def _make_oidc_app() -> Any:
    pytest.importorskip("authlib")
    from fastapi import FastAPI

    from taskq.web.admin.auth import create_oidc_auth

    bundle = create_oidc_auth(_oidc_config(), base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    return app


def _make_saml_app() -> Any:
    pytest.importorskip("onelogin.saml2")
    from fastapi import FastAPI

    from taskq.web.admin.auth import create_saml_auth

    bundle = create_saml_auth(_saml_config(), base_path="/admin")
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    return app


async def _assert_logout_rejects_oversized_urlencoded(app: Any) -> None:
    session_cookie = _crafted_session_cookie()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/admin/logout",
            content=_oversized_urlencoded_body(),
            headers={
                "content-type": "application/x-www-form-urlencoded",
                "cookie": f"taskq_session={session_cookie}",
            },
            follow_redirects=False,
        )
    assert resp.status_code == 413


async def _assert_logout_rejects_oversized_chunked(app: Any) -> None:
    session_cookie = _crafted_session_cookie()
    chunks = _oversized_chunked_urlencoded()
    stream = _TrackingChunkStream(chunks)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        request = httpx.Request(
            "POST",
            "http://test/admin/logout",
            headers=[
                ("content-type", "application/x-www-form-urlencoded"),
                ("cookie", f"taskq_session={session_cookie}"),
            ],
            stream=stream,
        )
        resp = await client.send(request, follow_redirects=False)
    assert resp.status_code == 413
    assert stream.chunks_read < len(chunks)


async def _assert_logout_rejects_oversized_multipart(app: Any) -> None:
    session_cookie = _crafted_session_cookie()
    content_type, body = _oversized_multipart_body()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/admin/logout",
            content=body,
            headers={
                "content-type": content_type,
                "cookie": f"taskq_session={session_cookie}",
            },
            follow_redirects=False,
        )
    assert resp.status_code == 413


async def _assert_logout_closes_parsed_multipart_form(
    app: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from taskq.web.admin.auth._session import (  # pyright: ignore[reportPrivateUsage]  # Why: the token derivation is the behaviour under test and is not re-exported.
        logout_csrf_token,
    )

    session_cookie = _crafted_session_cookie()
    valid_token = logout_csrf_token("s" * 32, session_cookie)
    created: list[UploadFile] = []
    original_init = UploadFile.__init__

    def _track_upload(self: UploadFile, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        created.append(self)

    monkeypatch.setattr(UploadFile, "__init__", _track_upload)

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Failure exit path (mismatched CSRF token).
            failure_resp = await client.post(
                "/admin/logout",
                data={"csrf_token": "0" * 64},
                files={"attachment": ("note.txt", b"small-content", "text/plain")},
                headers={"cookie": f"taskq_session={session_cookie}"},
                follow_redirects=False,
            )
            assert failure_resp.status_code == 403, failure_resp.status_code
            assert created, "no multipart upload was parsed, so the closure check passed vacuously"
            assert all(upload.file.closed for upload in created), (
                "parsed multipart upload handles leaked on logout error exit"
            )

            # Success exit path (valid CSRF token).
            uploads_before_success = len(created)
            success_resp = await client.post(
                "/admin/logout",
                data={"csrf_token": valid_token},
                files={"attachment": ("note.txt", b"small-content", "text/plain")},
                headers={"cookie": f"taskq_session={session_cookie}"},
                follow_redirects=False,
            )
            assert success_resp.status_code == 302, success_resp.status_code
            assert len(created) > uploads_before_success, (
                "the success request parsed no multipart upload, so its closure check was vacuous"
            )
            assert all(upload.file.closed for upload in created), (
                "parsed multipart upload handles leaked on logout success exit"
            )
    finally:
        for upload in created:
            if not upload.file.closed:
                await upload.close()


@pytest.mark.saml
async def test_saml_logout_rejects_oversized_urlencoded_body_with_413() -> None:
    await _assert_logout_rejects_oversized_urlencoded(_make_saml_app())


@pytest.mark.saml
async def test_saml_logout_rejects_oversized_chunked_body_with_413_before_full_parse() -> None:
    await _assert_logout_rejects_oversized_chunked(_make_saml_app())


@pytest.mark.saml
async def test_saml_logout_rejects_oversized_multipart_body_with_413() -> None:
    await _assert_logout_rejects_oversized_multipart(_make_saml_app())


@pytest.mark.saml
async def test_saml_logout_closes_parsed_multipart_form_on_every_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _assert_logout_closes_parsed_multipart_form(_make_saml_app(), monkeypatch)


@pytest.mark.oidc
async def test_oidc_logout_rejects_oversized_urlencoded_body_with_413() -> None:
    await _assert_logout_rejects_oversized_urlencoded(_make_oidc_app())


@pytest.mark.oidc
async def test_oidc_logout_rejects_oversized_chunked_body_with_413_before_full_parse() -> None:
    await _assert_logout_rejects_oversized_chunked(_make_oidc_app())


@pytest.mark.oidc
async def test_oidc_logout_rejects_oversized_multipart_body_with_413() -> None:
    await _assert_logout_rejects_oversized_multipart(_make_oidc_app())


@pytest.mark.oidc
async def test_oidc_logout_closes_parsed_multipart_form_on_every_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _assert_logout_closes_parsed_multipart_form(_make_oidc_app(), monkeypatch)


async def _assert_forged_session_cookie_logout_reads_no_body(app: Any) -> None:
    """A forged session cookie is refused with 403 before any body byte is
    read, whether the body declares an oversized length or streams chunked."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        shapes: list[tuple[list[tuple[str, str]], _TrackingChunkStream]] = [
            # Oversized declared Content-Length with a one-chunk stream.
            ([("content-length", str(2 * 1024 * 1024))], _TrackingChunkStream([b"csrf_token=x"])),
            # No declaration; the bytes only arrive if the server pulls them.
            ([], _TrackingChunkStream([b"csrf_token=", b"a" * 64])),
        ]
        for extra_headers, stream in shapes:
            request = httpx.Request(
                "POST",
                "http://test/admin/logout",
                headers=[
                    ("content-type", "application/x-www-form-urlencoded"),
                    ("cookie", "taskq_session=forged-not-signed-value"),
                    *extra_headers,
                ],
                stream=stream,
            )
            resp = await client.send(request, follow_redirects=False)
            assert resp.status_code == 403, (extra_headers, resp.status_code)
            assert stream.chunks_read == 0, extra_headers


@pytest.mark.saml
async def test_saml_logout_with_forged_session_cookie_reads_no_body_bytes() -> None:
    await _assert_forged_session_cookie_logout_reads_no_body(_make_saml_app())


@pytest.mark.oidc
async def test_oidc_logout_with_forged_session_cookie_reads_no_body_bytes() -> None:
    await _assert_forged_session_cookie_logout_reads_no_body(_make_oidc_app())

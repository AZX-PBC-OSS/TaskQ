"""Protocol-agnostic SSO session core: signed cookies, identity, auth dependency.

This module owns the parts shared by both the OIDC and SAML backends:

* :class:`IdentityClaims`, normalized identity regardless of which protocol
  produced it.
* :class:`AuthBundle`, the router + dependency pair returned by each backend
  factory.
* :class:`SessionManager`, stateless signed-cookie session via
  ``itsdangerous.URLSafeTimedSerializer`` (no Redis/DB dependency).
* :func:`create_auth_dependency`, the FastAPI dependency that gates every
  admin route on a valid session cookie and the optional group allowlist.

Importing this module does **not** require ``itsdangerous``; the dependency is
imported lazily inside :class:`SessionManager` so that ``AuthBundle`` and
``IdentityClaims`` (pure-stdlib dataclasses) remain importable without any SSO
extra installed.
"""

from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from hashlib import sha256
from hmac import new as _hmac_new
from typing import Any, NoReturn

import structlog
from fastapi import HTTPException, Request
from fastapi.responses import RedirectResponse, Response

from taskq._token_auth import ascii_tokens_match
from taskq.web._body import bounded_body_request, validate_content_length
from taskq.web.admin._auth_redirect import validate_same_origin_path

__all__ = [
    "SESSION_COOKIE_NAME",
    "AuthBundle",
    "IdentityClaims",
    "SessionManager",
    "ascii_tokens_match",
    "create_auth_dependency",
    "create_session_verifier",
    "current_sso_logout_token",
    "logout_csrf_token",
    "require_logout_csrf",
    "warn_if_no_group_allowlist",
]
SESSION_COOKIE_NAME: str = "taskq_session"

logger = structlog.get_logger("taskq.web.admin.auth")

_LOGOUT_CSRF_PURPOSE: bytes = b"taskq-logout-csrf:"

# Total request-body and form-parser bounds for the shared logout POST. A
# legitimate logout form is one ~75-byte csrf_token field; 16 KiB leaves two
# orders of magnitude of headroom while keeping the public POST tightly
# bounded on both SSO backends. max_files stays a small positive bound (not
# 0) so a multipart logout still parses and closes deterministically instead
# of failing before FormData creation; the total byte cap does the bounding.
_LOGOUT_MAX_BODY_BYTES: int = 16_384
_LOGOUT_MAX_FIELDS: int = 16
_LOGOUT_MAX_FILES: int = 10

# Armed by the auth dependency on every authenticated request and read by the
# Jinja global of the same name in the admin chrome: the base template renders
# the Sign out control only when a token is present, which is exactly when a
# live sso session is. A ContextVar rather than a per-route context key so a
# new page route cannot forget it - one forgotten key is one page whose Sign
# out button silently posts without a token.
_sso_logout_token: ContextVar[str] = ContextVar("taskq-sso-logout-token", default="")


def current_sso_logout_token() -> str:
    """The per-request logout CSRF token, or ``""`` when no SSO session is live.

    Registered as a Jinja global (``sso_logout_token``) by the admin router
    factory; the base template calls it to decide whether the Sign out
    control renders at all.
    """
    return _sso_logout_token.get()


def logout_csrf_token(session_secret: str, session_cookie: str) -> str:
    """Derive the logout CSRF token for one live session.

    An HMAC of the session-cookie value under ``session_secret``. The token is
    therefore bound to the very session it can end: it is void the moment the
    session ends (a fresh login mints a fresh value), it cannot be forged
    without ``session_secret``, and it is never sent anywhere but the admin
    page of the browser that owns the session. A cross-site attacker has
    neither the cookie (HttpOnly, SameSite=Lax) nor the secret, so a forced
    form POST cannot carry a valid token either.
    """
    return _hmac_new(
        session_secret.encode(), _LOGOUT_CSRF_PURPOSE + session_cookie.encode(), sha256
    ).hexdigest()


async def require_logout_csrf(request: Request, session_manager: "SessionManager") -> None:
    """Gate a POST on a live session and its matching logout CSRF token.

    Both SSO backends call this from their ``POST /logout`` handler. Fails
    closed with 403: no session cookie (there is nothing to end, and serving
    a success shape to an unauthenticated probe teaches nothing), a cookie
    whose signature or expiry does not verify, or a missing/mismatched
    token. The token 403 names the remedy the action doors' CSRF refusals
    carry (the 403 loop's other carrier: submit → 403 → submit → 403,
    forever, read as a bug) — the page's token is stale; a fresh page fixes
    it.

    The credential gate runs before any body work, and the form parse is
    bounded: a missing, forged, or expired cookie is refused with zero body
    bytes read, and a body over the logout cap is refused with 413 before
    the form parser buffers the whole body. The parsed form is closed deterministically
    on every exit.
    """
    cookie = request.cookies.get(session_manager.cookie_name)
    if not cookie or session_manager.verify_session_cookie(cookie) is None:
        raise HTTPException(status_code=403, detail="logout requires an active session")
    validate_content_length(request, _LOGOUT_MAX_BODY_BYTES)
    bounded_request = bounded_body_request(request, _LOGOUT_MAX_BODY_BYTES)
    async with bounded_request.form(
        max_files=_LOGOUT_MAX_FILES,
        max_fields=_LOGOUT_MAX_FIELDS,
        max_part_size=_LOGOUT_MAX_BODY_BYTES,
    ) as form:
        submitted = form.get("csrf_token")
    expected = logout_csrf_token(session_manager.secret, cookie)
    if not ascii_tokens_match(submitted, expected):
        raise HTTPException(
            status_code=403,
            detail="logout CSRF token missing or mismatched — the page's token "
            "is stale — reload the page and submit again",
        )


def error_redirect(base_path: str) -> RedirectResponse:
    """Redirect back to the admin base path with a generic authentication error."""
    return RedirectResponse(url=f"{base_path}?error=authentication+failed", status_code=302)


def _logout_route(  # pyright: ignore[reportUnusedFunction]  # Why: registered by both sso factories (saml.py, oidc.py) via their router decorators — the same checker-invisible registration the previous per-factory handlers carried.
    session_manager: "SessionManager",
    base_path: str,
) -> Callable[[Request], Awaitable[Response]]:
    """The POST /logout route handler both SSO backends register: gate
    the POST on the live session and its logout CSRF token, then clear
    the session cookie and redirect to the admin base. One body for
    both protocols — the gate cannot be forgotten at a factory, the
    handler is the gate."""

    async def logout(request: Request) -> Response:
        # POST + the session-bound CSRF token (shared
        # require_logout_csrf): a forced top-level navigation is a GET
        # and cannot clear an admin session, and a cross-site form POST
        # carries neither the session cookie it must derive the token
        # from (HttpOnly, SameSite=Lax) nor the secret.
        await require_logout_csrf(request, session_manager)
        response = RedirectResponse(url=base_path or "/", status_code=302)
        session_manager.clear_session_cookie(response)
        return response

    return logout


def warn_if_no_group_allowlist(backend: str, allowed_groups: frozenset[str]) -> None:
    """Warn when completing SSO is by itself enough to reach the admin UI.

    An empty ``allowed_groups`` is documented and intentional -- the default is
    deliberately unchanged -- but it makes the authorization check "did you
    finish SSO against this tenant?", which in a large directory is close to
    everyone. Mirrors the loud ``admin-ui-no-auth`` warning: an operator who
    did not choose this should not have to read the source to discover it.
    """
    if allowed_groups:
        return
    logger.warning(
        "admin-sso-no-group-allowlist",
        backend=backend,
        detail=(
            "allowed_groups is empty, so every identity that completes SSO "
            "against this IdP can read and act on the TaskQ UI - no particular "
            "group membership is required. This is the documented default, not "
            "a failure. Set allowed_groups (together with group_claim / "
            "group_attribute so the claim is actually read) to restrict the UI "
            "to an operations group; an identity outside it then gets 403 "
            "Forbidden on every admin request."
        ),
    )


@dataclass(frozen=True)
class IdentityClaims:
    """Normalized identity, regardless of which protocol produced it."""

    subject: str
    email: str | None
    groups: frozenset[str]
    raw: Mapping[str, Any]


@dataclass(frozen=True)
class AuthBundle:
    """Returned by each SSO backend factory.

    ``router`` carries the login/callback/logout (and SAML metadata) routes ,
    mount it at the admin router's ``base_path``.  ``dependency`` is the
    FastAPI dependency to pass to ``create_router(auth_dependency=...)``.
    """

    router: Any
    dependency: Callable[..., Any]


@dataclass
class SessionManager:
    """Stateless signed-cookie session backed by itsdangerous.

    Cookie payload stores only ``subject``, ``email``, and ``groups`` (as a
    sorted list), no raw tokens/assertions, no PII beyond what the allowlist
    check needs.  Cookie flags: ``httponly``, ``secure`` (configurable for
    local http dev), ``samesite="lax"``, ``path`` (scoped to the admin mount).
    """

    # Why repr=False: the cookie-signing key is a credential (whoever holds
    # it can forge session cookies); the default dataclass repr would print
    # it into any log or debugger that reprs the manager. field() adds no
    # default, so positional/keyword construction is unchanged - the same
    # pattern _serializer already uses below.
    secret: str = field(repr=False)
    max_age_seconds: int = 28800
    secure_cookie: bool = True
    cookie_name: str = SESSION_COOKIE_NAME
    # Why not "/": an admin session cookie scoped to the whole origin is
    # handed to every unrelated route of the host application that mounts the
    # admin UI. The backend factories set this to their ``base_path`` so the
    # cookie is only ever sent where it is actually read.
    cookie_path: str = "/"
    _serializer: Any = field(default=None, repr=False)
    # The secret the current _serializer was built with; verify_session_cookie
    # compares it against self.secret per verification so a rotated secret
    # (``manager.secret = ...``) is picked up without rebuilding the manager
    # or the router -- the long-lived SSE re-check  holds the manager
    # object a live stream captured at router construction, so a lazy rebuild
    # here is the only path a rotation has to the already-streaming session.
    _serializer_secret: str = field(default="", repr=False)

    def __post_init__(self) -> None:
        if not self.secret:
            raise ValueError("session_secret must be a non-empty string")
        try:
            from itsdangerous import URLSafeTimedSerializer
        except ImportError as exc:  # pragma: no cover - exercised only without extra
            raise ImportError(
                "itsdangerous is required for SSO sessions. "
                "Install it with: pip install 'taskq-py[oidc]' or 'taskq-py[saml]'"
            ) from exc
        object.__setattr__(
            self, "_serializer", URLSafeTimedSerializer(self.secret, salt="taskq-session")
        )
        object.__setattr__(self, "_serializer_secret", self.secret)

    def create_session_cookie(self, claims: IdentityClaims) -> str:
        """Sign and return the cookie value for *claims*."""
        payload: dict[str, Any] = {
            "sub": claims.subject,
            "email": claims.email,
            "groups": sorted(claims.groups),
        }
        return str(self._serializer.dumps(payload))

    def verify_session_cookie(self, cookie: str) -> IdentityClaims | None:
        """Verify signature + expiry; return claims or ``None`` on any failure."""
        from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

        # Rotation-aware: a live SSE stream's re-check  runs this method
        # on the manager object it captured at router construction. If the
        # operator rotated the secret by assigning ``manager.secret``, the
        # serializer built at construction still holds the old key, and the
        # old cookies keep verifying forever -- the rotation invalidates
        # nothing that is already streaming. Rebuilding lazily when the
        # secret drifted makes the next tick fail the stale cookie, which is
        # exactly the "rotating session_secret invalidates all sessions at
        # once" contract. Comparing the two operator-supplied secrets is not
        # a timing oracle: an attacker controls neither value.
        serializer = self._serializer
        if serializer is None or self._serializer_secret != self.secret:
            serializer = URLSafeTimedSerializer(self.secret, salt="taskq-session")
            object.__setattr__(self, "_serializer", serializer)
            object.__setattr__(self, "_serializer_secret", self.secret)
        try:
            payload = serializer.loads(cookie, max_age=self.max_age_seconds)
        except (BadSignature, SignatureExpired):
            return None
        if not isinstance(payload, dict):
            return None
        subject = payload.get("sub")
        if not isinstance(subject, str):
            return None
        email = payload.get("email")
        if email is not None and not isinstance(email, str):
            email = None
        raw_groups = payload.get("groups", [])
        if not isinstance(raw_groups, list):
            raw_groups = []
        groups = frozenset(str(g) for g in raw_groups)
        return IdentityClaims(
            subject=subject,
            email=email,
            groups=groups,
            raw=dict(payload),
        )

    def set_session_cookie(self, response: Response, claims: IdentityClaims) -> None:
        """Set the session cookie on *response* with the configured flags."""
        response.set_cookie(
            self.cookie_name,
            self.create_session_cookie(claims),
            max_age=self.max_age_seconds,
            path=self.cookie_path,
            httponly=True,
            secure=self.secure_cookie,
            samesite="lax",
        )

    def clear_session_cookie(self, response: Response) -> None:
        """Clear (expire) the session cookie on *response*."""
        response.delete_cookie(
            self.cookie_name,
            path=self.cookie_path,
            httponly=True,
            secure=self.secure_cookie,
            samesite="lax",
        )


def _accepts_html(request: Request) -> bool:
    accept = request.headers.get("accept", "")
    return "text/html" in accept


def _unauthorized(request: Request, login_path: str) -> NoReturn:
    """Raise 401 (API or htmx request) or redirect to *login_path* (browser navigation).

    The redirect is uncacheable: it is answered per caller, and a shared cache
    that stored it would replay the hand-off to a browser whose session has
    since changed. ``HX-Request: true`` requests always get ``401`` even when
    ``Accept: text/html`` is present, so htmx does not transparently follow a
    ``302`` and swap a login page into the polled container.
    """
    if _accepts_html(request) and request.headers.get("hx-request", "").lower() != "true":
        raise HTTPException(
            status_code=302,
            headers={"location": login_path, "cache-control": "no-store"},
        )
    raise HTTPException(status_code=401, detail="not authenticated")


def create_session_verifier(
    session_manager: SessionManager,
    allowed_groups: frozenset[str] = frozenset(),
) -> Callable[[Request], Awaitable[bool]]:
    """Build the session re-check that long-lived SSE streams re-invoke .

    A stream that authenticates only at request acceptance keeps delivering
    frames after its session is invalidated. The routers that own such streams
    (the per-job progress SSE bridge and the admin SSE endpoints) re-invoke
    this callable before the first frame and at each stream's poll/keepalive
    cadence, and close the stream when it answers ``False``.

    The check is the same one the auth dependency runs per request -- cookie
    signature, ``max_age_seconds`` expiry, and the group allowlist -- so all
    three invalidation paths end a live stream: rotating ``session_secret``,
    the session ageing out, and ``allowed_groups`` no longer intersecting the
    identity's groups. A stateless signed-cookie session has no server-side
    revocation list; this re-check covers exactly what the per-request check
    covers, at the stream's tick cadence.

    Cost and reach, stated exactly: the check consults NOTHING but the
    request's cookie bytes -- no session store, no database, no IdP round
    trip -- so server-side revocation of a still-validly-signed,
    still-unexpired cookie is impossible by construction, and a tick costs
    one signature verification (microseconds), not a query. Rotation is read
    per call from ``session_manager.secret``: assigning a new secret ends
    every live stream within one tick, but a secret restored to its old
    value within one tick re-validates the streams it briefly ended -- that
    one-tick re-validation window is inherent to a stateless cookie design
    and is not closed by a store the code does not consult.
    """

    async def _verify(request: Request) -> bool:
        cookie = request.cookies.get(session_manager.cookie_name)
        if cookie is None:
            return False
        claims = session_manager.verify_session_cookie(cookie)
        if claims is None:
            return False
        return not (allowed_groups and allowed_groups.isdisjoint(claims.groups))

    return _verify


def create_auth_dependency(
    session_manager: SessionManager,
    allowed_groups: frozenset[str] = frozenset(),
    *,
    login_path: str = "/login",
) -> Callable[..., Any]:
    """Build a FastAPI dependency that gates routes on a valid SSO session.

    Reads the session cookie, verifies signature + expiry, re-checks the group
    allowlist (in case ``allowed_groups`` changed since the cookie was issued),
    and refuses with ``HTTPException`` if invalid: a browser navigation without
    a session is redirected to *login_path*, an API client without a session
    gets 401, and an authenticated identity outside ``allowed_groups`` gets 403
    for every client.

    The group mismatch is deliberately not a redirect: the caller has already
    completed SSO, so sending them back to the IdP logs them in again and
    returns them to the same refusal - a redirect loop with no way out. 403 is
    the honest answer, and the deployment's admin UI surface renders it as
    "Access denied".

    *login_path* must be a same-origin absolute path (raises ``ValueError``
    otherwise).
    """
    login_path = validate_same_origin_path(login_path, param_name="login_path")

    async def _dependency(request: Request) -> IdentityClaims:
        cookie = request.cookies.get(session_manager.cookie_name)
        if cookie is None:
            _unauthorized(request, login_path)
        claims = session_manager.verify_session_cookie(cookie)
        if claims is None:
            _unauthorized(request, login_path)
        if allowed_groups and allowed_groups.isdisjoint(claims.groups):
            raise HTTPException(status_code=403, detail="not authorized")
        # Arm the admin chrome's Sign out control for this request: the token
        # is derived from the live session cookie value, so it ends with the
        # session and cannot be computed by any origin that cannot read the
        # HttpOnly cookie.
        _sso_logout_token.set(logout_csrf_token(session_manager.secret, cookie))
        return claims

    # The re-check long-lived SSE streams re-invoke : same session
    # inputs as this dependency, exposed as an attribute so
    # create_router(auth_dependency=...) can derive it without a second
    # parameter every host must remember to pass.
    cast_to_any: Any = _dependency
    cast_to_any.session_verifier = create_session_verifier(session_manager, allowed_groups)
    return _dependency

"""Neutral bearer-token auth dependency for embeddable web routers.

Depends only on FastAPI and the stdlib-only helpers in :mod:`taskq._token_auth`,
so a lightweight router can require bearer authentication without importing the
admin UI package (and the Jinja2/humanize dependencies it carries).
"""

from collections.abc import Callable
from typing import Annotated, Any

from fastapi import HTTPException, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from taskq._token_auth import validate_bearer_token_value, verify_bearer_authorization

__all__ = ["token_auth"]

_bearer_scheme = HTTPBearer(auto_error=False)
_BearerCredentials = Annotated[HTTPAuthorizationCredentials | None, Security(_bearer_scheme)]


def token_auth(
    expected_token: str,
    *,
    field_name: str = "expected_token",
) -> Callable[..., Any]:
    """Build a FastAPI dependency that validates a bearer token.

    Raises :class:`ValueError` if *expected_token* is empty, non-ASCII, or
    contains whitespace or ASCII control characters (matching the workgroup
    supervisor health listener's startup validation so secrets with trailing
    newlines fail fast instead of booting into permanent ``401`` responses).

    Both the FastAPI dependency and its ``session_verifier`` re-check (invoked
    by long-lived SSE streams before the first frame and at each stream's
    poll/keepalive cadence) enforce identical constant-time verification and
    fail closed on duplicate ``Authorization`` headers.
    """
    validate_bearer_token_value(expected_token, field_name=field_name)

    async def _dependency(
        request: Request,
        _credentials: _BearerCredentials = None,
    ) -> str:
        # Keep Security(_bearer_scheme) so OpenAPI documents Bearer auth, while
        # verifying the full Authorization header list via the shared helper so
        # duplicate or malformed headers fail closed.
        if not verify_bearer_authorization(
            request.headers.getlist("authorization"), expected_token
        ):
            raise HTTPException(
                status_code=401,
                detail="invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return "authenticated"

    async def _verify(request: Request) -> bool:
        return verify_bearer_authorization(request.headers.getlist("authorization"), expected_token)

    cast_to_any: Any = _dependency
    cast_to_any.session_verifier = _verify
    return _dependency

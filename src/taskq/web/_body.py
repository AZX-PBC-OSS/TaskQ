"""The shared request-body boundary for TaskQ's public POST routes.

The JSON surfaces (enqueue and fork) enforce the same contract before a body
byte is parsed: one JSON ``Content-Type``, one decimal ``Content-Length``
within the configured byte limit, and a bounded streaming read that refuses
overflow the moment it happens. The SSO form surfaces (the SAML callback and
the shared logout route) reuse the ``Content-Length`` and bounded-read rules
around Starlette's form parser. The fork routes additionally share the
idempotency-key rule (the visible-ASCII, 1-128 character nonce that scopes a
retry-safe fork request). The helpers here raise typed
:class:`HTTPException`\\s whose dict details carry an ``error`` code, so each
surface's own exception handler re-emits them in its established error
envelope.
"""

from __future__ import annotations

import re
from typing import Final

from fastapi import HTTPException
from starlette.requests import Request
from starlette.types import Message

__all__ = [
    "body_too_large_error",
    "bounded_body_request",
    "single_idempotency_key_header",
    "validate_content_length",
    "validate_idempotency_key",
    "validate_json_post_headers",
]

_BODY_TOO_LARGE_DETAIL: Final[str] = "request body exceeds the configured limit"
_INVALID_CONTENT_LENGTH_DETAIL: Final[str] = "Content-Length must be a single non-negative integer"
_DUPLICATE_IDEMPOTENCY_KEY_DETAIL: Final[str] = "multiple Idempotency-Key headers were supplied"
_IDEMPOTENCY_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[\x21-\x7e]{1,128}$")


def _is_json_media_type(value: str) -> bool:
    media_type = value.split(";", 1)[0].strip().lower()
    if media_type == "application/json":
        return True
    return (
        media_type.startswith("application/")
        and media_type.endswith("+json")
        and len(media_type) > len("application/+json")
    )


def _error_detail(error: str, detail: str, **extra: object) -> object:
    content: dict[str, object] = {"error": error, "detail": detail}
    content.update(extra)
    return content


def body_too_large_error(max_body_bytes: int) -> HTTPException:
    """The shared 413 refusal carrying the configured byte limit in its dict detail.

    Surfaces whose error envelope is a structured dict (such as enqueue) emit
    ``max_body_bytes`` directly; string-detail surfaces (such as runs) flatten
    to the ``detail`` message.
    """
    return HTTPException(
        status_code=413,
        detail=_error_detail(
            "payload_too_large", _BODY_TOO_LARGE_DETAIL, max_body_bytes=max_body_bytes
        ),
    )


def single_idempotency_key_header(
    request: Request,
    *,
    fallback: str | None = None,
) -> str | None:
    """Return the single ``Idempotency-Key`` header value, or refuse duplicates with 400.

    Returns *fallback* when no ``Idempotency-Key`` header is present. Multiple
    headers are always refused rather than silently taking the first value.
    """
    header_values = request.headers.getlist("idempotency-key")
    if len(header_values) > 1:
        raise HTTPException(
            status_code=400,
            detail=_error_detail("conflicting_idempotency_key", _DUPLICATE_IDEMPOTENCY_KEY_DETAIL),
        )
    if header_values:
        return header_values[0]
    return fallback


def validate_content_length(request: Request, max_body_bytes: int) -> None:
    """Refuse a malformed or oversized-declaration ``Content-Length``.

    Raises 400 for a duplicated or non-decimal ``Content-Length`` and 413
    for a declared length over *max_body_bytes*, both before a single body
    byte is read. A missing header is accepted: the bounded streaming read
    enforces the same limit chunk by chunk.
    """
    content_lengths = request.headers.getlist("content-length")
    if content_lengths:
        if len(content_lengths) != 1:
            raise HTTPException(
                status_code=400,
                detail=_error_detail("invalid_request", _INVALID_CONTENT_LENGTH_DETAIL),
            )
        raw_length = content_lengths[0]
        if not raw_length or not raw_length.isascii() or not raw_length.isdigit():
            raise HTTPException(
                status_code=400,
                detail=_error_detail("invalid_request", _INVALID_CONTENT_LENGTH_DETAIL),
            )
        # Compare normalized decimal strings instead of calling int() on a
        # very large header. Python rejects conversions above its digit
        # limit, which would otherwise turn a plain oversized declaration
        # into a 500 instead of the required 413.
        normalized_length = raw_length.lstrip("0") or "0"
        max_length = str(max_body_bytes)
        if len(normalized_length) > len(max_length) or (
            len(normalized_length) == len(max_length) and normalized_length > max_length
        ):
            raise body_too_large_error(max_body_bytes)


def validate_json_post_headers(request: Request, max_body_bytes: int) -> None:
    """Refuse a non-JSON or oversized-declaration POST before reading the body.

    Raises 415 for a missing or non-JSON ``Content-Type``, 400 for a
    malformed or duplicated ``Content-Length``, and 413 for a declared
    length over *max_body_bytes*.
    """
    content_types = request.headers.getlist("content-type")
    if len(content_types) != 1 or not _is_json_media_type(content_types[0]):
        raise HTTPException(
            status_code=415,
            detail=_error_detail("unsupported_media_type", "Content-Type must be application/json"),
        )

    validate_content_length(request, max_body_bytes)


def validate_idempotency_key(raw: str | None, *, what: str) -> str:
    """Refuse a missing or malformed idempotency key with a 400.

    *what* names the request slot the key arrived in (for example
    ``"Idempotency-Key header"`` or ``"idempotency_key form field"``); the
    accepted shape (1 to 128 visible ASCII characters, no control
    characters) is the one rule both fork surfaces share.
    """
    if raw is None:
        raise HTTPException(status_code=400, detail=f"{what} is required")
    if _IDEMPOTENCY_KEY_RE.fullmatch(raw) is None:
        raise HTTPException(
            status_code=400,
            detail=f"{what} must be 1 to 128 visible ASCII characters with no control characters",
        )
    return raw


def bounded_body_request(request: Request, max_body_bytes: int) -> Request:
    """Wrap *request* so body reads count bytes and refuse overflow with 413.

    When an earlier dependency or middleware already buffered the body on
    *request*, enforces *max_body_bytes* against that cached buffer and
    replays it once instead of awaiting an already-drained ASGI receive
    channel. Otherwise streams from ``request.receive`` and refuses on the
    first byte past *max_body_bytes*, so an oversized body is never buffered
    whole. Returns a fresh view over the same scope; the original request
    stays untouched.
    """
    raw_receive = request.receive
    cached_body = getattr(request, "_body", None)
    if isinstance(cached_body, bytes):
        if len(cached_body) > max_body_bytes:
            raise body_too_large_error(max_body_bytes)
        replayed = False

        async def replay_receive() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": cached_body, "more_body": False}
            return await raw_receive()

        return Request(request.scope, receive=replay_receive)

    if getattr(request, "_stream_consumed", False):
        raise RuntimeError("Stream consumed")

    received_bytes = 0

    async def bounded_receive() -> Message:
        nonlocal received_bytes
        message = await raw_receive()
        if message["type"] == "http.request":
            received_bytes += len(message.get("body", b""))
            if received_bytes > max_body_bytes:
                raise body_too_large_error(max_body_bytes)
        return message

    return Request(request.scope, receive=bounded_receive)

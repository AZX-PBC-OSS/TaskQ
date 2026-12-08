"""Stdlib-only constant-time bearer-token verification.

Shared by the worker/workgroup HTTP health transport (which cannot import
FastAPI) and the admin web auth layer so both enforce identical constant-time
ASCII comparison semantics without duplicating security-sensitive logic.
"""

from collections.abc import Sequence
from hmac import compare_digest

__all__ = [
    "ascii_tokens_match",
    "validate_bearer_token_value",
    "verify_bearer_authorization",
]


def validate_bearer_token_value(token: str, *, field_name: str) -> str:
    """Validate that a configured bearer token can actually be presented over HTTP.

    Matches :func:`verify_bearer_authorization`: rejects empty strings, non-ASCII
    characters, ASCII horizontal whitespace (SP / HTAB), ASCII control characters
    (``0x00``-``0x1F``), and DEL (``0x7F``) so an invisible secret typo such as a
    trailing newline from a mounted secret file fails fast at startup/validation
    instead of booting into permanent ``401`` responses. Never echoes *token* in
    the error message.
    """
    if not token:
        raise ValueError(f"{field_name} must be a non-empty ASCII bearer token")
    if not token.isascii():
        raise ValueError(
            f"{field_name} must contain only ASCII characters "
            "(non-ASCII characters cannot be presented in an Authorization: Bearer header)"
        )
    if any(ch in (" ", "\t") for ch in token):
        raise ValueError(
            f"{field_name} must not contain spaces or tabs "
            "(SP/HTAB cannot be presented in an Authorization: Bearer header)"
        )
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in token):
        raise ValueError(
            f"{field_name} must not contain ASCII control characters or DEL "
            "(0x00-0x1F and 0x7F cannot be presented in an Authorization: Bearer header)"
        )
    return token


def ascii_tokens_match(presented: object, expected: str) -> bool:
    """Constant-time compare a caller-supplied ASCII token against *expected*.

    ``hmac.compare_digest`` raises ``TypeError`` on non-ASCII ``str`` inputs;
    rejecting non-ASCII or empty values up front turns malformed caller input
    into a clean mismatch instead of an unhandled server error.
    """
    return (
        isinstance(presented, str)
        and bool(presented)
        and bool(expected)
        and presented.isascii()
        and expected.isascii()
        and compare_digest(presented, expected)
    )


def verify_bearer_authorization(
    authorization_values: Sequence[str],
    expected_token: str,
) -> bool:
    """Validate parsed ``Authorization`` header value(s) against *expected_token*.

    Fails closed when:
    - *expected_token* is empty or non-ASCII;
    - zero or multiple ``Authorization`` headers were sent (never picks one
      or comma-joins duplicates);
    - the header contains control characters, uses a non-Bearer scheme, is
      missing a token, or contains trailing whitespace-separated tokens; or
    - the presented token does not match *expected_token* in constant time.
    """
    if not expected_token or not expected_token.isascii():
        return False
    if len(authorization_values) != 1:
        return False
    raw = authorization_values[0].strip(" \t")
    if not raw or not raw.isascii():
        return False
    if any((ord(ch) < 0x20 and ch != "\t") or ord(ch) == 0x7F for ch in raw):
        return False
    # Split scheme and token on ASCII horizontal whitespace (SP / HTAB) without
    # splitting on vertical whitespace or accepting extra space-separated tokens.
    scheme, sep, rest = raw.partition(" ")
    if not sep:
        scheme, sep, rest = raw.partition("\t")
    if not sep:
        return False
    if scheme.lower() != "bearer":
        return False
    presented = rest.strip(" \t")
    if not presented or any(ch in (" ", "\t") for ch in presented):
        return False
    return ascii_tokens_match(presented, expected_token)

"""Stdlib-only constant-time bearer-token verification.

Shared by the worker/workgroup HTTP health transport (which cannot import
FastAPI) and the admin web auth layer so both enforce identical constant-time
ASCII comparison semantics without duplicating security-sensitive logic.
"""

from collections.abc import Sequence
from hmac import compare_digest

__all__ = ["ascii_tokens_match", "verify_bearer_authorization"]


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

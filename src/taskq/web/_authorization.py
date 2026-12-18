"""Shared fail-closed authorization invocation helpers for web routers.

Every public web router applies the same safety contract to its host-supplied
authorization hooks: hooks must be async callables, each invocation is bounded
by a timeout, only an exact ``True`` result permits access, host
``HTTPException`` instances propagate intact, and unexpected failures are
classified separately from timeouts so a caller can fail closed with the right
HTTP status.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from starlette.exceptions import HTTPException as StarletteHTTPException

__all__ = [
    "AuthAllowed",
    "AuthDenied",
    "AuthFailed",
    "AuthHttpError",
    "AuthOutcome",
    "AuthTimedOut",
    "evaluate_authorization",
    "is_async_callable",
]


def is_async_callable(obj: object) -> bool:
    """Return ``True`` when *obj* is a coroutine function or async callable object."""
    if not callable(obj):
        return False
    target: object = obj
    while isinstance(target, functools.partial):
        target = target.func
    if inspect.iscoroutinefunction(target):
        return True
    if inspect.isfunction(target) or inspect.ismethod(target) or inspect.isclass(target):
        return False
    return inspect.iscoroutinefunction(type(target).__call__)


@dataclass(frozen=True, slots=True)
class AuthAllowed:
    """The hook returned exactly ``True``."""


@dataclass(frozen=True, slots=True)
class AuthDenied:
    """The hook returned a non-``True`` value."""


@dataclass(frozen=True, slots=True)
class AuthHttpError:
    """The hook raised an HTTP exception (FastAPI or Starlette)."""

    exc: StarletteHTTPException


@dataclass(frozen=True, slots=True)
class AuthTimedOut:
    """The invocation outlived TaskQ's timeout bound."""

    timeout_seconds: float


@dataclass(frozen=True, slots=True)
class AuthFailed:
    """The hook raised an unexpected exception, or a host-raised timeout."""

    exc: Exception


type AuthOutcome = AuthAllowed | AuthDenied | AuthHttpError | AuthTimedOut | AuthFailed


async def evaluate_authorization(
    check: Callable[[], Awaitable[bool]],
    *,
    timeout_secs: float,
) -> AuthOutcome:
    """Invoke *check* under *timeout_secs* and classify the outcome.

    Only an exact ``True`` result permits access; host ``HTTPException``
    instances are captured intact; expiry of TaskQ's timeout bound is
    distinguished from a host-raised ``TimeoutError`` via
    ``timeout_cm.expired()``; any other ``Exception`` (including a host-raised
    ``TimeoutError``) is classified as an unexpected failure; and
    ``BaseException`` (including ``asyncio.CancelledError``) propagates
    unchanged.
    """
    timeout_cm = asyncio.timeout(timeout_secs)
    try:
        async with timeout_cm:
            result: object = await check()
    except StarletteHTTPException as exc:
        return AuthHttpError(exc=exc)
    except TimeoutError as exc:
        if timeout_cm.expired():
            return AuthTimedOut(timeout_seconds=timeout_secs)
        return AuthFailed(exc=exc)
    except Exception as exc:
        return AuthFailed(exc=exc)

    return AuthAllowed() if result is True else AuthDenied()

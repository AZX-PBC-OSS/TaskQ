"""Plumbing shared by the ``taskq`` operator command modules.

Five things more than one command module needs and none of them may own
alone: the short-lived client a write command runs on, the credential-provider
refusal a command renders, the duration grammar the
time-valued flags accept, the audit principal a write records, and the display
rule for a job's retry budget.

This lives outside :mod:`taskq.cli` so a second command module (the
``taskq dlq`` group in :mod:`taskq._cli_dlq`) can share them without
importing the CLI module back. Two copies of the client close discipline
would be two places to remember the bounded-teardown rule, and two copies
of the duration grammar would be two grammars.
"""

from __future__ import annotations

import contextlib
import os
import re
from collections.abc import AsyncGenerator, Callable
from datetime import timedelta
from typing import Final, NoReturn

import typer

from taskq.auth import (
    CredentialProviderResolutionError,
    PgCredentialProvider,
    RedisCredentialProvider,
    resolve_pg_credential_provider,
    resolve_redis_credential_provider,
)
from taskq.backend._protocol import parse_retry_kind
from taskq.client import TaskQ
from taskq.settings import TaskQSettings

__all__ = [
    "cli_client",
    "cli_principal",
    "duration_flag",
    "format_max_attempts",
    "load_pg_credential_provider",
    "load_redis_credential_provider",
]

_DURATION_RE: Final = re.compile(r"(\d+)([smhdw]?)")
_UNIT_SECONDS: Final[dict[str, int]] = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
}


@contextlib.asynccontextmanager
async def cli_client(settings: TaskQSettings) -> AsyncGenerator[TaskQ, None]:
    """Open a short-lived client for one operator command, close it after.

    A whole client for one command is heavier than the read commands'
    single ``asyncpg.connect``: the write paths run on the backend, and
    the backend is pool-shaped (its drain batches on pooled connections,
    its NOTIFY targets a dispatcher pool). One command's lifetime bounds
    the cost; the pool stays at the client's small defaults.

    The ``finally`` is the whole teardown contract: an open that fails
    after acquiring a resource, a refusal, a backend error, and a
    ``typer.Exit`` all leave through it, and :meth:`TaskQ.close` bounds
    the pool close itself.
    """
    tq = TaskQ(dsn=str(settings.pg_dsn), schema=settings.schema_name)
    try:
        await tq.open()
        yield tq
    finally:
        await tq.close()


def load_pg_credential_provider(ref: str, *, option: str) -> PgCredentialProvider | None:
    """Resolve a ``--pg-credential-provider`` style ref for one CLI command.

    Returns ``None`` when the ref selects static DSN authentication
    deliberately (``taskq.auth:USE_STATIC_CREDENTIALS``). Every unsafe shape -
    an unresolvable ref, a factory that raised, an object without the protocol
    method, or a factory that returned ``None`` - becomes the operator-facing
    stderr line this command's flag names and exit 1. A credential path that
    degraded silently would authenticate with a static password and look
    healthy until the first reconnect after the deploy.
    """
    return _resolve_cli_provider(ref, option=option, resolve=resolve_pg_credential_provider)


def load_redis_credential_provider(ref: str, *, option: str) -> RedisCredentialProvider | None:
    """Resolve a ``--redis-credential-provider`` style ref; see
    :func:`load_pg_credential_provider`."""
    return _resolve_cli_provider(ref, option=option, resolve=resolve_redis_credential_provider)


def _resolve_cli_provider[ProviderT](
    ref: str, *, option: str, resolve: Callable[[str], ProviderT | None]
) -> ProviderT | None:
    try:
        return resolve(ref)
    except CredentialProviderResolutionError as exc:
        typer.echo(f"{option}: {exc}", err=True)
        raise typer.Exit(code=1) from None


def duration_flag(text: str, *, flag: str) -> timedelta:
    """Parse a time-valued flag: ``45`` (seconds), ``30m``, ``2h``, ``7d``, ``2w``.

    The one grammar behind ``--older-than`` and ``--time-budget``, so the
    two flags cannot accept different durations. On anything else it
    prints the reason to stderr and exits 1 — a bad flag value is a usage
    error at the door, never a traceback or a silently ignored bound.

    A regex-valid duration can still outrun ``timedelta``'s own range
    (``999999999999999w``): the multiplication is exact, the constructor
    is what overflows, so that magnitude is rejected with the same
    one-line usage error rather than letting the ``OverflowError`` escape.
    """
    match = _DURATION_RE.fullmatch(text.strip())
    if match is None:
        _reject_duration(text, flag, reason="expected e.g. 45, 30m, 2h, 7d, 2w")
    seconds = int(match.group(1)) * _UNIT_SECONDS[match.group(2) or "s"]
    try:
        return timedelta(seconds=seconds)
    except OverflowError:
        _reject_duration(text, flag, reason="the duration is too large")


def _reject_duration(text: str, flag: str, *, reason: str) -> NoReturn:
    typer.echo(f"invalid {flag} duration: {text!r} ({reason})", err=True)
    raise typer.Exit(code=1)


def cli_principal() -> str:
    """Resolve the CLI audit principal from ``os.getuid()`` via ``pwd``,
    never from environment variables. ``getpass.getuser()`` reads
    ``LOGNAME``/``USER`` first, which lets the calling shell spoof the
    audit principal. The uid is attested by the kernel; if the uid has no
    passwd entry (e.g. inside a container), fall back to ``uid<N>``."""
    try:
        import pwd

        name = pwd.getpwuid(os.getuid()).pw_name
    except (ImportError, KeyError):
        name = f"uid{os.getuid()}"
    return f"cli:{name}"


def format_max_attempts(max_attempts: int, retry_kind: str) -> str:
    """The ``max_attempts`` display for a job row.

    Under ``retry_kind='indefinite'`` the stored ceiling is inert, the retry
    path never consults it, so printing the number would claim a budget the
    job does not carry. Render the inertness instead, the same framing the
    retries guide gives the field on an indefinite job.
    """
    if parse_retry_kind(retry_kind) == "indefinite":
        return "— (indefinite)"
    return str(max_attempts)

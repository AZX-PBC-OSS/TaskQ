"""Plumbing shared by the ``taskq`` operator command modules.

The scoped Postgres adapters every read/write command runs on
(:func:`cli_pg_connection`, :func:`cli_client`), the one
``--pg-credential-provider`` option they share, the credential-provider
refusal a command renders, the duration grammar the time-valued flags
accept, the audit principal a write records, and the display rule for a
job's retry budget.

This lives outside :mod:`taskq.cli` so a second command module (the
``taskq dlq`` group in :mod:`taskq._cli_dlq`) can share them without
importing the CLI module back. Two copies of the connection close
discipline would be two places to remember the bounded-teardown rule, and
two copies of the duration grammar would be two grammars.
"""

from __future__ import annotations

import contextlib
import os
import re
from collections.abc import AsyncGenerator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Annotated, Final, NoReturn

import asyncpg
import typer

from taskq._bounded_open import open_within_connect_budget
from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded, close_provider_bounded
from taskq.auth import (
    CredentialProviderResolutionError,
    PgCredentialProvider,
    RedisCredentialProvider,
    make_dedicated_conn_factory,
    resolve_pg_credential_provider,
    resolve_redis_credential_provider,
)
from taskq.backend._protocol import parse_retry_kind
from taskq.client import TaskQ
from taskq.connections import direct_tls_kwargs
from taskq.settings import TaskQSettings

__all__ = [
    "PgCredentialProviderOption",
    "cli_client",
    "cli_pg_connection",
    "cli_pg_provider",
    "cli_principal",
    "duration_flag",
    "format_max_attempts",
    "load_cli_settings",
    "load_pg_credential_provider",
    "load_redis_credential_provider",
    "resolve_provider_ref",
]

_DURATION_RE: Final = re.compile(r"(\d+)([smhdw]?)")
_UNIT_SECONDS: Final[dict[str, int]] = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
}


PgCredentialProviderOption = Annotated[
    str | None,
    typer.Option(
        "--pg-credential-provider",
        help="Module:attr reference to a PgCredentialProvider (e.g. "
        "myapp.auth:make_provider). The command's Postgres connections "
        "authenticate through it instead of the DSN's static password. Use "
        "taskq.auth:USE_STATIC_CREDENTIALS to keep the static DSN "
        "deliberately. Overrides TASKQ_PG_CREDENTIAL_PROVIDER.",
    ),
]
"""The ``--pg-credential-provider`` flag shared by the scoped-adapter leaf
commands, declared once so the flag, its help, and its env-var precedence
cannot drift between command groups."""


@contextlib.asynccontextmanager
async def cli_pg_connection(
    settings: TaskQSettings,
    *,
    close_label: str,
    dsn: str | None = None,
    pg_provider_ref: str | None = None,
) -> AsyncGenerator[asyncpg.Connection, None]:
    """Open one command's Postgres connection, close it and its provider after.

    The read commands' whole connection lifecycle. *pg_provider_ref* is the
    leaf command's ``--pg-credential-provider`` value, falling back to
    ``TASKQ_PG_CREDENTIAL_PROVIDER`` when omitted; a ref resolving to
    ``taskq.auth:USE_STATIC_CREDENTIALS`` (deliberately) or no ref at all
    keeps the static DSN path.

    Neither path carries a per-query ``command_timeout``: migration DDL may
    legitimately outlast any short query budget, and switching authentication
    must not also switch the connection's query bound.

    *close_label* names the command in the bounded-close log events, so a
    teardown that times out says which command's connection hung.

    Teardown is LIFO on the calling loop: the connection closes first (it
    was authenticated by a credential the provider issued), the provider
    last, which is the order that matters for a provider holding a session
    or an expiring lease. :class:`~contextlib.AsyncExitStack` is what makes
    that hold on all four exits - success, an exception, a ``typer.Exit``
    refusal, and cancellation.

    The credential fetch happens inside the factory, before asyncpg sees
    the DSN, so it is bounded here by ``pg_connect_timeout`` - the same
    budget the TCP/TLS handshake gets. Without it a hung token endpoint
    parks the command for as long as the endpoint takes to answer.
    """
    target = dsn if dsn is not None else str(settings.pg_dsn)
    provider = cli_pg_provider(settings, pg_provider_ref)
    async with AsyncExitStack() as stack:
        # Pushed first, so it unwinds last: everything built through the
        # provider is down before the credential source is released.
        if provider is not None:
            stack.push_async_callback(
                close_provider_bounded, provider, close_label, CLOSE_TIMEOUT_SECS
            )
        if provider is None:
            # The operator's TLS mode, applied - and its sslmode conflict
            # rejected - in this one place for every read command.
            conn = await asyncpg.connect(
                target,
                timeout=settings.pg_connect_timeout,
                **direct_tls_kwargs(settings.pg_direct_tls, dsn=target),
            )
        else:
            conn = await open_within_connect_budget(
                make_dedicated_conn_factory(
                    target,
                    provider,
                    connect_timeout=settings.pg_connect_timeout,
                    direct_tls=settings.pg_direct_tls,
                )(),
                budget=settings.pg_connect_timeout,
            )
        stack.push_async_callback(close_conn_bounded, conn, close_label, CLOSE_TIMEOUT_SECS)
        yield conn


@contextlib.asynccontextmanager
async def cli_client(
    settings: TaskQSettings, *, pg_provider_ref: str | None = None
) -> AsyncGenerator[TaskQ, None]:
    """Open a short-lived client for one operator command, close it after.

    A whole client for one command is heavier than the read commands'
    single ``asyncpg.connect``: the write paths run on the backend, and
    the backend is pool-shaped (its drain batches on pooled connections,
    its NOTIFY targets a dispatcher pool). One command's lifetime bounds
    the cost; the pool stays at the client's small defaults.

    *pg_provider_ref* carries the same flag/env/static precedence as
    :func:`cli_pg_connection`. The exit stack is the whole teardown
    contract: the client closes first (registered before the open, so a
    partially opened client still releases whatever it built) and the
    provider closes last, on success, an exception, a ``typer.Exit``, and
    cancellation alike.

    A provider-backed open is bounded by ``pg_connect_timeout`` rather than
    ``TaskQ.open``'s reload budget: the credential fetch is the first thing
    the factory does, so a hung token endpoint would otherwise outlast the
    operator's configured connect budget by its full duration.
    """
    provider = cli_pg_provider(settings, pg_provider_ref)
    async with AsyncExitStack() as stack:
        if provider is not None:
            stack.push_async_callback(
                close_provider_bounded, provider, "cli-client", CLOSE_TIMEOUT_SECS
            )
        tq = TaskQ(dsn=str(settings.pg_dsn), schema=settings.schema_name, pg_provider=provider)
        stack.push_async_callback(tq.close)
        if provider is None:
            await tq.open()
        else:
            await open_within_connect_budget(tq.open(), budget=settings.pg_connect_timeout)
        yield tq


def load_cli_settings[SettingsT: TaskQSettings](
    settings_type: type[SettingsT],
    *,
    pg_provider_ref: str | None = None,
    pg_dsn: str | None = None,
) -> SettingsT:
    """Load settings with explicit CLI values applied before validation.

    The provider flag participates in cross-field validation: a real provider
    refuses a pinned pool floor, while the literal static sentinel permits it.
    Validating the environment before applying the flag would reject the
    winning static configuration (or accept a winning real provider) instead.
    The ordinary env/.env cascade is resolved in one pass, then explicit CLI
    values replace their corresponding entries, exactly as the adapter later
    resolves the provider flag.
    """
    if pg_provider_ref is None and pg_dsn is None:
        return settings_type.load()

    from dotenvmodel.loading import get_env_var_name

    fields = settings_type.get_fields()
    env_names = [
        get_env_var_name(field_name, field_info.alias, settings_type.env_prefix)
        for field_name, (_field_type, field_info) in fields.items()
    ]
    overlay = settings_type.resolve_cascade_values(env_names)
    if pg_provider_ref is not None:
        provider_env = get_env_var_name(
            "pg_credential_provider",
            fields["pg_credential_provider"][1].alias,
            settings_type.env_prefix,
        )
        overlay[provider_env] = pg_provider_ref
    if pg_dsn is not None:
        dsn_env = get_env_var_name("pg_dsn", fields["pg_dsn"][1].alias, settings_type.env_prefix)
        overlay[dsn_env] = pg_dsn
    return settings_type.load_from_dict(overlay)


def resolve_provider_ref(flag: str | None, configured: str | None) -> str | None:
    """Resolve a credential-provider ref: the explicit CLI flag beats settings.

    The refs are ordinary settings, so they take part in dotenvmodel's
    ``.env`` cascade like everything else; an omitted flag defers to the
    configured value.
    """
    return flag if flag is not None else configured


def cli_pg_provider(
    settings: TaskQSettings, pg_provider_ref: str | None
) -> PgCredentialProvider | None:
    """The provider a scoped adapter opens through, or ``None`` for static auth."""
    ref = resolve_provider_ref(pg_provider_ref, settings.pg_credential_provider)
    if ref is None:
        return None
    return load_pg_credential_provider(ref, option="--pg-credential-provider")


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

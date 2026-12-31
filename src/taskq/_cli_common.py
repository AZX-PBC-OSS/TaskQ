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
from collections.abc import AsyncGenerator, Callable, Iterable, Mapping
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Annotated, Final, NoReturn

import asyncpg
import typer
from dotenvmodel import DotEnvModelError

from taskq._bounded_open import open_within_connect_budget
from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded, close_provider_bounded
from taskq._di._resolve import DIRegistryResolutionError, resolve_di_registry
from taskq._di.registry import ProviderRegistry
from taskq._text import PG_CREDENTIAL_PROVIDER_FLAG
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
from taskq.connections import direct_tls_kwargs, statement_cache_kwargs
from taskq.obs._redact_exc import safe_exception_message
from taskq.settings import TaskQSettings

__all__ = [
    "PgCredentialProviderOption",
    "cli_client",
    "cli_direct_dsn",
    "cli_pg_connection",
    "cli_pg_dsn",
    "cli_pg_provider",
    "cli_pg_target",
    "cli_principal",
    "duration_flag",
    "format_max_attempts",
    "load_cli_settings",
    "load_di_registry",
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
        PG_CREDENTIAL_PROVIDER_FLAG,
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


def cli_pg_target(
    settings: TaskQSettings, *, allow_pooled_fallback: bool = False
) -> tuple[str, bool]:
    """Resolve ``(dsn, used_direct)`` for a CLI command.

    Always prefers ``resolved_pg_dsn_direct`` whenever available
    (``TASKQ_PG_DSN_DIRECT`` over ``TASKQ_PG_DSN``). When *allow_pooled_fallback*
    is ``True`` and only ``TASKQ_PG_DSN_POOLED`` is configured (no direct or
    base DSN), falls back to ``resolved_pg_dsn_pooled`` with ``used_direct=False``;
    otherwise converts the refusal to a clean stderr message and
    ``typer.Exit(code=1)`` before any provider fetch or socket open.
    """
    try:
        return str(settings.resolved_pg_dsn_direct), True
    except ValueError as exc:
        if allow_pooled_fallback:
            return str(settings.resolved_pg_dsn_pooled), False
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None


def cli_pg_dsn(settings: TaskQSettings, *, allow_pooled_fallback: bool = False) -> str:
    """Resolve a CLI command's Postgres DSN.

    Delegates to :func:`cli_pg_target` and returns the selected DSN string.
    """
    dsn, _ = cli_pg_target(settings, allow_pooled_fallback=allow_pooled_fallback)
    return dsn


def cli_direct_dsn(settings: TaskQSettings) -> str:
    """Resolve the direct Postgres DSN for a session/DDL CLI command.

    Converts a pooled-only configuration refusal into a clean stderr error and
    ``typer.Exit(code=1)`` before any credential provider fetch or socket open.
    """
    return cli_pg_dsn(settings, allow_pooled_fallback=False)


@contextlib.asynccontextmanager
async def cli_pg_connection(
    settings: TaskQSettings,
    *,
    close_label: str,
    pg_provider_ref: str | None = None,
    allow_pooled_fallback: bool = False,
) -> AsyncGenerator[asyncpg.Connection, None]:
    """Open one command's Postgres connection, close it and its provider after.

    The read/DDL commands' whole connection lifecycle. *pg_provider_ref* is the
    leaf command's ``--pg-credential-provider`` value, falling back to
    ``TASKQ_PG_CREDENTIAL_PROVIDER`` when omitted; a ref resolving to
    ``taskq.auth:USE_STATIC_CREDENTIALS`` (deliberately) or no ref at all
    keeps the static DSN path.

    Resolves the target endpoint and role through :func:`cli_pg_target`
    (defaulting to strict direct resolution; non-session commands pass
    ``allow_pooled_fallback=True`` so pooled-only pods can still run them).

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
    target, used_direct = cli_pg_target(settings, allow_pooled_fallback=allow_pooled_fallback)
    stmt_kwargs = statement_cache_kwargs(settings, direct_role=used_direct)
    provider = cli_pg_provider(settings, pg_provider_ref)
    async with AsyncExitStack() as stack:
        # Pushed first, so it unwinds last: everything built through the
        # provider is down before the credential source is released.
        if provider is not None:
            stack.push_async_callback(
                close_provider_bounded, provider, close_label, CLOSE_TIMEOUT_SECS
            )
        if provider is None:
            # The operator's TLS mode and pooler-safe statement cache, applied
            # in this one place for every dedicated CLI connection.
            conn = await asyncpg.connect(
                target,
                timeout=settings.pg_connect_timeout,
                statement_cache_size=stmt_kwargs["statement_cache_size"],
                max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                **direct_tls_kwargs(settings.pg_direct_tls, dsn=target),
            )
        else:
            conn = await open_within_connect_budget(
                make_dedicated_conn_factory(
                    target,
                    provider,
                    connect_timeout=settings.pg_connect_timeout,
                    statement_cache_size=stmt_kwargs["statement_cache_size"],
                    max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                    max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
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
        tq = TaskQ(
            dsn=str(settings.resolved_pg_dsn_pooled),
            schema=settings.schema_name,
            pg_provider=provider,
        )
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
    overrides: Mapping[str, str | None] | None = None,
    field_names: Iterable[str] | None = None,
) -> SettingsT:
    """Load settings with explicit CLI values applied before validation.

    The provider flag participates in cross-field validation: a real provider
    refuses a pinned pool floor, while the literal static sentinel permits it.
    Validating the environment before applying the flag would reject the
    winning static configuration (or accept a winning real provider) instead.
    The ordinary env/.env cascade is resolved in one pass, then explicit CLI
    values replace their corresponding entries, exactly as the adapter later
    resolves the provider flag.

    When *pg_dsn* is passed (``--pg-dsn``), it replaces ``pg_dsn`` and clears
    any ambient ``pg_dsn_direct`` / ``pg_dsn_pooled`` entries from the overlay
    so the CLI flag unambiguously defeats split-DSN environment variables
    before direct-TLS and role validation run.

    Pass *field_names* to narrow the cascade to the subset of fields this
    command consumes so worker-only settings do not block non-worker commands.
    """
    merged_overrides: dict[str, str | None] = dict(overrides) if overrides is not None else {}
    if pg_provider_ref is not None:
        merged_overrides["pg_credential_provider"] = pg_provider_ref
    if pg_dsn is not None:
        merged_overrides["pg_dsn"] = pg_dsn
        merged_overrides["pg_dsn_direct"] = None
        merged_overrides["pg_dsn_pooled"] = None
    try:
        return settings_type.load_with_overrides(merged_overrides, field_names=field_names)
    except DotEnvModelError as exc:
        from taskq.obs._redact_exc import mask_credentials

        typer.echo(mask_credentials(str(exc)), err=True)
        raise typer.Exit(code=1) from None


def resolve_provider_ref(flag: str | None, configured: str | None) -> str | None:
    """Resolve an optional reference: the explicit CLI flag beats settings.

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
    ref: str,
    *,
    option: str,
    resolve: Callable[[str], ProviderT | None],
    error_types: type[Exception] | tuple[type[Exception], ...] = CredentialProviderResolutionError,
) -> ProviderT | None:
    try:
        return resolve(ref)
    except error_types as exc:
        typer.echo(f"{option}: {safe_exception_message(exc)}", err=True)
        raise typer.Exit(code=1) from None


def load_di_registry(ref: str, *, option: str) -> ProviderRegistry | None:
    """Resolve a ``--di-registry`` style ref for one CLI command.

    Returns ``None`` when the ref declares no application providers
    deliberately (``taskq.di:NO_DI_REGISTRY``). Every unsafe shape - an
    unresolvable or malformed ref, a bare class, a factory that raised or
    returned ``None``, an async factory, an already-sealed registry - becomes
    the operator-facing stderr line this command's flag names and exit 1. A
    worker that booted with the default providers instead would dispatch
    against a ``Clock``/pool/``ErrorReporter`` the application never chose and
    look healthy doing it.
    """
    return _resolve_cli_provider(
        ref,
        option=option,
        resolve=resolve_di_registry,
        error_types=DIRegistryResolutionError,
    )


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

"""Turning a held ``TaskQ`` client into the resources a web router reads.

An embedded host that already owns a :class:`taskq.client.TaskQ` instance
should not hand-wire the PostgreSQL pool, the Redis client, a readiness
check, and the schema the client already holds. :func:`client_pool_resolver`,
:func:`client_redis_resolver`, and :func:`client_pool_readiness` are exactly
the resolvers :func:`taskq.web.progress.create_router` and
:func:`taskq.web.runs.create_router` consume, so request entry, the mid-stream
resolution a credential rotation needs, and the fail-closed lifecycle gate all
read one live source instead of a snapshot taken at construction.

Two properties settle the shape:

- Construction reads ``client.schema`` only. The pool and the Redis handle are
  read per request, so a router built before ``await client.open()`` starts
  serving when the host opens the client, and one whose client is later closed
  fails closed until the host reopens a client whose provider ownership permits
  reopening. Nothing here copies a handle, closes one, or keeps one alive past
  its owner: the client owns its resources and this module only reads them.
- A closed client's accessors raise
  :class:`~taskq.exceptions.ClientNotOpenError`, and the single translation
  here is the web surfaces' own
  :class:`~taskq.web._readiness.AdminPoolUnavailableError`, which the progress
  router already answers as ``503 postgres_unavailable``. Every other
  exception propagates untouched, so an unrelated failure around the client is
  never reported as a lifecycle outage.

Importing this leaf pulls in no admin page module, no Jinja2, and no Redis
driver, so standalone router mounts stay free of the admin UI's dependencies.
"""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import asyncpg
from fastapi import Request

from taskq.constants import require_schema
from taskq.exceptions import ClientNotOpenError
from taskq.web._readiness import AdminPoolUnavailableError

if TYPE_CHECKING:
    # Why: the web package must stay importable without the TaskQ client (and
    # the worker it builds), so the client is named for typing only.
    from taskq.client import TaskQ

__all__ = [
    "client_pool_readiness",
    "client_pool_resolver",
    "client_redis_resolver",
    "reject_client_resource_conflicts",
    "resolve_client_schema",
]


def _client_not_open() -> AdminPoolUnavailableError:
    """The web surfaces' refusal for a client that was closed or never opened."""
    return AdminPoolUnavailableError(
        "the TaskQ client this web router was mounted with is not open, so its "
        "PostgreSQL pool and Redis client are unavailable: call TaskQ.open() before "
        "serving requests. A client closed after opening fails closed; reopen it only "
        "when its provider ownership permits reopening."
    )


def _live_pool(client: "TaskQ") -> asyncpg.Pool:
    """The client's live pool, with its lifecycle state translated once."""
    try:
        return client.pg_pool
    except ClientNotOpenError as exc:
        raise _client_not_open() from exc


def _live_redis(client: "TaskQ") -> Any:
    """The client's live Redis handle, with its lifecycle state translated once."""
    try:
        return client.redis_client
    except ClientNotOpenError as exc:
        raise _client_not_open() from exc


def reject_client_resource_conflicts(
    *,
    client: "TaskQ | None",
    pg_pool: asyncpg.Pool | None,
    redis_client: Any = None,
    resolve_pg_pool: Callable[..., Any] | None = None,
    resolve_redis_client: Callable[..., Any] | None = None,
    pool_readiness: Callable[..., Any] | None = None,
    resolve_schema: Callable[..., Any] | None = None,
    router_name: str = "progress",
    client_resources: str = "PostgreSQL pool, Redis client, schema, and live resolvers",
) -> None:
    """Refuse a client wired together with resources it already owns.

    The client is the single owner of its pool, its Redis handle, and its
    schema, and it rotates the live resource handles itself. A second source
    wired beside it would leave two live handles with no rule for which one the routes read,
    so a credential rotation would move half the surface and strand the other
    half. Saying so at construction, with every conflict named in one message
    and in a fixed order, tells the host at startup which arguments to drop.

    ``None`` is the omitted value rather than a conflict: a host forwarding an
    optional setting passes ``resolve_pg_pool=None`` and means nothing by it.
    """
    if client is None:
        return
    supplied = [
        name
        for name, value in (
            ("pg_pool", pg_pool),
            ("redis_client", redis_client),
            ("resolve_pg_pool", resolve_pg_pool),
            ("resolve_redis_client", resolve_redis_client),
            ("pool_readiness", pool_readiness),
            ("resolve_schema", resolve_schema),
        )
        if value is not None
    ]
    if supplied:
        raise ValueError(
            f"{router_name} create_router: client= supplies its own {client_resources}, "
            f"so passing {', '.join(supplied)} alongside it leaves two live resources "
            f"competing for the same {router_name} routes; drop the conflicting argument(s)"
        )


def resolve_client_schema(schema: str | None, client: "TaskQ | None", settings_schema: str) -> str:
    """The schema the routes agree on, validated as a SQL identifier.

    ``None`` is the omitted value: a client's own schema when one is given,
    otherwise the resolved settings' ``schema_name``. The client outranks the
    settings, because its pool, its enqueues, and its work all target the
    schema it was built with, so inheriting it is the only answer that keeps
    reads and writes together. An explicit schema that disagrees with the
    client is refused here rather than discovered from a route that reads one
    schema while the client writes another; an explicit schema that matches is
    a confirmation of the client's own.

    Shared by ``taskq.web.progress``, ``taskq.web.runs``, and
    ``taskq.web.admin`` so standalone and embedded mounts enforce one schema
    precedence rule without loading admin-only dependencies into standalone
    mounts.
    """
    if client is not None:
        if schema is not None and schema != client.schema:
            raise ValueError(
                f"schema={schema!r} does not match the TaskQ client's schema "
                f"{client.schema!r}; omit schema to inherit the client's"
            )
        return require_schema(client.schema)
    return require_schema(schema if schema is not None else settings_schema)


def client_pool_resolver(client: "TaskQ") -> Callable[[], asyncpg.Pool]:
    """Zero-argument live PostgreSQL resolver for a client-wired router.

    One resolver serves both ends of the contract: FastAPI calls it as the
    request's dependency, and a streaming route re-invokes it through the
    broker's live-resolution seam, so both read the pool the client holds right
    now. ``TaskQ.reload_credentials()`` swaps that pool, and every later call
    observes the replacement rather than the retired one.

    An open client always has a pool, so this never answers ``None``; a closed
    or not-yet-open client is the web surfaces' ``postgres_unavailable``
    refusal, chained from the client's lifecycle error so the cause stays
    attached. Any other exception propagates untouched.
    """

    def resolve() -> asyncpg.Pool:
        return _live_pool(client)

    return resolve


def client_redis_resolver(client: "TaskQ") -> Callable[[], Any]:
    """Zero-argument live Redis resolver for a client-wired router.

    ``None`` while the client is open means the client has no Redis
    configured. That is the progress routes' ``redis_not_configured`` answer,
    not an outage: the poll-state endpoint keeps serving and the stream route
    names the missing broker in its own machine envelope. A closed client is
    the same ``postgres_unavailable`` refusal the pool resolver raises, because
    the whole client surface is gone rather than one resource of it.
    """

    def resolve() -> Any:
        return _live_redis(client)

    return resolve


def client_pool_readiness(client: "TaskQ") -> Callable[[Request], bool]:
    """The per-keepalive liveness check a client-wired stream runs.

    An open client with a pool answers ``True``; a client the host closed (or
    never opened) answers ``False``, which ends an active stream at its next
    broker read without ``event: done``, leaving the browser to reconnect into
    the 503. The check is about the client's lifecycle, not about one handle,
    so it also covers a caller-supplied Redis client: a stream must not outlive
    the client merely because the host still owns the Redis handle it was
    handed.

    The request parameter is the ``pool_readiness`` shape the factory
    documents; a client's liveness needs nothing from the request.
    """

    def ready(request: Request) -> bool:
        try:
            _live_pool(client)
        except AdminPoolUnavailableError:
            return False
        return True

    return ready

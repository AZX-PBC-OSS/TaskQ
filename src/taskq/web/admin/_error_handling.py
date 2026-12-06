"""Admin error surfaces, scoped to the admin mount inside a host application.

Mounting the admin UI into a host FastAPI app must not choose that app's
exception behaviour: outside the admin base path a host route's failure has to
reach the handler the host registered (or Starlette's ``ServerErrorMiddleware``
as a plain 500), while inside it the admin renders its own branded 503/4xx
pages. :func:`install_admin_error_handlers` is that boundary.
"""

import inspect
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Protocol, cast

import asyncpg
import structlog
from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, Response
from jinja2 import Environment
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = structlog.get_logger("taskq.web.admin")

# Starlette's own handler shape, so a FastAPI/Starlette application's
# ``exception_handlers`` mapping satisfies this module's protocol.
type _ExceptionHandler = Callable[[Request, Exception], Response | Awaitable[Response]]
type _SyncExceptionHandler = Callable[[Request, Exception], Response]
type _AsyncExceptionHandler = Callable[[Request, Exception], Awaitable[Response]]

# Every renderer the admin installs is async; it renders a page or a JSON
# envelope, never offloading a synchronous callable of its own.
type _Renderer = Callable[[Request, Any], Awaitable[Response]]

# Where the host's genuine handlers and this module's installed wrappers are
# recorded on ``app.state``, so repeated installation reuses them.
_ERROR_HANDLER_STATE_ATTR: str = "taskq_exception_handlers"


class HostApplication(Protocol):
    """The host application surface admin error handling touches.

    Structural, so any FastAPI/Starlette application satisfies it without this
    module importing either application class.
    """

    @property
    def state(self) -> Any: ...

    @property
    def exception_handlers(self) -> Mapping[Any, _ExceptionHandler]: ...

    middleware_stack: Any

    def add_exception_handler(
        self, exc_class_or_status_code: int | type[Exception], handler: _ExceptionHandler
    ) -> None: ...

    def build_middleware_stack(self) -> Any:
        """Why: the handlers must land in the stack a request is actually served by."""
        ...


@dataclass
class _ExceptionHandlerInstallation:
    """The host's own exception handlers, and the wrappers installed over them.

    ``host_handlers`` mirrors the exception-type handlers the host app's
    ``ExceptionMiddleware`` dispatches, had the admin never installed
    anything: minus the ``Exception``/status-``500`` entries Starlette routes
    to ``ServerErrorMiddleware`` (a re-raise reaches those on its own) and
    minus integer status-code handlers (ExceptionMiddleware applies those
    before any handler registered under an exception type). ``installed``
    identifies this module's wrappers so a repeated installation replaces them
    instead of delegating through them, which would lose the host's handlers.
    """

    host_handlers: dict[Any, _ExceptionHandler] = field(
        default_factory=dict[Any, _ExceptionHandler]
    )
    installed: dict[Any, _ExceptionHandler] = field(default_factory=dict[Any, _ExceptionHandler])


# The Postgres-unreachable family: everything asyncpg raises when the database
# cannot be served (connection lost mid-flight, connect refused, the server not
# accepting connections, the connection cap), plus the socket-level shapes a
# dead host surfaces through. SQL-level errors (PostgresError proper) are not
# here: a bad query is a bug (500), not an outage (503).
_PG_UNAVAILABLE_FAMILY: tuple[type[BaseException], ...] = (
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.CannotConnectNowError,
    asyncpg.exceptions.TooManyConnectionsError,
    asyncpg.exceptions.InterfaceError,
    ConnectionError,
    OSError,
    TimeoutError,
)

_PG_UNAVAILABLE_DETAIL: str = "postgres_unavailable"

_RETRY_AFTER_SECS: str = "2"


def install_admin_error_handlers(
    app: HostApplication, *, base_path: str, templates: Environment
) -> None:
    """Install the admin's error surfaces on *app*, scoped to *base_path*.

    Outside the admin mount every wrapper delegates to the host's own handler
    for the exception, with Starlette's own lookup order, and re-raises when
    the host has none so the failure reaches ``ServerErrorMiddleware``.

    Repeated calls (a host that rebuilds its bundle, or re-runs its lifespan)
    replace the wrappers rather than stacking on them, keep the host's genuine
    handlers in force, and refresh the base path and templates the admin
    rendering uses.
    """
    installation = _installation_for(app)
    for exc_type, render in _admin_error_handlers(templates=templates, base_path=base_path).items():
        delegating = _delegating_handler(
            render, base_path=base_path, host_handlers=installation.host_handlers
        )
        app.add_exception_handler(exc_type, delegating)
        installation.installed[exc_type] = delegating
    # Starlette builds the middleware stack on the first scope the app is
    # handed, and a real server (uvicorn) hands it the lifespan scope before
    # the host's lifespan body - where this registration runs - has executed a
    # line. ExceptionMiddleware snapshots app.exception_handlers at build
    # time, so the handlers above are invisible to such a stack; rebuild it
    # when a scope already built it (before the first scope the first build
    # picks them up, and a rebuild also drops any previous wrappers).
    if app.middleware_stack is not None:
        app.middleware_stack = app.build_middleware_stack()


def _installation_for(app: HostApplication) -> _ExceptionHandlerInstallation:
    """The admin installation record for *app*, created on first use.

    A handler on the app that is not one of this module's wrappers is the
    host's - including one the host registered after a previous installation,
    which joins the snapshot so delegation keeps reaching it.
    """
    existing: Any = getattr(app.state, _ERROR_HANDLER_STATE_ATTR, None)
    if not isinstance(existing, _ExceptionHandlerInstallation):
        created = _ExceptionHandlerInstallation(
            host_handlers=_host_exception_handlers(app.exception_handlers)
        )
        setattr(app.state, _ERROR_HANDLER_STATE_ATTR, created)
        return created
    installation = existing
    for key, handler in app.exception_handlers.items():
        if installation.installed.get(key) is handler or _handled_before_admin_wrappers(key):
            continue
        installation.host_handlers[key] = handler
    return installation


def _handled_before_admin_wrappers(key: Any) -> bool:
    """Whether Starlette dispatches *key* itself, before any admin wrapper.

    ``Exception`` and status ``500`` are ``ServerErrorMiddleware``'s to run (a
    re-raise reaches them), and an integer status-code handler is applied by
    ``ExceptionMiddleware`` ahead of every exception-type handler - the admin's
    included - so none of them ever needs to be re-dispatched from here.
    """
    return isinstance(key, int) or key is Exception


def _host_exception_handlers(
    handlers: Mapping[Any, _ExceptionHandler],
) -> dict[Any, _ExceptionHandler]:
    """The host app's exception-type handlers this module may delegate to."""
    return {
        key: handler for key, handler in handlers.items() if not _handled_before_admin_wrappers(key)
    }


def _is_admin_request(request: Request, base_path: str) -> bool:
    """True when *request* targets the admin mount at *base_path*.

    A path-segment prefix, not a string prefix: mounted at ``/admin``, the
    host's sibling ``/administrator`` route is outside it and keeps the host's
    error handling. An empty base path is a root mount, where every request is
    the admin's.
    """
    if not base_path:
        return True
    path = request.url.path
    return path == base_path or path.startswith(f"{base_path}/")


def _delegating_handler(
    render: _Renderer,
    *,
    base_path: str,
    host_handlers: Mapping[Any, _ExceptionHandler],
) -> _AsyncExceptionHandler:
    """Wrap an admin renderer so it only answers requests inside the admin mount.

    Outside it the request belongs to the host: dispatch exactly as Starlette's
    ``ExceptionMiddleware`` would have against the host's own handlers, and
    re-raise when nothing matches. Re-raising carries no logging or other side
    effect on purpose - Starlette wraps both the route and the middleware
    level, so this function runs twice on that path, and only the admin branch
    may render or log.
    """

    async def handler(request: Request, exc: Exception) -> Response:
        if _is_admin_request(request, base_path):
            return await render(request, exc)
        prior = _host_handler_for(host_handlers, exc)
        if prior is None:
            raise exc
        return await _dispatch_to_host(prior, request, exc)

    return handler


def _host_handler_for(
    host_handlers: Mapping[Any, _ExceptionHandler], exc: Exception
) -> _ExceptionHandler | None:
    """The host handler Starlette would have picked for *exc*, if any.

    The first match walking ``type(exc).__mro__``, so a host handler for a
    superclass (``OSError``) answers a subclass failure (``TimeoutError``).
    """
    for exc_type in type(exc).__mro__:
        handler = host_handlers.get(exc_type)
        if handler is not None:
            return handler
    return None


async def _dispatch_to_host(
    handler: _ExceptionHandler, request: Request, exc: Exception
) -> Response:
    """Call a host handler the way Starlette does: await async, offload sync."""
    if _is_async_handler(handler):
        return await cast("_AsyncExceptionHandler", handler)(request, exc)
    return await run_in_threadpool(cast("_SyncExceptionHandler", handler), request, exc)


def _is_async_handler(handler: _ExceptionHandler) -> bool:
    """Whether *handler* is a coroutine function rather than a plain callable.

    Unwrap partials before the ``__call__`` check so a partial of an async
    callable object follows the same dispatch rule as the object itself.
    """
    unwrapped: object = handler
    while isinstance(unwrapped, partial):
        unwrapped = unwrapped.func
    return inspect.iscoroutinefunction(unwrapped) or (
        callable(unwrapped) and inspect.iscoroutinefunction(unwrapped.__call__)
    )


def _admin_error_handlers(*, templates: Environment, base_path: str) -> dict[Any, _Renderer]:
    """The admin's own error rendering, keyed by the exception each answers."""

    def _render_error(status: int, heading: str, message: str, *, retry: bool) -> HTMLResponse:
        html = templates.get_template("error.html").render(
            status_code=status,
            heading=heading,
            message=message,
            retry=retry,
        )
        return HTMLResponse(content=html, status_code=status)

    async def _pg_unavailable(request: Request, exc: BaseException) -> Response:
        # Only reached for admin requests (see _delegating_handler): a host
        # route's socket failure is the host's to log and answer.
        logger.warning(
            "admin-postgres-unavailable",
            error_type=type(exc).__name__,
            error=str(exc)[:200],
        )
        if not _error_wants_html(request, base_path):
            return JSONResponse(
                {"detail": _PG_UNAVAILABLE_DETAIL},
                status_code=503,
                headers={"Retry-After": _RETRY_AFTER_SECS},
            )
        response = _render_error(
            503,
            "The queue database is unreachable",
            "The admin pages read their live state from Postgres, and Postgres "
            "could not be reached. Nothing was lost - the pages come back on "
            "their own when the database does.",
            retry=True,
        )
        response.headers["Retry-After"] = "5"
        return response

    async def _http_exception(request: Request, exc: StarletteHTTPException) -> Response:
        if _error_wants_html(request, base_path):
            headings = {404: "Not found", 400: "Bad request", 422: "Invalid input"}
            return _render_error(
                exc.status_code,
                headings.get(exc.status_code, "Request refused"),
                str(exc.detail),
                retry=False,
            )
        return JSONResponse(
            {"detail": exc.detail}, status_code=exc.status_code, headers=exc.headers
        )

    async def _validation_error(request: Request, exc: RequestValidationError) -> Response:
        if _error_wants_html(request, base_path):
            summary = "; ".join(
                f"{'.'.join(str(loc) for loc in err.get('loc', []))}: {err.get('msg', 'invalid')}"
                for err in exc.errors()[:8]
            )
            return _render_error(
                422,
                "Invalid input",
                f"The request could not be parsed: {summary}",
                retry=False,
            )
        return JSONResponse({"detail": jsonable_encoder(exc.errors())}, status_code=422)

    handlers: dict[Any, _Renderer] = dict.fromkeys(_PG_UNAVAILABLE_FAMILY, _pg_unavailable)
    handlers[StarletteHTTPException] = _http_exception
    handlers[RequestValidationError] = _validation_error
    return handlers


def _error_wants_html(request: Request, base_path: str) -> bool:
    """True when an admin request is an operator (browser) hit on an admin page.

    The API-ish routes the admin surface itself ships (the API and progress
    bridges, the ``/jobs/count`` feed the header wires to, the SSE endpoints)
    always answer JSON - a script's error must stay
    machine-readable. Only admin requests reach this, so the mount prefix is
    removed before classifying the route: a host prefix such as ``/api/admin``
    does not turn every page below it into a machine endpoint.
    """
    path = request.url.path
    if base_path:
        path = path[len(base_path) :]
    if path.startswith(("/api/", "/jobs/api/", "/sse/")) or path == "/jobs/count":
        return False
    return "text/html" in request.headers.get("accept", "")

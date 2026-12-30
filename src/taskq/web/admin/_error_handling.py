"""Admin error surfaces, scoped to the admin mount inside a host application.

Mounting the admin UI into a host FastAPI app must not choose that app's
exception behaviour: outside the admin base path a host route's failure has to
reach the handler the host registered (or Starlette's ``ServerErrorMiddleware``
as a plain 500), while inside it the admin renders its own branded 503/4xx
pages. :func:`install_admin_error_handlers` is the app-level half of that
boundary; :class:`AdminErrorBoundaryRoute` is the route-level half, which runs
ahead of Starlette's MRO dispatch so a host's more specific handler cannot
answer an admin route's failure.
"""

import inspect
from collections.abc import Awaitable, Callable, Coroutine, Mapping, MutableMapping
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Protocol, cast
from urllib.parse import quote

import asyncpg
import structlog
from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from jinja2 import Environment
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

from taskq.obs import safe_str
from taskq.web._pg_errors import PG_UNAVAILABLE_EXCEPTIONS
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web._routing import HeadForGetRoute
from taskq.web.admin._auth_redirect import (
    AuthRedirects,
    MountPrefixCache,
    request_route_path,
    resolve_app_mount_prefix,
)
from taskq.web.admin._bounded_read import bounded_read_context
from taskq.web.admin._state import resolve_live_settings

logger = structlog.get_logger("taskq.web.admin")

# Starlette's own handler shape, so a host FastAPI application's
# ``exception_handlers`` mapping satisfies this module's protocol.
type _ExceptionHandler = Callable[[Request, Exception], Response | Awaitable[Response]]
type _SyncExceptionHandler = Callable[[Request, Exception], Response]
type _AsyncExceptionHandler = Callable[[Request, Exception], Awaitable[Response]]

# Every renderer the admin installs is async; it renders a page or a JSON
# envelope, never offloading a synchronous callable of its own.
type _Renderer = Callable[[Request, Any], Awaitable[Response]]

# Where this module's per-app installation record (the active mount and
# renderers, the installed wrappers, and the host's shadowed handlers) is
# recorded on ``app.state``, so repeated installation updates it in place.
_ERROR_HANDLER_STATE_ATTR: str = "taskq_exception_handlers"


class HostApplication(Protocol):
    """The host application surface admin error handling touches.

    Structural, so any FastAPI application satisfies it without this module
    importing the application class. FastAPI, unlike a bare ``Starlette()``
    app, populates ``exception_handlers`` with its default ``HTTPException``
    and ``RequestValidationError`` handlers - which is what makes this
    module's delegation outside the mount equivalent to the host's own
    dispatch. Bare Starlette is not an embedding target: ``create_router()``
    returns a FastAPI ``APIRouter`` meant for ``FastAPI.include_router``.
    """

    @property
    def state(self) -> Any: ...

    # Why mutable: removing an installation has no Starlette API, so uninstall
    # writes and deletes this plain dict directly. Starlette and FastAPI both
    # keep their handlers there.
    @property
    def exception_handlers(self) -> MutableMapping[Any, _ExceptionHandler]: ...

    middleware_stack: Any

    def add_exception_handler(
        self, exc_class_or_status_code: int | type[Exception], handler: _ExceptionHandler
    ) -> None: ...

    def build_middleware_stack(self) -> Any:
        """Why: the handlers must land in the stack a request is actually served by."""
        ...


@dataclass
class _ExceptionHandlerInstallation:
    """One host app's admin error-handler installation record.

    ``base_path``, ``index_route_name`` and ``renderers`` are the active admin
    mount, the route name that tells the boundary where the router sits inside
    its app, and its renderers: the installed wrappers read them at dispatch
    time, so a repeated ``setup_admin_state`` moves the mount and swaps the
    templates in place, without reinstalling anything. ``installed`` identifies the
    wrappers this module placed into ``app.exception_handlers``, so live
    lookup excludes them and repeated installation leaves in-force wrappers
    in place rather than delegating through them. ``prior_host_handlers``
    holds the pre-setup and subsequently shadowed host exception-type
    handlers - the slots the admin's wrappers displaced - minus the
    ``Exception``/status ``500`` entries Starlette routes to
    ``ServerErrorMiddleware`` (a re-raise reaches those on its own) and minus
    integer status-code handlers (``ExceptionMiddleware`` applies those
    before any handler registered under an exception type). While post-setup
    registrations remain live in ``app.exception_handlers`` they are composed
    from there at dispatch time; a later setup records any it is about to
    shadow.

    ``frame_ancestors`` is the setup-time framing policy snapshot, used only
    when a request's app has no live TaskQ settings to resolve; otherwise the
    wrappers read the live policy on every request.
    """

    base_path: str = ""
    index_route_name: str | None = None
    frame_ancestors: str = "none"
    mount_prefix_cache: MountPrefixCache = field(default_factory=MountPrefixCache)
    renderers: dict[Any, _Renderer] = field(default_factory=dict[Any, _Renderer])
    installed: dict[Any, _ExceptionHandler] = field(default_factory=dict[Any, _ExceptionHandler])
    prior_host_handlers: dict[Any, _ExceptionHandler] = field(
        default_factory=dict[Any, _ExceptionHandler]
    )


def framing_policy(frame_ancestors: str) -> tuple[str, str]:
    """The CSP ``frame-ancestors`` and ``X-Frame-Options`` pair for *frame_ancestors*."""
    return (
        f"frame-ancestors '{frame_ancestors}'",
        "DENY" if frame_ancestors == "none" else "SAMEORIGIN",
    )


def apply_framing_headers(response: Response, *, frame_ancestors: str) -> None:
    """Stamp framing refusal headers onto *response*, preserving any host CSP.

    Idempotent: if *response* already carries a ``frame-ancestors`` directive
    (for example from a prior pass or a host's own framing policy), no second
    ``frame-ancestors`` header is appended.
    """
    csp, x_frame_options = framing_policy(frame_ancestors)
    existing_csp = response.headers.getlist("content-security-policy")
    has_frame_ancestors = any(
        directive.strip().lower().startswith("frame-ancestors")
        for policy in existing_csp
        for subpolicy in policy.split(",")
        for directive in subpolicy.split(";")
    )
    if not has_frame_ancestors:
        if existing_csp:
            response.headers.append("Content-Security-Policy", csp)
        else:
            response.headers["Content-Security-Policy"] = csp
    response.headers["X-Frame-Options"] = x_frame_options


def apply_dynamic_cache_control(response: Response) -> None:
    """Ensure dynamic HTML/JSON responses carry a safe revalidation cache policy.

    Preserves an existing ``Cache-Control`` policy only when it is not marked
    ``public`` and either forbids storage (``no-store``) or restricts caching
    to private revalidation (``private`` together with ``no-cache``). Any
    absent or weaker policy (such as ``public, max-age=600`` or
    ``private, max-age=60``) is replaced with ``no-cache``.
    """
    ct = response.headers.get("content-type", "").lower()
    if "text/html" not in ct and "application/json" not in ct:
        return
    directives = {
        token.strip().lower()
        for header_val in response.headers.getlist("cache-control")
        for token in header_val.split(",")
        if token.strip()
    }
    if "public" not in directives and (
        "no-store" in directives or {"private", "no-cache"} <= directives
    ):
        return
    response.headers["Cache-Control"] = "no-cache"


# Re-exported alias for the canonical PostgreSQL outage tuple shared with
# the progress and enqueue routers. Ordinary SQL errors (such as missing tables
# or syntax errors) are excluded and remain 500.
PG_UNAVAILABLE_FAMILY: tuple[type[BaseException], ...] = PG_UNAVAILABLE_EXCEPTIONS

_PG_TIMEOUT_FAMILY: tuple[type[BaseException], ...] = (
    asyncpg.exceptions.QueryCanceledError,
    TimeoutError,
)

_PG_UNAVAILABLE_DETAIL: str = "postgres_unavailable"
_PG_TIMEOUT_DETAIL: str = "postgres_timeout"

# The 503's Retry-After per surface: the machine envelope's 2 s, and the
# branded page's 5 s - written once and rendered twice on that page, as its
# ``Retry-After`` header and as the delay of its own meta refresh.
_RETRY_AFTER_SECS: str = "2"
_HTML_RETRY_AFTER_SECS: str = "5"

# What a refusal says happened, per status: the operator reads a sentence, not
# a status code. Anything unlisted keeps the generic heading.
_REFUSAL_HEADINGS: dict[int, str] = {
    400: "Bad request",
    401: "Sign in required",
    403: "Access denied",
    404: "Not found",
    422: "Invalid input",
}


def install_admin_error_handlers(
    app: HostApplication,
    *,
    base_path: str,
    templates: Environment,
    auth_required: bool,
    login_url: str | None,
    login_next_param: str | None,
    home_url: str | None,
    frame_ancestors: str = "none",
    index_route_name: str | None = None,
) -> None:
    """Install the admin's error surfaces on *app*, scoped to *base_path*.

    Two seams share one dispatch rule (:func:`render_admin_error`): the
    admin's routes render their own errors from inside the route (see
    :class:`AdminErrorBoundaryRoute`), so a host handler registered for a
    more specific subclass - FastAPI's ``HTTPException`` below Starlette's,
    an asyncpg connection subclass below ``PostgresConnectionError`` - cannot
    pre-empt the admin's surface through Starlette's MRO lookup; the wrappers
    installed here cover what no route handler sees, such as the router's own
    ``404``/``405`` for a request inside the mount.

    Outside the admin mount every wrapper delegates to the host's own handler
    for the exception, with Starlette's own lookup order, and re-raises when
    the host has none so the failure reaches ``ServerErrorMiddleware``.

    *auth_required* says whether the mount authenticates at all - whether the
    host passed an ``auth_dependency``. An error rendered while authentication
    is still outstanding answers an anonymous caller, so it carries minimal
    chrome: no admin navigation, no sign-out control, and no link back into a
    mount that just refused it.

    *frame_ancestors* is the fallback framing policy snapshot for requests
    whose app carries no live TaskQ settings. Rendered errors resolve the
    framing policy from the app's live TaskQ settings on every request, so
    replacing the settings object updates router-level error responses the
    same way it updates route responses.

    *base_path* is the browser-visible prefix. The prefix the router is mounted
    under inside its own app is resolved lazily and cached on the installation
    by :func:`~taskq.web.admin._auth_redirect.resolve_app_mount_prefix` from
    *index_route_name*, the mount-stable name of the admin's own index route: it
    is ``""`` when the host mounts the admin as a dedicated sub-application
    and ``"/admin"`` when the host includes the router at that prefix.

    *login_url*, *login_next_param* and *home_url* are the host's own routes a
    refused caller may be handed to. They are the same validated options
    :func:`~taskq.web.admin._factory.create_router` took, re-validated here so
    this boundary fails closed on its own rather than trusting its caller:
    a value that is not a same-origin path can never reach a ``Location``
    header.

    Repeated calls (a host that rebuilds its bundle, or re-runs its lifespan)
    update the active base path and renderers in place: the wrappers already
    installed read them at dispatch time, so nothing is reinstalled and a
    middleware stack that already exists is left untouched - Starlette's
    ``build_middleware_stack()`` re-instantiates every entry in
    ``app.user_middleware``, which would discard a stateful host middleware
    instance's accumulated state. The stack is rebuilt only when a wrapper
    slot must be installed for the first time or reclaimed after the host
    overwrote one of the admin's exception keys. Calling this while
    constructing the app, before the server enters its lifespan, sidesteps
    even that; calling it inside the lifespan performs the first-install
    rebuild because Starlette has already built the stack for that scope.
    """
    installation = _installation_for(app)
    installation.base_path = base_path
    installation.index_route_name = index_route_name
    installation.frame_ancestors = frame_ancestors
    installation.mount_prefix_cache.clear()
    installation.renderers = _admin_error_handlers(
        templates=templates,
        base_path=base_path,
        index_route_name=index_route_name,
        mount_prefix_cache=installation.mount_prefix_cache,
        auth_required=auth_required,
        auth_redirects=AuthRedirects.validated(
            login_url=login_url,
            login_next_param=login_next_param,
            home_url=home_url,
            base_path=base_path,
            index_route_name=index_route_name,
            mount_prefix_cache=installation.mount_prefix_cache,
        ),
    )
    installed_or_reclaimed = False
    for exc_type in installation.renderers:
        # This module's wrapper is still in force at the key when the live
        # mapping holds it; anything else - first installation, or a host
        # that overwrote or removed the slot - needs it (re)installed.
        in_force = installation.installed.get(exc_type)
        if in_force is not None and app.exception_handlers.get(exc_type) is in_force:
            continue
        wrapper = _delegating_handler(app, installation)
        app.add_exception_handler(exc_type, wrapper)
        installation.installed[exc_type] = wrapper
        installed_or_reclaimed = True
    # Starlette builds the middleware stack on the first scope the app is
    # handed, and a real server (uvicorn) hands it the lifespan scope before
    # the host's lifespan body - where this registration runs - has executed a
    # line. ExceptionMiddleware snapshots app.exception_handlers at build
    # time, so a newly installed or reclaimed wrapper is invisible to a stack
    # that already exists, and the served snapshot would keep dispatching to
    # whatever the host left in the slot. Rebuild only then: a rebuild also
    # re-instantiates every host middleware, so it never happens on the
    # in-place path above.
    if installed_or_reclaimed and app.middleware_stack is not None:
        app.middleware_stack = app.build_middleware_stack()


def uninstall_admin_error_handlers(app: HostApplication) -> None:
    """Remove this module's installation from *app*, restoring the host's own.

    The identity-checked counterpart of :func:`install_admin_error_handlers`,
    for a host that tears its admin mount down at lifespan shutdown. A slot is
    only written back while it still holds the wrapper this module installed
    there, so a host exception handler registered (or replaced) after the
    installation keeps answering its own routes. Every other slot is deleted,
    leaving the app's dispatch table exactly as the host left it before setup.

    A live installation also sits inside a middleware stack Starlette built
    from a snapshot of the dispatch table, so that stack is dropped (``None``,
    rebuilt on the next request) instead of rebuilt here: rebuilding
    re-instantiates every host middleware, which a shutdown must not do, and
    dropping it releases the wrappers' closed-over templates immediately.

    Idempotent: an app that never installed anything, or that was already
    uninstalled, is left untouched.
    """
    existing: Any = getattr(app.state, _ERROR_HANDLER_STATE_ATTR, None)
    if not isinstance(existing, _ExceptionHandlerInstallation):
        return
    installation = existing
    for exc_type, wrapper in installation.installed.items():
        if app.exception_handlers.get(exc_type) is not wrapper:
            # The host overwrote this slot after setup; the slot is its own.
            continue
        prior = installation.prior_host_handlers.get(exc_type)
        if prior is not None:
            app.exception_handlers[exc_type] = prior
        else:
            del app.exception_handlers[exc_type]
    installation.mount_prefix_cache.clear()
    installation.installed.clear()
    installation.renderers.clear()
    installation.prior_host_handlers.clear()
    delattr(app.state, _ERROR_HANDLER_STATE_ATTR)
    if app.middleware_stack is not None:
        app.middleware_stack = None


def _installation_for(app: HostApplication) -> _ExceptionHandlerInstallation:
    """The admin installation record for *app*, created on first use.

    A handler on the app that is not one of this module's wrappers is the
    host's - including one the host registered after a previous installation,
    which is recorded in ``prior_host_handlers`` so delegation keeps reaching
    it after the admin reclaims the slot it occupied.
    """
    existing: Any = getattr(app.state, _ERROR_HANDLER_STATE_ATTR, None)
    if not isinstance(existing, _ExceptionHandlerInstallation):
        created = _ExceptionHandlerInstallation(
            prior_host_handlers=_host_exception_handlers(app.exception_handlers)
        )
        setattr(app.state, _ERROR_HANDLER_STATE_ATTR, created)
        return created
    installation = existing
    for key, handler in app.exception_handlers.items():
        if _is_host_owned_handler(installation, key, handler):
            installation.prior_host_handlers[key] = handler
    return installation


def _is_host_owned_handler(
    installation: _ExceptionHandlerInstallation, key: Any, handler: _ExceptionHandler
) -> bool:
    """Whether *handler* at *key* is the host's own, dispatchable entry.

    The one filter both the installation refresh and the live host-handler
    composition apply: not one of this module's wrappers still in force, and
    not a key Starlette dispatches itself (``Exception``/status ``500`` to
    ``ServerErrorMiddleware``, integer status codes ahead of every
    exception-type handler).
    """
    return installation.installed.get(key) is not handler and not _handled_before_admin_wrappers(
        key
    )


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


def _admin_relative_path(path: str, mount_prefix: str) -> str | None:
    """The request path relative to the app-internal admin mount at *mount_prefix*.

    ``None`` when the path is outside the mount, ``""`` for the bare mount
    itself. A path-segment prefix, not a string prefix: mounted at
    ``/admin``, the host's sibling ``/administrator`` route is outside it.
    An empty prefix is a root mount, where every request is the admin's.
    """
    if not mount_prefix:
        return path
    if path == mount_prefix:
        return ""
    if path.startswith(f"{mount_prefix}/"):
        return path[len(mount_prefix) :]
    return None


def _is_admin_request(
    request: Request,
    installation: _ExceptionHandlerInstallation,
) -> bool:
    """True when *request* targets the active admin mount in *installation*.

    Compared against the router's app-internal mount prefix, not the
    browser-visible ``base_path``: those differ under a dedicated sub-app
    mount and behind a non-stripping proxy.
    """
    mount_prefix = resolve_app_mount_prefix(
        request,
        base_path=installation.base_path,
        index_route_name=installation.index_route_name,
        cache=installation.mount_prefix_cache,
    )
    return _admin_relative_path(request_route_path(request), mount_prefix) is not None


def _effective_host_handlers(
    app: HostApplication, installation: _ExceptionHandlerInstallation
) -> Mapping[Any, _ExceptionHandler]:
    """The handlers a failure outside the mount dispatches through.

    The host's pre-setup and shadowed slots (``prior_host_handlers``)
    overlaid with its live registrations from ``app.exception_handlers``, so
    a handler the host registers - or replaces - after ``setup_admin_state``
    answers its own routes, exactly as Starlette would have dispatched had
    the admin never installed anything.
    """
    live_host_handlers: dict[Any, _ExceptionHandler] = {
        key: handler
        for key, handler in app.exception_handlers.items()
        if _is_host_owned_handler(installation, key, handler)
    }
    return {**installation.prior_host_handlers, **live_host_handlers}


def _first_handler_for[T](handlers: Mapping[Any, T], exc: BaseException) -> T | None:
    """The first *handlers* entry walking *exc*'s MRO, like Starlette's lookup."""
    for exc_type in type(exc).__mro__:
        handler = handlers.get(exc_type)
        if handler is not None:
            return handler
    return None


def _renderer_for(
    installation: _ExceptionHandlerInstallation, exc: BaseException
) -> _Renderer | None:
    """The admin renderer for *exc*, walking its MRO like Starlette's lookup."""
    return _first_handler_for(installation.renderers, exc)


async def render_admin_error(request: Request, exc: BaseException) -> Response | None:
    """The admin's surface for *exc*, or ``None`` when it is not the admin's.

    The one dispatch rule shared by the route-level boundary and the
    app-level wrappers: the renderer is chosen by walking the raised type's
    MRO through the admin's own renderers (so a subclass of a handled family
    still renders, and FastAPI's ``HTTPException`` reaches the Starlette
    renderer). ``None`` means *request* is outside the active mount, the app
    has no admin installation, or the admin has no surface for the exception;
    the caller then re-raises so the host's own dispatch stays in charge.
    """
    installation: Any = getattr(request.app.state, _ERROR_HANDLER_STATE_ATTR, None)
    if not isinstance(installation, _ExceptionHandlerInstallation):
        return None
    if not _is_admin_request(request, installation):
        return None
    renderer = _renderer_for(installation, exc)
    if renderer is None:
        return None
    return await renderer(request, exc)


class AdminErrorBoundaryRoute(HeadForGetRoute):
    """An admin route that renders admin errors before the app's dispatch.

    Starlette's ``ExceptionMiddleware`` picks a handler by walking the raised
    exception's MRO through ``app.exception_handlers``. A host handler for a
    more specific subclass of an admin key - FastAPI's ``HTTPException``
    below Starlette's, or asyncpg's ``ConnectionDoesNotExistError`` below
    ``PostgresConnectionError`` - is therefore selected before the admin's
    delegating wrapper ever runs, even for a request inside the admin mount.
    Rendered from inside the route handler, the admin's surface runs first
    regardless of what the host registered (or when), and only an exception
    the admin has no surface for is re-raised to the host.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original_handler = super().get_route_handler()

        async def render_admin_errors_first(request: Request) -> Response:
            try:
                return await original_handler(request)
            except Exception as exc:
                rendered = await render_admin_error(request, exc)
                if rendered is None:
                    raise
                return rendered

        return render_admin_errors_first


def _delegating_handler(
    app: HostApplication, installation: _ExceptionHandlerInstallation
) -> _AsyncExceptionHandler:
    """Wrap the admin's error dispatch so it only answers admin requests.

    The wrapper reads the active mount and renderers off *installation* at
    dispatch time rather than closing over them, so a repeated
    ``setup_admin_state`` call moves the mount and swaps the renderers
    without reinstalling a thing. Framing resolves from the app's live TaskQ
    settings on every request, falling back to the installation's setup-time
    snapshot only when no live settings exist. Inside the mount the admin's
    surface renders (see :func:`render_admin_error`); outside it the request
    belongs to the host: dispatch exactly as Starlette's
    ``ExceptionMiddleware`` would have against the host's own handlers, and
    re-raise when nothing matches. Re-raising carries no logging or other side
    effect on purpose - Starlette wraps both the route and the middleware
    level, so this function runs twice on that path, and only the admin branch
    may render or log.
    """

    async def handler(request: Request, exc: Exception) -> Response:
        if _is_admin_request(request, installation):
            rendered = await render_admin_error(request, exc)
            if rendered is not None:
                settings = resolve_live_settings(request.app.state)
                frame_ancestors = (
                    settings.admin_ui_frame_ancestors
                    if settings is not None
                    else installation.frame_ancestors
                )
                apply_framing_headers(rendered, frame_ancestors=frame_ancestors)
                apply_dynamic_cache_control(rendered)
                return rendered
        prior = _host_handler_for(_effective_host_handlers(app, installation), exc)
        if prior is None:
            raise exc
        return await _dispatch_to_host(prior, request, exc)

    return handler


def _host_handler_for(
    host_handlers: Mapping[Any, _ExceptionHandler], exc: Exception
) -> _ExceptionHandler | None:
    """The host handler Starlette would have picked for *exc*, if any.

    The first match walking ``type(exc).__mro__``, so a host handler for a
    superclass (``OSError``) answers a subclass failure (``TimeoutError``) -
    the same walk as Starlette's own ``_lookup_exception_handler``, mirrored
    here rather than imported from Starlette's private module.
    """
    return _first_handler_for(host_handlers, exc)


async def _dispatch_to_host(
    handler: _ExceptionHandler, request: Request, exc: Exception
) -> Response:
    """Call a host handler the way Starlette does: await async, offload sync."""
    if _is_async_handler(handler):
        return await cast("_AsyncExceptionHandler", handler)(request, exc)
    return await run_in_threadpool(cast("_SyncExceptionHandler", handler), request, exc)


def _is_async_handler(handler: _ExceptionHandler) -> bool:
    """Whether *handler* is a coroutine function rather than a plain callable.

    The same rule as Starlette's ``is_async_callable`` (whose module is
    private), mirrored here rather than imported: unwrap partials before the
    ``__call__`` check so a partial of an async callable object follows the
    same dispatch rule as the object itself.
    """
    unwrapped: object = handler
    while isinstance(unwrapped, partial):
        unwrapped = unwrapped.func
    return inspect.iscoroutinefunction(unwrapped) or (
        callable(unwrapped) and inspect.iscoroutinefunction(unwrapped.__call__)
    )


def _admin_error_handlers(
    *,
    templates: Environment,
    base_path: str,
    index_route_name: str | None,
    mount_prefix_cache: MountPrefixCache,
    auth_required: bool,
    auth_redirects: AuthRedirects,
) -> dict[Any, _Renderer]:
    """The admin's own error rendering, keyed by the exception each answers."""

    def _is_pre_auth(request: Request) -> bool:
        """Whether this request reached the error with authentication outstanding.

        Read from the sentinel the router-level principal dependency sets once
        the auth stage has completed, never inferred from ``principal``, a
        cookie, or the exception's ``detail``: a host's custom dependency may
        pass a request through with no principal, and a refusal's detail says
        nothing about who sent it. A mount with no ``auth_dependency`` at all
        (the dev posture) authenticates nobody, so nothing is "pre-auth" there.
        """
        if not auth_required:
            return False
        return not bool(getattr(request.state, "_taskq_auth_passed", False))

    def _render_error(
        request: Request,
        status: int,
        heading: str,
        message: str,
        *,
        retry: bool,
        headers: Mapping[str, str] | None = None,
        sign_in_url: str | None = None,
        home_url: str | None = None,
    ) -> HTMLResponse:
        html = templates.get_template("error.html").render(
            status_code=status,
            heading=heading,
            message=message,
            retry=retry,
            # A settled refusal that reloads itself every poll interval is a
            # reload loop, not an error page; only the outage page retries,
            # and it retries at the interval its ``Retry-After`` announces.
            suppress_refresh=not retry,
            refresh_seconds=int(_HTML_RETRY_AFTER_SECS) if retry else None,
            minimal_chrome=_is_pre_auth(request),
            # The caller's two ways out of a refusal: re-authenticate, or leave
            # the mount entirely. Both are the host's routes, already validated
            # same-origin, and ``None`` whenever they would loop or were never
            # configured.
            sign_in_url=sign_in_url,
            home_url=home_url,
        )
        return HTMLResponse(content=html, status_code=status, headers=headers)

    def _refusal_page(
        request: Request,
        exc: StarletteHTTPException,
        *,
        pre_auth: bool,
        headers: Mapping[str, str],
    ) -> Response:
        """The page - or the hand-off - an operator gets for a settled refusal.

        Only a pre-auth ``401`` is handed to the host's login route, and only
        as a navigation: a ``403`` means the caller authenticated and is not
        allowed, so sending them to log in again is the IdP loop this contract
        exists to remove; a mutating request keeps the page (with a ``Sign in``
        link) because replaying a POST through an IdP's login redirect loses
        the operation. A request already for the login route keeps the page
        too, for the same loop reason.
        """
        status = exc.status_code
        sign_in_url = auth_redirects.sign_in_target(request) if pre_auth and status == 401 else None
        is_htmx = _is_htmx(request)
        if sign_in_url is not None and is_htmx:
            # htmx must navigate rather than swap a refusal into the page: a
            # 401 login page inside #job-table-container leaves the operator
            # with an error banner and no way to complete the sign-in.
            htmx_headers = _without_header(headers, "hx-redirect")
            # Match RedirectResponse's URL encoding: response headers are
            # Latin-1, while a same-origin path may contain Unicode.
            htmx_headers["HX-Redirect"] = quote(sign_in_url, safe=":/%#?=@[]!$&'()*+,;")
            return Response(status_code=status, headers=htmx_headers)
        if (
            is_htmx
            and sign_in_url is None
            and pre_auth
            and status == 401
            and auth_redirects.login_url is not None
        ):
            # The configured target was suppressed as a self-target. A caller's
            # header must not put that redirect loop back.
            headers = _without_header(headers, "hx-redirect")
        if sign_in_url is not None and request.method in ("GET", "HEAD"):
            return RedirectResponse(
                url=sign_in_url, status_code=302, headers=_without_header(headers, "location")
            )
        detail: object = exc.detail
        if isinstance(detail, Mapping):
            nested_message = _nested_refusal_detail(cast("Mapping[object, object]", detail))
            message = nested_message if nested_message is not None else str(detail)
        else:
            message = str(detail)
        return _render_error(
            request,
            status,
            _REFUSAL_HEADINGS.get(status, "Request refused"),
            message,
            retry=False,
            headers=headers,
            sign_in_url=sign_in_url,
            home_url=auth_redirects.home_target(request) if pre_auth else None,
        )

    async def _pg_unavailable(request: Request, exc: BaseException) -> Response:
        # Only reached for admin requests (see _delegating_handler): a host
        # route's socket failure is the host's to log and answer.
        logger.warning(
            "admin-postgres-unavailable",
            error_type=type(exc).__name__,
            error=safe_str(exc),
        )
        if not _error_wants_html(request, base_path, index_route_name, mount_prefix_cache):
            return JSONResponse(
                {"detail": _PG_UNAVAILABLE_DETAIL},
                status_code=503,
                headers={"Retry-After": _RETRY_AFTER_SECS},
            )
        return _render_error(
            request,
            503,
            "The queue database is unreachable",
            "The admin pages read their live state from Postgres, and Postgres "
            "could not be reached. Nothing was lost - the pages come back on "
            "their own when the database does.",
            retry=True,
            headers={"Retry-After": _HTML_RETRY_AFTER_SECS},
        )

    async def _pg_timeout(request: Request, exc: BaseException) -> Response:
        read_ctx = bounded_read_context(exc)
        log_fields = read_ctx.log_fields() if read_ctx is not None else {}
        log_fields["path"] = request_route_path(request)
        log_fields["error_type"] = type(exc).__name__
        log_fields["error"] = safe_str(exc)
        logger.warning("admin-postgres-timeout", **log_fields)
        if not _error_wants_html(request, base_path, index_route_name, mount_prefix_cache):
            return JSONResponse(
                {"detail": _PG_TIMEOUT_DETAIL},
                status_code=503,
                headers={"Retry-After": _HTML_RETRY_AFTER_SECS},
            )
        return _render_error(
            request,
            503,
            "The database query timed out",
            "Postgres did not finish this read before the admin timeout elapsed. "
            "The database may be reachable but busy; try again or pick a shorter window.",
            retry=False,
            headers={"Retry-After": _HTML_RETRY_AFTER_SECS},
        )

    async def _http_exception(request: Request, exc: StarletteHTTPException) -> Response:
        status = exc.status_code
        if _answers_without_a_body(status):
            # A redirect, a ``204`` and a ``304`` are already the whole answer:
            # the caller's headers are the payload (``Location``, validators,
            # an intentional cache policy), and a rendered refusal over them
            # would both discard those headers and turn a working redirect
            # into a page the browser cannot follow.
            return Response(status_code=status, headers=exc.headers)
        pre_auth = _is_pre_auth(request)
        headers: Mapping[str, str] = exc.headers or {}
        if status == 401 or (status == 403 and pre_auth):
            # Both are answered per caller ("who are you" / "not you"), so a
            # shared cache that stored one would replay it to a browser whose
            # session has since changed.
            headers = _uncacheable(headers)
        if _error_wants_html(request, base_path, index_route_name, mount_prefix_cache):
            return _refusal_page(request, exc, pre_auth=pre_auth, headers=headers)
        return JSONResponse({"detail": exc.detail}, status_code=status, headers=headers)

    async def _validation_error(request: Request, exc: RequestValidationError) -> Response:
        if _error_wants_html(request, base_path, index_route_name, mount_prefix_cache):
            summary = "; ".join(
                f"{'.'.join(str(loc) for loc in err.get('loc', []))}: {err.get('msg', 'invalid')}"
                for err in exc.errors()[:8]
            )
            return _render_error(
                request,
                422,
                "Invalid input",
                f"The request could not be parsed: {summary}",
                retry=False,
            )
        return JSONResponse({"detail": jsonable_encoder(exc.errors())}, status_code=422)

    handlers: dict[Any, _Renderer] = dict.fromkeys(PG_UNAVAILABLE_FAMILY, _pg_unavailable)
    for exc_type in _PG_TIMEOUT_FAMILY:
        handlers[exc_type] = _pg_timeout
    # The admin's own "no live pool" state (a closed TaskQ client, an unbound
    # deferred wiring) is the same outage to the operator and the same 503 to
    # the caller. Registered on its own rather than added to
    # ``PG_UNAVAILABLE_FAMILY`` so the family stays exactly the asyncpg/socket
    # failure classes: a host RuntimeError is a bug (500), never an outage.
    handlers[AdminPoolUnavailableError] = _pg_unavailable
    handlers[StarletteHTTPException] = _http_exception
    handlers[RequestValidationError] = _validation_error
    return handlers


def _nested_refusal_detail(detail: Mapping[object, object]) -> str | None:
    """The human-readable message inside a structured refusal detail, if any.

    Body-limit refusals carry the router's ``{"error": ..., "detail": "..."}``
    envelope as the exception detail. The browser refusal page shows the nested
    message instead of the mapping's Python repr; any other mapping shape keeps
    the repr.
    """
    nested = detail.get("detail")
    return nested if isinstance(nested, str) else None


def _answers_without_a_body(status: int) -> bool:
    """Whether *status* is already a complete response on its own.

    Redirects and the two empty statuses carry their meaning in the status line
    and headers alone; rendering an error body over one would replace a working
    redirect (an SSO hand-off, a host's own ``302``) with an HTML refusal.
    """
    return 300 <= status < 400 or status in (204, 304)


def _uncacheable(headers: Mapping[str, str]) -> dict[str, str]:
    """*headers* with the refusal marked ``no-store``, replacing any weaker policy.

    ``no-store`` is the only directive that forbids a shared cache writing the
    response down at all, so it replaces a caller's cache policy rather than
    joining it - ``private``/``no-cache`` still allow the body to be stored and
    revalidated for the next caller. The match is case-insensitive so a caller's
    policy is replaced rather than duplicated under another spelling.
    """
    kept = {name: value for name, value in headers.items() if name.lower() != "cache-control"}
    kept["Cache-Control"] = "no-store"
    return kept


def _without_header(headers: Mapping[str, str], excluded: str) -> dict[str, str]:
    """*headers* minus *excluded*, compared case-insensitively.

    A host auth dependency may already have named its own hand-off. The
    mount's validated target is the one that must be followed, so the older
    field is removed rather than left for header ordering to resolve.
    """
    return {name: value for name, value in headers.items() if name.lower() != excluded}


def _is_htmx(request: Request) -> bool:
    """Whether *request* is an htmx partial fetch rather than a navigation."""
    return request.headers.get("hx-request", "").lower() == "true"


def _is_machine_route(
    request: Request,
    base_path: str,
    index_route_name: str | None,
    mount_prefix_cache: MountPrefixCache | None = None,
) -> bool:
    """Whether *request* targets one of the admin's own machine-readable routes.

    The API-ish routes the admin surface ships (the API and progress bridges,
    the ``/jobs/count`` JSON count route, the SSE endpoints) always
    answer JSON - a script's error must stay machine-readable. The route is
    classified below the mount prefix, so a host prefix such as ``/api/admin``
    does not turn every page below it into a machine endpoint.
    """
    mount_prefix = resolve_app_mount_prefix(
        request,
        base_path=base_path,
        index_route_name=index_route_name,
        cache=mount_prefix_cache,
    )
    path = _admin_relative_path(request_route_path(request), mount_prefix) or ""
    return path.startswith(("/api/", "/jobs/api/", "/sse/")) or path == "/jobs/count"


def _error_wants_html(
    request: Request,
    base_path: str,
    index_route_name: str | None,
    mount_prefix_cache: MountPrefixCache | None = None,
) -> bool:
    """True when an admin refusal should render a page rather than JSON.

    A caller that asked for HTML gets a page, and so does an htmx request to a
    page route: htmx sends no ``Accept: text/html``, and its poll of a page
    route is answered with the page's own vocabulary (a full-page redirect via
    ``HX-Redirect``), never a JSON envelope it would try to swap.
    """
    if _is_machine_route(request, base_path, index_route_name, mount_prefix_cache):
        return False
    return _is_htmx(request) or "text/html" in request.headers.get("accept", "")

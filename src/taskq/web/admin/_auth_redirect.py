"""Same-origin sign-in and home targets offered to a refused admin caller.

An admin mount embedded in a host application does not own the host's login
route or its home page, so a refusal has to hand the caller to a URL the host
nominated. That URL is untrusted input twice over - a misconfigured value at
construction is an open redirect, and the return-to path is derived from the
request itself - so both halves are judged here, once, and nowhere else: the
rules that decide what a host may configure are the rules that decide what may
appear in a ``Location`` header.

Nothing here reads ``Host``, ``Referer``, ``X-Forwarded-Host``, or
``HX-Current-URL``: every request-derived value comes from the ASGI scope the
server itself produced.
"""

import re
from dataclasses import dataclass
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlsplit, urlunsplit

from fastapi import Request
from starlette.routing import NoMatchFound

#: A return-to value longer than this is dropped rather than echoed. A page URL
#: is a request line, not a document: past this length it is far more likely to
#: be an attack payload aimed at the login endpoint's own URL handling than a
#: page worth returning to.
_MAX_RETURN_TO_LENGTH: int = 2048

#: Query-parameter names a login endpoint may be asked to read the return-to
#: path from. Anything else risks a value the login endpoint would reassemble
#: into a different request (CR/LF, ``&``, ``=``, ``#``).
_LOGIN_NEXT_PARAM_RE: re.Pattern[str] = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}")


def validate_same_origin_path(url: str, *, param_name: str) -> str:
    """Validate *url* as a same-origin absolute path and return it unchanged.

    Accepts an absolute path with an optional query string (``/login?tenant=x``)
    and nothing else: a scheme, a network location, a protocol-relative
    ``//host`` prefix, a fragment, a backslash, a control or whitespace
    character, or a ``..`` path segment is refused. The check is a rejection
    list only because the accepted shape is a total statement about a path -
    whatever a path may contain, it cannot name another origin.
    """
    if (
        not url.startswith("/")
        or url.startswith("//")
        or "://" in url
        or "\\" in url
        or "#" in url
        or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in url)
    ):
        raise ValueError(
            f"invalid {param_name}: {url!r} (must be a same-origin path starting "
            "with a single '/', with no scheme, host, fragment, backslash, "
            "control character, or whitespace)"
        )
    parsed = urlsplit(url)
    if parsed.scheme or parsed.netloc:
        raise ValueError(
            f"invalid {param_name}: {url!r} (must be a same-origin path, not an absolute URL)"
        )
    # Browsers and ASGI servers normalize or decode these before routing. Judge
    # the path they will actually request, not a spelling that hides a segment.
    if ".." in unquote(parsed.path).split("/"):
        raise ValueError(f"invalid {param_name}: {url!r} (path traversal segments are refused)")
    return url


def _validate_login_next_param(name: str) -> str:
    """Validate a query-parameter name, as the login endpoint will parse it."""
    if not _LOGIN_NEXT_PARAM_RE.fullmatch(name):
        raise ValueError(
            f"invalid login_next_param: {name!r} (must match ^[A-Za-z_][A-Za-z0-9_.-]{{0,63}}$)"
        )
    return name


@dataclass(frozen=True, slots=True, kw_only=True)
class AuthRedirects:
    """Where a refused caller may be sent: the host's sign-in and home pages.

    Both are same-origin paths, validated when the mount is constructed so a
    misconfiguration fails the host's startup instead of becoming an open
    redirect on the first refusal. ``login_next_param`` names the query
    parameter the caller's own page rides in on the sign-in URL; ``None``
    disables that propagation for a login endpoint that takes no such
    parameter. ``base_path`` is the browser-visible prefix, and
    ``index_route_name`` locates the router inside its own app so a refusal's
    mount landing page is built from where the router really sits.
    """

    login_url: str | None = None
    login_next_param: str | None = "next"
    home_url: str | None = None
    base_path: str = ""
    index_route_name: str | None = None

    @classmethod
    def validated(
        cls,
        *,
        login_url: str | None,
        login_next_param: str | None,
        home_url: str | None,
        base_path: str,
        index_route_name: str | None = None,
    ) -> "AuthRedirects":
        """Validate the host's routing options, refusing an unsafe one.

        A ``login_url`` on the mount root is refused here rather than
        discovered as a loop in the browser: a caller refused *by* the mount
        and sent to the mount is refused again, forever.
        """
        login = (
            None
            if login_url is None
            else validate_same_origin_path(login_url, param_name="login_url")
        )
        home = (
            None if home_url is None else validate_same_origin_path(home_url, param_name="home_url")
        )
        next_param = (
            None if login_next_param is None else _validate_login_next_param(login_next_param)
        )
        if login is not None:
            login_parts = urlsplit(login)
            mount_roots = {base_path, f"{base_path}/"} if base_path else {"/"}
            normalized_mount_roots = {_normalized_url_path(root) for root in mount_roots}
            login_path = _normalized_url_path(unquote(login_parts.path))
            if login_path in normalized_mount_roots:
                raise ValueError(
                    f"invalid login_url: {login!r} targets the admin mount root "
                    f"({base_path or '/'}), so a refused caller would be sent "
                    "straight back into the mount that refused them; mount the "
                    f"host's login route elsewhere, such as '{base_path}/login'"
                )
            if next_param is not None and any(
                name == next_param
                for name, _value in parse_qsl(login_parts.query, keep_blank_values=True)
            ):
                # Appending a second copy would leave the login endpoint to
                # choose between two return-to values.
                raise ValueError(
                    f"invalid login_url: {login!r} already carries a "
                    f"{next_param!r} query parameter, which the admin appends "
                    "the caller's own page to; choose another login_next_param "
                    "or set it to None"
                )
        return cls(
            login_url=login,
            login_next_param=next_param,
            home_url=home,
            base_path=base_path.rstrip("/"),
            index_route_name=index_route_name,
        )

    def sign_in_target(self, request: Request) -> str | None:
        """The sign-in URL for *request*, carrying the caller's own page, if any.

        ``None`` when no sign-in URL is configured, or when *request* is
        already for that URL's path: handing a refused caller back to the route
        that refuses them is a loop, and the refusal page is the honest answer.
        """
        if self.login_url is None:
            return None
        if _targets_request_path(request, self.login_url):
            return None
        return _with_return_to(
            self.login_url,
            self.login_next_param,
            _return_to(request, base_path=self.base_path, index_route_name=self.index_route_name),
        )

    def home_target(self, request: Request) -> str | None:
        """The configured home URL, unless *request* is already for it."""
        if self.home_url is None:
            return None
        if _targets_request_path(request, self.home_url):
            return None
        return self.home_url


def request_route_path(request: Request) -> str:
    """The path Starlette routes on, with a segment-complete root removed.

    ASGI servers differ on whether ``scope["path"]`` already carries
    ``scope["root_path"]``. Starlette removes that prefix only when it covers a
    whole path segment; a sibling such as ``/edgeology`` does not belong to the
    ``/edge`` mount and keeps its path unchanged.
    """
    root_path = str(request.scope.get("root_path") or "").rstrip("/")
    path = request.url.path
    if root_path and path == root_path:
        return ""
    if root_path and path.startswith(f"{root_path}/"):
        return path[len(root_path) :]
    return path


def resolve_app_mount_prefix(
    request: Request, *, base_path: str, index_route_name: str | None = None
) -> str:
    """The prefix the admin router is mounted under *inside* its own app.

    ``base_path`` is the browser-visible prefix, which is not the same thing:
    a host that mounts the admin as a dedicated sub-application
    (``parent.mount("/admin", sub_app)``) leaves the router itself at the
    sub-app's root, while a host that includes the router in its own app
    (``app.include_router(bundle.router, prefix="/admin")``) carries the
    prefix in the route table. Starlette routes on the app-internal path, so
    this is the prefix every admin classification has to compare against.

    The admin's own index route answers it from the route table - the one
    source that already knows where the router sits - rather than by guessing
    from strings. ``index_route_name`` is that route's mount-stable name. When
    the request carries no app to ask, or the route is not registered there
    (the router mounted some other way), the fallback strips the ASGI root from
    ``base_path`` on a segment boundary: behind a proxy that does not strip its
    prefix, ``base_path`` carries the root and the app's own routes do not.
    """
    root_path = str(request.scope.get("root_path") or "").rstrip("/")
    url_path_for = getattr(request.scope.get("app"), "url_path_for", None)
    if index_route_name is not None and callable(url_path_for):
        try:
            return str(url_path_for(index_route_name)).rstrip("/")
        except NoMatchFound:
            pass
    if root_path and (base_path == root_path or base_path.startswith(f"{root_path}/")):
        return base_path[len(root_path) :].rstrip("/")
    return base_path.rstrip("/")


def _request_path(request: Request) -> str:
    """The request's path as the browser sees it, from the scope alone.

    ``scope["root_path"]`` is the host's mount prefix; the request's own path
    may already carry it depending on how the app was mounted, and doubling it
    would hand the login endpoint a path the browser never requested.
    """
    root_path = str(request.scope.get("root_path") or "").rstrip("/")
    if root_path:
        return f"{root_path}{request_route_path(request)}"
    return request.url.path


def _normalized_url_path(path: str) -> str:
    """Remove dot segments without conflating trailing or repeated slashes."""
    return urlsplit(urljoin("https://same-origin.invalid/", path)).path


def _targets_request_path(request: Request, target: str) -> bool:
    """Whether *target* names the request's path after URL normalization."""
    request_path = _normalized_url_path(_request_path(request))
    target_path = _normalized_url_path(unquote(urlsplit(target).path))
    return request_path == target_path


def _return_to(
    request: Request, *, base_path: str = "", index_route_name: str | None = None
) -> str | None:
    """A safe GET-able return destination for *request*, or ``None`` if unsafe.

    ``GET`` and ``HEAD`` carry the page and query the caller asked for; any
    mutating method (``POST``/``PUT``/``PATCH``/``DELETE``) lands on the mount
    root instead so signing in does not navigate back to a POST-only endpoint
    (``405``) or an unintended catch-all detail route.
    """
    if request.method in ("GET", "HEAD"):
        path = _request_path(request)
        query = request.url.query
        candidate = f"{path}?{query}" if query else path
    else:
        root_path = str(request.scope.get("root_path") or "").rstrip("/")
        if root_path:
            mount_prefix = resolve_app_mount_prefix(
                request, base_path=base_path, index_route_name=index_route_name
            )
            candidate = f"{root_path}{mount_prefix}/"
        else:
            # A stripping proxy without ``--root-path``: the app never sees the
            # proxy's prefix, so the configured external one is the whole path.
            candidate = f"{base_path.rstrip('/')}/"
    if len(candidate) > _MAX_RETURN_TO_LENGTH:
        return None
    try:
        return validate_same_origin_path(candidate, param_name="return_to")
    except ValueError:
        return None


def _with_return_to(url: str, next_param: str | None, return_to: str | None) -> str:
    """*url* carrying ``next_param=return_to`` as one more query parameter."""
    if next_param is None or return_to is None:
        return url
    parts = urlsplit(url)
    query = parse_qsl(parts.query, keep_blank_values=True)
    query.append((next_param, return_to))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))

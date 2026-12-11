"""Static file serving route for the admin UI."""

import stat
from pathlib import Path

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, Response
from fastapi.routing import APIRoute
from starlette.staticfiles import NotModifiedResponse, StaticFiles

_STATIC_CACHE_CONTROL: str = "public, no-cache"


def register(
    router: APIRouter,
    static_dir: Path,
    *,
    route_class: type[APIRoute] | None = None,
) -> None:
    """Attach the ``GET /static/{path:path}`` route with path-traversal prevention.

    *route_class* overrides the router's own route class for this one route.
    The admin passes a framing-only class: an asset response carries no CSRF
    token, so serving one must not mint a cookie beside its
    ``Cache-Control: public``. ``None`` (the default) inherits the router's
    class, which is what a caller registering its own static route wants.
    """
    static_dir_resolved = static_dir.resolve()
    static_validator = StaticFiles(directory=static_dir_resolved, check_dir=False)

    async def serve_static(path: str, request: Request) -> Response:
        try:
            resolved = (static_dir / path).resolve()
        except (OSError, ValueError):
            # A malformed URL path (for example, one carrying a NUL) is not a
            # server failure; refuse it like any other unavailable asset.
            raise HTTPException(
                status_code=404, headers={"Cache-Control": _STATIC_CACHE_CONTROL}
            ) from None
        # Why: is_relative_to rejects sibling directories whose names share a
        # string prefix with static_dir (e.g. /srv/static vs /srv/static-evil),
        # which a naive str.startswith check would incorrectly allow.
        if not resolved.is_relative_to(static_dir_resolved):
            raise HTTPException(status_code=404, headers={"Cache-Control": _STATIC_CACHE_CONTROL})
        try:
            stat_result = await anyio.to_thread.run_sync(resolved.stat)
        except OSError:
            raise HTTPException(
                status_code=404, headers={"Cache-Control": _STATIC_CACHE_CONTROL}
            ) from None
        if not stat.S_ISREG(stat_result.st_mode):
            raise HTTPException(status_code=404, headers={"Cache-Control": _STATIC_CACHE_CONTROL})
        resp = FileResponse(resolved, stat_result=stat_result)
        # Why: static URLs are unversioned, so browsers must revalidate via
        # ETag/Last-Modified validators (304) instead of serving yesterday's
        # scripts against newly upgraded HTML templates.
        resp.headers["Cache-Control"] = _STATIC_CACHE_CONTROL
        if static_validator.is_not_modified(resp.headers, request.headers):
            return NotModifiedResponse(resp.headers)
        return resp

    router.add_api_route(
        "/static/{path:path}",
        serve_static,
        methods=["GET"],
        route_class_override=route_class,
    )

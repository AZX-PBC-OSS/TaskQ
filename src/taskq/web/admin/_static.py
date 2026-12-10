"""Static file serving route for the admin UI."""

import stat
from pathlib import Path

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, Response
from starlette.staticfiles import NotModifiedResponse, StaticFiles


def register(router: APIRouter, static_dir: Path) -> None:
    """Attach the ``GET /static/{path:path}`` route with path-traversal prevention."""
    static_dir_resolved = static_dir.resolve()
    static_validator = StaticFiles(directory=static_dir_resolved, check_dir=False)

    @router.get("/static/{path:path}")
    async def serve_static(path: str, request: Request) -> Response:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        resolved = (static_dir / path).resolve()
        # Why: is_relative_to rejects sibling directories whose names share a
        # string prefix with static_dir (e.g. /srv/static vs /srv/static-evil),
        # which a naive str.startswith check would incorrectly allow.
        if not resolved.is_relative_to(static_dir_resolved):
            raise HTTPException(status_code=404)
        try:
            stat_result = await anyio.to_thread.run_sync(resolved.stat)
        except OSError:
            raise HTTPException(status_code=404) from None
        if not stat.S_ISREG(stat_result.st_mode):
            raise HTTPException(status_code=404)
        resp = FileResponse(resolved, stat_result=stat_result)
        # Why: static URLs are unversioned, so browsers must revalidate via
        # ETag/Last-Modified validators (304) instead of serving yesterday's
        # scripts against newly upgraded HTML templates.
        resp.headers["Cache-Control"] = "public, no-cache"
        if static_validator.is_not_modified(resp.headers, request.headers):
            return NotModifiedResponse(resp.headers)
        return resp

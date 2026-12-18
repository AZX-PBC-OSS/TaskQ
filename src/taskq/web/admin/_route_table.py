"""Route-table inspection without compiling lazily included routers.

FastAPI 0.140+ keeps ``include_router`` results as lazy wrappers in the host
application's route table. Materialising an included router builds every
effective route handler, which is wasted work when the caller only needs route
names or one route's mounted path. These helpers walk and resolve the public
route table directly, falling back to FastAPI's public APIs only for shapes
they do not recognise.
"""

from collections.abc import Iterator, Sequence
from typing import cast

from fastapi.routing import APIRoute, APIRouter, APIWebSocketRoute, iter_route_contexts
from starlette.routing import BaseRoute, Host, Mount, NoMatchFound, Route, WebSocketRoute

_STANDARD_LEAVES = (APIRoute, Route, WebSocketRoute, APIWebSocketRoute)


def iter_route_names(routes: Sequence[BaseRoute]) -> Iterator[str]:
    """Yield every route name reachable in *routes*, without compiling routers.

    Mount and Host containers yield their own name before their child names.
    Included routers are traversed through their original router so their
    lazy wrappers are never materialised. Any unrecognised route shape falls
    back to FastAPI's public route iterator. The table is walked live on every
    call so route-table changes stay immediately visible.
    """
    yield from _iter_route_names(routes, set())


def _iter_route_names(routes: Sequence[BaseRoute], visiting: set[int]) -> Iterator[str]:
    for route in routes:
        route_id = id(route)
        if route_id in visiting:
            continue
        visiting.add(route_id)
        try:
            if isinstance(route, (Mount, Host)):
                name: object = getattr(route, "name", None)
                if isinstance(name, str):
                    yield name
                yield from _iter_route_names(route.routes or (), visiting)
                continue
            if isinstance(route, _STANDARD_LEAVES):
                name = getattr(route, "name", None)
                if isinstance(name, str):
                    yield name
                continue
            original_router: object = getattr(route, "original_router", None)
            if isinstance(original_router, APIRouter):
                yield from _iter_route_names(original_router.routes, visiting)
                continue
            for context in iter_route_contexts((route,)):
                if isinstance(context.name, str):
                    yield context.name
                if isinstance(context.route, (Mount, Host)):
                    yield from _iter_route_names(context.route.routes or (), visiting)
        finally:
            visiting.discard(route_id)


def resolve_route_path(app: object, route_name: str) -> str | None:
    """Resolve *route_name* to a path with Starlette/FastAPI dispatch semantics.

    Returns ``None`` instead of raising ``NoMatchFound``. Walks ``app.routes``
    in dispatch order (delegating directly to ``app.url_path_for`` when *app*
    does not expose a ``Sequence`` ``routes`` attribute). Static ``APIRoute``
    instances that inherit ``APIRoute.url_path_for`` unchanged resolve without
    compiling included routers; any other shape is delegated to the public
    ``url_path_for`` of the outermost route that owns it.
    """
    routes: object = getattr(app, "routes", None)
    if not isinstance(routes, Sequence):
        url_path_for: object = getattr(app, "url_path_for", None)
        if not callable(url_path_for):
            return None
        try:
            return str(url_path_for(route_name))
        except NoMatchFound:
            return None
    # ``routes`` comes from a duck-typed application; the Sequence check above
    # is the boundary, and each element is validated as a BaseRoute below.
    for route in cast(Sequence[object], routes):
        if not isinstance(route, BaseRoute):
            continue
        try:
            resolved = _resolve_route_path_in(
                (route,),
                route_name,
                top_route=route,
                accumulated_prefix="",
                visiting=set(),
            )
        except NoMatchFound:
            continue
        if resolved is not None:
            return resolved
    return None


def _resolve_route_path_in(
    routes: Sequence[BaseRoute],
    route_name: str,
    *,
    top_route: BaseRoute,
    accumulated_prefix: str,
    visiting: set[int],
) -> str | None:
    for route in routes:
        route_id = id(route)
        if route_id in visiting:
            continue
        visiting.add(route_id)
        try:
            original_router: object = getattr(route, "original_router", None)
            if isinstance(original_router, APIRouter):
                include_context: object = getattr(route, "include_context", None)
                include_prefix: object = getattr(include_context, "prefix", None)
                if isinstance(include_prefix, str) and "{" not in include_prefix:
                    resolved = _resolve_route_path_in(
                        original_router.routes,
                        route_name,
                        top_route=top_route,
                        accumulated_prefix=accumulated_prefix + include_prefix,
                        visiting=visiting,
                    )
                    if resolved is not None:
                        return resolved
                elif _may_contain_url_name(original_router.routes, route_name):
                    return str(top_route.url_path_for(route_name))
                continue
            if isinstance(route, (Mount, Host)):
                container_name = route.name
                if container_name is None:
                    remaining_name = route_name
                elif route_name.startswith(f"{container_name}:"):
                    remaining_name = route_name[len(container_name) + 1 :]
                else:
                    continue
                if _may_contain_url_name(route.routes or (), remaining_name):
                    return str(top_route.url_path_for(route_name))
                continue
            if isinstance(route, _STANDARD_LEAVES):
                if route.name != route_name:
                    continue
                path: object = getattr(route, "path", None)
                if (
                    isinstance(route, APIRoute)
                    and type(route).url_path_for is APIRoute.url_path_for
                    and "url_path_for" not in route.__dict__
                    and isinstance(path, str)
                    and "{" not in path
                    and not route.param_convertors
                    and "{" not in accumulated_prefix
                ):
                    return accumulated_prefix + str(APIRoute.url_path_for(route, route_name))
                return str(top_route.url_path_for(route_name))
            return str(top_route.url_path_for(route_name))
        finally:
            visiting.discard(route_id)
    return None


def _may_contain_url_name(
    routes: Sequence[BaseRoute],
    route_name: str,
    visiting: set[int] | None = None,
) -> bool:
    """Whether *routes* could answer *route_name*, erring on the side of yes.

    A wrapped route that cannot be inspected returns ``True`` so the caller
    delegates to the public lookup rather than missing a real match.
    """
    active: set[int] = set() if visiting is None else visiting
    for route in routes:
        route_id = id(route)
        if route_id in active:
            continue
        active.add(route_id)
        try:
            if isinstance(route, (Mount, Host)):
                container_name = route.name
                if container_name is None:
                    remaining_name = route_name
                elif route_name.startswith(f"{container_name}:"):
                    remaining_name = route_name[len(container_name) + 1 :]
                else:
                    continue
                if _may_contain_url_name(route.routes or (), remaining_name, active):
                    return True
                continue
            original_router: object = getattr(route, "original_router", None)
            if isinstance(original_router, APIRouter):
                if _may_contain_url_name(original_router.routes, route_name, active):
                    return True
                continue
            if isinstance(route, _STANDARD_LEAVES):
                if route.name == route_name:
                    return True
                continue
            return True
        finally:
            active.discard(route_id)
    return False

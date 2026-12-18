"""Behavioural tests for the admin route-table helpers.

The helpers read route names and resolve mount paths from a host route table
without compiling lazily included routers. Framework-backed resolution cases
are checked against ``app.url_path_for`` so the helper cannot drift from
Starlette and FastAPI dispatch semantics.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

import pytest

pytest.importorskip("fastapi")

from fastapi import APIRouter, FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from starlette.applications import Starlette
from starlette.datastructures import URLPath
from starlette.routing import BaseRoute, Host, Mount, NoMatchFound, Route

from taskq.web.admin._route_table import iter_route_names, resolve_route_path

pytestmark = [pytest.mark.fastapi]


async def _api_endpoint() -> dict[str, bool]:
    return {"ok": True}


async def _starlette_endpoint(_request: Any) -> None:
    return None


def _router_with_route(path: str, name: str) -> APIRouter:
    router = APIRouter()
    router.add_api_route(path, _api_endpoint, name=name)
    return router


def _url_path_for(app: FastAPI, route_name: str) -> str | None:
    try:
        return str(app.url_path_for(route_name))
    except NoMatchFound:
        return None


def _assert_parity(app: FastAPI, route_name: str, expected: str | None) -> None:
    assert _url_path_for(app, route_name) == expected
    assert resolve_route_path(app, route_name) == expected


def test_resolve_route_path_matches_router_path_shapes() -> None:
    app = FastAPI()
    app.include_router(_router_with_route("/x", "root_x"))
    app.include_router(_router_with_route("/x", "prefixed_x"), prefix="/api")
    app.include_router(_router_with_route("/trail/", "trailing"), prefix="/api")

    _assert_parity(app, "root_x", "/x")
    _assert_parity(app, "prefixed_x", "/api/x")
    _assert_parity(app, "trailing", "/api/trail/")
    _assert_parity(app, "missing", None)


def test_resolve_route_path_ignores_app_root_path_like_url_path_for() -> None:
    app = FastAPI()
    app.root_path = "/edge"
    app.include_router(_router_with_route("/x", "edge_x"), prefix="/api")

    _assert_parity(app, "edge_x", "/api/x")


def test_resolve_route_path_matches_nested_router_prefixes() -> None:
    outer = APIRouter(prefix="/outer")
    inner = APIRouter()
    inner.add_api_route("/leaf", _api_endpoint, name="leaf")
    outer.include_router(inner, prefix="/inner")
    app = FastAPI()
    app.include_router(outer, prefix="/api")

    _assert_parity(app, "leaf", "/api/outer/inner/leaf")


def test_resolve_route_path_keeps_first_duplicate_match() -> None:
    app = FastAPI()
    app.include_router(_router_with_route("/first", "dup"))
    app.include_router(_router_with_route("/second", "dup"))

    _assert_parity(app, "dup", "/first")


def test_resolve_route_path_continues_past_an_unresolvable_duplicate() -> None:
    app = FastAPI()
    app.include_router(_router_with_route("/items/{item_id}", "lookup"))
    app.include_router(_router_with_route("/static", "lookup"))

    _assert_parity(app, "lookup", "/static")


def test_resolve_route_path_returns_none_for_parameterized_paths_without_params() -> None:
    app = FastAPI()
    app.include_router(_router_with_route("/items/{item_id}", "item"))
    app.include_router(_router_with_route("/x", "versioned"), prefix="/api/{version}")

    _assert_parity(app, "item", None)
    _assert_parity(app, "versioned", None)


def test_resolve_route_path_matches_unnamed_mount_and_host_children() -> None:
    host_app = FastAPI()
    host_app.router.routes.append(Route("/u", _starlette_endpoint, name="host_leaf"))
    app = FastAPI()
    app.router.routes.append(
        Mount("/mounted", routes=[Route("/admin/", _starlette_endpoint, name="admin")])
    )
    app.router.routes.append(Host("example.org", app=host_app, name=None))

    _assert_parity(app, "admin", "/mounted/admin/")
    _assert_parity(app, "host_leaf", "/u")


def test_resolve_route_path_matches_named_mount_and_host_namespaces() -> None:
    host_app = FastAPI()
    host_app.router.routes.append(Route("/h", _starlette_endpoint, name="h"))
    app = FastAPI()
    app.router.routes.append(
        Mount("/mounted", routes=[Route("/admin/", _starlette_endpoint, name="admin")], name="mnt")
    )
    app.router.routes.append(Host("example.org", app=host_app, name="host"))

    _assert_parity(app, "mnt:admin", "/mounted/admin/")
    _assert_parity(app, "admin", None)
    _assert_parity(app, "host:h", "/h")
    _assert_parity(app, "h", None)


def test_resolve_route_path_matches_mount_nested_inside_an_included_prefixed_router() -> None:
    router = APIRouter(prefix="/outer")
    router.routes.append(
        Mount("/mounted", routes=[Route("/admin/", _starlette_endpoint, name="admin")])
    )
    app = FastAPI()
    app.include_router(router, prefix="/api")

    _assert_parity(app, "admin", "/api/mounted/admin/")


def test_resolve_route_path_matches_host_nested_inside_an_included_router() -> None:
    host_app = FastAPI()
    host_app.router.routes.append(Route("/h", _starlette_endpoint, name="h"))
    router = APIRouter()
    router.routes.append(Host("example.org", app=host_app, name="host"))
    app = FastAPI()
    app.include_router(router, prefix="/api")

    _assert_parity(app, "host:h", "/api/h")
    _assert_parity(app, "h", None)


def test_resolve_route_path_matches_nested_named_mounts_and_hosts() -> None:
    inner_mount = Mount(
        "/inner",
        routes=[Route("/leaf", _starlette_endpoint, name="leaf")],
        name="inner",
    )
    outer_mount = Mount("/outer", routes=[inner_mount], name="outer")
    host_app = FastAPI()
    host_app.router.routes.append(
        Mount(
            "/sub",
            routes=[Route("/leaf", _starlette_endpoint, name="leaf")],
            name="sub",
        )
    )
    app = FastAPI()
    app.router.routes.append(outer_mount)
    app.router.routes.append(Host("example.org", app=host_app, name="host"))

    _assert_parity(app, "outer:inner:leaf", "/outer/inner/leaf")
    _assert_parity(app, "inner:leaf", None)
    _assert_parity(app, "host:sub:leaf", "/sub/leaf")
    _assert_parity(app, "sub:leaf", None)


def test_resolve_route_path_matches_a_named_mount_with_an_included_router() -> None:
    sub_app = FastAPI()
    sub_app.include_router(_router_with_route("/leaf", "included"), prefix="/v1")
    app = FastAPI()
    app.mount("/mounted", sub_app, name="mnt")

    _assert_parity(app, "mnt:included", "/mounted/v1/leaf")
    _assert_parity(app, "included", None)
    _assert_parity(app, "mnt:missing", None)


def test_resolve_route_path_matches_a_directly_registered_api_route() -> None:
    app = FastAPI()
    app.router.add_api_route("/flat", _api_endpoint, name="flat")

    _assert_parity(app, "flat", "/flat")


class _CustomUrlPathRoute(APIRoute):
    def url_path_for(self, name: str, /, **path_params: Any) -> URLPath:
        if name == self.name:
            return URLPath(path="/custom")
        raise NoMatchFound(name, path_params)


def test_resolve_route_path_falls_back_to_public_lookup_for_an_overridden_leaf() -> None:
    app = FastAPI()
    app.router.routes.append(_CustomUrlPathRoute("/raw", _api_endpoint, name="custom"))

    _assert_parity(app, "custom", "/custom")


def test_resolve_route_path_falls_back_to_an_instance_patched_url_path_for() -> None:
    app = FastAPI()
    route = APIRoute("/raw", _api_endpoint, name="patched")

    def patched_url_path_for(name: str, /, **path_params: Any) -> URLPath:
        if name == route.name:
            return URLPath(path="/patched")
        raise NoMatchFound(name, path_params)

    route.url_path_for = patched_url_path_for
    app.router.routes.append(route)

    _assert_parity(app, "patched", "/patched")


class _DuckApp:
    def __init__(self, paths: dict[str, str]) -> None:
        self._paths = paths
        self.asked: list[str] = []

    def url_path_for(self, name: str, /, **path_params: object) -> str:
        self.asked.append(name)
        path = self._paths.get(name)
        if path is None:
            raise NoMatchFound(name, path_params)
        return path


def test_resolve_route_path_delegates_to_a_duck_typed_app_without_routes() -> None:
    app = _DuckApp({"duck": "/duck/"})

    assert resolve_route_path(app, "duck") == "/duck/"
    assert resolve_route_path(app, "missing") is None
    assert app.asked == ["duck", "missing"]


class _OpaqueRoute(BaseRoute):
    def __init__(self, name: str, path: str) -> None:
        self.name = name
        self.path = path

    def url_path_for(self, name: str, /, **path_params: object) -> URLPath:
        if name == self.name:
            return URLPath(path=self.path)
        raise NoMatchFound(name, path_params)


class _RouteTableApp:
    def __init__(self, routes: Sequence[BaseRoute]) -> None:
        self.routes = list(routes)


def test_resolve_route_path_falls_back_for_an_opaque_top_level_route() -> None:
    app = _RouteTableApp([_OpaqueRoute("opaque", "/opaque/")])

    assert resolve_route_path(app, "opaque") == "/opaque/"
    assert resolve_route_path(app, "missing") is None


def test_resolve_route_path_delegates_nested_unknown_wrappers_to_the_outermost_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    router = APIRouter()
    router.routes.append(_OpaqueRoute("opaque", "/child-only/"))
    app = FastAPI()
    app.include_router(router, prefix="/api")
    top_route = app.routes[-1]
    calls: list[str] = []

    def wrapper_lookup(name: str, /, **path_params: object) -> URLPath:
        calls.append(name)
        if name == "opaque":
            return URLPath(path="/api/opaque/")
        raise NoMatchFound(name, path_params)

    monkeypatch.setattr(top_route, "url_path_for", wrapper_lookup)

    assert resolve_route_path(app, "opaque") == "/api/opaque/"
    assert calls == ["opaque"]


def test_iter_route_names_discovers_names_through_containers_and_included_routers() -> None:
    host_app = Starlette(routes=[Route("/h", _starlette_endpoint, name="host_leaf")])
    router = APIRouter()
    router.add_api_route("/x", _api_endpoint, name="included_leaf")
    router.routes.append(
        Mount(
            "/mounted",
            routes=[Route("/m", _starlette_endpoint, name="mounted_leaf")],
            name="mnt",
        )
    )
    router.routes.append(Host("example.org", app=host_app, name="host"))
    app = FastAPI()
    app.include_router(router)

    assert list(iter_route_names(app.routes[-1:])) == [
        "included_leaf",
        "mnt",
        "mounted_leaf",
        "host",
        "host_leaf",
    ]


def test_iter_route_names_sees_later_route_table_additions() -> None:
    router = APIRouter()
    router.add_api_route("/first", _api_endpoint, name="first")
    app = FastAPI()
    app.include_router(router)

    assert list(iter_route_names(app.routes[-1:])) == ["first"]
    router.add_api_route("/second", _api_endpoint, name="second")
    assert list(iter_route_names(app.routes[-1:])) == ["first", "second"]


def test_iter_route_names_falls_back_for_an_opaque_route() -> None:
    assert list(iter_route_names([_OpaqueRoute("opaque_leaf", "/opaque/")])) == ["opaque_leaf"]


def test_resolve_route_path_does_not_compile_preceding_included_routers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unrelated_route = APIRoute("/unrelated", _api_endpoint, name="unrelated")
    unrelated_router = APIRouter()
    unrelated_router.routes.append(unrelated_route)
    app = FastAPI()
    app.include_router(unrelated_router)
    app.include_router(_router_with_route("/admin", "admin_index"), prefix="/api")
    compiled: list[str] = []
    original_get_route_handler = unrelated_route.get_route_handler

    def counting_get_route_handler() -> Callable[..., Any]:
        compiled.append("unrelated")
        return original_get_route_handler()

    monkeypatch.setattr(unrelated_route, "get_route_handler", counting_get_route_handler)

    assert resolve_route_path(app, "admin_index") == "/api/admin"
    assert compiled == []
    assert str(app.url_path_for("admin_index")) == "/api/admin"
    response = TestClient(app).get("/unrelated")
    assert response.status_code == 200
    assert compiled == ["unrelated"]


def test_resolve_route_path_skips_compilation_for_a_static_built_in_route_under_a_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    route = APIRoute("/static", _api_endpoint, name="static")
    router = APIRouter()
    router.routes.append(route)
    app = FastAPI()
    app.include_router(router, prefix="/api")

    compiled: list[str] = []
    original_get_route_handler = route.get_route_handler

    def counting_get_route_handler() -> Callable[..., Any]:
        compiled.append("static")
        return original_get_route_handler()

    monkeypatch.setattr(route, "get_route_handler", counting_get_route_handler)

    assert resolve_route_path(app, "static") == "/api/static"
    assert compiled == []
    assert str(app.url_path_for("static")) == "/api/static"
    response = TestClient(app).get("/api/static")
    assert response.status_code == 200
    assert compiled == ["static"]


def test_resolve_route_path_skips_compilation_for_an_api_route_subclass_inheriting_url_path_for() -> (
    None
):
    compiled: list[str] = []

    class _CountingApiRoute(APIRoute):
        def get_route_handler(self) -> Callable[..., Any]:
            compiled.append(self.name)
            return super().get_route_handler()

    router = APIRouter(route_class=_CountingApiRoute)
    router.add_api_route("/static", _api_endpoint, name="subclass_static")
    app = FastAPI()
    app.include_router(router, prefix="/api")
    baseline = len(compiled)

    assert resolve_route_path(app, "subclass_static") == "/api/static"
    assert len(compiled) == baseline
    assert str(app.url_path_for("subclass_static")) == "/api/static"
    response = TestClient(app).get("/api/static")
    assert response.status_code == 200
    assert len(compiled) > baseline

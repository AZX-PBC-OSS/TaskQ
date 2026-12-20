"""Factory, authorization, error-contract, and OpenAPI tests for runs router."""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import asyncpg
import httpx
import structlog.testing
from fastapi import Depends, FastAPI, HTTPException, Request

import taskq.web.runs as runs_mod
from taskq._json_response import orjson_response_class
from taskq.web.runs import create_router
from tests.web_runs._fixtures import asgi_client

pytestmark = [pytest.mark.fastapi]

_RUN_ID = UUID("0195f0a0-0000-7000-8000-000000000001")
_JOB_ID = UUID("0195f0a0-0000-7000-8000-000000000002")
_EXPECTED_PATHS = {
    "/runs",
    "/runs/{run_id}",
    "/runs/{run_id}/input",
    "/runs/{run_id}/steps",
    "/runs/{run_id}/trace",
    "/runs/{run_id}/forks",
    "/runs/{run_a}/diff/{run_b}",
    "/runs/{run_a}/diff/{run_b}/steps/{step_key}",
    "/runs/{run_id}/steps/{step_key}/io",
    "/runs/{run_id}/decisions",
    "/jobs/{job_id}/tree",
    "/jobs/{job_id}/children",
    "/jobs/{job_id}/decisions",
}


class _UnrequestedPool:
    """A pool stub that fails loudly if any handler tries to query PostgreSQL."""

    def acquire(self, *args: object, **kwargs: object) -> Any:
        _ = (args, kwargs)
        raise AssertionError("the route queried PostgreSQL before failing closed")


class _ClientStub:
    def __init__(self, schema: str = "taskq") -> None:
        self.schema = schema


def _client(router: Any) -> httpx.AsyncClient:
    return asgi_client(router, raise_app_exceptions=True)


def _router(**kwargs: Any) -> Any:
    return create_router(
        _UnrequestedPool(),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool that asserts no query happens.
        **kwargs,
    )


def _app_with_router(router: Any) -> FastAPI:
    app = FastAPI()
    app.include_router(router)
    return app


# ── Factory validation ──────────────────────────────────────────────────


@pytest.mark.parametrize("hook_name", ["authorize_run", "authorize_list_runs", "authorize_job"])
@pytest.mark.parametrize("bad_hook", [object(), lambda *args: True])
def test_non_async_authorization_hooks_are_refused(hook_name: str, bad_hook: object) -> None:
    with pytest.raises(TypeError, match=hook_name):
        _router(**{hook_name: bad_hook})


@pytest.mark.parametrize(
    ("conflict", "value"),
    [
        pytest.param("pg_pool", object(), id="pg_pool"),
        pytest.param("resolve_pg_pool", object(), id="resolve_pg_pool"),
    ],
)
def test_client_is_refused_beside_a_conflicting_pool_source(conflict: str, value: object) -> None:
    kwargs: dict[str, Any] = {"client": _ClientStub()}
    if conflict == "pg_pool":
        kwargs[conflict] = value
        with pytest.raises(ValueError, match="pg_pool"):
            create_router(**kwargs)
        return
    kwargs[conflict] = value
    with pytest.raises(ValueError, match="resolve_pg_pool"):
        create_router(**kwargs)


def test_client_refuses_a_conflicting_schema() -> None:
    with pytest.raises(ValueError, match="does not match the TaskQ client's schema"):
        create_router(
            client=_ClientStub("embedder"),  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
            schema="other",
        )


def test_no_pool_source_is_refused() -> None:
    with pytest.raises(ValueError, match="pg_pool or resolve_pg_pool"):
        create_router()


def test_client_inherits_its_schema_and_composes_with_auth() -> None:
    async def _auth() -> None: ...

    router = create_router(
        client=_ClientStub("embedder"),  # pyright: ignore[reportArgumentType]  # Why: duck-typed client double.
        auth_dependency=_auth,
    )
    assert router is not None


def test_resolve_pg_pool_alone_is_accepted() -> None:
    def _resolve() -> None:
        return None

    router = create_router(resolve_pg_pool=_resolve)
    assert router is not None


@pytest.mark.parametrize(
    "bad_dependencies",
    [
        pytest.param(object(), id="object"),
        pytest.param("Depends(auth)", id="string"),
        pytest.param([object()], id="entry"),
    ],
)
def test_mutation_dependencies_reject_invalid_shapes(bad_dependencies: object) -> None:
    with pytest.raises(TypeError, match="mutation_dependencies"):
        create_router(
            _UnrequestedPool(),
            mutation_dependencies=bad_dependencies,  # pyright: ignore[reportArgumentType]  # Why: deliberately tests runtime validation of untyped host input.
        )


async def test_mutation_dependencies_attach_only_to_the_fork_mutation() -> None:
    calls: list[str] = []

    async def _guard() -> None:
        calls.append("guard")
        raise HTTPException(status_code=403, detail="mutation blocked")

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        calls.append("authorize_run")
        return False

    async def _authorize_runner() -> None:
        calls.append("auth")
        return None

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_authorize_runner,
        mutation_dependencies=[Depends(_guard)],
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        post = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "mutation-key"},
            json={"overrides": {"step": 1}},
        )
        get = await client.get(f"/runs/{_RUN_ID}/forks")

    assert post.status_code == 403
    assert post.json() == {"detail": "mutation blocked"}
    assert post.headers["cache-control"] == "no-store"
    assert get.status_code == 403
    assert calls == ["auth", "guard", "auth", "authorize_run"]


@pytest.mark.parametrize(
    ("allow_forks", "workflow_app"),
    [
        pytest.param(False, None, id="default-disabled"),
        pytest.param(True, None, id="missing-workflow-app"),
        pytest.param(False, object(), id="flag-false"),
    ],
)
async def test_fork_mutation_fails_closed_when_disabled(
    allow_forks: bool, workflow_app: object
) -> None:
    router = _router(allow_forks=allow_forks, workflow_app=workflow_app)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": {"step": 1}},
        )

    assert response.status_code == 403
    assert "disabled" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"


async def test_fork_post_rejects_unauthenticated_and_disabled_before_parsing_body() -> None:
    async def _reject_unauthenticated() -> None:
        raise HTTPException(status_code=401, detail="authentication required")

    unauth_router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_reject_unauthenticated,
    )
    async with _client(unauth_router) as client:
        unauth_resp = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": "valid-key",
            },
            content=b"{malformed-json",
        )
    assert unauth_resp.status_code == 401

    disabled_router = _router(allow_forks=False, workflow_app=None)
    async with _client(disabled_router) as client:
        disabled_resp = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": "valid-key",
            },
            content=b"{malformed-json",
        )
    assert disabled_resp.status_code == 403


def test_authorization_hooks_do_not_satisfy_the_auth_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _allow(*args: object) -> bool:
        _ = args
        return True

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    with pytest.raises(RuntimeError, match="auth_dependency"):
        _router(
            authorize_run=_allow,
            authorize_list_runs=_allow,
            authorize_job=_allow,
        )


async def test_pool_resolver_returning_none_is_503() -> None:
    async def _resolve() -> None:
        return None

    router = create_router(resolve_pg_pool=_resolve)
    async with _client(router) as client:
        response = await client.get("/runs")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"


async def test_disabled_fork_refuses_before_resolving_the_pool() -> None:
    router = create_router(resolve_pg_pool=lambda: None)
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": {"step": 1}},
        )

    assert response.status_code == 403
    assert "disabled" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"


# ── OpenAPI ─────────────────────────────────────────────────────────────


def test_openapi_exposes_all_routes_with_explicit_response_schemas() -> None:
    schema = _app_with_router(_router()).openapi()

    assert set(schema["paths"]) == _EXPECTED_PATHS
    for path in _EXPECTED_PATHS:
        assert "get" in schema["paths"][path]
    assert "post" not in schema["paths"]["/runs/{run_id}/forks"]
    components = schema["components"]["schemas"]
    for model_name in (
        "RunPageResponse",
        "RunReviewResponse",
        "BoundedValueResponse",
        "StepSummaryPageResponse",
        "TraceEventPageResponse",
        "ForkLinkPageResponse",
        "ForkLinkResponse",
        "RunDiffResponse",
        "StepDiffViewResponse",
        "StepDiffResponse",
        "StepDiffOpResponse",
        "StepTargetResponse",
        "StepIOViewResponse",
        "DecisionPageResponse",
        "JobTreeResponse",
        "LineageChildrenPageResponse",
    ):
        assert model_name in components


def test_openapi_exposes_post_fork_only_when_enabled() -> None:
    from taskq.workflows import WorkflowApp

    schema = _app_with_router(_router(allow_forks=True, workflow_app=WorkflowApp())).openapi()
    operations = schema["paths"]["/runs/{run_id}/forks"]

    assert "post" in operations
    assert {"200", "201", "504"} <= set(operations["post"]["responses"])
    # The header and body are read manually inside the handler (after the auth
    # and fork gates), so their OpenAPI contract comes from openapi_extra.
    params = {
        (param["name"], param["in"]): param for param in operations["post"].get("parameters", [])
    }
    assert ("run_id", "path") in params
    assert params[("run_id", "path")]["required"] is True
    assert ("Idempotency-Key", "header") in params
    idempotency_param = params[("Idempotency-Key", "header")]
    assert idempotency_param["required"] is True
    assert idempotency_param["schema"]["minLength"] == 1
    assert idempotency_param["schema"]["maxLength"] == 128
    assert idempotency_param["schema"]["pattern"] == r"^[\x21-\x7e]{1,128}$"
    request_body = operations["post"]["requestBody"]
    assert request_body["required"] is True
    body_schema = request_body["content"]["application/json"]["schema"]
    assert body_schema["title"] == "ForkRunRequest"
    assert body_schema["additionalProperties"] is False
    components = schema["components"]["schemas"]
    assert "ForkRunResponse" in components


def test_fork_post_openapi_declares_error_matrix_and_problem_details_504() -> None:
    from taskq.workflows import WorkflowApp

    schema = _app_with_router(_router(allow_forks=True, workflow_app=WorkflowApp())).openapi()
    responses = schema["paths"]["/runs/{run_id}/forks"]["post"]["responses"]

    assert {
        "200",
        "201",
        "400",
        "403",
        "404",
        "409",
        "413",
        "415",
        "422",
        "429",
        "504",
    } <= set(responses)
    content_504 = responses["504"].get("content", {})
    assert "application/problem+json" in content_504, responses["504"]


async def test_host_raised_http_exception_details_propagate_unchanged() -> None:
    from fastapi import HTTPException

    # A host dependency speaks its own error envelope; the runs router
    # passes the detail through verbatim instead of flattening it into the
    # string-detail shape the shared body-boundary helpers use.
    async def _auth() -> str:
        raise HTTPException(
            status_code=401,
            detail={"error": "host_token_invalid", "detail": "host auth refused the token"},
        )

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_auth,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": {"step": 1}},
        )

    assert response.status_code == 401
    assert response.json() == {
        "detail": {"error": "host_token_invalid", "detail": "host auth refused the token"}
    }
    assert response.headers["cache-control"] == "no-store"


async def test_fork_post_flattens_shared_body_errors_to_runs_string_detail_envelope() -> None:
    from taskq.workflows import WorkflowApp

    async def _principal() -> str:
        return "operator-alice"

    router = _router(
        allow_forks=True,
        workflow_app=WorkflowApp(),
        auth_dependency=_principal,
    )
    async with _client(router) as client:
        unsupported = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={
                "Content-Type": "text/plain",
                "Idempotency-Key": "valid-key-415",
            },
            content=b"{}",
        )
        bad_length = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={
                "Content-Type": "application/json",
                "Content-Length": "not-a-number",
                "Idempotency-Key": "valid-key-400",
            },
            content=b"{}",
        )
        oversized = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={
                "Content-Type": "application/json",
                "Content-Length": "99999999",
                "Idempotency-Key": "valid-key-413",
            },
            content=b"{}",
        )

    assert unsupported.status_code == 415
    assert isinstance(unsupported.json()["detail"], str), unsupported.json()
    assert bad_length.status_code == 400
    assert isinstance(bad_length.json()["detail"], str), bad_length.json()
    assert oversized.status_code == 413
    assert isinstance(oversized.json()["detail"], str), oversized.json()


def test_fork_error_detail_truncation_reports_the_dropped_count() -> None:
    detail = runs_mod._safe_fork_error_detail(  # pyright: ignore[reportPrivateUsage]  # Why: the runs error envelope's own bound is the contract under test.
        ValueError("x" * 1_100)
    )

    assert len(detail) <= 1_024
    assert "more characters" in detail
    assert not detail.endswith("xxx")


def test_openapi_operation_ids_are_unique() -> None:
    schema = _app_with_router(_router()).openapi()

    operation_ids = [
        operation["operationId"]
        for path_item in schema["paths"].values()
        for method, operation in path_item.items()
        if method in {"get", "post", "head"}
    ]

    assert len(operation_ids) == len(set(operation_ids))


def test_openapi_operation_ids_are_unique_with_fork_enabled() -> None:
    from taskq.workflows import WorkflowApp

    schema = _app_with_router(_router(allow_forks=True, workflow_app=WorkflowApp())).openapi()
    operation_ids = [
        operation["operationId"]
        for path_item in schema["paths"].values()
        for method, operation in path_item.items()
        if method in {"get", "post", "head"}
    ]

    assert len(operation_ids) == len(set(operation_ids))


def test_include_in_schema_false_omits_routes_from_openapi() -> None:
    schema = _app_with_router(_router(include_in_schema=False)).openapi()
    assert set(schema.get("paths", {})) == set()


def test_route_responses_use_the_orjson_response_class() -> None:
    orjson_cls = orjson_response_class()
    router = _router()
    assert router.routes
    assert all(route.response_class is orjson_cls for route in router.routes)


# ── Auth dependency and fail-closed collection ──────────────────────────


async def test_auth_dependency_gates_routes_and_marks_errors_no_store() -> None:
    async def _deny() -> None:
        raise HTTPException(status_code=401, detail="sign in")

    router = _router(auth_dependency=_deny)
    async with _client(router) as client:
        response = await client.get("/runs")

    assert response.status_code == 401
    assert response.json() == {"detail": "sign in"}
    assert response.headers["cache-control"] == "no-store"


async def test_get_runs_fails_closed_when_only_authorize_run_is_configured() -> None:
    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        return True

    router = _router(authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get("/runs")

    assert response.status_code == 403
    assert "collection" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("return_value", [False, 1, "yes", None])
async def test_authorize_list_runs_denial_and_truthy_non_bool_fail_closed(
    return_value: object,
) -> None:
    calls: list[str] = []

    async def _list(request: Request) -> object:
        _ = request
        calls.append("list")
        return return_value

    router = _router(authorize_list_runs=_list)  # pyright: ignore[reportArgumentType]  # Why: deliberately tests non-bool truthy returns.
    async with _client(router) as client:
        response = await client.get("/runs")
    assert response.status_code == 403
    assert response.headers["cache-control"] == "no-store"
    assert calls == ["list"]


async def test_authorize_list_runs_propagates_host_http_exception() -> None:
    async def _hide(request: Request) -> bool:
        _ = request
        raise HTTPException(status_code=404, detail="run collection not found")

    router = _router(authorize_list_runs=_hide)
    async with _client(router) as client:
        response = await client.get("/runs")

    assert response.status_code == 404
    assert response.json() == {"detail": "run collection not found"}
    assert response.headers["cache-control"] == "no-store"


# ── Direct run authorization contract ───────────────────────────────────


@pytest.mark.parametrize(
    ("path", "expected_action"),
    [
        pytest.param(f"/runs/{_RUN_ID}", "read", id="run"),
        pytest.param(f"/runs/{_RUN_ID}/input", "read_io", id="input"),
        pytest.param(f"/runs/{_RUN_ID}/steps", "read", id="steps"),
        pytest.param(f"/runs/{_RUN_ID}/trace", "read", id="trace"),
        pytest.param(f"/runs/{_RUN_ID}/forks", "read", id="forks"),
        pytest.param(f"/runs/{_RUN_ID}/steps/step/io", "read_io", id="step-io"),
        pytest.param(f"/runs/{_RUN_ID}/decisions", "read", id="decisions"),
    ],
)
async def test_direct_run_route_authorizes_before_querying_with_action(
    path: str, expected_action: str
) -> None:
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        calls.append((run_id, action))
        raise HTTPException(status_code=404, detail="run hidden")

    router = _router(authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 404
    assert response.json() == {"detail": "run hidden"}
    assert response.headers["cache-control"] == "no-store"
    assert calls == [(_RUN_ID, expected_action)]


@pytest.mark.parametrize("return_value", [False, 1, "yes", None])
async def test_authorize_run_requires_exact_true(return_value: object) -> None:
    async def _authorize_run(request: Request, run_id: UUID, action: str) -> object:
        _ = (request, run_id, action)
        return return_value

    router = _router(authorize_run=_authorize_run)  # pyright: ignore[reportArgumentType]  # Why: deliberately tests non-bool truthy returns.
    async with _client(router) as client:
        response = await client.get(f"/runs/{_RUN_ID}")

    assert response.status_code == 403
    assert response.json() == {"detail": "not authorized"}
    assert response.headers["cache-control"] == "no-store"


async def test_authorize_run_timeout_is_503_with_retry_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        await asyncio.Event().wait()
        return True

    monkeypatch.setattr(runs_mod, "_AUTHORIZATION_TIMEOUT_SECS", 0.02)
    router = _router(authorize_run=_authorize_run)
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get(f"/runs/{_RUN_ID}")

    assert response.status_code == 503
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"detail": "authorization unavailable"}
    timeout_logs = [entry for entry in logs if entry.get("event") == "runs-authorization-timeout"]
    assert timeout_logs, logs
    assert timeout_logs[0]["log_level"] == "warning"
    assert timeout_logs[0]["operation"] == "run"
    assert timeout_logs[0]["resource_id"] == str(_RUN_ID)


async def test_authorize_run_unexpected_error_is_generic_500() -> None:
    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        raise RuntimeError("internal secret token")

    router = _router(authorize_run=_authorize_run)
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get(f"/runs/{_RUN_ID}")

    assert response.status_code == 500
    assert response.json() == {"detail": "authorization failed"}
    assert "secret" not in response.text
    assert response.headers["cache-control"] == "no-store"
    failed_logs = [entry for entry in logs if entry.get("event") == "runs-authorization-failed"]
    assert failed_logs, logs
    assert failed_logs[0]["log_level"] == "error"
    assert failed_logs[0]["operation"] == "run"
    assert failed_logs[0]["error_type"] == "RuntimeError"


async def test_host_raised_timeout_error_is_500_not_our_503() -> None:
    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = (request, run_id, action)
        raise TimeoutError("host-side timeout")

    router = _router(authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(f"/runs/{_RUN_ID}")

    assert response.status_code == 500
    assert response.json() == {"detail": "authorization failed"}


# ── Direct job authorization contract ───────────────────────────────────


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(f"/jobs/{_JOB_ID}/tree", id="tree"),
        pytest.param(f"/jobs/{_JOB_ID}/children", id="children"),
        pytest.param(f"/jobs/{_JOB_ID}/decisions", id="decisions"),
    ],
)
async def test_direct_job_route_authorizes_before_querying_with_read_action(path: str) -> None:
    calls: list[tuple[UUID, str]] = []

    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = request
        calls.append((job_id, action))
        raise HTTPException(status_code=404, detail="job hidden")

    router = _router(authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 404
    assert response.json() == {"detail": "job hidden"}
    assert response.headers["cache-control"] == "no-store"
    assert calls == [(_JOB_ID, "read")]


async def test_authorize_job_requires_exact_true() -> None:
    async def _authorize_job(request: Request, job_id: UUID, action: str) -> object:
        _ = (request, job_id, action)
        return "truthy"

    router = _router(authorize_job=_authorize_job)  # pyright: ignore[reportArgumentType]  # Why: deliberately tests non-bool truthy return.
    async with _client(router) as client:
        response = await client.get(f"/jobs/{_JOB_ID}/tree")

    assert response.status_code == 403
    assert response.json() == {"detail": "not authorized"}


async def test_authorize_job_unexpected_error_is_generic_500() -> None:
    async def _authorize_job(request: Request, job_id: UUID, action: str) -> bool:
        _ = (request, job_id, action)
        raise RuntimeError("database password is hunter2")

    router = _router(authorize_job=_authorize_job)
    async with _client(router) as client:
        response = await client.get(f"/jobs/{_JOB_ID}/children")

    assert response.status_code == 500
    assert response.json() == {"detail": "authorization failed"}
    assert "hunter2" not in response.text


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(f"/runs/{_RUN_ID}/diff/{_JOB_ID}", id="run-diff"),
        pytest.param(f"/runs/{_RUN_ID}/diff/{_JOB_ID}/steps/step", id="step-diff"),
    ],
)
@pytest.mark.parametrize("denied_side", ["a", "b"])
async def test_diff_routes_authorize_both_runs_with_diff_action_and_hide_denial(
    path: str, denied_side: str
) -> None:
    denied_id = _RUN_ID if denied_side == "a" else _JOB_ID
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> object:
        _ = request
        calls.append((run_id, action))
        return run_id != denied_id

    router = _router(authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 403
    assert response.json() == {"detail": "not authorized"}
    assert response.headers["cache-control"] == "no-store"
    # The step-diff route serves the same redacted I/O views as the step
    # I/O route, so it authorizes "read_io" alongside "diff" on both runs.
    expected_actions = {"diff", "read_io"} if path.endswith("/steps/step") else {"diff"}
    assert set(calls) == {
        (run_id, action) for run_id in (_RUN_ID, _JOB_ID) for action in expected_actions
    }


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(f"/runs/{_RUN_ID}/diff/{_JOB_ID}", id="run-diff"),
        pytest.param(f"/runs/{_RUN_ID}/diff/{_JOB_ID}/steps/step", id="step-diff"),
    ],
)
@pytest.mark.parametrize("denied_side", ["a", "b"])
async def test_diff_routes_propagate_host_404_authorization_exception(
    path: str, denied_side: str
) -> None:
    denied_id = _RUN_ID if denied_side == "a" else _JOB_ID
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> object:
        _ = request
        calls.append((run_id, action))
        if run_id == denied_id:
            raise HTTPException(status_code=404, detail="hidden")
        return True

    router = _router(authorize_run=_authorize_run)
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == 404
    assert response.json() == {"detail": "hidden"}
    assert response.headers["cache-control"] == "no-store"
    expected_actions = {"diff", "read_io"} if path.endswith("/steps/step") else {"diff"}
    assert set(calls) == {
        (run_id, action) for run_id in (_RUN_ID, _JOB_ID) for action in expected_actions
    }


async def test_fork_mutation_authorizes_action_fork_before_any_write() -> None:
    calls: list[tuple[UUID, str]] = []

    async def _authorize_run(request: Request, run_id: UUID, action: str) -> bool:
        _ = request
        calls.append((run_id, action))
        return False

    async def _auth() -> str:
        return "operator-contract"

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_auth,
        authorize_run=_authorize_run,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": {"step": 1}},
        )

    assert response.status_code == 403
    assert response.json() == {"detail": "not authorized"}
    assert response.headers["cache-control"] == "no-store"
    assert calls == [(_RUN_ID, "fork")]


@pytest.mark.parametrize(
    "idempotency_key",
    [
        pytest.param(None, id="missing"),
        pytest.param("", id="empty"),
        pytest.param("k" * 129, id="over-long"),
        pytest.param("bad key", id="space"),
        pytest.param("bad\tkey", id="tab"),
    ],
)
async def test_fork_mutation_rejects_invalid_idempotency_key_without_querying(
    idempotency_key: str | None,
) -> None:
    async def _auth() -> str:
        return "operator-contract"

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_auth,
    )
    headers = {} if idempotency_key is None else {"Idempotency-Key": idempotency_key}
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers=headers,
            json={"overrides": {"step": 1}},
        )

    assert response.status_code == 400
    assert "Idempotency-Key" in response.json()["detail"]
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    ("path", "expected_status"),
    [
        pytest.param(
            f"/runs/{_RUN_ID}/diff/{_JOB_ID}?"
            + "&".join(f"value_target=step-{index}" for index in range(17)),
            400,
            id="too-many-value-targets",
        ),
        pytest.param(
            f"/runs/{_RUN_ID}/diff/{_JOB_ID}?value_target=bad/key",
            400,
            id="invalid-value-target",
        ),
        pytest.param(
            f"/runs/{_RUN_ID}/diff/{_JOB_ID}/steps/__flow__",
            400,
            id="reserved-step-key",
        ),
        pytest.param(
            f"/runs/{_RUN_ID}/diff/{_JOB_ID}/steps/step?map_index=-1",
            422,
            id="negative-map-index",
        ),
    ],
)
async def test_diff_routes_validate_targets_before_querying(
    path: str, expected_status: int
) -> None:
    router = _router()
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == expected_status
    assert "detail" in response.json()
    assert response.headers["cache-control"] == "no-store"


# ── Invalid query and target validation ─────────────────────────────────


@pytest.mark.parametrize(
    ("path", "expected_status"),
    [
        pytest.param("/runs?limit=0", 422, id="runs-limit-zero"),
        pytest.param("/runs?limit=101", 422, id="runs-limit-over-max"),
        pytest.param(f"/jobs/{_JOB_ID}/children?limit=101", 422, id="children-limit-over-max"),
        pytest.param(f"/jobs/{_JOB_ID}/children?limit=0", 422, id="children-limit-zero"),
        pytest.param(f"/jobs/{_JOB_ID}/tree?max_nodes=201", 422, id="tree-max-nodes-over-max"),
        pytest.param(f"/jobs/{_JOB_ID}/tree?max_nodes=0", 422, id="tree-max-nodes-zero"),
        pytest.param(f"/runs/{_RUN_ID}/steps?limit=201", 422, id="steps-limit-over-max"),
        pytest.param(f"/runs/{_RUN_ID}/trace?limit=201", 422, id="trace-limit-over-max"),
        pytest.param(f"/runs/{_RUN_ID}/decisions?limit=101", 422, id="decisions-limit-over-max"),
        pytest.param(f"/runs/{_RUN_ID}/steps/step/io?map_index=-1", 422, id="negative-map-index"),
        pytest.param(f"/runs/{_RUN_ID}/decisions?map_index=0", 400, id="map-index-without-step"),
        pytest.param(f"/runs/{_RUN_ID}/steps/__flow__/io", 400, id="reserved-step-key"),
        pytest.param("/runs?status=not-a-status", 422, id="runs-invalid-status"),
        pytest.param("/runs?cursor=not-a-cursor", 400, id="runs-bad-cursor"),
        pytest.param(
            f"/jobs/{_JOB_ID}/children?cursor=not-a-cursor", 400, id="children-bad-cursor"
        ),
        pytest.param(
            f"/jobs/{_JOB_ID}/decisions?cursor=not-a-cursor", 400, id="decisions-bad-cursor"
        ),
        pytest.param(
            f"/jobs/{_JOB_ID}/decisions?cursor=0001-01-01T00:00:00%2B05:30%7C1",
            400,
            id="job-decisions-underflow-cursor",
        ),
        pytest.param(
            f"/jobs/{_JOB_ID}/decisions?cursor=9999-12-31T23:59:59-05:00%7C1",
            400,
            id="job-decisions-overflow-cursor",
        ),
    ],
)
async def test_invalid_query_or_target_is_rejected_without_querying(
    path: str, expected_status: int
) -> None:
    router = _router()
    async with _client(router) as client:
        response = await client.get(path)

    assert response.status_code == expected_status
    assert "detail" in response.json()
    assert response.headers["cache-control"] == "no-store"


async def test_fork_request_rejects_client_supplied_principal() -> None:
    async def _auth() -> str:
        return "operator-contract"

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_auth,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": {"step": 1}, "principal": "client-supplied"},
        )

    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"
    assert any(error["loc"][-1] == "principal" for error in response.json()["detail"])


async def test_validation_error_preserves_fastapi_422_shape() -> None:
    router = _router()
    async with _client(router) as client:
        response = await client.get("/runs?limit=not-a-number")

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"][-1] == "limit"
    assert response.headers["cache-control"] == "no-store"


async def test_fork_validation_error_does_not_echo_rejected_override_input() -> None:
    secret = "sk-live-rejected-override-secret"
    router = _router(allow_forks=True, workflow_app=object())
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers={"Idempotency-Key": "valid-key"},
            json={"overrides": [{"score": secret}]},
        )

    assert response.status_code == 422
    assert secret not in response.text
    detail = response.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"][-1] == "overrides"
    assert response.headers["cache-control"] == "no-store"


async def test_fork_post_rejects_duplicate_idempotency_key_headers_before_db() -> None:
    class _NoQueryPool:
        def acquire(self, *args: object, **kwargs: object) -> Any:
            _ = (args, kwargs)
            raise AssertionError("duplicate Idempotency-Key reached PostgreSQL")

    async def _principal() -> str:
        return "alice"

    router = create_router(
        _NoQueryPool(),  # type: ignore[arg-type]  # Why: stub proves no DB work runs on duplicate headers.
        schema="taskq",
        workflow_app=object(),
        allow_forks=True,
        auth_dependency=_principal,
    )
    async with _client(router) as client:
        response = await client.post(
            f"/runs/{_RUN_ID}/forks",
            headers=[
                ("Idempotency-Key", "first-key"),
                ("Idempotency-Key", "second-key"),
                ("Content-Type", "application/json"),
            ],
            content=b'{"input": 1}',
        )

    assert response.status_code == 400, response.text
    assert response.json() == {"detail": "multiple Idempotency-Key headers were supplied"}
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("reader_position", ["mutation_dependency", "auth_dependency"])
async def test_fork_post_with_body_reading_dependency_reuses_cached_body_and_enforces_cap(
    reader_position: str,
) -> None:
    from fastapi import Depends

    observed_bodies: list[object] = []

    async def _read_body_guard(request: Request) -> None:
        observed_bodies.append(await request.json())

    async def _auth_plain() -> str:
        return "alice"

    async def _auth_body_reader(request: Request) -> str:
        observed_bodies.append(await request.json())
        return "alice"

    router = _router(
        allow_forks=True,
        workflow_app=object(),
        auth_dependency=_auth_body_reader if reader_position == "auth_dependency" else _auth_plain,
        mutation_dependencies=(
            [Depends(_read_body_guard)] if reader_position == "mutation_dependency" else None
        ),
        max_fork_body_bytes=64,
    )
    async with _client(router) as client:
        # Invalid schema field proves the handler actually parsed the replayed
        # body without hanging on an already-drained ASGI receive channel.
        invalid_resp = await asyncio.wait_for(
            client.post(
                f"/runs/{_RUN_ID}/forks",
                headers={"Idempotency-Key": "guard-key", "Content-Type": "application/json"},
                content=b'{"unknown_field": 1}',
            ),
            timeout=3.0,
        )
        # An oversized already-buffered body still trips the 413 cap (sent as
        # a chunked stream without Content-Length so the cap check runs on the
        # cached buffer rather than the Content-Length header).
        oversized_payload = b'{"input": "' + (b"x" * 100) + b'"}'

        async def _chunks() -> Any:
            yield oversized_payload

        oversized_resp = await asyncio.wait_for(
            client.post(
                f"/runs/{_RUN_ID}/forks",
                headers={"Idempotency-Key": "guard-key-2", "Content-Type": "application/json"},
                content=_chunks(),
            ),
            timeout=3.0,
        )

    assert invalid_resp.status_code == 422, invalid_resp.text
    assert observed_bodies[0] == {"unknown_field": 1}
    assert oversized_resp.status_code == 413, oversized_resp.text
    assert oversized_resp.json() == {"detail": "request body exceeds the configured limit"}


async def test_postgres_outage_returns_503_and_logs_classified_warning() -> None:
    class _OutagePool:
        def acquire(self, *args: object, **kwargs: object) -> Any:
            _ = (args, kwargs)
            raise asyncpg.exceptions.PostgresConnectionError("connection closed")

    router = create_router(
        _OutagePool(),  # type: ignore[arg-type]  # Why: outage stub raises before any query runs.
        schema="taskq",
    )
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get("/runs")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    outage_logs = [entry for entry in logs if entry.get("event") == "runs-postgres-unavailable"]
    assert outage_logs, logs
    assert outage_logs[0]["log_level"] == "warning"
    assert outage_logs[0]["reason"] == "database_outage"
    assert outage_logs[0]["error_type"] == "PostgresConnectionError"


async def test_missing_pool_returns_503_and_logs_classified_warning() -> None:
    router = create_router(resolve_pg_pool=lambda: None, schema="taskq")
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get("/runs")

    assert response.status_code == 503
    assert response.json() == {"detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert response.headers["cache-control"] == "no-store"
    outage_logs = [entry for entry in logs if entry.get("event") == "runs-postgres-unavailable"]
    assert outage_logs, logs
    assert outage_logs[0]["log_level"] == "warning"
    assert outage_logs[0]["reason"] == "pool_unavailable"


async def test_unexpected_handler_failure_returns_500_and_logs_classified_error() -> None:
    class _BrokenPool:
        def acquire(self, *args: object, **kwargs: object) -> Any:
            _ = (args, kwargs)
            raise RuntimeError("unexpected internal failure")

    router = create_router(
        _BrokenPool(),  # type: ignore[arg-type]  # Why: failure stub verifies boundary error logging.
        schema="taskq",
    )
    with structlog.testing.capture_logs() as logs:
        async with _client(router) as client:
            response = await client.get("/runs")

    assert response.status_code == 500
    assert response.json() == {"detail": "internal server error"}
    assert "unexpected" not in response.text
    assert response.headers["cache-control"] == "no-store"
    error_logs = [entry for entry in logs if entry.get("event") == "runs-request-failed"]
    assert error_logs, logs
    assert error_logs[0]["log_level"] == "error"
    assert error_logs[0]["error_type"] == "RuntimeError"

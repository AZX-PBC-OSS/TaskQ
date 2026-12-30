"""Behavioural tests for the embeddable HTTP enqueue router.

The unit tier drives the router through a real FastAPI application and
``httpx.AsyncClient`` over ``ASGITransport`` against a real ``JobsClient`` and
``InMemoryBackend`` wherever the client contract can be exercised that way.
Only the rare transport failures that a unit backend cannot naturally produce
are injected through the public ``TaskQClient`` seam.

The integration tier at the bottom drives the same router through a real
``TaskQ`` and ``PostgresBackend`` on a migrated PostgreSQL schema, proving
direct-vs-HTTP parity, pool checkout bounds, stored defaults convergence, and
dispatch of both HTTP-enqueued and raw-SQL-enqueued jobs by a real worker.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import subprocess
import sys
import time
import warnings
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from typing import Annotated, Any, Literal
from uuid import UUID

import asyncpg
import httpx
import pytest
import structlog

pytest.importorskip("fastapi")

from asyncpg.exceptions import UndefinedTableError
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic_core import PydanticCustomError

import taskq.obs._otel as otel_mod
from taskq import TaskQ
from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq._reaper import reap_cancelled_child
from taskq.actor import ActorRef, actor
from taskq.actor_config import actor_config_from_ref
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import JobFilter, JobRow
from taskq.client import JobsClient
from taskq.constants import require_schema
from taskq.exceptions import (
    ClientNotOpenError,
    IdempotencyKeyActorMismatchError,
    IdempotencyKeyLockTimeoutError,
    MaxPendingExceededError,
    MaxPendingLockTimeoutError,
    PayloadValidationError,
    QueueRetiringError,
    SchemaNotMigratedError,
    SingletonCollisionError,
    UniqueForLockTimeoutError,
    UnknownQueueError,
)
from taskq.retry import RetryPolicy
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import setup_tracer
from taskq.testing.pg import seed_actors
from taskq.testing.settings import make_integration_settings_dict
from taskq.web._token_auth import token_auth as leaf_token_auth
from taskq.web.enqueue import (
    ActorSchemaResponse,
    EnqueueRequest,
    EnqueueResponse,
    EnqueueValidationError,
    create_router,
)
from tests._http_body_bounds import TrackingChunkStream

pytestmark = [pytest.mark.fastapi]

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _OrderPayload(BaseModel):
    value: int


class _StrictPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: int = Field(ge=1)


class _SecretivePayload(BaseModel):
    value: str

    @field_validator("value")
    @classmethod
    def reject_value(cls, value: str) -> str:
        raise ValueError(f"rejected payload value {value}")


class _CustomErrorPayload(BaseModel):
    value: object

    @field_validator("value")
    @classmethod
    def reject_value(cls, value: str) -> str:
        raise PydanticCustomError("payload_rejection", "rejected {value}", {"value": repr(value)})


class _BuiltInCustomErrorPayload(BaseModel):
    value: str

    @field_validator("value")
    @classmethod
    def reject_value(cls, value: str) -> str:
        raise PydanticCustomError("int_parsing", f"rejected payload value {value}")


class _CardPayment(BaseModel):
    kind: Literal["card"]


class _BankPayment(BaseModel):
    kind: Literal["bank"]


class _PaymentPayload(BaseModel):
    payment: _CardPayment | _BankPayment = Field(discriminator="kind")


@actor(name="process_order")
async def _process_order(payload: _OrderPayload) -> None:
    pass


@actor(name="validate_invoice")
async def _validate_invoice(payload: _StrictPayload) -> None:
    pass


@actor(name="reject_secret_payload")
async def _reject_secret_payload(payload: _SecretivePayload) -> None:
    pass


@actor(name="reject_custom_error_payload")
async def _reject_custom_error_payload(payload: _CustomErrorPayload) -> None:
    pass


@actor(name="reject_built_in_custom_error_payload")
async def _reject_built_in_custom_error_payload(payload: _BuiltInCustomErrorPayload) -> None:
    pass


@actor(name="validate_payment")
async def _validate_payment(payload: _PaymentPayload) -> None:
    pass


async def _allow_all() -> str:
    return "ok"


def _dev_settings(**overrides: str) -> TaskQSettings:
    values = {"TASKQ_ENVIRONMENT": "dev"}
    values.update(overrides)
    return TaskQSettings.load_from_dict(values)


def _production_settings(**overrides: str) -> TaskQSettings:
    values = {"TASKQ_ENVIRONMENT": "production"}
    values.update(overrides)
    return TaskQSettings.load_from_dict(values)


def _make_queued_actor(name: str, queue: str) -> ActorRef[_OrderPayload, None]:
    @actor(name=name, queue=queue)
    async def _handler(payload: _OrderPayload) -> None:
        pass

    return _handler


def _make_singleton_actor(
    name: str, *, time_budget: timedelta | None
) -> ActorRef[_OrderPayload, None]:
    retry = (
        RetryPolicy(kind="indefinite", time_budget=time_budget) if time_budget is not None else None
    )

    @actor(name=name, singleton=True, retry=retry)
    async def _handler(payload: _OrderPayload) -> None:
        pass

    return _handler


def _make_capped_actor(name: str, max_pending: int) -> ActorRef[_OrderPayload, None]:
    @actor(name=name, max_pending=max_pending)
    async def _handler(payload: _OrderPayload) -> None:
        pass

    return _handler


def _make_unique_actor(name: str, window: timedelta) -> ActorRef[_OrderPayload, None]:
    @actor(name=name, unique_for=window)
    async def _handler(payload: _OrderPayload) -> None:
        pass

    return _handler


class _RecordingBackend(InMemoryBackend):
    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.acquire_timeouts: list[float | None] = []

    async def enqueue(self, args: Any, *, acquire_timeout: float | None = None) -> Any:
        self.acquire_timeouts.append(acquire_timeout)
        return await super().enqueue(args, acquire_timeout=acquire_timeout)


class _SnapshotFailingBackend(InMemoryBackend):
    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.fail_snapshots = True
        self.snapshot_error: Exception = RuntimeError("snapshot read failed")

    async def get_actor_snapshots(self) -> dict[str, Any]:
        if self.fail_snapshots:
            raise self.snapshot_error
        return await super().get_actor_snapshots()


class _EnqueueTimeoutBackend(InMemoryBackend):
    async def enqueue(self, args: Any, *, acquire_timeout: float | None = None) -> Any:
        raise TimeoutError("pool checkout timed out")


class _CapabilitylessBackend:
    async def get_actor_max_pending(self) -> dict[str, int | None]:
        return {}


class _RaisingClient:
    def __init__(self, exception: Exception) -> None:
        self.exception = exception
        self.calls = 0

    async def resolve_actor_queue(self, ref: ActorRef[Any, Any]) -> str:
        return ref.queue

    async def enqueue(self, *args: Any, **kwargs: Any) -> Any:
        self.calls += 1
        raise self.exception


def _new_backend(backend_cls: type[InMemoryBackend] = InMemoryBackend) -> InMemoryBackend:
    return backend_cls(FakeClock(_START))


def _app_for_client(
    client: Any,
    actors: Sequence[ActorRef[Any, Any]] | Mapping[str, ActorRef[Any, Any]],
    *,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
    auth_dependency: Callable[..., Any] | None = _allow_all,
    max_body_bytes: int | None = None,
    prefix: str = "/v1",
) -> FastAPI:
    router = create_router(
        client=client,
        actors=actors,
        auth_dependency=auth_dependency,
        settings=settings if settings is not None else _dev_settings(),
        max_body_bytes=max_body_bytes,
    )
    app = FastAPI()
    app.include_router(router, prefix=prefix)
    return app


def _make_jobs_app(
    actors: Sequence[ActorRef[Any, Any]] | Mapping[str, ActorRef[Any, Any]],
    *,
    backend_cls: type[InMemoryBackend] = InMemoryBackend,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
    auth_dependency: Callable[..., Any] | None = _allow_all,
    max_body_bytes: int | None = None,
    capacity_cache_ttl: float = 5.0,
) -> tuple[FastAPI, InMemoryBackend, JobsClient]:
    backend = _new_backend(backend_cls)
    client = JobsClient(backend, clock=backend._clock, capacity_cache_ttl=capacity_cache_ttl)
    app = _app_for_client(
        client,
        actors,
        settings=settings,
        auth_dependency=auth_dependency,
        max_body_bytes=max_body_bytes,
    )
    return app, backend, client


@contextlib.asynccontextmanager
async def _asgi_client(app: FastAPI) -> AsyncGenerator[httpx.AsyncClient, None]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def _post_stream(
    client: httpx.AsyncClient,
    path: str,
    chunks: Sequence[bytes],
    headers: list[tuple[str, str]],
) -> httpx.Response:
    request = httpx.Request(
        "POST",
        f"http://test{path}",
        headers=headers,
        stream=TrackingChunkStream(chunks),
    )
    return await client.send(request)


def _job_body(
    actor: str = "process_order",
    payload: dict[str, object] | None = None,
    **extra: object,
) -> dict[str, object]:
    body: dict[str, object] = {
        "actor": actor,
        "payload": payload if payload is not None else {"value": 1},
    }
    body.update(extra)
    return body


async def _job_count(backend: InMemoryBackend) -> int:
    return len(await backend.list_jobs(JobFilter()))


def _valid_traceparent() -> tuple[str, str, str]:
    trace_id = "0af7651916cd43dd8448eb211c80319c"
    span_id = "b7ad6b7169203331"
    return f"00-{trace_id}-{span_id}-01", trace_id, span_id


# ── Import isolation and neutral auth leaf ───────────────────────────────


def test_importing_enqueue_router_leaves_admin_and_worker_unloaded() -> None:
    code = (
        "import sys\n"
        "import taskq.web.enqueue\n"
        "assert 'taskq.web.admin' not in sys.modules, 'taskq.web.admin was imported'\n"
        "assert 'taskq.worker' not in sys.modules, 'taskq.worker was imported'\n"
    )
    result = subprocess.run(  # noqa: S603  # Why: fixed interpreter and literal import-check script, no user input.
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_admin_token_auth_reexports_the_neutral_leaf_callable() -> None:
    from taskq.web.admin.auth.token import token_auth as admin_token_auth

    assert admin_token_auth is leaf_token_auth


# ── Auth gate and startup warnings ───────────────────────────────────────


def test_create_router_fails_closed_before_actor_registry_validation() -> None:
    with pytest.raises(RuntimeError, match="auth"):
        create_router(
            client=object(),
            actors=[],
            auth_dependency=None,
            settings=_production_settings(),
        )


def test_dev_serving_without_auth_warns_once() -> None:
    with structlog.testing.capture_logs() as logs:
        create_router(
            client=object(),
            actors=[_process_order],
            auth_dependency=None,
            settings=_dev_settings(),
        )

    entries = [log for log in logs if log.get("event") == "enqueue-router-no-auth"]
    assert len(entries) == 1
    assert entries[0]["environment"] == "dev"
    assert "dev environment" in entries[0]["detail"]


def test_disabled_auth_gate_warns_and_names_the_setting() -> None:
    settings = _production_settings(TASKQ_ENQUEUE_REQUIRE_AUTH="false")
    with structlog.testing.capture_logs() as logs:
        router = create_router(
            client=object(),
            actors=[_process_order],
            auth_dependency=None,
            settings=settings,
        )

    assert router is not None
    entries = [log for log in logs if log.get("event") == "enqueue-router-no-auth"]
    assert len(entries) == 1
    assert "TASKQ_ENQUEUE_REQUIRE_AUTH" in entries[0]["detail"]


async def test_explicit_auth_dependency_overrides_enqueue_token_and_warns() -> None:
    settings = _production_settings(
        TASKQ_ENQUEUE_TOKEN="enqueue-secret-token",
        TASKQ_HEALTH_TOKEN="health-secret-token",
    )
    with structlog.testing.capture_logs() as logs:
        app, _backend, _client = _make_jobs_app(
            [_process_order],
            settings=settings,
            auth_dependency=_allow_all,
        )

    entries = [
        log
        for log in logs
        if log.get("event") == "enqueue-router-token-overridden-by-auth-dependency"
    ]
    assert len(entries) == 1

    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=_job_body())
    assert response.status_code == 201


async def test_enqueue_token_matching_health_token_warns() -> None:
    settings = _production_settings(
        TASKQ_ENQUEUE_TOKEN="shared-bearer-token",
        TASKQ_HEALTH_TOKEN="shared-bearer-token",
    )
    with structlog.testing.capture_logs() as logs:
        app, _backend, _client = _make_jobs_app(
            [_process_order], settings=settings, auth_dependency=None
        )

    entries = [log for log in logs if log.get("event") == "enqueue-token-matches-health-token"]
    assert len(entries) == 1

    async with _asgi_client(app) as client:
        unauthorized = await client.post("/v1/jobs", json=_job_body())
        authorized = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"Authorization": "Bearer shared-bearer-token"},
        )
    assert unauthorized.status_code == 401
    assert authorized.status_code == 201


async def test_enqueue_token_authenticates_and_documents_bearer_security() -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, _backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
    )
    async with _asgi_client(app) as client:
        missing = await client.post("/v1/jobs", json=_job_body())
        wrong = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"Authorization": "Bearer wrong-token"},
        )
        valid = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"Authorization": "Bearer enqueue-secret-token"},
        )
        openapi = await client.get("/openapi.json")

    assert missing.status_code == 401
    assert missing.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert missing.headers.get("www-authenticate") == "Bearer"
    assert "enqueue-secret-token" not in missing.text
    assert wrong.status_code == 401
    assert valid.status_code == 201

    schema = openapi.json()
    assert schema["components"]["securitySchemes"]["HTTPBearer"] == {
        "type": "http",
        "scheme": "bearer",
    }
    assert {"HTTPBearer": []} in schema["paths"]["/v1/jobs"]["post"]["security"]


_UNAUTH_HEADERS = [
    pytest.param([], id="missing-token"),
    pytest.param([("authorization", "Bearer wrong-token")], id="wrong-token"),
]


@pytest.mark.parametrize("auth_headers", _UNAUTH_HEADERS)
async def test_unauthenticated_malformed_json_returns_401_without_reading_body(
    auth_headers: list[tuple[str, str]],
) -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
    )
    stream = TrackingChunkStream([b"{not-valid-json"])
    async with _asgi_client(app) as client:
        request = httpx.Request(
            "POST",
            "http://test/v1/jobs",
            headers=[("content-type", "application/json"), *auth_headers],
            stream=stream,
        )
        response = await client.send(request)

    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert stream.chunks_read == 0
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("auth_headers", _UNAUTH_HEADERS)
async def test_unauthenticated_wrong_media_type_returns_401_without_reading_body(
    auth_headers: list[tuple[str, str]],
) -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
    )
    stream = TrackingChunkStream([b"not json"])
    async with _asgi_client(app) as client:
        request = httpx.Request(
            "POST",
            "http://test/v1/jobs",
            headers=[("content-type", "text/plain"), *auth_headers],
            stream=stream,
        )
        response = await client.send(request)

    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert stream.chunks_read == 0
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("auth_headers", _UNAUTH_HEADERS)
async def test_unauthenticated_oversized_declared_body_returns_401_without_reading_body(
    auth_headers: list[tuple[str, str]],
) -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
        max_body_bytes=128,
    )
    stream = TrackingChunkStream([b"x" * 200])
    async with _asgi_client(app) as client:
        request = httpx.Request(
            "POST",
            "http://test/v1/jobs",
            headers=[
                ("content-type", "application/json"),
                ("content-length", "200"),
                *auth_headers,
            ],
            stream=stream,
        )
        response = await client.send(request)

    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert stream.chunks_read == 0
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("auth_headers", _UNAUTH_HEADERS)
async def test_unauthenticated_oversized_chunked_body_returns_401_without_reading_body(
    auth_headers: list[tuple[str, str]],
) -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
        max_body_bytes=128,
    )
    stream = TrackingChunkStream([b"x" * 80, b"x" * 80, b"x" * 80])
    async with _asgi_client(app) as client:
        request = httpx.Request(
            "POST",
            "http://test/v1/jobs",
            headers=[("content-type", "application/json"), *auth_headers],
            stream=stream,
        )
        response = await client.send(request)

    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert stream.chunks_read == 0
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("auth_headers", _UNAUTH_HEADERS)
async def test_unauthenticated_valid_json_returns_401_without_reading_body(
    auth_headers: list[tuple[str, str]],
) -> None:
    settings = _production_settings(TASKQ_ENQUEUE_TOKEN="enqueue-secret-token")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        settings=settings,
        auth_dependency=None,
    )
    stream = TrackingChunkStream([json.dumps(_job_body()).encode()])
    async with _asgi_client(app) as client:
        request = httpx.Request(
            "POST",
            "http://test/v1/jobs",
            headers=[("content-type", "application/json"), *auth_headers],
            stream=stream,
        )
        response = await client.send(request)

    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.json() == {"error": "unauthorized", "detail": "invalid or missing bearer token"}
    assert stream.chunks_read == 0
    assert await _job_count(backend) == 0


# ── Actor registry validation and schema endpoint ────────────────────────


@pytest.mark.parametrize(
    ("actors", "expected_error"),
    [
        pytest.param([], ValueError, id="empty-sequence"),
        pytest.param({}, ValueError, id="empty-mapping"),
        pytest.param([_process_order, _process_order], ValueError, id="duplicate-name"),
        pytest.param({"other_name": _process_order}, ValueError, id="mapping-key-mismatch"),
        pytest.param("process_order", TypeError, id="bare-string"),
        pytest.param(b"process_order", TypeError, id="bare-bytes"),
        pytest.param([object()], TypeError, id="non-actor-entry"),
        pytest.param({"process_order": object()}, TypeError, id="mapping-non-actor"),
        pytest.param(123, TypeError, id="non-collection"),
    ],
)
def test_actor_registry_validation_rejects_bad_registries(
    actors: object,
    expected_error: type[Exception],
) -> None:
    with pytest.raises(expected_error):
        create_router(
            client=object(),
            actors=actors,  # type: ignore[arg-type]
            auth_dependency=_allow_all,
            settings=_dev_settings(),
        )


async def test_actor_schema_endpoint_returns_precomputed_draft_2020_12_schema() -> None:
    app, _backend, _client = _make_jobs_app([_validate_invoice])
    async with _asgi_client(app) as client:
        first = await client.get("/v1/actors/validate_invoice/schema")
        second = await client.get("/v1/actors/validate_invoice/schema")
        head = await client.head("/v1/actors/validate_invoice/schema")
        unknown = await client.get("/v1/actors/unknown_actor/schema")

    assert first.status_code == 200
    assert first.headers["cache-control"] == "private, no-cache"
    assert first.headers["content-type"].startswith("application/json")
    etag = first.headers["etag"]
    assert etag.startswith('"') and etag.endswith('"')
    assert second.headers["etag"] == etag
    assert second.content == first.content
    assert head.status_code == 200
    assert head.headers["etag"] == etag
    assert head.content == b""
    schema = first.json()
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert schema["additionalProperties"] is False
    assert schema["properties"]["value"]["minimum"] == 1
    assert "value" in schema["required"]

    assert unknown.status_code == 404
    assert unknown.json() == {"error": "unknown_actor", "detail": "unknown actor"}


async def test_host_openapi_schema_is_valid_and_contains_only_the_enqueue_surface() -> None:
    app, _backend, _client = _make_jobs_app([_process_order, _validate_invoice])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        schema = app.openapi()

    assert not [w for w in caught if "Duplicate Operation ID" in str(w.message)]
    assert set(schema["paths"]) == {"/v1/jobs", "/v1/actors/{actor}/schema"}
    assert set(schema["paths"]["/v1/jobs"]) == {"post"}
    assert set(schema["paths"]["/v1/actors/{actor}/schema"]) == {"get"}
    operation_ids = [
        operation["operationId"]
        for path_item in schema["paths"].values()
        for operation in path_item.values()
        if isinstance(operation, dict) and "operationId" in operation
    ]
    assert len(operation_ids) == len(set(operation_ids))
    job_post = schema["paths"]["/v1/jobs"]["post"]
    post_params = job_post.get("parameters", [])
    idem_params = [param for param in post_params if param.get("name") == "Idempotency-Key"]
    assert len(idem_params) == 1
    assert idem_params[0]["in"] == "header"
    assert idem_params[0]["required"] is False
    # The body is parsed manually inside the handler (after auth), so its
    # schema is declared inline rather than through a components $ref.
    request_body = job_post["requestBody"]
    assert request_body["required"] is True
    body_schema = request_body["content"]["application/json"]["schema"]
    assert body_schema["title"] == "EnqueueRequest"
    assert body_schema["additionalProperties"] is False
    assert set(body_schema["required"]) == {"actor", "payload"}
    assert job_post["responses"]["201"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "/EnqueueResponse"
    )
    assert "200" in job_post["responses"]
    for status in ("400", "401", "404", "409", "413", "415", "422", "429", "503"):
        assert job_post["responses"][status]["content"]["application/json"]["schema"][
            "$ref"
        ].endswith("/EnqueueErrorResponse")

    schema_get = schema["paths"]["/v1/actors/{actor}/schema"]["get"]
    schema_200 = schema_get["responses"]["200"]["content"]["application/json"]["schema"]
    assert schema_200["$ref"].endswith("/ActorSchemaResponse")
    actor_schema_def = schema["components"]["schemas"]["ActorSchemaResponse"]
    assert "$schema" in actor_schema_def["properties"]
    assert "$schema" in actor_schema_def["required"]

    assert "HTTPValidationError" not in schema["components"]["schemas"]
    assert {
        "ActorSchemaResponse",
        "EnqueueResponse",
        "EnqueueErrorResponse",
        "EnqueueValidationError",
    } <= set(schema["components"]["schemas"])


# ── Request models and status matrix ─────────────────────────────────────


async def test_enqueue_returns_201_and_maps_every_request_field() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    scheduled_at = _START + timedelta(minutes=5)
    body = {
        "actor": "process_order",
        "payload": {"value": 9},
        "queue": "custom_queue",
        "priority": 5,
        "scheduled_at": scheduled_at.isoformat(),
        "identity_key": "order-42",
        "fairness_key": "tenant-a",
        "idempotency_key": "idem-42",
        "idempotency_scope": "scope-42",
        "start_to_close_seconds": 12.5,
        "heartbeat_timeout_seconds": 7.25,
        "tags": ["urgent", "billing"],
        "metadata": {"origin": "api"},
    }
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=body)

    assert response.status_code == 201
    assert "location" not in response.headers
    payload = response.json()
    assert set(payload) == {
        "job_id",
        "actor",
        "queue",
        "status",
        "priority",
        "scheduled_at",
        "deduplicated",
        "deduplicated_onto_terminal",
    }
    assert payload["actor"] == "process_order"
    assert payload["queue"] == "custom_queue"
    assert payload["status"] == "scheduled"
    assert payload["priority"] == 5
    assert payload["deduplicated"] is False
    assert payload["deduplicated_onto_terminal"] is False
    assert datetime.fromisoformat(payload["scheduled_at"]) == scheduled_at

    rows = await backend.list_jobs(JobFilter())
    assert len(rows) == 1
    row = rows[0]
    assert str(row.id) == payload["job_id"]
    assert row.queue == "custom_queue"
    assert row.priority == 5
    assert row.scheduled_at == scheduled_at
    assert row.identity_key == "order-42"
    assert row.fairness_key == "tenant-a"
    assert row.idempotency_key == "idem-42"
    assert row.idempotency_scope == "scope-42"
    assert row.start_to_close == timedelta(seconds=12.5)
    assert row.heartbeat_timeout == timedelta(seconds=7.25)
    assert row.tags == ("urgent", "billing")
    assert row.metadata == {"origin": "api"}
    assert row.payload == {"value": 9}


async def test_idempotent_retry_returns_200_and_reports_terminal_rededup() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    backend.register_actor_config(actor="process_order", queue="default")
    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(idempotency_key="dedup-key"))
        second = await client.post("/v1/jobs", json=_job_body(idempotency_key="dedup-key"))
        assert first.status_code == 201
        assert second.status_code == 200
        assert second.json()["deduplicated"] is True
        assert second.json()["deduplicated_onto_terminal"] is False
        assert second.json()["job_id"] == first.json()["job_id"]

        worker_id = new_uuid()
        claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=30))
        assert [str(row.id) for row in claimed] == [first.json()["job_id"]]
        assert (
            await backend.mark_succeeded(
                claimed[0].id,
                worker_id,
                attempt=claimed[0].attempt,
                claim_epoch=claimed[0].claim_epoch,
            )
            is not None
        )

        third = await client.post("/v1/jobs", json=_job_body(idempotency_key="dedup-key"))

    assert third.status_code == 200
    assert third.json()["job_id"] == first.json()["job_id"]
    assert third.json()["deduplicated"] is True
    assert third.json()["deduplicated_onto_terminal"] is True


@pytest.mark.parametrize(
    ("content_type", "expected_status"),
    [
        ("text/plain", 415),
        ("application/xml", 415),
        ("application/json; charset=utf-8", 201),
        ("application/vnd.taskq+json", 201),
    ],
)
async def test_post_requires_json_content_type(content_type: str, expected_status: int) -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    body = json.dumps(_job_body()).encode()
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": content_type},
        )
    assert response.status_code == expected_status
    if expected_status == 415:
        assert response.json()["error"] == "unsupported_media_type"
        assert await _job_count(backend) == 0
    else:
        assert response.status_code == 201


async def test_missing_content_type_is_415() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", content=json.dumps(_job_body()).encode())
    assert response.status_code == 415
    assert response.json() == {
        "error": "unsupported_media_type",
        "detail": "Content-Type must be application/json",
    }
    assert await _job_count(backend) == 0


async def test_malformed_json_returns_400_invalid_json_without_echoing_input() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=b'{"actor": "secret-input-not-echoed"',
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 400
    assert response.json() == {"error": "invalid_json", "detail": "request body is not valid JSON"}
    assert "secret-input-not-echoed" not in response.text
    assert await _job_count(backend) == 0


async def test_authenticated_empty_json_body_returns_400_invalid_json() -> None:
    """An authenticated JSON POST with an empty body is invalid JSON and writes no job."""
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=b"",
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 400
    assert response.json() == {"error": "invalid_json", "detail": "request body is not valid JSON"}
    assert await _job_count(backend) == 0


async def test_invalid_utf8_json_returns_400_invalid_json() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    body = b'{"actor":"process_order","payload":{"value":1},"metadata":{"text":"\xff"}}'
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": "application/json"},
        )

    assert response.status_code == 400
    assert response.json() == {"error": "invalid_json", "detail": "request body is not valid JSON"}
    assert await _job_count(backend) == 0


async def test_oversized_json_integer_returns_400_invalid_json() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    body = b'{"actor":"process_order","payload":{"value":' + b"9" * 5000 + b"}}"
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": "application/json"},
        )

    assert response.status_code == 400
    assert response.json() == {"error": "invalid_json", "detail": "request body is not valid JSON"}
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
async def test_nonstandard_json_numeric_constants_return_400_invalid_json(
    constant: str,
) -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    body = f'{{"actor":"process_order","payload":{{"value":1}},"metadata":{{"reading":{constant}}}}}'.encode()
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": "application/json"},
        )

    assert response.status_code == 400
    assert response.json() == {"error": "invalid_json", "detail": "request body is not valid JSON"}
    assert await _job_count(backend) == 0


@pytest.mark.parametrize(
    "bad_options",
    [
        pytest.param({"priority": True}, id="priority-bool"),
        pytest.param({"priority": "5"}, id="priority-string"),
        pytest.param({"start_to_close_seconds": True}, id="start-to-close-bool"),
        pytest.param({"start_to_close_seconds": "5"}, id="start-to-close-string"),
        pytest.param({"heartbeat_timeout_seconds": False}, id="heartbeat-timeout-bool"),
        pytest.param({"scheduled_at": "2025-01-01T00:00:00"}, id="naive-scheduled-at"),
    ],
)
async def test_numeric_and_time_options_reject_wrong_types_and_naive_times(
    bad_options: dict[str, object],
) -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(**bad_options),
        )
    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert await _job_count(backend) == 0


async def test_validation_errors_are_sanitized_without_input_or_url_echo() -> None:
    app, backend, _client = _make_jobs_app([_validate_invoice])
    secret = "TOP-SECRET-ECHO-CHECK"
    async with _asgi_client(app) as client:
        payload_error = await client.post(
            "/v1/jobs",
            json=_job_body(
                actor="validate_invoice",
                payload={"value": 0, "unexpected_field": secret},
            ),
        )
        top_level_error = await client.post(
            "/v1/jobs",
            json=_job_body(actor="validate_invoice", unexpected=secret),
        )
        wrong_payload_type = await client.post(
            "/v1/jobs",
            json={"actor": "validate_invoice", "payload": secret},
        )
        empty_actor = await client.post(
            "/v1/jobs",
            json={"actor": "", "payload": {"value": 1}},
        )

    for response in (payload_error, top_level_error, wrong_payload_type, empty_actor):
        assert response.status_code == 422
        body = response.json()
        assert body["error"] == "validation_error"
        assert isinstance(body["detail"], list) and body["detail"]
        for item in body["detail"]:
            assert set(item) == {"loc", "msg", "type"}
        assert secret not in response.text
        assert "input" not in body["detail"][0]
        assert "url" not in body["detail"][0]
        assert "ctx" not in body["detail"][0]

    assert payload_error.json()["detail"][0]["loc"] == ["body", "payload", "value"]
    assert top_level_error.json()["detail"][0]["loc"] == ["body", "unexpected"]
    assert await _job_count(backend) == 0


async def test_invalid_enqueue_option_does_not_echo_the_rejected_value() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    secret = "INVALID-TAG-SECRET"
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(tags=[f"invalid tag {secret}"]),
        )

    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert secret not in response.text
    assert await _job_count(backend) == 0


async def test_discriminated_union_validation_does_not_echo_the_rejected_tag() -> None:
    app, backend, _client = _make_jobs_app([_validate_payment])
    secret = "DISCRIMINATOR-SECRET"
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(actor="validate_payment", payload={"payment": {"kind": secret}}),
        )

    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "validation_error"
    assert body["detail"][0]["type"] == "union_tag_invalid"
    assert set(body["detail"][0]) == {"loc", "msg", "type"}
    assert secret not in response.text
    assert await _job_count(backend) == 0


async def test_custom_payload_validation_does_not_echo_the_rejected_value() -> None:
    app, backend, _client = _make_jobs_app([_reject_secret_payload])
    secret = "PAYLOAD-VALIDATOR-SECRET"
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(actor="reject_secret_payload", payload={"value": secret}),
        )

    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert secret not in response.text
    assert await _job_count(backend) == 0


@pytest.mark.parametrize(
    "secret",
    ["CUSTOM-ERROR-PAYLOAD-SECRET", 987654321, "ESCAPED-PAYLOAD-SECRET\nVALUE"],
    ids=["string", "numeric", "escaped-string"],
)
async def test_custom_error_payload_validation_does_not_echo_the_rejected_value(
    secret: object,
) -> None:
    app, backend, _client = _make_jobs_app([_reject_custom_error_payload])
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(actor="reject_custom_error_payload", payload={"value": secret}),
        )

    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert str(secret).split("\n", 1)[0] not in response.text
    assert repr(secret) not in response.json()["detail"][0]["msg"]
    assert await _job_count(backend) == 0


async def test_built_in_error_type_with_custom_message_does_not_echo_input() -> None:
    app, backend, _client = _make_jobs_app([_reject_built_in_custom_error_payload])
    secret = "BUILT-IN-CUSTOM-ERROR-SECRET"
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(actor="reject_built_in_custom_error_payload", payload={"value": secret}),
        )

    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert secret not in response.text
    assert await _job_count(backend) == 0


@pytest.mark.parametrize(
    "reserved_key",
    [
        "batch_id",
        "cron_schedule_id",
        "root_job_id",
        "singleton",
        "flow_id",
        "wf_emit_reservation",
    ],
)
async def test_reserved_metadata_keys_are_rejected_before_enqueue(reserved_key: str) -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(metadata={reserved_key: "forged"}),
        )
    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "invalid_enqueue_options"
    assert reserved_key in body["detail"]
    assert await _job_count(backend) == 0


async def test_idempotency_key_header_aliases_body_and_deduplicates() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        first = await client.post(
            "/v1/jobs", json=_job_body(), headers={"Idempotency-Key": "hdr-key"}
        )
        second = await client.post(
            "/v1/jobs", json=_job_body(), headers={"Idempotency-Key": "hdr-key"}
        )
        paired_first = await client.post(
            "/v1/jobs",
            json=_job_body(idempotency_key="both-key"),
            headers={"Idempotency-Key": "both-key"},
        )
        paired_second = await client.post(
            "/v1/jobs",
            json=_job_body(idempotency_key="both-key"),
            headers={"Idempotency-Key": "both-key"},
        )

    assert first.status_code == 201
    assert second.status_code == 200
    assert second.json()["deduplicated"] is True
    assert second.json()["job_id"] == first.json()["job_id"]
    assert paired_first.status_code == 201
    assert paired_second.status_code == 200
    rows = {str(row.id): row for row in await backend.list_jobs(JobFilter())}
    assert rows[first.json()["job_id"]].idempotency_key == "hdr-key"
    assert rows[paired_first.json()["job_id"]].idempotency_key == "both-key"


async def test_duplicate_or_conflicting_idempotency_key_is_rejected() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    async with _asgi_client(app) as client:
        duplicate = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers=[("Idempotency-Key", "same"), ("Idempotency-Key", "same")],
        )
        conflicting = await client.post(
            "/v1/jobs",
            json=_job_body(idempotency_key="body-key"),
            headers={"Idempotency-Key": "header-key"},
        )
    for response in (duplicate, conflicting):
        assert response.status_code == 400
        assert response.json()["error"] == "conflicting_idempotency_key"
    assert await _job_count(backend) == 0


async def test_singleton_collision_maps_to_409_with_retry_after() -> None:
    singleton = _make_singleton_actor("singleton_order", time_budget=timedelta(seconds=30))
    app, backend, _client = _make_jobs_app([singleton])
    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(actor=singleton.name))
        second = await client.post("/v1/jobs", json=_job_body(actor=singleton.name))

    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"] == "singleton_collision"
    assert second.headers["retry-after"] == "30"
    assert await _job_count(backend) == 1


async def test_singleton_collision_without_deadline_omits_retry_after() -> None:
    singleton = _make_singleton_actor("singleton_no_deadline", time_budget=None)
    app, _backend, _client = _make_jobs_app([singleton])
    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(actor=singleton.name))
        second = await client.post("/v1/jobs", json=_job_body(actor=singleton.name))
    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"] == "singleton_collision"
    assert "retry-after" not in second.headers


async def test_cross_actor_idempotency_hit_maps_to_409() -> None:
    other = _make_queued_actor("refund_order", "default")
    app, backend, _client = _make_jobs_app([_process_order, other])
    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(idempotency_key="shared-key"))
        collision = await client.post(
            "/v1/jobs",
            json=_job_body(actor="refund_order", idempotency_key="shared-key"),
        )

    assert first.status_code == 201
    assert collision.status_code == 409
    assert collision.json()["error"] == "idempotency_key_actor_mismatch"
    assert await _job_count(backend) == 1


async def test_max_pending_exceeded_maps_to_429_with_retry_after() -> None:
    capped = _make_capped_actor("capped_order", max_pending=1)
    app, backend, _client = _make_jobs_app([capped])
    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(actor=capped.name))
        second = await client.post("/v1/jobs", json=_job_body(actor=capped.name))

    assert first.status_code == 201
    assert second.status_code == 429
    assert second.json()["error"] == "max_pending_exceeded"
    assert second.headers["retry-after"] == "2"
    assert await _job_count(backend) == 1


@pytest.mark.parametrize(
    (
        "exception_factory",
        "expected_status",
        "expected_error",
        "expected_retry_after",
        "expected_detail",
    ),
    [
        pytest.param(
            lambda: MaxPendingLockTimeoutError(actor="process_order", timeout_ms=5000.0),
            429,
            "max_pending_lock_timeout",
            "2",
            None,
            id="max-pending-lock-timeout",
        ),
        pytest.param(
            lambda: UniqueForLockTimeoutError(
                actor="process_order", identity_key="order-1", timeout_ms=5000.0
            ),
            503,
            "enqueue_lock_timeout",
            "2",
            None,
            id="unique-for-lock-timeout",
        ),
        pytest.param(
            lambda: IdempotencyKeyLockTimeoutError(
                actor="process_order", idempotency_key="idem-1", timeout_ms=5000.0
            ),
            503,
            "enqueue_lock_timeout",
            "2",
            None,
            id="idempotency-lock-timeout",
        ),
        pytest.param(
            lambda: ClientNotOpenError("client is not open"),
            503,
            "client_not_open",
            "2",
            None,
            id="client-not-open",
        ),
        pytest.param(
            lambda: SchemaNotMigratedError(schema="taskq"),
            503,
            "schema_not_migrated",
            "2",
            None,
            id="schema-not-migrated",
        ),
        pytest.param(
            lambda: TimeoutError("checkout timed out"),
            503,
            "postgres_unavailable",
            "2",
            "postgres_unavailable",
            id="checkout-timeout",
        ),
        pytest.param(
            lambda: UnknownQueueError(["mystery"], [], actor="process_order"),
            422,
            "unknown_queue",
            None,
            None,
            id="unknown-queue",
        ),
        pytest.param(
            lambda: QueueRetiringError(
                "gpu", message="INSERT INTO taskq.jobs failed: internal SQL detail"
            ),
            409,
            "queue_retiring",
            None,
            "target queue is retiring and refuses new job placements",
            id="queue-retiring",
        ),
        pytest.param(
            lambda: ValueError("invalid queue name"),
            422,
            "validation_error",
            None,
            None,
            id="client-value-error",
        ),
    ],
)
async def test_client_errors_map_to_the_http_error_matrix(
    exception_factory: Callable[[], Exception],
    expected_status: int,
    expected_error: str,
    expected_retry_after: str | None,
    expected_detail: str | None,
) -> None:
    client = _RaisingClient(exception_factory())
    app = _app_for_client(client, [_process_order])
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body())

    assert response.status_code == expected_status
    body = response.json()
    assert body["error"] == expected_error
    if expected_detail is not None:
        assert body["detail"] == expected_detail
    if expected_retry_after is not None:
        assert response.headers["retry-after"] == expected_retry_after
    else:
        assert "retry-after" not in response.headers
    assert client.calls == 1


@pytest.mark.parametrize(
    "exception_factory",
    [
        pytest.param(
            lambda: asyncpg.exceptions.ConnectionDoesNotExistError("connection is closed"),
            id="connection-closed",
        ),
        pytest.param(
            lambda: asyncpg.exceptions.CannotConnectNowError("database system is starting up"),
            id="cannot-connect",
        ),
        pytest.param(
            lambda: asyncpg.exceptions.TooManyConnectionsError("too many clients"),
            id="too-many-connections",
        ),
        pytest.param(
            lambda: asyncpg.exceptions.QueryCanceledError("canceling statement due to timeout"),
            id="query-canceled",
        ),
        pytest.param(
            lambda: asyncpg.exceptions.InterfaceError("connection is closed"),
            id="interface-error",
        ),
        pytest.param(
            lambda: OSError("connection refused"),
            id="os-error",
        ),
    ],
)
async def test_postgres_outage_errors_map_to_503_postgres_unavailable(
    exception_factory: Callable[[], Exception],
) -> None:
    client = _RaisingClient(exception_factory())
    app = _app_for_client(client, [_process_order])
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        response = await http_client.post(
            "/v1/jobs",
            json=_job_body(queue="default"),
        )

    assert response.status_code == 503
    assert response.json() == {"error": "postgres_unavailable", "detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert client.calls == 1


async def test_sql_syntax_error_is_not_misclassified_as_postgres_unavailable() -> None:
    client = _RaisingClient(asyncpg.exceptions.PostgresSyntaxError("syntax error"))
    app = _app_for_client(client, [_process_order])
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        response = await http_client.post(
            "/v1/jobs",
            json=_job_body(queue="default"),
        )

    assert response.status_code == 500
    assert client.calls == 1


async def test_host_auth_dependency_non_401_http_exception_maps_to_http_error() -> None:
    async def _require_tenant_role() -> None:
        raise HTTPException(
            status_code=403,
            detail="tenant role required",
            headers={"X-Auth-Reason": "missing-role"},
        )

    client = _RaisingClient(RuntimeError("must not be called when auth rejects"))
    app = _app_for_client(client, [_process_order], auth_dependency=_require_tenant_role)
    async with _asgi_client(app) as http_client:
        post_response = await http_client.post("/v1/jobs", json=_job_body())
        schema_response = await http_client.get("/v1/actors/process_order/schema")

    assert post_response.status_code == 403
    assert post_response.json() == {
        "error": "http_error",
        "detail": "tenant role required",
    }
    assert post_response.headers["x-auth-reason"] == "missing-role"
    assert schema_response.status_code == 403
    assert schema_response.json() == {
        "error": "http_error",
        "detail": "tenant role required",
    }
    assert schema_response.headers["x-auth-reason"] == "missing-role"
    assert client.calls == 0


async def test_host_auth_dependency_validation_failure_is_sanitized() -> None:
    """A host auth dependency whose own parameters fail FastAPI validation is
    refused through the sanitized 422 envelope, with no echo of the raw input.

    The body's parse errors are raised as typed HTTPExceptions inside the
    handler; this path is the framework's RequestValidationError, which the
    route boundary must keep folding into the same sanitized envelope."""

    async def _require_tenant_header(
        tenant_id: Annotated[int, Header(alias="X-Tenant-ID", ge=1)],
    ) -> int:
        return tenant_id

    client = _RaisingClient(RuntimeError("must not be called when auth rejects"))
    app = _app_for_client(client, [_process_order], auth_dependency=_require_tenant_header)
    async with _asgi_client(app) as http_client:
        response = await http_client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"X-Tenant-ID": "not-a-number"},
        )

    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "validation_error"
    assert isinstance(body["detail"], list) and body["detail"]
    for item in body["detail"]:
        assert set(item) == {"loc", "msg", "type"}
        assert item["loc"][0] == "header"
    assert "not-a-number" not in response.text
    assert client.calls == 0


async def test_payload_validation_error_from_client_is_sanitized() -> None:
    secret = "CLIENT-VALIDATION-SECRET"
    exception = PayloadValidationError(
        f"Payload validation failed for actor: {secret}",
        actor="process_order",
        validation_errors=[
            {
                "loc": ("value",),
                "msg": "Input should be a valid integer",
                "type": "int_parsing",
                "input": secret,
            }
        ],
    )
    app = _app_for_client(_RaisingClient(exception), [_process_order])
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body())

    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "validation_error"
    assert body["detail"] == [
        {
            "loc": ["body", "payload", "value"],
            "msg": "Input should be a valid integer",
            "type": "int_parsing",
        }
    ]
    assert secret not in response.text


# ── Body limit enforcement ───────────────────────────────────────────────


async def test_oversized_declared_content_length_returns_413_and_writes_no_job() -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=128)
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=b"x" * 200,
            headers={"content-type": "application/json"},
        )

    assert response.status_code == 413
    assert response.json() == {
        "error": "payload_too_large",
        "detail": "request body exceeds the configured limit",
        "max_body_bytes": 128,
    }
    assert await _job_count(backend) == 0


async def test_chunked_body_over_limit_returns_413_and_writes_no_job() -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=128)
    async with _asgi_client(app) as client:
        response = await _post_stream(
            client,
            "/v1/jobs",
            [b"x" * 80, b"x" * 80, b"x" * 80],
            [("content-type", "application/json")],
        )

    assert response.status_code == 413
    assert response.json()["error"] == "payload_too_large"
    assert response.json()["max_body_bytes"] == 128
    assert await _job_count(backend) == 0


async def test_understated_content_length_over_limit_returns_413() -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=128)
    async with _asgi_client(app) as client:
        response = await _post_stream(
            client,
            "/v1/jobs",
            [b"x" * 200],
            [("content-type", "application/json"), ("content-length", "10")],
        )

    assert response.status_code == 413
    assert response.json()["error"] == "payload_too_large"
    assert await _job_count(backend) == 0


@pytest.mark.parametrize(
    "content_length_headers",
    [
        pytest.param([("content-length", "abc")], id="non-numeric"),
        pytest.param([("content-length", "-5")], id="negative"),
        pytest.param([("content-length", "")], id="empty"),
        pytest.param(
            [("content-length", "10"), ("content-length", "10")],
            id="duplicate",
        ),
        pytest.param(
            [("content-length", "10"), ("content-length", "20")],
            id="conflicting-duplicate",
        ),
    ],
)
async def test_invalid_content_length_returns_400_invalid_request(
    content_length_headers: list[tuple[str, str]],
) -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=256)
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=b'{"actor":"process_order","payload":{"value":1}}',
            headers=[("content-type", "application/json"), *content_length_headers],
        )

    assert response.status_code == 400
    assert response.json() == {
        "error": "invalid_request",
        "detail": "Content-Length must be a single non-negative integer",
    }
    assert await _job_count(backend) == 0


async def test_non_ascii_digit_content_length_returns_400_invalid_request() -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=256)
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=b'{"actor":"process_order","payload":{"value":1}}',
            headers=[
                ("content-type", "application/json"),
                ("content-length", b"\xb2"),
            ],
        )

    assert response.status_code == 400
    assert response.json() == {
        "error": "invalid_request",
        "detail": "Content-Length must be a single non-negative integer",
    }
    assert await _job_count(backend) == 0


async def test_very_large_digit_content_length_is_rejected_as_payload_too_large() -> None:
    app, backend, _client = _make_jobs_app([_process_order], max_body_bytes=128)
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=json.dumps(_job_body()).encode(),
            headers={
                "content-type": "application/json",
                "content-length": "9" * 5000,
            },
        )

    assert response.status_code == 413
    assert response.json()["error"] == "payload_too_large"
    assert await _job_count(backend) == 0


async def test_body_at_exact_limit_is_accepted() -> None:
    body = json.dumps(_job_body()).encode()
    app, _backend, _client = _make_jobs_app([_process_order], max_body_bytes=len(body))
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 201


async def test_enqueue_max_body_bytes_setting_bounds_requests() -> None:
    settings = _dev_settings(TASKQ_ENQUEUE_MAX_BODY_BYTES="64")
    app, backend, _client = _make_jobs_app([_process_order], settings=settings)
    body = json.dumps(_job_body(payload={"value": 1}, metadata={"pad": "x" * 80})).encode()
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            content=body,
            headers={"content-type": "application/json"},
        )
    assert response.status_code == 413
    assert response.json()["max_body_bytes"] == 64
    assert await _job_count(backend) == 0


@pytest.mark.parametrize("bad_limit", [0, -1, True, False])
def test_create_router_rejects_invalid_max_body_bytes(bad_limit: object) -> None:
    with pytest.raises(ValueError, match="max_body_bytes"):
        create_router(
            client=object(),
            actors=[_process_order],
            auth_dependency=_allow_all,
            settings=_dev_settings(),
            max_body_bytes=bad_limit,  # type: ignore[arg-type]
        )


# ── Queue resolution and checkout bounding ───────────────────────────────


async def test_stored_queue_resolves_and_follows_move_queue() -> None:
    queued = _make_queued_actor("shipping_order", "declared_queue")
    app, backend, _client = _make_jobs_app([queued], capacity_cache_ttl=0.0)
    backend.register_actor_config(actor=queued.name, queue="stored_queue")

    async with _asgi_client(app) as client:
        first = await client.post("/v1/jobs", json=_job_body(actor=queued.name))
        backend.register_actor_config(actor=queued.name, queue="moved_queue")
        second = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert first.status_code == 201
    assert first.json()["queue"] == "stored_queue"
    assert second.status_code == 201
    assert second.json()["queue"] == "moved_queue"
    rows = await backend.list_jobs(JobFilter())
    assert {row.queue for row in rows} == {"stored_queue", "moved_queue"}
    assert {row.queue_override for row in rows} == {None}


async def test_missing_stored_actor_row_uses_declared_queue() -> None:
    queued = _make_queued_actor("invoice_order", "declared_queue")
    app, backend, _client = _make_jobs_app([queued])
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert response.status_code == 201
    assert response.json()["queue"] == "declared_queue"
    rows = await backend.list_jobs(JobFilter())
    assert [(row.queue, row.queue_override) for row in rows] == [("declared_queue", None)]


async def test_explicit_queue_bypasses_strict_resolver() -> None:
    queued = _make_queued_actor("billing_order", "declared_queue")
    app, backend, _client = _make_jobs_app([queued], backend_cls=_SnapshotFailingBackend)
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(actor=queued.name, queue="explicit_queue"),
        )

    assert response.status_code == 201
    assert response.json()["queue"] == "explicit_queue"
    rows = await backend.list_jobs(JobFilter())
    assert [(row.queue, row.queue_override) for row in rows] == [
        ("explicit_queue", "explicit_queue")
    ]


async def test_post_jobs_targeting_retiring_queue_answers_409_queue_retiring() -> None:
    queued = _make_queued_actor("retiring_order", "retiring_queue")
    app, backend, _client = _make_jobs_app([queued])
    await backend.set_queue_retiring("retiring_queue", True)

    async with _asgi_client(app) as client:
        explicit = await client.post(
            "/v1/jobs", json=_job_body(actor=queued.name, queue="retiring_queue")
        )
        omitted = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

    expected = {
        "error": "queue_retiring",
        "detail": "target queue is retiring and refuses new job placements",
    }
    for response in (explicit, omitted):
        assert response.status_code == 409
        assert response.json() == expected
    assert await _job_count(backend) == 0


async def test_actor_queue_unavailable_on_cold_refresh_failure() -> None:
    queued = _make_queued_actor("cold_order", "declared_queue")
    app, backend, _client = _make_jobs_app([queued], backend_cls=_SnapshotFailingBackend)
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert response.status_code == 503
    assert response.json()["error"] == "actor_queue_unavailable"
    assert response.headers["retry-after"] == "2"
    assert await _job_count(backend) == 0


async def test_actor_queue_unavailable_on_stale_failed_refresh() -> None:
    queued = _make_queued_actor("stale_order", "declared_queue")
    backend = _SnapshotFailingBackend(FakeClock(_START))
    backend.fail_snapshots = False
    client = JobsClient(backend, clock=backend._clock, capacity_cache_ttl=0.0)
    app = _app_for_client(client, [queued])

    async with _asgi_client(app) as http_client:
        first = await http_client.post("/v1/jobs", json=_job_body(actor=queued.name))
        backend.fail_snapshots = True
        second = await http_client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert first.status_code == 201
    assert second.status_code == 503
    assert second.json()["error"] == "actor_queue_unavailable"
    assert second.headers["retry-after"] == "2"
    assert await _job_count(backend) == 1


async def test_actor_queue_unavailable_on_capability_less_backend() -> None:
    queued = _make_queued_actor("bare_order", "declared_queue")
    client = JobsClient(_CapabilitylessBackend())  # type: ignore[arg-type]  # Why: a capability-less backend double exercises the client's strict refusal path.
    app = _app_for_client(client, [queued])
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert response.status_code == 503
    assert response.json()["error"] == "actor_queue_unavailable"
    assert response.headers["retry-after"] == "2"


@pytest.mark.parametrize(
    "snapshot_read_error",
    [
        pytest.param(TimeoutError("actor_config read timed out"), id="read-timeout"),
        pytest.param(UndefinedTableError("actor_config does not exist"), id="undefined-table"),
        pytest.param(SchemaNotMigratedError(schema="taskq"), id="schema-not-migrated"),
    ],
)
async def test_actor_queue_unavailable_when_the_failed_refresh_wraps_a_backend_error(
    snapshot_read_error: Exception,
) -> None:
    queued = _make_queued_actor("failing_read_order", "declared_queue")
    backend = _SnapshotFailingBackend(FakeClock(_START))
    backend.snapshot_error = snapshot_read_error
    client = JobsClient(backend, clock=backend._clock)
    app = _app_for_client(client, [queued])
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert response.status_code == 503
    assert response.json() == {
        "error": "actor_queue_unavailable",
        "detail": "actor queue could not be resolved",
    }
    assert response.headers["retry-after"] == "2"
    assert await _job_count(backend) == 0


async def test_acquire_timeout_is_passed_from_resolved_settings() -> None:
    backend = _RecordingBackend(FakeClock(_START))
    client = JobsClient(backend, clock=backend._clock)
    settings = _dev_settings(TASKQ_ADMIN_ACQUIRE_TIMEOUT="1.25")
    app = _app_for_client(client, [_process_order], settings=settings)
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body())
    assert response.status_code == 201
    assert backend.acquire_timeouts == [1.25]


async def test_acquire_timeout_expiry_maps_to_503_postgres_unavailable() -> None:
    settings = _dev_settings(TASKQ_ADMIN_ACQUIRE_TIMEOUT="1.5")
    app, backend, _client = _make_jobs_app(
        [_process_order],
        backend_cls=_EnqueueTimeoutBackend,
        settings=settings,
    )
    async with _asgi_client(app) as http_client:
        with structlog.testing.capture_logs() as logs:
            response = await http_client.post("/v1/jobs", json=_job_body())

    assert response.status_code == 503
    assert response.json() == {"error": "postgres_unavailable", "detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert await _job_count(backend) == 0
    timeout_logs = [log for log in logs if log.get("event") == "enqueue-request-timeout"]
    assert timeout_logs == [
        {
            "event": "enqueue-request-timeout",
            "log_level": "warning",
            "operation": "enqueue",
            "timeout_s": 1.5,
            "actor": "process_order",
        }
    ]


async def test_queue_resolution_timeout_maps_to_503_actor_queue_unavailable_and_logs() -> None:
    class _SlowQueueResolverClient:
        async def resolve_actor_queue(self, ref: ActorRef[Any, Any]) -> str:
            await asyncio.sleep(5.0)
            return ref.queue

        async def enqueue(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("enqueue must not be called when queue resolution times out")

    settings = _dev_settings(TASKQ_ADMIN_ACQUIRE_TIMEOUT="0.05")
    app = _app_for_client(_SlowQueueResolverClient(), [_process_order], settings=settings)
    async with _asgi_client(app) as http_client:
        with structlog.testing.capture_logs() as logs:
            response = await http_client.post(
                "/v1/jobs",
                json=_job_body(payload={"value": 999}),
            )

    assert response.status_code == 503
    assert response.json() == {
        "error": "actor_queue_unavailable",
        "detail": "actor queue could not be resolved",
    }
    assert response.headers["retry-after"] == "2"
    timeout_logs = [log for log in logs if log.get("event") == "enqueue-request-timeout"]
    assert timeout_logs == [
        {
            "event": "enqueue-request-timeout",
            "log_level": "warning",
            "operation": "resolve_actor_queue",
            "timeout_s": 0.05,
            "actor": "process_order",
        }
    ]


# ── W3C traceparent forwarding ───────────────────────────────────────────


async def test_traceparent_is_forwarded_without_a_recording_sdk_tracer() -> None:
    otel_mod.set_otel_enabled(False)
    app, backend, _client = _make_jobs_app([_process_order])
    traceparent, trace_id, span_id = _valid_traceparent()
    async with _asgi_client(app) as client:
        with_header = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"traceparent": traceparent},
        )
        without_header = await client.post("/v1/jobs", json=_job_body())

    assert with_header.status_code == 201
    assert without_header.status_code == 201
    rows = {str(row.id): row for row in await backend.list_jobs(JobFilter())}
    traced = rows[with_header.json()["job_id"]]
    untraced = rows[without_header.json()["job_id"]]
    assert traced.trace_id == trace_id
    assert traced.span_id == span_id
    assert untraced.trace_id is None
    assert untraced.span_id is None


async def test_traceparent_attaches_parent_context_with_recording_sdk_tracer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _provider, exporter = setup_tracer(monkeypatch)
    app, backend, _client = _make_jobs_app([_process_order])
    traceparent, trace_id, span_id = _valid_traceparent()
    async with _asgi_client(app) as client:
        response = await client.post(
            "/v1/jobs",
            json=_job_body(),
            headers={"traceparent": traceparent},
        )

    assert response.status_code == 201
    rows = await backend.list_jobs(JobFilter())
    assert len(rows) == 1
    assert rows[0].trace_id == trace_id
    assert rows[0].span_id == span_id
    span = exporter.span_named("enqueue process_order")
    assert span is not None
    assert span.parent is not None
    assert format(span.parent.trace_id, "032x") == trace_id
    assert format(span.parent.span_id, "016x") == span_id
    assert span.context is not None
    assert format(span.context.trace_id, "032x") == trace_id


@pytest.mark.parametrize(
    "traceparent_headers",
    [
        pytest.param("not-a-traceparent", id="malformed"),
        pytest.param(
            ["00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "garbage"],
            id="duplicate-headers",
        ),
    ],
)
async def test_malformed_traceparent_is_ignored(traceparent_headers: str | list[str]) -> None:
    otel_mod.set_otel_enabled(False)
    app, backend, _client = _make_jobs_app([_process_order])
    if isinstance(traceparent_headers, list):
        headers: list[tuple[str, str]] = [("traceparent", value) for value in traceparent_headers]
    else:
        headers = [("traceparent", traceparent_headers)]
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=_job_body(), headers=headers)

    assert response.status_code == 201
    rows = await backend.list_jobs(JobFilter())
    assert rows[0].trace_id is None
    assert rows[0].span_id is None


# ── Logging discipline ───────────────────────────────────────────────────


async def test_expected_4xx_responses_emit_no_router_logs() -> None:
    app, backend, _client = _make_jobs_app([_validate_invoice])
    backend.register_actor_config(actor="validate_invoice", queue="default")
    async with _asgi_client(app) as client:
        with structlog.testing.capture_logs() as logs:
            r_media = await client.post(
                "/v1/jobs", content=b"{}", headers={"content-type": "text/plain"}
            )
            r_json = await client.post(
                "/v1/jobs",
                content=b"{bad",
                headers={"content-type": "application/json"},
            )
            r_unknown = await client.post("/v1/jobs", json=_job_body(actor="missing_actor"))
            r_payload = await client.post(
                "/v1/jobs", json=_job_body(actor="validate_invoice", payload={"value": 0})
            )
            r_reserved = await client.post(
                "/v1/jobs",
                json=_job_body(actor="validate_invoice", metadata={"singleton": True}),
            )

    assert [
        r_media.status_code,
        r_json.status_code,
        r_unknown.status_code,
        r_payload.status_code,
        r_reserved.status_code,
    ] == [415, 400, 404, 422, 422]
    assert logs == []


async def test_successful_enqueue_emits_one_job_enqueued_log_and_no_duplicate() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    backend.register_actor_config(actor="process_order", queue="default")
    async with _asgi_client(app) as client:
        with structlog.testing.capture_logs() as logs:
            response = await client.post("/v1/jobs", json=_job_body())

    assert response.status_code == 201
    events = [log.get("event") for log in logs]
    assert events.count("job_enqueued") == 1
    assert not any(str(event).startswith("enqueue-") for event in events)


def test_enqueue_request_and_response_models_expose_expected_contract() -> None:
    request_schema = EnqueueRequest.model_json_schema()
    assert set(request_schema) >= {"properties", "required"}
    assert set(request_schema["required"]) == {"actor", "payload"}
    assert request_schema["additionalProperties"] is False
    response_fields = set(EnqueueResponse.model_fields)
    assert response_fields == {
        "job_id",
        "actor",
        "queue",
        "status",
        "priority",
        "scheduled_at",
        "deduplicated",
        "deduplicated_onto_terminal",
    }
    assert set(EnqueueValidationError.model_fields) == {"loc", "msg", "type"}
    actor_schema = ActorSchemaResponse.model_json_schema()
    assert "$schema" in actor_schema["properties"]
    assert "$schema" in actor_schema["required"]


# ── Real-PostgreSQL integration tier ─────────────────────────────────────


def _make_pg_app(
    tq: TaskQ,
    actors: Sequence[ActorRef[Any, Any]],
    *,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
) -> FastAPI:
    return _app_for_client(
        tq, actors, settings=settings if settings is not None else _dev_settings()
    )


async def _pg_jobs_for(tq: TaskQ, actor_name: str) -> list[JobRow]:
    page = await tq.list(JobFilter(actor=actor_name))
    return page.jobs


async def _sync_stored_defaults(
    conn: asyncpg.Connection,
    schema: str,
    ref: ActorRef[Any, Any],
    *,
    stored_queue: str,
    default_priority: int,
    actor_tags: tuple[str, ...],
) -> None:
    from taskq.worker.startup import sync_actor_config

    await sync_actor_config(
        conn,
        [
            replace(
                actor_config_from_ref(ref),
                queue=stored_queue,
                default_priority=default_priority,
                actor_tags=actor_tags,
            )
        ],
        schema=schema,
    )


class TestEnqueuePostgresIntegration:
    """Real PostgreSQL, real TaskQ/PostgresBackend, and real worker dispatch."""

    pytestmark = pytest.mark.integration

    async def test_unique_for_parity_between_direct_and_http(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name
        direct_actor = _make_unique_actor("pg_unique_direct", timedelta(minutes=5))
        http_actor = _make_unique_actor("pg_unique_http", timedelta(minutes=5))
        await seed_actors(clean_pg_conn, schema, actors=[direct_actor, http_actor])

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [direct_actor, http_actor])
            direct_first = await tq.enqueue(
                direct_actor, _OrderPayload(value=1), identity_key="shared-entity"
            )
            direct_second = await tq.enqueue(
                direct_actor, _OrderPayload(value=2), identity_key="shared-entity"
            )
            async with _asgi_client(app) as client:
                http_first = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_actor.name, identity_key="shared-entity"),
                )
                http_second = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_actor.name, identity_key="shared-entity"),
                )

            assert direct_first.was_existing is False
            assert direct_second.was_existing is True
            assert direct_second.job_id == direct_first.job_id
            assert http_first.status_code == 201
            assert http_second.status_code == 200
            assert http_second.json()["job_id"] == http_first.json()["job_id"]
            assert http_second.json()["deduplicated"] is True
            assert http_second.json()["deduplicated_onto_terminal"] is False
            assert len(await _pg_jobs_for(tq, direct_actor.name)) == 1
            assert len(await _pg_jobs_for(tq, http_actor.name)) == 1

    @pytest.mark.parametrize(
        ("time_budget", "expect_retry_after"),
        [
            pytest.param(timedelta(seconds=30), True, id="with-deadline"),
            pytest.param(None, False, id="without-deadline"),
        ],
    )
    async def test_singleton_collision_parity_between_direct_and_http(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
        time_budget: timedelta | None,
        expect_retry_after: bool,
    ) -> None:
        schema = module_pg_schema.schema_name
        direct_actor = _make_singleton_actor("pg_singleton_direct", time_budget=time_budget)
        http_actor = _make_singleton_actor("pg_singleton_http", time_budget=time_budget)
        await seed_actors(clean_pg_conn, schema, actors=[direct_actor, http_actor])

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [direct_actor, http_actor])
            direct_first = await tq.enqueue(direct_actor, _OrderPayload(value=1))
            with pytest.raises(SingletonCollisionError) as collision:
                await tq.enqueue(direct_actor, _OrderPayload(value=2))
            async with _asgi_client(app) as client:
                http_first = await client.post("/v1/jobs", json=_job_body(actor=http_actor.name))
                http_second = await client.post("/v1/jobs", json=_job_body(actor=http_actor.name))

            assert direct_first.was_existing is False
            retry_after = collision.value.retry_after
            assert http_first.status_code == 201
            assert http_second.status_code == 409
            assert http_second.json()["error"] == "singleton_collision"
            if expect_retry_after:
                assert retry_after is not None
                assert http_second.headers["retry-after"] == str(
                    math.ceil(retry_after.total_seconds())
                )
            else:
                assert retry_after is None
                assert "retry-after" not in http_second.headers
            assert len(await _pg_jobs_for(tq, direct_actor.name)) == 1
            assert len(await _pg_jobs_for(tq, http_actor.name)) == 1

    async def test_max_pending_parity_between_direct_and_http(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name
        direct_actor = _make_capped_actor("pg_capped_direct", 1)
        http_actor = _make_capped_actor("pg_capped_http", 1)
        await seed_actors(clean_pg_conn, schema, actors=[direct_actor, http_actor])

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [direct_actor, http_actor])
            direct_first = await tq.enqueue(direct_actor, _OrderPayload(value=1))
            with pytest.raises(MaxPendingExceededError) as capped:
                await tq.enqueue(direct_actor, _OrderPayload(value=2))
            async with _asgi_client(app) as client:
                http_first = await client.post("/v1/jobs", json=_job_body(actor=http_actor.name))
                http_second = await client.post("/v1/jobs", json=_job_body(actor=http_actor.name))

            assert direct_first.was_existing is False
            assert capped.value.current_count == 1
            assert http_first.status_code == 201
            assert http_second.status_code == 429
            assert http_second.json()["error"] == "max_pending_exceeded"
            assert http_second.headers["retry-after"] == "2"
            assert len(await _pg_jobs_for(tq, direct_actor.name)) == 1
            assert len(await _pg_jobs_for(tq, http_actor.name)) == 1

    async def test_idempotency_dedup_and_terminal_flag_parity_between_direct_and_http(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name
        direct_actor = _make_queued_actor("pg_idem_direct", "pg_idem_direct_queue")
        http_actor = _make_queued_actor("pg_idem_http", "pg_idem_http_queue")
        await seed_actors(clean_pg_conn, schema, actors=[direct_actor, http_actor])

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [direct_actor, http_actor])
            direct_first = await tq.enqueue(
                direct_actor, _OrderPayload(value=1), idempotency_key="direct-key"
            )
            direct_live = await tq.enqueue(
                direct_actor, _OrderPayload(value=2), idempotency_key="direct-key"
            )
            direct_cancel = await tq.cancel(direct_first.job_id)
            direct_terminal = await tq.enqueue(
                direct_actor, _OrderPayload(value=3), idempotency_key="direct-key"
            )

            async with _asgi_client(app) as client:
                http_first = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_actor.name, idempotency_key="http-key"),
                )
                http_live = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_actor.name, idempotency_key="http-key"),
                )
                http_cancel = await tq.cancel(UUID(http_first.json()["job_id"]))
                http_terminal = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_actor.name, idempotency_key="http-key"),
                )

            assert direct_first.was_existing is False
            assert direct_live.was_existing is True
            assert direct_live.deduplicated_onto_terminal is False
            assert direct_cancel.new_status == "cancelled"
            assert direct_terminal.was_existing is True
            assert direct_terminal.job_id == direct_first.job_id
            assert direct_terminal.deduplicated_onto_terminal is True

            assert http_first.status_code == 201
            assert http_first.json()["deduplicated"] is False
            assert http_first.json()["deduplicated_onto_terminal"] is False
            assert http_live.status_code == 200
            assert http_live.json()["job_id"] == http_first.json()["job_id"]
            assert http_live.json()["deduplicated"] is True
            assert http_live.json()["deduplicated_onto_terminal"] is False
            assert http_cancel.new_status == "cancelled"
            assert http_terminal.status_code == 200
            assert http_terminal.json()["job_id"] == http_first.json()["job_id"]
            assert http_terminal.json()["deduplicated"] is True
            assert http_terminal.json()["deduplicated_onto_terminal"] is True
            assert len(await _pg_jobs_for(tq, direct_actor.name)) == 1
            assert len(await _pg_jobs_for(tq, http_actor.name)) == 1

    async def test_cross_actor_idempotency_mismatch_parity_between_direct_and_http(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name
        direct_owner = _make_queued_actor("pg_idem_direct_owner", "pg_idem_owner_queue")
        direct_other = _make_queued_actor("pg_idem_direct_other", "pg_idem_owner_queue")
        http_owner = _make_queued_actor("pg_idem_http_owner", "pg_idem_http_queue")
        http_other = _make_queued_actor("pg_idem_http_other", "pg_idem_http_queue")
        await seed_actors(
            clean_pg_conn, schema, actors=[direct_owner, direct_other, http_owner, http_other]
        )

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [http_owner, http_other])
            owner = await tq.enqueue(
                direct_owner, _OrderPayload(value=1), idempotency_key="direct-shared"
            )
            with pytest.raises(IdempotencyKeyActorMismatchError) as mismatch:
                await tq.enqueue(
                    direct_other, _OrderPayload(value=2), idempotency_key="direct-shared"
                )
            async with _asgi_client(app) as client:
                http_owner_response = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_owner.name, idempotency_key="http-shared"),
                )
                http_collision = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=http_other.name, idempotency_key="http-shared"),
                )

            assert owner.was_existing is False
            assert mismatch.value.actor == direct_other.name
            assert mismatch.value.existing_actor == direct_owner.name
            assert mismatch.value.existing_job_id == owner.job_id
            assert http_owner_response.status_code == 201
            assert http_collision.status_code == 409
            assert http_collision.json()["error"] == "idempotency_key_actor_mismatch"
            assert len(await _pg_jobs_for(tq, direct_owner.name)) == 1
            assert len(await _pg_jobs_for(tq, direct_other.name)) == 0
            assert len(await _pg_jobs_for(tq, http_owner.name)) == 1
            assert len(await _pg_jobs_for(tq, http_other.name)) == 0

    async def test_omitted_queue_converges_stored_defaults_and_move_queue(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name

        @actor(name="pg_convergence_actor", queue="declared_queue", priority=1, tags=["declared"])
        async def convergence_actor(payload: _OrderPayload) -> None:
            pass

        await seed_actors(clean_pg_conn, schema, actors=[convergence_actor])
        await _sync_stored_defaults(
            clean_pg_conn,
            schema,
            convergence_actor,
            stored_queue=convergence_actor.queue,
            default_priority=6,
            actor_tags=("stored-a", "stored-b"),
        )
        await move_actor_queue(clean_pg_conn, convergence_actor.name, "first_queue", schema=schema)

        async with TaskQ(
            settings={
                "pg_dsn": module_pg_schema.pg_dsn,
                "schema_name": schema,
                "actor_defaults": "stored",
            },
            enable_redis=False,
        ) as tq:
            app = _make_pg_app(tq, [convergence_actor])
            async with _asgi_client(app) as client:
                first = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=convergence_actor.name, tags=["call-one"]),
                )
                assert first.status_code == 201
                assert first.json()["queue"] == "first_queue"
                first_row = await tq.get_row(UUID(first.json()["job_id"]))
                assert first_row is not None
                assert first_row.queue == "first_queue"
                assert first_row.queue_override is None
                assert first_row.priority == 6
                assert first_row.tags == ("stored-a", "stored-b", "call-one")

                await _sync_stored_defaults(
                    clean_pg_conn,
                    schema,
                    convergence_actor,
                    stored_queue="first_queue",
                    default_priority=3,
                    actor_tags=("converged",),
                )
                await move_actor_queue(
                    clean_pg_conn, convergence_actor.name, "second_queue", schema=schema
                )
                tq._require_open().invalidate_actor_capacity_cache()  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ exposes no public invalidation; the test forces the post-move snapshot refresh.

                second = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=convergence_actor.name, tags=["call-two"]),
                )
                assert second.status_code == 201
                assert second.json()["queue"] == "second_queue"
                second_row = await tq.get_row(UUID(second.json()["job_id"]))
                assert second_row is not None
                assert second_row.queue == "second_queue"
                assert second_row.queue_override is None
                assert second_row.priority == 3
                assert second_row.tags == ("converged", "call-two")

    async def test_explicit_queue_overrides_stored_assignment_on_post_jobs(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name

        @actor(
            name="pg_override_actor", queue="declared_override_queue", priority=1, tags=["declared"]
        )
        async def override_actor(payload: _OrderPayload) -> None:
            pass

        await seed_actors(clean_pg_conn, schema, actors=[override_actor])
        await _sync_stored_defaults(
            clean_pg_conn,
            schema,
            override_actor,
            stored_queue=override_actor.queue,
            default_priority=5,
            actor_tags=("stored",),
        )
        await move_actor_queue(clean_pg_conn, override_actor.name, "stored_queue", schema=schema)

        async with TaskQ(
            settings={
                "pg_dsn": module_pg_schema.pg_dsn,
                "schema_name": schema,
                "actor_defaults": "stored",
            },
            enable_redis=False,
        ) as tq:
            app = _make_pg_app(tq, [override_actor])
            async with _asgi_client(app) as client:
                response = await client.post(
                    "/v1/jobs",
                    json=_job_body(
                        actor=override_actor.name,
                        queue="explicit_queue",
                        tags=["explicit-call"],
                    ),
                )
                assert response.status_code == 201
                assert response.json()["queue"] == "explicit_queue"
                row = await tq.get_row(UUID(response.json()["job_id"]))
                assert row is not None
                assert row.queue == "explicit_queue"
                assert row.queue_override == "explicit_queue"
                assert row.priority == 5
                assert row.tags == ("stored", "explicit-call")
                assert await tq.resolve_actor_queue(override_actor) == "stored_queue"

    async def test_post_jobs_targeting_retiring_queue_answers_409_on_postgres(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        from taskq.worker.queue_ops import set_queue_retiring

        schema = module_pg_schema.schema_name
        explicit_queue = "pg_retiring_explicit"
        stored_queue = "pg_retiring_stored"

        @actor(name="pg_retiring_actor", queue="pg_retiring_declared")
        async def retiring_actor(payload: _OrderPayload) -> None:
            pass

        await seed_actors(clean_pg_conn, schema, actors=[retiring_actor])
        await move_actor_queue(clean_pg_conn, retiring_actor.name, stored_queue, schema=schema)
        await set_queue_retiring(clean_pg_conn, explicit_queue, True, schema=schema)
        await set_queue_retiring(clean_pg_conn, stored_queue, True, schema=schema)

        async with TaskQ(
            settings={"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema},
            enable_redis=False,
        ) as tq:
            app = _make_pg_app(tq, [retiring_actor])
            async with _asgi_client(app) as client:
                explicit = await client.post(
                    "/v1/jobs",
                    json=_job_body(actor=retiring_actor.name, queue=explicit_queue),
                )
                omitted = await client.post("/v1/jobs", json=_job_body(actor=retiring_actor.name))
            assert await _pg_jobs_for(tq, retiring_actor.name) == []

        expected = {
            "error": "queue_retiring",
            "detail": "target queue is retiring and refuses new job placements",
        }
        for response in (explicit, omitted):
            assert response.status_code == 409
            assert response.json() == expected

    async def test_unmigrated_schema_during_queue_resolution_answers_actor_queue_unavailable(
        self,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        queued = _make_queued_actor("pg_unmigrated_actor", "unmigrated_queue")

        async with TaskQ(
            dsn=module_pg_schema.pg_dsn,
            schema="missing_enqueue_schema",
            enable_redis=False,
        ) as tq:
            app = _make_pg_app(tq, [queued])
            async with _asgi_client(app) as client:
                response = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

        assert response.status_code == 503
        assert response.json() == {
            "error": "actor_queue_unavailable",
            "detail": "actor queue could not be resolved",
        }
        assert response.headers["retry-after"] == "2"

    async def test_post_jobs_succeeds_on_one_connection_pool_with_stale_capacity_cache(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        schema = module_pg_schema.schema_name
        queued = _make_queued_actor("pg_single_conn_actor", "single_conn_queue")
        await seed_actors(clean_pg_conn, schema, actors=[queued])
        pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
        try:
            async with TaskQ(pool=pool, schema=schema, enable_redis=False) as tq:
                app = _make_pg_app(tq, [queued])
                async with _asgi_client(app) as client:
                    first = await client.post("/v1/jobs", json=_job_body(actor=queued.name))
                    tq._require_open().invalidate_actor_capacity_cache()  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ exposes no public invalidation; the test forces the stale-cache refresh on a one-connection pool.
                    async with asyncio.timeout(10.0):
                        second = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

                assert first.status_code == 201
                assert second.status_code == 201
                jobs = await _pg_jobs_for(tq, queued.name)
                assert {job.id for job in jobs} == {
                    UUID(first.json()["job_id"]),
                    UUID(second.json()["job_id"]),
                }
                assert {job.queue for job in jobs} == {"single_conn_queue"}
        finally:
            await pool.close()

    @pytest.mark.parametrize(
        ("acquire_timeout", "elapsed_limit", "expected_error", "expected_detail"),
        [
            pytest.param(
                0.1,
                2.0,
                "actor_queue_unavailable",
                "actor queue could not be resolved",
                id="outer-acquire-timeout",
            ),
            pytest.param(
                2.5,
                6.0,
                "actor_queue_unavailable",
                "actor queue could not be resolved",
                id="cache-read-timeout",
            ),
        ],
    )
    async def test_post_jobs_returns_503_when_the_sole_connection_is_held_during_queue_resolution(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
        acquire_timeout: float,
        elapsed_limit: float,
        expected_error: str,
        expected_detail: str,
    ) -> None:
        schema = module_pg_schema.schema_name
        queued = _make_queued_actor("pg_held_conn_actor", "held_conn_queue")
        await seed_actors(clean_pg_conn, schema, actors=[queued])
        pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, max_size=1)
        try:
            async with TaskQ(pool=pool, schema=schema, enable_redis=False) as tq:
                assert await tq.resolve_actor_queue(queued) == "held_conn_queue"
                warm = await tq.enqueue(queued, {"value": 1})
                app = _make_pg_app(
                    tq,
                    [queued],
                    settings=_dev_settings(TASKQ_ADMIN_ACQUIRE_TIMEOUT=str(acquire_timeout)),
                )
                async with _asgi_client(app) as client:
                    tq._require_open().invalidate_actor_capacity_cache()  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ exposes no public invalidation; the held-pool request must also bound its stale queue refresh.
                    async with pool.acquire():
                        started = time.monotonic()
                        response = await client.post("/v1/jobs", json=_job_body(actor=queued.name))
                        elapsed = time.monotonic() - started

                assert response.status_code == 503
                assert response.json() == {
                    "error": expected_error,
                    "detail": expected_detail,
                }
                assert response.headers["retry-after"] == "2"
                assert elapsed < elapsed_limit
                jobs = await _pg_jobs_for(tq, queued.name)
                assert [job.id for job in jobs] == [warm.job_id]
        finally:
            await pool.close()

    async def test_http_and_raw_sql_jobs_share_schema_and_complete_on_real_worker(
        self,
        module_pg_schema: ModulePgSchema,
        clean_pg_conn: asyncpg.Connection,
    ) -> None:
        from taskq.worker.run import worker_main_async

        schema = module_pg_schema.schema_name
        executed: list[int] = []

        @actor(
            name="pg_worker_actor",
            queue="pg_worker_queue",
            priority=4,
            tags=["actor-default"],
        )
        async def worker_actor(payload: _OrderPayload) -> None:
            executed.append(payload.value)

        await seed_actors(clean_pg_conn, schema, actors=[worker_actor])
        raw_asset = (
            files("taskq.contracts").joinpath("core_insert_v1.sql").read_bytes().decode("utf-8")
        )
        rendered_sql = raw_asset.replace('"{schema}"', f'"{require_schema(schema)}"')

        async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, enable_redis=False) as tq:
            app = _make_pg_app(tq, [worker_actor])
            traceparent, trace_id, span_id = _valid_traceparent()
            async with _asgi_client(app) as client:
                http_response = await client.post(
                    "/v1/jobs",
                    json=_job_body(
                        actor=worker_actor.name,
                        payload={"value": 101},
                        tags=["http-tag"],
                        metadata={"channel": "http"},
                    ),
                    headers={"traceparent": traceparent},
                )
            assert http_response.status_code == 201
            http_job_id = UUID(http_response.json()["job_id"])

            raw_row = await clean_pg_conn.fetchrow(
                rendered_sql,
                worker_actor.name,
                dumps_jsonb_str({"value": 202}),
                None,  # priority: use the stored actor default
                None,  # scheduled_at
                None,  # identity_key
                None,  # fairness_key
                None,  # idempotency_key
                None,  # idempotency_scope
                None,  # start_to_close_seconds
                None,  # heartbeat_timeout_seconds
                None,  # schedule_to_close_seconds
                ["sql-tag"],
                dumps_jsonb_str({"channel": "sql"}),
                None,  # trace_id
                None,  # span_id
            )
            assert raw_row is not None
            raw_job_id = raw_row["id"]
            assert isinstance(raw_job_id, UUID)

            http_row = await tq.get_row(http_job_id)
            raw_persisted = await tq.get_row(raw_job_id)
            assert http_row is not None
            assert raw_persisted is not None
            assert http_row.queue == "pg_worker_queue"
            assert http_row.priority == 4
            assert http_row.tags == ("actor-default", "http-tag")
            assert http_row.metadata == {"channel": "http"}
            assert http_row.trace_id == trace_id
            assert http_row.span_id == span_id
            assert raw_persisted.queue == "pg_worker_queue"
            assert raw_persisted.priority == 4
            assert raw_persisted.tags == ("actor-default", "sql-tag")
            assert raw_persisted.metadata == {"channel": "sql"}
            assert raw_persisted.trace_id is None
            assert raw_persisted.span_id is None

            worker_settings = WorkerSettings.load_from_dict(
                make_integration_settings_dict(
                    module_pg_schema.pg_dsn,
                    schema_name=schema,
                    queues="pg_worker_queue",
                    notify_poll_interval="30.0",
                    health_socket_path=unique_health_sock_path("web_enqueue"),
                )
            )
            ready = asyncio.Event()
            worker = asyncio.create_task(
                worker_main_async(
                    worker_settings,
                    actor_registry={worker_actor.name: worker_actor},
                    cron_registry=[],
                    until_idle=True,
                    idle_settle_window=0.5,
                    idle_poll_interval=0.1,
                    idle_max_runtime=60.0,
                    configure_logging=False,
                    ready_event=ready,
                )
            )
            try:
                await wait_for_condition(
                    lambda: ready.is_set() or worker.done(),
                    description="the real worker signalling readiness",
                    timeout=120.0,
                )
                if worker.done():
                    pytest.fail(f"the worker exited before readiness: {worker.result()!r}")

                async def _both_succeeded() -> bool:
                    rows = [
                        await tq.get_row(http_job_id),
                        await tq.get_row(raw_job_id),
                    ]
                    return all(row is not None and row.status == "succeeded" for row in rows)

                await wait_for_condition(
                    _both_succeeded,
                    description="the HTTP and raw SQL jobs to succeed on a real worker",
                    timeout=60.0,
                    poll_interval=0.05,
                )
                await wait_for_condition(
                    lambda: worker.done(),
                    description="the drain-mode worker to exit after the queue emptied",
                    timeout=60.0,
                )
                assert await worker == 0
            finally:
                if not worker.done():
                    worker.cancel()
                    await reap_cancelled_child(worker)
                else:
                    with contextlib.suppress(BaseException):
                        await worker

            finished_http = await tq.get_row(http_job_id)
            finished_raw = await tq.get_row(raw_job_id)
            assert finished_http is not None
            assert finished_raw is not None
            assert finished_http.status == "succeeded"
            assert finished_raw.status == "succeeded"
            assert finished_http.trace_id == trace_id
            assert finished_http.span_id == span_id
            assert sorted(executed) == [101, 202]

"""Behavioural tests for the embeddable HTTP enqueue router.

The router is driven through a real FastAPI application and
``httpx.AsyncClient`` over ``ASGITransport`` against a real ``JobsClient`` and
``InMemoryBackend`` wherever the client contract can be exercised that way.
Only the rare transport failures that a unit backend cannot naturally produce
are injected through the public ``TaskQClient`` seam.
"""

from __future__ import annotations

import contextlib
import json
import subprocess
import sys
import warnings
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import structlog

pytest.importorskip("fastapi")

from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic_core import PydanticCustomError

import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend._protocol import JobFilter
from taskq.client import JobsClient
from taskq.exceptions import (
    ClientNotOpenError,
    IdempotencyKeyLockTimeoutError,
    MaxPendingLockTimeoutError,
    PayloadValidationError,
    SchemaNotMigratedError,
    UniqueForLockTimeoutError,
    UnknownQueueError,
)
from taskq.retry import RetryPolicy
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.otel import setup_tracer
from taskq.web._token_auth import token_auth as leaf_token_auth
from taskq.web.enqueue import EnqueueRequest, EnqueueResponse, create_router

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

    async def get_actor_snapshots(self) -> dict[str, Any]:
        if self.fail_snapshots:
            raise RuntimeError("snapshot read failed")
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


class _ChunkStream(httpx.AsyncByteStream):
    """Chunked request body with a plain async iterator (no generator finalizer task)."""

    def __init__(self, chunks: Sequence[bytes]) -> None:
        self._chunks = list(chunks)
        self._index = 0

    def __aiter__(self) -> _ChunkStream:
        return self

    async def __anext__(self) -> bytes:
        if self._index >= len(self._chunks):
            raise StopAsyncIteration
        chunk = self._chunks[self._index]
        self._index += 1
        return chunk

    async def aclose(self) -> None:
        return None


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
        stream=_ChunkStream(chunks),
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
    assert job_post["requestBody"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "/EnqueueRequest"
    )
    assert job_post["responses"]["201"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "/EnqueueResponse"
    )
    assert "200" in job_post["responses"]
    for status in ("400", "401", "404", "409", "413", "415", "422", "429", "503"):
        assert job_post["responses"][status]["content"]["application/json"]["schema"][
            "$ref"
        ].endswith("/EnqueueErrorResponse")
    assert "HTTPValidationError" not in schema["components"]["schemas"]
    assert {"EnqueueRequest", "EnqueueResponse", "EnqueueErrorResponse"} <= set(
        schema["components"]["schemas"]
    )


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
            is True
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


async def test_missing_stored_actor_row_uses_declared_queue() -> None:
    queued = _make_queued_actor("invoice_order", "declared_queue")
    app, backend, _client = _make_jobs_app([queued])
    async with _asgi_client(app) as client:
        response = await client.post("/v1/jobs", json=_job_body(actor=queued.name))

    assert response.status_code == 201
    assert response.json()["queue"] == "declared_queue"
    rows = await backend.list_jobs(JobFilter())
    assert [row.queue for row in rows] == ["declared_queue"]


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
    assert [row.queue for row in rows] == ["explicit_queue"]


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
    app, backend, _client = _make_jobs_app(
        [_process_order],
        backend_cls=_EnqueueTimeoutBackend,
    )
    async with _asgi_client(app) as http_client:
        response = await http_client.post("/v1/jobs", json=_job_body())

    assert response.status_code == 503
    assert response.json() == {"error": "postgres_unavailable", "detail": "postgres_unavailable"}
    assert response.headers["retry-after"] == "2"
    assert await _job_count(backend) == 0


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
            await client.post("/v1/jobs", content=b"{}", headers={"content-type": "text/plain"})
            await client.post(
                "/v1/jobs",
                content=b"{bad",
                headers={"content-type": "application/json"},
            )
            await client.post("/v1/jobs", json=_job_body(actor="missing_actor"))
            await client.post(
                "/v1/jobs", json=_job_body(actor="validate_invoice", payload={"value": 0})
            )
            await client.post(
                "/v1/jobs",
                json=_job_body(actor="validate_invoice", metadata={"singleton": True}),
            )

    router_logs = [
        log for log in logs if str(log.get("logger", "")).startswith("taskq.web.enqueue")
    ]
    assert router_logs == []


async def test_successful_enqueue_emits_one_job_enqueued_log_and_no_duplicate() -> None:
    app, backend, _client = _make_jobs_app([_process_order])
    backend.register_actor_config(actor="process_order", queue="default")
    async with _asgi_client(app) as client:
        with structlog.testing.capture_logs() as logs:
            response = await client.post("/v1/jobs", json=_job_body())

    assert response.status_code == 201
    events = [log.get("event") for log in logs]
    assert events.count("job_enqueued") == 1
    assert "enqueue-http-accepted" not in events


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

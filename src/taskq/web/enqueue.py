"""Embeddable FastAPI router for enqueuing TaskQ jobs over HTTP.

The router is mounted by a host FastAPI application at whatever version prefix
the host owns (for example ``app.include_router(router, prefix="/v1")``), and
exposes two unversioned routes:

    POST /jobs                       enqueue one job
    GET  /actors/{actor}/schema      precomputed Draft 2020-12 payload schema

Importing this module pulls in no admin UI page module and no worker module,
so a lightweight API process can serve enqueue traffic without the admin
UI's Jinja2/humanize dependencies or a worker fleet.

Design notes
------------
- The fail-closed auth gate runs before actor-registry validation: an
  unauthenticated router outside dev is refused even if its actor list is also
  invalid. An explicit ``auth_dependency`` wins over the configured
  ``enqueue_token``; the configured token is wrapped in the neutral
  :mod:`taskq.web._token_auth` leaf only when no explicit dependency is given.
- ``_EnqueueRoute`` enforces the JSON media type and Content-Length contract
  before FastAPI parses the body, then hands FastAPI a public ``Request`` whose
  ``receive`` counts cumulative body bytes across every chunk. Chunked,
  absent, and understated lengths are therefore all bounded without middleware
  or private Starlette mutation.
- Request validation errors are sanitized to only ``loc``, ``msg``, and
  ``type`` so a caller's raw payload values never come back in an error body.
  Handled request and client errors use the unified
  ``{"error": ..., "detail": ...}`` envelope, with ``HTTPException``
  headers such as ``WWW-Authenticate: Bearer`` preserved.
- ``Idempotency-Key`` aliases the request body's ``idempotency_key``. The
  library's reserved metadata keys are refused before the client is called so
  an HTTP caller cannot forge batch membership, cron provenance, root lineage,
  singleton state, workflow identity, or emit reservations.
- W3C ``traceparent`` is extracted with the OpenTelemetry propagator, attached
  around ``client.enqueue``, and forwarded as ``(trace_id, span_id)`` so the
  stored job row carries the upstream trace even when no recording SDK tracer
  is configured. Malformed headers are ignored per the W3C specification.
- When ``queue`` is omitted the router calls ``client.resolve_actor_queue``
  strictly and maps an unavailable resolution to ``503
  actor_queue_unavailable``. An explicit ``queue`` bypasses the resolver.
"""

import asyncio
import hashlib
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Annotated, Any, Final, cast, get_args
from uuid import UUID

from asyncpg.exceptions import UndefinedTableError
from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator
from pydantic_core import PydanticCustomError
from pydantic_core.core_schema import ErrorType
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import Message

from taskq import _json
from taskq._json_response import orjson_response_class
from taskq.actor import ActorRef
from taskq.backend._protocol import IdempotencyKey, IdentityKey, JobStatus
from taskq.exceptions import (
    ActorQueueResolutionUnavailableError,
    ClientNotOpenError,
    IdempotencyKeyActorMismatchError,
    IdempotencyKeyLockTimeoutError,
    MaxPendingExceededError,
    MaxPendingLockTimeoutError,
    PayloadValidationError,
    SchemaNotMigratedError,
    SingletonCollisionError,
    UniqueForLockTimeoutError,
    UnknownQueueError,
)
from taskq.obs import get_logger
from taskq.settings import TaskQSettings
from taskq.web._pg_errors import PG_UNAVAILABLE_EXCEPTIONS
from taskq.web._routing import HeadForGetRoute
from taskq.web._settings import resolve_router_settings
from taskq.web._token_auth import token_auth

if TYPE_CHECKING:
    # Why: the router serves any TaskQClient implementation, and naming the
    # client protocol for typing must not force the client module (or its
    # worker-facing imports) into a lightweight API process at import time.
    from taskq.client._protocol import TaskQClient

__all__ = [
    "ActorSchemaResponse",
    "EnqueueErrorResponse",
    "EnqueueRequest",
    "EnqueueResponse",
    "EnqueueValidationError",
    "create_router",
]

logger = get_logger("taskq.web.enqueue")

_OrjsonJSONResponse: "type[Response]" = orjson_response_class()

_JSON_SCHEMA_DIALECT: Final[str] = "https://json-schema.org/draft/2020-12/schema"
_RETRY_AFTER_SECS: Final[str] = "2"
_SCHEMA_CACHE_CONTROL: Final[str] = "private, no-cache"
_RESERVED_METADATA_KEYS: Final[tuple[str, ...]] = (
    "batch_id",
    "cron_schedule_id",
    "root_job_id",
    "singleton",
    "flow_id",
    "wf_emit_reservation",
)
_MAX_TIMEOUT_SECONDS: Final[float] = 31_536_000.0
_KNOWN_VALIDATION_ERROR_TYPES: Final[frozenset[str]] = frozenset(get_args(ErrorType))
_SAFE_VALIDATION_MESSAGES: Final[frozenset[str]] = frozenset(
    {
        "Field required",
        "Extra inputs are not permitted",
        "Input should be None",
        "Input should be a valid UUID",
        "Input should be a valid boolean",
        "Input should be a valid date",
        "Input should be a valid datetime",
        "Input should be a valid dictionary",
        "Input should be a valid integer",
        "Input should be a valid list",
        "Input should be a valid number",
        "Input should be a valid string",
    }
)
_SCHEMA_PATH: Final[str] = "/actors/{actor}/schema"

_PROPAGATOR = TraceContextTextMapPropagator()


class EnqueueRequest(BaseModel):
    """One job to enqueue through ``POST /jobs``."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def reject_nonstandard_json_constants(cls, value: object) -> object:
        """Refuse the non-JSON numeric constants Python's parser accepts."""
        pending: list[object] = [value]
        while pending:
            current = pending.pop()
            if isinstance(current, float) and not math.isfinite(current):
                raise PydanticCustomError("json_invalid", "request body is not valid JSON")
            if isinstance(current, dict):
                pending.extend(cast("dict[object, object]", current).values())
            elif isinstance(current, list):
                pending.extend(cast("list[object]", current))
        return value

    actor: str = Field(min_length=1)
    payload: dict[str, object]
    queue: str | None = None
    priority: int | None = Field(default=None, strict=True)
    scheduled_at: AwareDatetime | None = None
    identity_key: str | None = None
    fairness_key: str | None = None
    idempotency_key: str | None = None
    idempotency_scope: str | None = None
    start_to_close_seconds: float | None = Field(
        default=None, gt=0, le=_MAX_TIMEOUT_SECONDS, strict=True
    )
    heartbeat_timeout_seconds: float | None = Field(
        default=None, gt=0, le=_MAX_TIMEOUT_SECONDS, strict=True
    )
    tags: list[str] | None = None
    metadata: dict[str, object] | None = None


class EnqueueResponse(BaseModel):
    """The job row facts returned for a new or deduplicated enqueue."""

    job_id: UUID
    actor: str
    queue: str
    status: JobStatus
    priority: int
    scheduled_at: datetime
    deduplicated: bool
    deduplicated_onto_terminal: bool


class EnqueueValidationError(BaseModel):
    """One sanitized field or payload validation failure."""

    loc: list[object]
    msg: str
    type: str


class EnqueueErrorResponse(BaseModel):
    """The error envelope returned by the enqueue routes."""

    error: str
    detail: str | list[EnqueueValidationError]
    max_body_bytes: int | None = None


class ActorSchemaResponse(BaseModel):
    """Draft 2020-12 JSON Schema document describing an actor's payload."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    schema_dialect: str = Field(
        alias="$schema",
        description="JSON Schema dialect URI (Draft 2020-12).",
    )
    title: str | None = None
    type: str | None = None
    properties: dict[str, object] | None = None
    required: list[str] | None = None
    additional_properties: bool | dict[str, object] | None = Field(
        default=None,
        alias="additionalProperties",
    )


@dataclass(frozen=True, slots=True)
class _ActorSchema:
    """One registered actor's reference and precomputed schema response facts."""

    ref: ActorRef[Any, Any]
    schema_bytes: bytes
    etag: str


@dataclass(frozen=True, slots=True)
class _TraceContext:
    """A validated W3C traceparent extraction ready to attach around enqueue."""

    context: Context
    trace_id: str
    span_id: str


def _expect_actor_ref(candidate: object, where: str) -> ActorRef[Any, Any]:
    if not isinstance(candidate, ActorRef):
        raise TypeError(f"{where} must be an ActorRef, got {type(candidate).__name__}")
    return cast("ActorRef[Any, Any]", candidate)


def _build_actor_schemas(
    actors: Sequence[ActorRef[Any, Any]] | Mapping[str, ActorRef[Any, Any]],
) -> dict[str, _ActorSchema]:
    """Validate the actor registry and precompute each actor's schema and ETag."""
    resolved: dict[str, ActorRef[Any, Any]] = {}
    raw_actors: object = actors
    if isinstance(raw_actors, str | bytes | bytearray):
        raise TypeError(
            "actors must be a sequence or mapping of ActorRef instances, not a bare "
            f"{type(raw_actors).__name__}"
        )
    if isinstance(raw_actors, Mapping):
        for name, candidate in cast("Mapping[object, object]", raw_actors).items():
            ref = _expect_actor_ref(candidate, f"actors[{name!r}]")
            if not isinstance(name, str) or name != ref.name:
                raise ValueError(
                    f"actor mapping key {name!r} does not match its ref name {ref.name!r}"
                )
            resolved[name] = ref
    elif isinstance(raw_actors, Sequence):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime validation accepts untyped callers; the declared input type is caller guidance.
        for candidate in cast("Sequence[object]", raw_actors):
            ref = _expect_actor_ref(candidate, "actors entry")
            if ref.name in resolved:
                raise ValueError(f"duplicate actor name {ref.name!r} in actors registry")
            resolved[ref.name] = ref
    else:
        raise TypeError(
            "actors must be a sequence or mapping of ActorRef instances, got "
            f"{type(raw_actors).__name__}"
        )
    if not resolved:
        raise ValueError("actors registry must contain at least one ActorRef")

    schemas: dict[str, _ActorSchema] = {}
    for name, ref in resolved.items():
        document: dict[str, object] = {
            "$schema": _JSON_SCHEMA_DIALECT,
            **ref.payload_type.model_json_schema(mode="validation"),
        }
        schema_bytes = _json.dumps(document)
        digest = hashlib.sha256(schema_bytes).hexdigest()
        schemas[name] = _ActorSchema(ref=ref, schema_bytes=schema_bytes, etag=f'"{digest}"')
    return schemas


def _error_content(
    error: str,
    detail: object,
    *,
    extra: Mapping[str, object] | None = None,
) -> dict[str, object]:
    content: dict[str, object] = {"error": error, "detail": detail}
    if extra is not None:
        content.update(extra)
    return content


def _error_response(
    status_code: int,
    error: str,
    detail: object,
    *,
    headers: Mapping[str, str] | None = None,
    extra: Mapping[str, object] | None = None,
) -> Response:
    return _OrjsonJSONResponse(
        content=_error_content(error, detail, extra=extra),
        status_code=status_code,
        headers=headers,
    )


def _http_error(
    status_code: int,
    error: str,
    detail: object,
    *,
    headers: Mapping[str, str] | None = None,
    extra: Mapping[str, object] | None = None,
) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail=_error_content(error, detail, extra=extra),
        headers=dict(headers) if headers is not None else None,
    )


def _payload_too_large_response(max_body_bytes: int) -> Response:
    return _error_response(
        413,
        "payload_too_large",
        "request body exceeds the configured limit",
        extra={"max_body_bytes": max_body_bytes},
    )


def _sanitized_validation_errors(
    errors: Sequence[Mapping[str, Any]],
    *,
    prefix: Sequence[str] = (),
) -> list[dict[str, object]]:
    projected: list[dict[str, object]] = []
    for error in errors:
        raw_loc = error.get("loc")
        loc: list[object] = [*prefix]
        if isinstance(raw_loc, list | tuple):
            loc.extend(cast("Sequence[object]", raw_loc))
        error_type = str(error.get("type", ""))
        message = str(error.get("msg", ""))
        if error_type == "value_error":
            # A custom validator can interpolate the rejected value into its
            # exception message. Keep Pydantic's stable prefix rather than
            # returning that caller-controlled text at this trust boundary.
            message = "Value error"
        elif error_type == "assertion_error":
            message = "Assertion failed"
        elif (
            error_type not in _KNOWN_VALIDATION_ERROR_TYPES
            or "ctx" in error
            or message not in _SAFE_VALIDATION_MESSAGES
        ):
            # Context can interpolate rejected values, and a custom validator
            # can reuse a built-in error type with an arbitrary message. Only
            # exact context-free built-in messages cross this boundary.
            message = "Invalid value"
        projected.append(
            {
                "loc": loc,
                "msg": message,
                "type": error_type,
            }
        )
    return projected


def _request_validation_response(exc: RequestValidationError) -> Response:
    errors = cast("Sequence[Mapping[str, Any]]", exc.errors())
    if any(str(error.get("type", "")) == "json_invalid" for error in errors):
        return _error_response(400, "invalid_json", "request body is not valid JSON")
    return _error_response(
        422,
        "validation_error",
        _sanitized_validation_errors(errors),
    )


def _http_exception_response(exc: StarletteHTTPException) -> Response:
    detail: object = exc.detail
    if exc.status_code == 400 and detail == "There was an error parsing the body":
        # FastAPI uses this HTTPException for body-parser failures that are not
        # JSONDecodeError, such as Python's integer-string digit limit. They
        # belong to the same public invalid-JSON contract as decode failures.
        return _error_response(400, "invalid_json", "request body is not valid JSON")
    if isinstance(detail, dict) and "error" in detail:
        content: dict[str, object] = {
            str(key): value for key, value in cast("Mapping[object, object]", detail).items()
        }
    else:
        error = "unauthorized" if exc.status_code == 401 else "http_error"
        content = _error_content(error, detail)
    return _OrjsonJSONResponse(
        content=content,
        status_code=exc.status_code,
        headers=exc.headers,
    )


def _client_error_http(exc: Exception) -> HTTPException | None:
    """Translate a client/backend enqueue failure into the HTTP error matrix."""
    if isinstance(exc, ActorQueueResolutionUnavailableError):
        # One code for every queue-resolution failure: producers dispatch on
        # error == "actor_queue_unavailable" without enumerating backend
        # causes; the cache's refresh-failed warning names the underlying error.
        return _http_error(
            503,
            "actor_queue_unavailable",
            "actor queue could not be resolved",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, ClientNotOpenError):
        return _http_error(
            503,
            "client_not_open",
            "TaskQ client is not open",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, SchemaNotMigratedError | UndefinedTableError):
        return _http_error(
            503,
            "schema_not_migrated",
            "TaskQ schema is not migrated",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, SingletonCollisionError):
        headers: dict[str, str] | None = None
        if exc.retry_after is not None:
            headers = {
                "Retry-After": str(max(0, math.ceil(exc.retry_after.total_seconds()))),
            }
        return _http_error(
            409,
            "singleton_collision",
            "a singleton job is already active for this actor",
            headers=headers,
        )
    if isinstance(exc, IdempotencyKeyActorMismatchError):
        return _http_error(
            409,
            "idempotency_key_actor_mismatch",
            "idempotency_key belongs to a different actor",
        )
    if isinstance(exc, MaxPendingExceededError):
        return _http_error(
            429,
            "max_pending_exceeded",
            "actor queue depth limit reached",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, MaxPendingLockTimeoutError):
        return _http_error(
            429,
            "max_pending_lock_timeout",
            "queue capacity check timed out",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, UniqueForLockTimeoutError | IdempotencyKeyLockTimeoutError):
        return _http_error(
            503,
            "enqueue_lock_timeout",
            "enqueue lock timed out",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, UnknownQueueError):
        return _http_error(422, "unknown_queue", "queue is not registered")
    if isinstance(exc, PayloadValidationError):
        return _http_error(
            422,
            "validation_error",
            _sanitized_validation_errors(exc.validation_errors, prefix=("body", "payload")),
        )
    if isinstance(exc, ValidationError):
        return _http_error(
            422,
            "validation_error",
            _sanitized_validation_errors(exc.errors(), prefix=("body", "payload")),
        )
    if isinstance(exc, PG_UNAVAILABLE_EXCEPTIONS):
        return _http_error(
            503,
            "postgres_unavailable",
            "postgres_unavailable",
            headers={"Retry-After": _RETRY_AFTER_SECS},
        )
    if isinstance(exc, ValueError):
        return _http_error(
            422,
            "validation_error",
            # Client option errors can interpolate rejected tags, queue names,
            # or keys. Keep the wire boundary input-free rather than echoing
            # that caller-controlled exception text.
            [{"loc": ["body"], "msg": "Invalid enqueue options", "type": "value_error"}],
        )
    return None


def _resolve_idempotency_key(
    request: Request,
    body_key: str | None,
    *,
    header_key: str | None = None,
) -> str | None:
    header_values = request.headers.getlist("idempotency-key")
    if len(header_values) > 1:
        raise _http_error(
            400,
            "conflicting_idempotency_key",
            "multiple Idempotency-Key headers were supplied",
        )
    resolved_header = header_values[0] if header_values else header_key
    if resolved_header is None:
        return body_key
    if body_key is not None and body_key != resolved_header:
        raise _http_error(
            400,
            "conflicting_idempotency_key",
            "Idempotency-Key header conflicts with the body idempotency_key",
        )
    return resolved_header


def _extract_trace_context(request: Request) -> _TraceContext | None:
    traceparent_values = request.headers.getlist("traceparent")
    if len(traceparent_values) != 1:
        return None
    extracted = _PROPAGATOR.extract(
        {"traceparent": traceparent_values[0]},
        context=Context(),
    )
    span_context = trace.get_current_span(extracted).get_span_context()
    if not span_context.is_valid:
        return None
    return _TraceContext(
        context=extracted,
        trace_id=format(span_context.trace_id, "032x"),
        span_id=format(span_context.span_id, "016x"),
    )


def _is_json_media_type(value: str) -> bool:
    media_type = value.split(";", 1)[0].strip().lower()
    if media_type == "application/json":
        return True
    return (
        media_type.startswith("application/")
        and media_type.endswith("+json")
        and len(media_type) > len("application/+json")
    )


def _validate_post_headers(request: Request, max_body_bytes: int) -> Response | None:
    content_types = request.headers.getlist("content-type")
    if len(content_types) != 1 or not _is_json_media_type(content_types[0]):
        return _error_response(
            415,
            "unsupported_media_type",
            "Content-Type must be application/json",
        )

    content_lengths = request.headers.getlist("content-length")
    if content_lengths:
        if len(content_lengths) != 1:
            return _error_response(
                400,
                "invalid_request",
                "Content-Length must be a single non-negative integer",
            )
        raw_length = content_lengths[0]
        if not raw_length or not raw_length.isascii() or not raw_length.isdigit():
            return _error_response(
                400,
                "invalid_request",
                "Content-Length must be a single non-negative integer",
            )
        # Compare normalized decimal strings instead of calling int() on a
        # very large header. Python rejects conversions above its digit
        # limit, which would otherwise turn a plain oversized declaration into
        # a 500 instead of the required 413.
        normalized_length = raw_length.lstrip("0") or "0"
        max_length = str(max_body_bytes)
        if len(normalized_length) > len(max_length) or (
            len(normalized_length) == len(max_length) and normalized_length > max_length
        ):
            return _payload_too_large_response(max_body_bytes)
    return None


def create_router(
    *,
    client: "TaskQClient",
    actors: Sequence[ActorRef[Any, Any]] | Mapping[str, ActorRef[Any, Any]],
    auth_dependency: Callable[..., Any] | None = None,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
    max_body_bytes: int | None = None,
    include_in_schema: bool = True,
    route_class: type[HeadForGetRoute] = HeadForGetRoute,
) -> APIRouter:
    """Create an embeddable router exposing ``POST /jobs`` and actor schemas.

    ``client`` is the :class:`~taskq.client.TaskQClient` the routes enqueue
    through; ``actors`` is the registry of :class:`~taskq.actor.ActorRef`
    declarations whose payload models define the schemas and validation
    targets. The host mounts the returned router at its chosen prefix.

    The auth gate runs first, before resource or actor validation: outside a
    dev environment an unauthenticated router raises ``RuntimeError`` unless
    the resolved ``enqueue_require_auth`` is false. An explicit
    ``auth_dependency`` wins over a configured ``enqueue_token`` (warning
    ``enqueue-router-token-overridden-by-auth-dependency``); a configured
    token equal to ``health_token`` warns
    ``enqueue-token-matches-health-token``; serving without auth always warns
    ``enqueue-router-no-auth``.

    Parameters
    ----------
    client:
        The :class:`~taskq.client.TaskQClient` used to resolve omitted queues
        and enqueue jobs.
    actors:
        Non-empty sequence or name-keyed mapping of
        :class:`~taskq.actor.ActorRef` instances allowed on this router.
    auth_dependency:
        Optional FastAPI dependency enforcing request authentication or
        authorization. Takes precedence over ``settings.enqueue_token``.
    settings:
        Optional :class:`~taskq.settings.TaskQSettings` or mapping of
        ``TASKQ_*`` environment variables; loads default settings when
        omitted. ``admin_acquire_timeout`` bounds both strict queue resolution
        and ``client.enqueue`` checkouts.
    max_body_bytes:
        Optional per-router request body byte limit overriding
        ``settings.enqueue_max_body_bytes``. When provided, must be a positive
        non-boolean integer (unlike the setting, no 64-byte minimum or 100 MiB
        ceiling is imposed).
    include_in_schema:
        Whether the router's routes appear in the host application's OpenAPI
        schema (default ``True``).
    route_class:
        Base :class:`~taskq.web._routing.HeadForGetRoute` subclass composed
        under the router's body-limit and error-envelope route wrapper.
    """
    resolved_settings = resolve_router_settings(settings)

    if resolved_settings.enqueue_token is not None:
        raw_enqueue_token = resolved_settings.enqueue_token.get_secret_value()
        health_token = resolved_settings.health_token
        if health_token is not None and health_token.get_secret_value() == raw_enqueue_token:
            logger.warning(
                "enqueue-token-matches-health-token",
                detail=(
                    "TASKQ_ENQUEUE_TOKEN matches TASKQ_HEALTH_TOKEN: reusing one "
                    "bearer credential across the enqueue and health/metrics "
                    "surfaces means a leak of either credential grants access to "
                    "both. Configure distinct tokens."
                ),
            )
        if auth_dependency is not None:
            logger.warning(
                "enqueue-router-token-overridden-by-auth-dependency",
                detail=(
                    "both auth_dependency and TASKQ_ENQUEUE_TOKEN were supplied; "
                    "the explicit auth_dependency wins and the configured token "
                    "is ignored. Drop TASKQ_ENQUEUE_TOKEN to make the active "
                    "authentication path unambiguous."
                ),
            )
        else:
            auth_dependency = token_auth(
                raw_enqueue_token,
                field_name="TASKQ_ENQUEUE_TOKEN",
            )

    if auth_dependency is None:
        if not resolved_settings.is_dev_environment and resolved_settings.enqueue_require_auth:
            raise RuntimeError(
                "enqueue router requires auth_dependency or TASKQ_ENQUEUE_TOKEN in "
                "non-dev environments (set TASKQ_ENQUEUE_REQUIRE_AUTH=false when "
                "loading the router settings to disable)"
            )
        suppressed_by = (
            "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
            if resolved_settings.is_dev_environment
            else "TASKQ_ENQUEUE_REQUIRE_AUTH is false, so the fail-closed startup check was suppressed"
        )
        logger.warning(
            "enqueue-router-no-auth",
            environment=resolved_settings.environment,
            detail=(
                "the enqueue router is being served with no authentication: "
                f"{suppressed_by}. Anyone who can reach this port can enqueue "
                "jobs into TaskQ. Pass auth_dependency or configure "
                "TASKQ_ENQUEUE_TOKEN, or set TASKQ_ENVIRONMENT to the real "
                "environment when loading the router settings so startup fails "
                "closed."
            ),
        )

    raw_max_body_bytes: object = max_body_bytes
    if raw_max_body_bytes is not None:
        if (
            isinstance(raw_max_body_bytes, bool)
            or not isinstance(raw_max_body_bytes, int)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime validation rejects untyped callers of the public factory.
            or raw_max_body_bytes < 1
        ):
            raise ValueError(
                f"max_body_bytes must be a positive integer, got {raw_max_body_bytes!r}"
            )
        effective_max_body_bytes = raw_max_body_bytes
    else:
        effective_max_body_bytes = resolved_settings.enqueue_max_body_bytes

    schemas = _build_actor_schemas(actors)
    acquire_timeout = resolved_settings.admin_acquire_timeout

    class _EnqueueRoute(route_class):
        """Route boundary for JSON media type, body bounds, and error envelopes."""

        def __init__(self, path: str, endpoint: Any, **kwargs: Any) -> None:
            super().__init__(path, endpoint, **kwargs)
            # Why: HeadForGetRoute adds HEAD to the same route object, and
            # FastAPI's OpenAPI generator reuses the route's single unique_id
            # for every method, emitting duplicate operationIds. The schema
            # route registers its HEAD handler as a separate schema-excluded
            # route below, so drop the auto-added HEAD from this GET route.
            if path == _SCHEMA_PATH and self.methods is not None and "GET" in self.methods:
                self.methods.discard("HEAD")

        def get_route_handler(self) -> Callable[..., Any]:
            original_handler = super().get_route_handler()

            async def handle_enqueue_request(request: Request) -> Response:
                if request.method == "POST":
                    header_error = _validate_post_headers(request, effective_max_body_bytes)
                    if header_error is not None:
                        return header_error
                    received_bytes = 0
                    raw_receive = request.receive

                    async def bounded_receive() -> Message:
                        nonlocal received_bytes
                        message = await raw_receive()
                        if message["type"] == "http.request":
                            received_bytes += len(message.get("body", b""))
                            if received_bytes > effective_max_body_bytes:
                                raise _http_error(
                                    413,
                                    "payload_too_large",
                                    "request body exceeds the configured limit",
                                    extra={"max_body_bytes": effective_max_body_bytes},
                                )
                        return message

                    bounded_request = Request(request.scope, receive=bounded_receive)
                else:
                    bounded_request = request

                try:
                    return await original_handler(bounded_request)
                except RequestValidationError as exc:
                    return _request_validation_response(exc)
                except StarletteHTTPException as exc:
                    return _http_exception_response(exc)

            return handle_enqueue_request

    router_kwargs: dict[str, Any] = {
        "tags": ["enqueue"],
        "route_class": _EnqueueRoute,
        "include_in_schema": include_in_schema,
        "default_response_class": _OrjsonJSONResponse,
    }
    if auth_dependency is not None:
        router_kwargs["dependencies"] = [Depends(auth_dependency)]
    router = APIRouter(**router_kwargs)

    @router.post(
        "/jobs",
        status_code=201,
        responses={
            200: {
                "model": EnqueueResponse,
                "description": "Deduplicated onto an existing job",
            },
            400: {"model": EnqueueErrorResponse},
            401: {"model": EnqueueErrorResponse},
            404: {"model": EnqueueErrorResponse},
            409: {"model": EnqueueErrorResponse},
            413: {"model": EnqueueErrorResponse},
            415: {"model": EnqueueErrorResponse},
            422: {"model": EnqueueErrorResponse},
            429: {"model": EnqueueErrorResponse},
            503: {"model": EnqueueErrorResponse},
        },
    )
    async def enqueue_job(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        body: EnqueueRequest,
        response: Response,
        idempotency_key_header: Annotated[
            str | None,
            Header(
                alias="Idempotency-Key",
                description="Optional header alias for the body idempotency_key.",
            ),
        ] = None,
    ) -> EnqueueResponse:
        """Enqueue one job; 201 for a new job, 200 for a deduplicated return."""
        actor_schema = schemas.get(body.actor)
        if actor_schema is None:
            raise _http_error(404, "unknown_actor", "unknown actor")

        idempotency_key = _resolve_idempotency_key(
            request,
            body.idempotency_key,
            header_key=idempotency_key_header,
        )

        if body.metadata is not None:
            reserved = sorted(key for key in _RESERVED_METADATA_KEYS if key in body.metadata)
            if reserved:
                raise _http_error(
                    422,
                    "invalid_enqueue_options",
                    f"reserved metadata keys are not allowed: {', '.join(reserved)}",
                )

        try:
            payload: BaseModel = actor_schema.ref.payload_type.model_validate(body.payload)
        except ValidationError as exc:
            raise _http_error(
                422,
                "validation_error",
                _sanitized_validation_errors(exc.errors(), prefix=("body", "payload")),
            ) from exc

        if body.queue is None:
            try:
                async with asyncio.timeout(acquire_timeout):
                    queue = await client.resolve_actor_queue(actor_schema.ref)
            except TimeoutError as exc:
                logger.warning(
                    "enqueue-request-timeout",
                    operation="resolve_actor_queue",
                    timeout_s=acquire_timeout,
                    actor=actor_schema.ref.name,
                )
                raise _http_error(
                    503,
                    "actor_queue_unavailable",
                    "actor queue could not be resolved",
                    headers={"Retry-After": _RETRY_AFTER_SECS},
                ) from exc
            except Exception as exc:
                mapped = _client_error_http(exc)
                if mapped is not None:
                    raise mapped from exc
                raise
        else:
            queue = body.queue

        trace_context = _extract_trace_context(request)
        start_to_close = (
            timedelta(seconds=body.start_to_close_seconds)
            if body.start_to_close_seconds is not None
            else None
        )
        heartbeat_timeout = (
            timedelta(seconds=body.heartbeat_timeout_seconds)
            if body.heartbeat_timeout_seconds is not None
            else None
        )

        identity_key = IdentityKey(body.identity_key) if body.identity_key is not None else None
        typed_idempotency_key = (
            IdempotencyKey(idempotency_key) if idempotency_key is not None else None
        )
        context_token = (
            otel_context.attach(trace_context.context) if trace_context is not None else None
        )
        try:
            handle = await client.enqueue(
                actor_schema.ref,
                payload,
                queue=queue,
                scheduled_at=body.scheduled_at,
                priority=body.priority,
                start_to_close=start_to_close,
                heartbeat_timeout=heartbeat_timeout,
                identity_key=identity_key,
                fairness_key=body.fairness_key,
                idempotency_key=typed_idempotency_key,
                idempotency_scope=body.idempotency_scope,
                trace_id=trace_context.trace_id if trace_context is not None else None,
                span_id=trace_context.span_id if trace_context is not None else None,
                metadata=body.metadata,
                tags=body.tags,
                acquire_timeout=acquire_timeout,
            )
        except TimeoutError as exc:
            logger.warning(
                "enqueue-request-timeout",
                operation="enqueue",
                timeout_s=acquire_timeout,
                actor=actor_schema.ref.name,
            )
            raise _http_error(
                503,
                "postgres_unavailable",
                "postgres_unavailable",
                headers={"Retry-After": _RETRY_AFTER_SECS},
            ) from exc
        except Exception as exc:
            mapped = _client_error_http(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        finally:
            if context_token is not None:
                otel_context.detach(context_token)

        response.status_code = 200 if handle.was_existing else 201
        return EnqueueResponse(
            job_id=handle.job_id,
            actor=handle.actor_name,
            queue=handle.queue,
            status=handle.row.status,
            priority=handle.row.priority,
            scheduled_at=handle.row.scheduled_at,
            deduplicated=handle.was_existing,
            deduplicated_onto_terminal=handle.deduplicated_onto_terminal,
        )

    @router.get(
        _SCHEMA_PATH,
        responses={
            200: {
                "model": ActorSchemaResponse,
                "description": "Draft 2020-12 JSON Schema for the actor payload",
            },
            401: {"model": EnqueueErrorResponse},
            404: {"model": EnqueueErrorResponse},
            422: {"model": EnqueueErrorResponse},
        },
    )
    async def actor_schema_endpoint(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        actor: str,
    ) -> Response:
        """Return the precomputed Draft 2020-12 payload schema for *actor*."""
        actor_schema = schemas.get(actor)
        if actor_schema is None:
            raise _http_error(404, "unknown_actor", "unknown actor")
        return Response(
            content=actor_schema.schema_bytes,
            status_code=200,
            media_type="application/json",
            headers={
                "Cache-Control": _SCHEMA_CACHE_CONTROL,
                "ETag": actor_schema.etag,
            },
        )

    router.add_api_route(
        _SCHEMA_PATH,
        actor_schema_endpoint,
        methods=["HEAD"],
        include_in_schema=False,
        response_class=Response,
    )

    return router

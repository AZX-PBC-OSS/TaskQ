"""Standalone fail-closed JSON router for run review, decisions, and lineage.

``taskq.web.runs.create_router`` exposes the workflow run review, resolved
step I/O, decision history, and actor lineage inspection services as a
standalone FastAPI JSON router an external application can mount without the
HTML Admin UI. It is backed directly by :class:`~taskq.workflows.RunReviewer`
and :class:`~taskq.inspection.JobInspector`; every run, step, decision, and
lineage response is redacted and walk-budgeted, and every response carries
``Cache-Control: no-store``.

The router fails closed: without ``auth_dependency`` outside a development
environment it refuses construction unless ``TASKQ_RUNS_REQUIRE_AUTH=false``
is set explicitly, and a mount without authentication always logs a warning.
Host-supplied authorization hooks are async callables evaluated under one
bounded request deadline with exact-``True`` semantics. Per-resource hooks
never bypass the auth dependency, and collection or lineage responses are
bounded, filtered, and non-leaking: denied rows are omitted from bodies and
cursor tokens, and stripped lineage nodes leave no UUID behind in any field.

``taskq.workflows`` is imported lazily inside request handlers so importing
``taskq`` or ``taskq.web.runs`` never pulls in the workflow engine.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final, Literal, assert_never, cast
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, params
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field
from pydantic import ValidationError as PydanticValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from taskq._io_redact import redact_text
from taskq._json import dumps_str, sanitize_surrogates
from taskq._json import loads as _json_loads
from taskq._json_response import orjson_response_class
from taskq._query import InvalidQueryError
from taskq._text import truncate_with_dropped_count
from taskq.backend._protocol import JobId, JobStatus
from taskq.constants import BIGINT_MAX, require_schema
from taskq.inspection import JobInspector
from taskq.obs import get_logger
from taskq.settings import TaskQSettings
from taskq.web._authorization import (
    AuthAllowed,
    AuthDenied,
    AuthFailed,
    AuthHttpError,
    AuthOutcome,
    AuthTimedOut,
    evaluate_authorization,
    is_async_callable,
)
from taskq.web._body import (
    bounded_body_request,
    single_idempotency_key_header,
    validate_idempotency_key,
    validate_json_post_headers,
)
from taskq.web._client_wiring import (
    client_pool_resolver,
    reject_client_resource_conflicts,
    resolve_client_schema,
)
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web._settings import resolve_router_settings

if TYPE_CHECKING:
    # Why: the runs router must stay importable without loading the workflow
    # engine at module scope; these names are for typing only and resolved
    # lazily at call time.
    from taskq.client import TaskQ
    from taskq.inspection import JobTreeView, LineageNode
    from taskq.workflows import (
        ForkLink,
        ForkRunResult,
        RunDiff,
        RunReview,
        RunReviewer,
        RunSummary,
        StepDiffView,
        StepIOView,
        StepTarget,
        WorkflowApp,
    )

__all__ = [
    "JobAuthorizer",
    "ListRunsAuthorizer",
    "RunAction",
    "RunAuthorizer",
    "create_router",
    "extract_fork_principal_identity",
    "fork_principal_identity",
]

logger = get_logger("taskq.web.runs")

_OrjsonJSONResponse: type[JSONResponse] = orjson_response_class()

type RunAction = Literal["read", "read_io", "diff", "fork"]
type RunAuthorizer = Callable[[Request, UUID, RunAction], Awaitable[bool]]
type ListRunsAuthorizer = Callable[[Request], Awaitable[bool]]
type JobAuthorizer = Callable[[Request, UUID, Literal["read"]], Awaitable[bool]]
type LineageResponseIncompleteReason = Literal[
    "missing_parent",
    "archived_parent",
    "depth_limit",
    "node_limit",
    "cycle",
    "unauthorized",
]

_AUTHORIZATION_TIMEOUT_SECS: Final[float] = 5.0
_AUTHORIZATION_CONCURRENCY: Final[int] = 8
_AUTHORIZED_WINDOW_FACTOR: Final[int] = 4
_AUTHORIZED_WINDOW_MIN_SCAN: Final[int] = 32
_AUTHORIZED_WINDOW_MAX_SCAN: Final[int] = 100
_MAX_RUNS_LIMIT: Final[int] = 100
_MAX_CHILDREN_LIMIT: Final[int] = 100
_MAX_STEPS_LIMIT: Final[int] = 200
_MAX_TRACE_LIMIT: Final[int] = 200
_MAX_DECISIONS_LIMIT: Final[int] = 100
_MAX_TREE_NODES: Final[int] = 200
_MAX_VALUE_TARGETS: Final[int] = 16
_MAX_FORK_ERROR_DETAIL_CHARS: Final[int] = 1024
#: Default fork POST body byte limit and the step-diff upstream hydration
#: budget (matching the admin diff page's bound).
_DEFAULT_FORK_MAX_BODY_BYTES: Final[int] = 1_048_576
_DIFF_UPSTREAM_TOTAL_BYTES: Final[int] = 2 * 1024 * 1024
_PG_UNAVAILABLE_DETAIL: Final[str] = "postgres_unavailable"
_RETRY_AFTER_HEADERS: Final[dict[str, str]] = {"Retry-After": "2"}
_CHILD_JOIN_SIGNAL_PREFIX: Final[str] = "__child__:"
_WITHHELD_CHILD_HOLD_SIGNAL: Final[str] = "__child__:[withheld]"
_WITHHELD_CASCADE_CANCEL_MESSAGE: Final[str] = "cancelled by ancestor workflow"
_CASCADE_CANCEL_ERROR_RE: Final[re.Pattern[str]] = re.compile(
    r"^cascaded from ([0-9a-fA-F-]{36})(?::[\s\S]*)?$"
)

#: asyncpg connection failures, server-side lock/statement timeouts, and socket
#: errors are the same unavailable-database condition the sibling web
#: surfaces answer with 503; a SQL error remains this code's bug (500).
_POSTGRES_OUTAGE_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.CannotConnectNowError,
    asyncpg.exceptions.TooManyConnectionsError,
    asyncpg.exceptions.QueryCanceledError,
    asyncpg.exceptions.LockNotAvailableError,
    asyncpg.exceptions.InterfaceError,
    ConnectionError,
    OSError,
    TimeoutError,
)


# ------------------------------------------------------------------
# Response schemas
# ------------------------------------------------------------------


class _ResponseModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class BoundedValueResponse(_ResponseModel):
    """A display value after the bounded walk and redaction chain."""

    value: Any = None
    truncated: bool
    note: str | None = None
    nodes_walked: int = 0
    chars_served: int = 0


class RunSummaryResponse(_ResponseModel):
    """One workflow-run collection row.

    ``family_links_incomplete`` is true when ``parent_flow_id`` or
    ``forked_from_run_id`` was withheld because ``authorize_run`` denied the
    linked run, so a missing link cannot be mistaken for a run that never had
    one.
    """

    run_id: UUID
    workflow: str | None = None
    actor: str
    queue: str
    root_status: JobStatus
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    parent_flow_id: UUID | None = None
    forked_from_run_id: UUID | None = None
    family_links_incomplete: bool = False


class HoldSummaryResponse(_ResponseModel):
    """One hold row's payload-free summary inside a run review."""

    hold_id: UUID
    node_key: str
    signal_name: str
    hold_epoch: int
    map_index: int | None = None
    status: str
    created_at: datetime
    expires_at: datetime | None = None
    resolved_at: datetime | None = None


class RunReviewResponse(_ResponseModel):
    """One run's summary facts, derived status, bounded family links, and holds.

    ``family_links_incomplete`` is true when a parent or child flow link, fork
    provenance, parent node/step provenance, a cascaded-cancel ancestor
    reference in ``error_message``, or a child-join hold target was withheld
    because ``authorize_run`` denied the linked run, or when child flow links
    exceeded their projection cap (in every authorization mode).
    ``child_flow_ids_truncated`` and ``holds_truncated`` name the capped
    projections directly. Derived status and counts always read the complete
    node and held-signal facts, even when holds are truncated.
    """

    run_id: UUID
    workflow: str | None = None
    actor: str
    queue: str
    root_status: JobStatus
    derived_status: str
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    error_class: str | None = None
    error_message: str | None = None
    parent_flow_id: UUID | None = None
    parent_node_id: UUID | None = None
    parent_step_key: str | None = None
    forked_from_run_id: UUID | None = None
    child_flow_ids: list[UUID] = Field(default_factory=list[UUID])
    child_flow_ids_truncated: bool = False
    family_links_incomplete: bool = False
    step_count: int
    steps_by_status: dict[str, int] = Field(default_factory=dict[str, int])
    holds: list[HoldSummaryResponse] = Field(default_factory=list[HoldSummaryResponse])
    holds_truncated: bool = False


class StepSummaryResponse(_ResponseModel):
    """One workflow step row's metadata-only summary."""

    job_id: UUID
    step_key: str
    status: JobStatus
    map_index: int | None = None
    parent_id: UUID | None = None
    attempt: int = 0
    max_attempts: int = 1
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error_class: str | None = None
    error_message: str | None = None
    blocking_reason: str | None = None
    wf_route: dict[str, object] | None = None
    wf_skip: dict[str, object] | None = None
    wf_exit: dict[str, object] | None = None
    wf_loop_outcome: dict[str, object] | None = None
    wf_cache_hit: dict[str, object] | None = None
    wf_collect_truncated: dict[str, object] | None = None
    wf_result_hash: dict[str, object] | None = None
    result_size_bytes: int | None = None
    has_result: bool = False
    cache_provenance_incomplete: bool = False


class UpstreamInputResponse(_ResponseModel):
    """One redacted upstream parent input in a step I/O view."""

    parent_id: UUID
    step_key: str
    status: JobStatus
    map_index: int | None = None
    result_size_bytes: int | None = None
    value: BoundedValueResponse | None = None
    omitted_reason: str | None = None


class StepIOViewResponse(StepSummaryResponse):
    """The always-redacted, walk-budgeted presentation step I/O view."""

    input: BoundedValueResponse | None = None
    result: BoundedValueResponse | None = None
    capture: BoundedValueResponse | None = None
    capture_attempt: int | None = None
    capture_status: str | None = None
    capture_suppressed: bool = False
    capture_pruned: bool = False
    upstream: list[UpstreamInputResponse] = Field(default_factory=list[UpstreamInputResponse])


class DecisionRecordResponse(_ResponseModel):
    """One durable decision record from the ``job_events`` ledger.

    ``family_links_incomplete`` reports that a denied fork source was withheld
    from an engine ``run.forked`` decision's data.
    """

    job_id: UUID
    event_id: int
    occurred_at: datetime
    origin: str
    name: str
    outcome: str
    reason: str | None = None
    alternatives: list[str] = Field(default_factory=list[str])
    correlation_key: str | None = None
    data: Any = None
    step_key: str | None = None
    map_index: int | None = None
    attempt: int | None = None
    claim_epoch: int | None = None
    iteration: int | None = None
    cache_provenance_incomplete: bool = False
    family_links_incomplete: bool = False


class DecisionPageResponse(_ResponseModel):
    """One keyset page of decision records plus its retention signal."""

    items: list[DecisionRecordResponse] = Field(default_factory=list[DecisionRecordResponse])
    next_cursor: str | None = None
    decisions_possibly_pruned: bool = False


class TraceEventResponse(_ResponseModel):
    """One chronological entry in a run's execution trace."""

    occurred_at: datetime
    kind: str
    job_id: UUID
    step_key: str | None = None
    map_index: int | None = None
    status: JobStatus | None = None
    decision: DecisionRecordResponse | None = None


class RunPageResponse(_ResponseModel):
    """One page of workflow run summaries."""

    items: list[RunSummaryResponse] = Field(default_factory=list[RunSummaryResponse])
    next_cursor: str | None = None
    truncated: bool = False


class StepSummaryPageResponse(_ResponseModel):
    """One page of workflow step summaries."""

    items: list[StepSummaryResponse] = Field(default_factory=list[StepSummaryResponse])
    next_cursor: str | None = None


class TraceEventPageResponse(_ResponseModel):
    """One page of chronological trace events plus decision retention state."""

    items: list[TraceEventResponse] = Field(default_factory=list[TraceEventResponse])
    next_cursor: str | None = None
    decisions_possibly_pruned: bool = False


class LineageNodeResponse(_ResponseModel):
    """One job row in a lineage tree or direct-children page.

    ``is_workflow_node`` identifies internal workflow step rows returned by
    direct-children reads; actor tree responses exclude internal workflow rows.
    """

    job_id: UUID
    parent_id: UUID | None = None
    root_job_id: UUID | None = None
    actor: str
    queue: str
    status: JobStatus
    step_key: str | None = None
    attempt: int = 0
    max_attempts: int = 1
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    is_workflow_node: bool = False


class JobTreeResponse(_ResponseModel):
    """The reconstructed actor lineage tree around one requested job."""

    requested_job_id: UUID
    root_job_id: UUID
    nodes: list[LineageNodeResponse] = Field(default_factory=list[LineageNodeResponse])
    lineage_complete: bool
    truncated: bool
    incomplete_reason: LineageResponseIncompleteReason | None = None


class LineageChildrenPageResponse(_ResponseModel):
    """One page of direct hot-table children.

    ``truncated`` also reports that a denied root reference was recomputed to
    the authorized direct parent.
    """

    items: list[LineageNodeResponse] = Field(default_factory=list[LineageNodeResponse])
    next_cursor: str | None = None
    truncated: bool = False


class ForkLinkResponse(_ResponseModel):
    """One child fork in a source run's fork lineage page."""

    run_id: UUID
    forked_from_run_id: UUID
    workflow: str | None = None
    status: JobStatus
    created_at: datetime
    finished_at: datetime | None = None
    overridden_steps: list[str] = Field(default_factory=list[str])
    from_steps: list[str] = Field(default_factory=list[str])
    input_replaced: bool = False
    reason: str | None = None


class ForkLinkPageResponse(_ResponseModel):
    """One keyset page of child forks of a source run."""

    items: list[ForkLinkResponse] = Field(default_factory=list[ForkLinkResponse])
    next_cursor: str | None = None
    truncated: bool = False


class ForkRunRequest(BaseModel):
    """One HTTP fork request body; principal identity comes from auth only."""

    model_config = ConfigDict(extra="forbid")

    overrides: dict[str, object] | None = None
    from_steps: list[str] = Field(default_factory=list[str])
    input: object | None = None
    bypass_cache: bool = True
    priority: int | None = Field(default=None, strict=True)
    max_active_runs: int | None = Field(default=None, strict=True)
    reason: str | None = None


class ForkRunResponse(_ResponseModel):
    """The forked run created or idempotently adopted by an HTTP fork call."""

    run_id: UUID
    source_run_id: UUID
    status: str
    created: bool
    dedup_reason: str | None = None
    seeded_steps: list[str] = Field(default_factory=list[str])
    overridden_steps: list[str] = Field(default_factory=list[str])
    pending_steps: list[str] = Field(default_factory=list[str])


class RunsErrorResponse(_ResponseModel):
    """The runs router's string-detail error envelope."""

    detail: str


class RunsValidationErrorResponse(_ResponseModel):
    """The 422 validation envelope: one string or the sanitized error list."""

    detail: str | list[dict[str, Any]]


class ProblemDetailsResponse(_ResponseModel):
    """The RFC 9457 problem document served on retryable fork refusals."""

    type: str = "about:blank"
    title: str
    status: int
    detail: str


class StepDiffResponse(_ResponseModel):
    """One step-key entry in a two-axis run diff."""

    step_key: str
    map_index: int | None = None
    structural_status: str
    value_status: str
    a_job_id: UUID | None = None
    b_job_id: UUID | None = None
    a_status: JobStatus | None = None
    b_status: JobStatus | None = None


class RunDiffResponse(_ResponseModel):
    """The two-axis step diff between two workflow runs.

    ``total_steps`` is the exact number of compared steps across both runs
    and ``truncated`` is true when ``steps`` holds only the first
    ``max_steps`` of them (the service cap).
    """

    run_a: UUID
    run_b: UUID
    steps: list[StepDiffResponse] = Field(default_factory=list[StepDiffResponse])
    total_steps: int = 0
    truncated: bool = False


class StepTargetResponse(_ResponseModel):
    """One parsed step target address."""

    step_key: str
    map_index: int | None = None
    iteration: int | None = None


class StepDiffOpResponse(_ResponseModel):
    """One structural path operation in a bounded deep step diff."""

    path: str
    kind: str
    a_value: Any = None
    b_value: Any = None


class StepDiffViewResponse(_ResponseModel):
    """Both redacted step views and their bounded path diff."""

    run_a: UUID
    run_b: UUID
    target: StepTargetResponse
    a: StepIOViewResponse | None = None
    b: StepIOViewResponse | None = None
    ops: list[StepDiffOpResponse] = Field(default_factory=list[StepDiffOpResponse])
    truncated: bool = False


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------


def _postgres_unavailable() -> HTTPException:
    return HTTPException(
        status_code=503,
        detail=_PG_UNAVAILABLE_DETAIL,
        headers=_RETRY_AFTER_HEADERS,
    )


def _bad_request(exc: Exception) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


def _cache_control_headers(headers: Mapping[str, str] | None = None) -> dict[str, str]:
    merged = {
        name: value for name, value in (headers or {}).items() if name.lower() != "cache-control"
    }
    merged["Cache-Control"] = "no-store"
    return merged


def _error_response(
    status_code: int,
    detail: object,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    return _OrjsonJSONResponse(
        status_code=status_code,
        content={"detail": detail},
        headers=_cache_control_headers(headers),
    )


def _problem_response(
    status_code: int,
    *,
    title: str,
    detail: str,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    return _OrjsonJSONResponse(
        status_code=status_code,
        content={
            "type": "about:blank",
            "title": title,
            "status": status_code,
            "detail": detail,
        },
        media_type="application/problem+json",
        headers=_cache_control_headers(headers),
    )


def _problem_details_content() -> dict[str, dict[str, dict[str, Any]]]:
    """The OpenAPI content block for one status served as an RFC 9457
    problem document (409, 429, 504 on the fork route). Fresh per caller so
    no two routers ever share a mutable schema block."""
    return {"application/problem+json": {"schema": ProblemDetailsResponse.model_json_schema()}}


def _flatten_body_error_detail(exc: HTTPException) -> HTTPException:
    """Re-emit one shared body-boundary refusal with a string detail.

    ``_body.py`` raises dict details (``{"error": code, "detail": message}``)
    so each surface can re-emit in its own established envelope; the runs
    router's envelope is a plain string ``detail``. Anything else — a host
    dependency's ``HTTPException``, with any detail shape — passes through
    unchanged, as the route-contract documentation promises.
    """
    detail: object = exc.detail
    if isinstance(detail, dict):
        # The shared helper's dict shape: {"error": code, "detail": message}.
        flat = cast("dict[str, object]", detail)
        message = flat.get("detail")
        if isinstance(message, str):
            return HTTPException(status_code=exc.status_code, detail=message, headers=exc.headers)
    return exc


def _safe_fork_error_detail(exc: Exception) -> str:
    detail = redact_text(str(exc))
    if len(detail) <= _MAX_FORK_ERROR_DETAIL_CHARS:
        return detail
    return truncate_with_dropped_count(detail, _MAX_FORK_ERROR_DETAIL_CHARS)


def _validate_idempotency_key(raw: str | None) -> str:
    return validate_idempotency_key(raw, what="Idempotency-Key header")


def extract_fork_principal_identity(principal: Any) -> str | None:
    """The uncapped, surrogate-sanitized subject a principal carries, if any.

    Mirrors :func:`taskq.audit.principal_subject`'s accepted shapes: an
    object with a ``str`` ``.subject`` attribute uses it (a blank typed
    subject never falls through to ``str(principal)``), a bare ``str`` is
    itself, and any other non-``None`` object uses its ``str()`` — each only
    when non-blank after stripping. ``None`` when the principal carries no
    usable identity, which the fork route answers with a fail-closed 403
    rather than silently collapsing every authenticated caller into the
    anonymous run-key namespace.
    """
    if principal is None:
        return None
    subject = getattr(principal, "subject", None)
    if isinstance(subject, str):
        raw: str = subject
    elif isinstance(principal, str):
        raw = principal
    else:
        raw = str(principal)
    if not raw.strip():
        return None
    return cast("str", sanitize_surrogates(raw))


def fork_principal_identity(principal: Any) -> str:
    """Return the uncapped subject used only inside a fork run-key hash.

    Audit subjects are masked and capped for storage. Using that lossy form
    here would let distinct long or credential-shaped subjects share a fork
    run key (and therefore each other's forks), so the hash scopes on the
    uncapped subject. Shared with the Admin fork action, whose form-driven
    retries need the same principal isolation. The standalone runs route
    uses the anonymous subject only for explicitly unauthenticated mounts;
    Admin also retains it for its documented out-of-band auth shape.
    """
    from taskq.audit import ANONYMOUS_SUBJECT

    return extract_fork_principal_identity(principal) or ANONYMOUS_SUBJECT


def _fork_http_run_key(source_run_id: UUID, principal_subject: str, idempotency_key: str) -> str:
    canonical = dumps_str(
        {
            "idempotency_key": idempotency_key,
            "principal_subject": principal_subject,
            "source_run_id": str(source_run_id),
        },
        sort_keys=True,
    )
    return "http-fork:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_value_targets(raw_targets: Sequence[str]) -> tuple[StepTarget, ...]:
    from taskq.workflows import StepTarget

    if len(raw_targets) > _MAX_VALUE_TARGETS:
        raise HTTPException(
            status_code=400,
            detail=f"value_target accepts at most {_MAX_VALUE_TARGETS} targets",
        )
    try:
        return tuple(StepTarget.parse(raw) for raw in raw_targets)
    except (TypeError, ValueError) as exc:
        raise _bad_request(exc) from exc


def _fork_link_response(link: ForkLink) -> ForkLinkResponse:
    # The library boundary (review.py::_fork_link_from_record) already
    # redacts the reason, so the projection here is a plain validation.
    return ForkLinkResponse.model_validate(link)


def _fork_run_response(result: ForkRunResult) -> ForkRunResponse:
    return ForkRunResponse(
        run_id=result.claim.flow_id,
        source_run_id=result.source_run_id,
        status=result.claim.status,
        created=result.claim.created,
        dedup_reason=result.claim.dedup_reason,
        seeded_steps=list(result.seeded_steps),
        overridden_steps=list(result.overridden_steps),
        pending_steps=list(result.pending_steps),
    )


def _run_diff_response(diff: RunDiff) -> RunDiffResponse:
    return RunDiffResponse(
        run_a=diff.run_a,
        run_b=diff.run_b,
        steps=[
            StepDiffResponse(
                step_key=step.step_key,
                map_index=step.map_index,
                structural_status=step.structural_status,
                value_status=step.value_status,
                a_job_id=step.a_job_id,
                b_job_id=step.b_job_id,
                a_status=step.a_status,
                b_status=step.b_status,
            )
            for step in diff.steps
        ],
        total_steps=diff.total_steps if diff.total_steps is not None else len(diff.steps),
        truncated=diff.truncated,
    )


def _step_io_view_response(view: StepIOView) -> StepIOViewResponse:
    return _redact_step_error(StepIOViewResponse.model_validate(view))


def _step_diff_view_response(
    view: StepDiffView,
    *,
    a: StepIOViewResponse | None,
    b: StepIOViewResponse | None,
) -> StepDiffViewResponse:
    target = view.target
    return StepDiffViewResponse(
        run_a=view.run_a,
        run_b=view.run_b,
        target=StepTargetResponse(
            step_key=target.step_key,
            map_index=target.map_index,
            iteration=target.iteration,
        ),
        a=a,
        b=b,
        ops=[
            StepDiffOpResponse(
                path=op.path,
                kind=op.kind,
                a_value=op.a_value,
                b_value=op.b_value,
            )
            for op in view.ops
        ],
        truncated=view.truncated,
    )


def _validate_mutation_dependencies(
    dependencies: Sequence[params.Depends | params.Security] | None,
) -> tuple[params.Depends | params.Security, ...]:
    if dependencies is None:
        return ()
    if not isinstance(dependencies, Sequence) or isinstance(dependencies, str | bytes):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the runtime guard is the boundary; an untyped caller can still pass a bare string or non-sequence despite the annotation.
        raise TypeError(
            "mutation_dependencies must be a sequence of fastapi.Depends(...) or "
            f"fastapi.Security(...) entries, got {type(dependencies).__name__}"
        )
    entries = tuple(dependencies)
    for entry in entries:
        if not isinstance(entry, params.Depends | params.Security):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: earlier entries may come from an untyped host caller; reject anything FastAPI cannot attach.
            raise TypeError(
                "every mutation_dependencies entry must be fastapi.Depends(...) or "
                f"fastapi.Security(...), got {type(entry).__name__}"
            )
    return entries


def _capture_principal_dependency(
    auth_dependency: Callable[..., Any] | None,
) -> Callable[..., Any]:
    if auth_dependency is None:

        async def _capture_anonymous(request: Request) -> None:
            request.state.principal = None

        return _capture_anonymous

    async def _capture_authenticated(
        request: Request,
        principal: Any = Depends(auth_dependency),
    ) -> None:
        request.state.principal = principal

    return _capture_authenticated


def _authorized_window_size(limit: int) -> int:
    return min(
        max(limit * _AUTHORIZED_WINDOW_FACTOR, _AUTHORIZED_WINDOW_MIN_SCAN),
        _AUTHORIZED_WINDOW_MAX_SCAN,
    )


def _select_authorized_page[T](
    items: Sequence[T],
    allowed: Sequence[bool],
    *,
    limit: int,
    db_has_more: bool,
) -> tuple[list[T], bool, bool]:
    """Select the authorized page slice and whether its cursor must anchor.

    Returns ``(included, needs_cursor_anchor, truncated)``. The cursor anchor
    is required only when an included item exists and either more authorized
    items were withheld by the page limit or the DB window had further rows.
    An entirely denied window with more DB rows answers empty and truncated
    with no cursor, never a cursor pointing into the denied window.
    """
    authorized = [item for item, ok in zip(items, allowed, strict=True) if ok]
    included = authorized[:limit]
    if not included:
        return [], False, db_has_more
    needs_cursor = len(authorized) > limit or db_has_more
    return included, needs_cursor, False


def _record_authorization_failure(operation: str, resource_id: UUID | None, exc: Exception) -> None:
    logger.error(
        "runs-authorization-failed",
        operation=operation,
        resource_id=None if resource_id is None else str(resource_id),
        error_type=type(exc).__name__,
        exc_info=exc,
    )


def _record_authorization_timeout(
    operation: str, resource_id: UUID | None, timeout_seconds: float
) -> None:
    logger.warning(
        "runs-authorization-timeout",
        operation=operation,
        resource_id=None if resource_id is None else str(resource_id),
        timeout_seconds=timeout_seconds,
    )


def _request_auth_deadline() -> float:
    """Return one monotonic request-scoped deadline for authorization hooks."""
    return asyncio.get_running_loop().time() + _AUTHORIZATION_TIMEOUT_SECS


async def _require_authorization(
    check: Callable[[], Awaitable[bool]],
    *,
    operation: str,
    resource_id: UUID | None,
    deadline: float,
) -> None:
    """Enforce a direct-resource authorization hook under *deadline*, failing closed."""
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        _record_authorization_timeout(operation, resource_id, _AUTHORIZATION_TIMEOUT_SECS)
        raise HTTPException(
            status_code=503,
            detail="authorization unavailable",
            headers=_RETRY_AFTER_HEADERS,
        )
    outcome = await evaluate_authorization(check, timeout_secs=remaining)
    match outcome:
        case AuthAllowed():
            return
        case AuthDenied():
            raise HTTPException(status_code=403, detail="not authorized")
        case AuthHttpError(exc=exc):
            raise exc
        case AuthTimedOut(timeout_seconds=timeout_seconds):
            _record_authorization_timeout(operation, resource_id, timeout_seconds)
            raise HTTPException(
                status_code=503,
                detail="authorization unavailable",
                headers=_RETRY_AFTER_HEADERS,
            )
        case AuthFailed(exc=exc):
            _record_authorization_failure(operation, resource_id, exc)
            raise HTTPException(status_code=500, detail="authorization failed") from exc
        case _:
            assert_never(outcome)


async def _evaluate_checks(
    checks: Sequence[tuple[UUID, Callable[[], Awaitable[bool]]]],
    *,
    deadline: float,
) -> list[AuthOutcome]:
    if not checks:
        return []
    loop = asyncio.get_running_loop()
    semaphore = asyncio.Semaphore(_AUTHORIZATION_CONCURRENCY)

    async def _evaluate_one(check: Callable[[], Awaitable[bool]]) -> AuthOutcome:
        async with semaphore:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return AuthTimedOut(timeout_seconds=_AUTHORIZATION_TIMEOUT_SECS)
            return await evaluate_authorization(check, timeout_secs=remaining)

    async with asyncio.TaskGroup() as task_group:
        tasks = [task_group.create_task(_evaluate_one(check)) for _, check in checks]
    return [task.result() for task in tasks]


async def _authorized_flags(
    checks: Sequence[tuple[UUID, Callable[[], Awaitable[bool]]]],
    *,
    operation: str,
    deadline: float,
) -> list[bool]:
    """Evaluate per-item authorization hooks under *deadline*.

    Checks share the caller's request deadline and run at most eight at a time.
    A 403 or 404 ``HTTPException`` and any non-``True`` return mark that item
    denied; a timeout aborts the whole request with 503, an unexpected failure
    with 500, and any other host ``HTTPException`` propagates unchanged.
    """
    outcomes = await _evaluate_checks(checks, deadline=deadline)
    flags: list[bool] = []
    for (resource_id, _), outcome in zip(checks, outcomes, strict=True):
        match outcome:
            case AuthAllowed():
                flags.append(True)
            case AuthDenied():
                flags.append(False)
            case AuthHttpError(exc=exc):
                if exc.status_code in (403, 404):
                    flags.append(False)
                else:
                    raise exc
            case AuthTimedOut(timeout_seconds=timeout_seconds):
                _record_authorization_timeout(operation, resource_id, timeout_seconds)
                raise HTTPException(
                    status_code=503,
                    detail="authorization unavailable",
                    headers=_RETRY_AFTER_HEADERS,
                )
            case AuthFailed(exc=exc):
                _record_authorization_failure(operation, resource_id, exc)
                raise HTTPException(status_code=500, detail="authorization failed") from exc
            case _:
                assert_never(outcome)
    return flags


async def _require_all_authorizations(
    checks: Sequence[tuple[UUID, Callable[[], Awaitable[bool]]]],
    *,
    operation: str,
    deadline: float,
) -> None:
    """Enforce direct-resource authorization across multiple checks under *deadline*.

    Any host ``HTTPException`` (including 404 to hide existence) propagates
    unchanged, matching :func:`_require_authorization`. Timeouts abort with
    503, unexpected hook failures with 500, and any ``AuthDenied`` result
    aborts with 403 once higher-priority outcomes have been checked.
    """
    outcomes = await _evaluate_checks(checks, deadline=deadline)
    denied = False
    for (resource_id, _), outcome in zip(checks, outcomes, strict=True):
        match outcome:
            case AuthAllowed():
                continue
            case AuthDenied():
                denied = True
            case AuthHttpError(exc=exc):
                raise exc
            case AuthTimedOut(timeout_seconds=timeout_seconds):
                _record_authorization_timeout(operation, resource_id, timeout_seconds)
                raise HTTPException(
                    status_code=503,
                    detail="authorization unavailable",
                    headers=_RETRY_AFTER_HEADERS,
                )
            case AuthFailed(exc=exc):
                _record_authorization_failure(operation, resource_id, exc)
                raise HTTPException(status_code=500, detail="authorization failed") from exc
            case _:
                assert_never(outcome)
    if denied:
        raise HTTPException(status_code=403, detail="not authorized")


def _cache_source_run_id(value: object, field: str) -> UUID | None:
    if not isinstance(value, Mapping):
        return None
    raw = cast("object", value.get(field))
    if not isinstance(raw, str):
        return None
    try:
        return UUID(raw)
    except ValueError:
        return None


def _decision_source_run_id(response: DecisionRecordResponse) -> UUID | None:
    if response.origin != "engine" or response.name not in {"cache.hit", "run.forked"}:
        return None
    return _cache_source_run_id(response.data, "source_run_id")


def _cascade_cancel_source_run_id(error_message: str | None) -> UUID | None:
    if not error_message:
        return None
    match = _CASCADE_CANCEL_ERROR_RE.match(error_message)
    if match is None:
        return None
    try:
        return UUID(match.group(1))
    except ValueError:
        return None


def _child_hold_run_id(signal_name: str) -> UUID | None:
    if not signal_name.startswith(_CHILD_JOIN_SIGNAL_PREFIX):
        return None
    try:
        return UUID(signal_name.removeprefix(_CHILD_JOIN_SIGNAL_PREFIX))
    except ValueError:
        return None


def _redact_step_error[T: StepSummaryResponse](response: T) -> T:
    if response.error_message is None:
        return response
    redacted = redact_text(response.error_message)
    if redacted == response.error_message:
        return response
    return response.model_copy(update={"error_message": redacted})


def _parse_target(step_key: str, map_index: int | None) -> StepTarget:
    from taskq.workflows import StepTarget

    try:
        raw: str | tuple[str, int] = (step_key, map_index) if map_index is not None else step_key
        return StepTarget.parse(raw)
    except (TypeError, ValueError) as exc:
        raise _bad_request(exc) from exc


def _decision_target(step_key: str | None, map_index: int | None) -> StepTarget | None:
    if step_key is None:
        if map_index is not None:
            raise HTTPException(status_code=400, detail="map_index requires step_key")
        return None
    return _parse_target(step_key, map_index)


def _prune_tree_response(
    tree: JobTreeView,
    *,
    requested_job_id: UUID,
    allowed_by_job_id: Mapping[UUID, bool],
) -> JobTreeResponse:
    """Map a lineage tree to its response model, stripping unauthorized nodes.

    Only visible nodes in the authorized connected component around
    *requested_job_id* remain. Connectivity uses the physical lineage edges
    carried by the tree, traversing hidden internal workflow connectors (which
    are never emitted). A denied visible node blocks traversal through it.
    Every ``parent_id`` and ``root_job_id`` that pointed outside the kept
    visible set is cleared or recomputed to the highest kept visible ancestor,
    so no stripped or internal connector UUID survives in any response field.
    """
    requested_id = JobId(requested_job_id)
    nodes = list(tree.nodes)
    visible_nodes: dict[JobId, LineageNode] = {node.job_id: node for node in nodes}
    stripped_ids = {
        node_id for node_id in visible_nodes if not allowed_by_job_id.get(node_id, False)
    }
    connector_parents: dict[JobId, JobId | None] = dict(tree.connector_links)
    known_ids = set(visible_nodes) | set(connector_parents)
    physical_parent: dict[JobId, JobId | None] = {}
    for node_id, node in visible_nodes.items():
        physical_parent[node_id] = node.parent_id if node.parent_id in known_ids else None
    for connector_id, connector_parent_id in connector_parents.items():
        physical_parent[connector_id] = (
            connector_parent_id if connector_parent_id in known_ids else None
        )

    adjacency: dict[JobId, set[JobId]] = {node_id: set() for node_id in known_ids}
    for child_id, parent_id in physical_parent.items():
        if parent_id is not None:
            adjacency[child_id].add(parent_id)
            adjacency[parent_id].add(child_id)

    kept_ids: set[JobId] = set()
    visited: set[JobId] = set()
    stack: list[JobId] = [requested_id]
    while stack:
        current = stack.pop()
        if current in visited:
            continue
        visited.add(current)
        if current in visible_nodes:
            if not allowed_by_job_id.get(current, False):
                continue
            kept_ids.add(current)
        stack.extend(
            neighbor
            for neighbor in adjacency.get(current, ())
            if neighbor not in visited
            and (neighbor in connector_parents or allowed_by_job_id.get(neighbor, False))
        )

    parent_ids: dict[JobId, JobId | None] = {
        job_id: (
            visible_nodes[job_id].parent_id if visible_nodes[job_id].parent_id in kept_ids else None
        )
        for job_id in kept_ids
    }

    def _highest_kept_ancestor(job_id: JobId) -> JobId:
        current = job_id
        seen = {current}
        parent = physical_parent.get(current)
        while parent is not None and parent not in seen:
            seen.add(parent)
            if parent in visible_nodes:
                if parent not in kept_ids:
                    return current
                current = parent
            parent = physical_parent.get(parent)
        return current

    pruned_nodes: list[LineageNodeResponse] = []
    for node in nodes:
        if node.job_id not in kept_ids:
            continue
        new_parent = parent_ids[node.job_id]
        original_root = node.root_job_id
        if original_root is None:
            new_root: JobId | None = None
        elif original_root in kept_ids:
            new_root = original_root
        else:
            new_root = _highest_kept_ancestor(node.job_id)
        pruned_nodes.append(
            LineageNodeResponse.model_validate(node).model_copy(
                update={"parent_id": new_parent, "root_job_id": new_root}
            )
        )

    root_job_id = (
        tree.root_job_id if tree.root_job_id in kept_ids else _highest_kept_ancestor(requested_id)
    )
    stripped_any = bool(stripped_ids)
    return JobTreeResponse(
        requested_job_id=tree.requested_job_id,
        root_job_id=root_job_id,
        nodes=pruned_nodes,
        lineage_complete=False if stripped_any else tree.lineage_complete,
        truncated=True if stripped_any else tree.truncated,
        incomplete_reason="unauthorized" if stripped_any else tree.incomplete_reason,
    )


# ------------------------------------------------------------------
# Public factory
# ------------------------------------------------------------------


def create_router(
    pg_pool: asyncpg.Pool | None = None,
    *,
    schema: str | None = None,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
    client: TaskQ | None = None,
    workflow_app: WorkflowApp | None = None,
    auth_dependency: Callable[..., Any] | None = None,
    authorize_run: RunAuthorizer | None = None,
    authorize_list_runs: ListRunsAuthorizer | None = None,
    authorize_job: JobAuthorizer | None = None,
    allow_forks: bool = False,
    max_fork_body_bytes: int | None = None,
    mutation_dependencies: Sequence[params.Depends | params.Security] | None = None,
    resolve_pg_pool: Callable[..., asyncpg.Pool | Awaitable[asyncpg.Pool | None] | None]
    | None = None,
    include_in_schema: bool = True,
    route_class: type[APIRoute] = APIRoute,
) -> APIRouter:
    """Return a standalone fail-closed JSON ``APIRouter`` for run review.

    Mount without a prefix to serve ``/runs``, ``/runs/{run_id}``,
    ``/runs/{run_id}/input``, ``/runs/{run_id}/steps``,
    ``/runs/{run_id}/trace``, ``/runs/{run_id}/steps/{step_key}/io``,
    ``/runs/{run_id}/decisions``, ``/runs/{run_id}/forks``,
    ``/runs/{run_a}/diff/{run_b}``,
    ``/runs/{run_a}/diff/{run_b}/steps/{step_key}``, ``/jobs/{job_id}/tree``,
    ``/jobs/{job_id}/children``, and ``/jobs/{job_id}/decisions``.

    ``GET /runs`` also accepts ``forked_from_run_id``. ``POST
    /runs/{run_id}/forks`` is enabled only when ``allow_forks=True`` and
    ``workflow_app`` is supplied; otherwise it refuses cleanly with HTTP 403.
    The fork route requires an ``Idempotency-Key`` header of 1 to 128 visible
    ASCII characters, derives a principal-scoped persisted run key by hashing
    the source run id, auth principal subject, and header value, and returns
    ``201 Created`` with ``Location`` on first creation, ``200 OK`` on an
    identical retry, and ``409 Conflict`` formatted as RFC 9457 Problem Details
    (``application/problem+json``) when the key is reused with a different
    canonical request hash. A fork write transaction that exceeds its
    deadline answers ``504 Gateway Timeout`` with ``Retry-After: 2``. The
    principal comes only from ``auth_dependency``.

    Parameters
    ----------
    pg_pool:
        asyncpg connection pool the inspection services read through. May be
        omitted when *resolve_pg_pool* or *client* supplies the live pool.
    schema:
        PostgreSQL schema name. Defaults to *settings*' ``schema_name`` or to
        *client*'s own schema when one is given.
    settings:
        A loaded :class:`~taskq.settings.TaskQSettings`, a mapping of setting
        names to raw values, or ``None`` for the environment cascade. The
        resolved instance drives the fail-closed auth gate, schema default,
        and the bounded pool checkout timeout.
    client:
        A :class:`taskq.client.TaskQ` the router should serve from. The client
        supplies the live pool and schema. Combining it with *pg_pool* or
        *resolve_pg_pool* raises ``ValueError``, and a closed client answers
        ``503 postgres_unavailable`` with ``Retry-After: 2``. The router never
        closes the client.
    workflow_app:
        Optional :class:`~taskq.workflows.WorkflowApp` whose declared
        ``redact=`` hooks apply to the run input and step I/O views and whose
        compiled workflows back fork creation. Imported lazily by the request
        handlers.
    auth_dependency:
        Optional FastAPI dependency applied to every route. Its return value
        is captured as the request principal for fork idempotency scoping and
        audit attribution; it is never accepted from request JSON. Outside a
        dev environment omitting it raises ``RuntimeError`` unless the resolved
        ``runs_require_auth`` is false; serving without auth always logs a
        warning.
    authorize_run:
        Optional async per-run hook ``(request, run_id, action) -> bool`` with
        ``action`` in ``"read"``, ``"read_io"``, ``"diff"``, or ``"fork"``.
        Only an exact ``True`` allows access. On direct run routes it runs
        before any PostgreSQL query; ``GET /runs/{run_a}/diff/{run_b}``
        authorizes ``"diff"`` on both runs before reading diff data, and its
        step-diff route ``GET /runs/{run_a}/diff/{run_b}/steps/{step_key}``
        authorizes both ``"diff"`` and ``"read_io"`` on both runs (it serves
        the same redacted input/result/capture/upstream views as the step
        I/O route), answering 403 when either is denied — so a legacy
        default-allow hook that denied ``read_io`` keeps denying step diffs
        instead of silently exposing them; ``POST /runs/{run_id}/forks``
        authorizes ``"fork"`` on the source run before any write. On ``GET
        /runs`` it filters the bounded window alongside *authorize_list_runs*
        and fails closed with HTTP 403 when *authorize_list_runs* is omitted.
        Related parent and fork links, child fork pages, and the bounded
        100-child-link projection are checked with action ``"read"``; denied
        or over-cap links are withheld and ``family_links_incomplete`` is set.
        Run detail also bounds hold summaries at 100 rows and reports
        ``holds_truncated`` without changing the derived status.
    authorize_list_runs:
        Optional async collection hook ``(request) -> bool`` invoked before
        querying ``GET /runs``.
    authorize_job:
        Optional async per-job hook ``(request, job_id, action) -> bool``
        invoked with ``action="read"`` before querying job lineage/decisions.
        On ``GET /jobs/{job_id}/tree`` it also authorizes every other node in
        the returned tree and strips denied or disconnected nodes; on
        ``GET /jobs/{job_id}/children`` it filters the bounded child window
        and recomputes denied root references to the authorized direct parent;
        on ``GET /jobs/{job_id}/decisions`` it also authorizes ``cache.hit``
        ``source_run_id`` references when *authorize_run* is not configured.
    allow_forks:
        Opt-in gate for ``POST /runs/{run_id}/forks``. Defaults to ``False``;
        the fork mutation is refused with HTTP 403 unless both this flag is
        true and *workflow_app* is supplied.
    max_fork_body_bytes:
        Optional per-router fork POST body byte limit (default 1 MiB). The
        body is read only after authentication, the fork gate, and run
        authorization have all passed, and is refused with HTTP 415 for a
        non-JSON ``Content-Type``, 400 for a malformed ``Content-Length``,
        and 413 for a declared or received body over the limit.
    mutation_dependencies:
        Optional sequence of ``fastapi.Depends(...)`` or
        ``fastapi.Security(...)`` entries attached only to the fork mutation
        route, running after the router's authentication dependency.
    resolve_pg_pool:
        Optional per-request live pool resolver, used instead of *pg_pool*.
    include_in_schema:
        Whether the routes appear in the host application's OpenAPI schema
        (default ``True``).
    route_class:
        The ``APIRoute`` subclass every route is built with. The router wraps
        it to translate database outages, authorization failures, and
        validation errors into a consistent JSON error envelope carrying
        ``Cache-Control: no-store``.
    """
    settings_to_resolve = settings
    if isinstance(settings, Mapping) and (schema is not None or client is not None):
        mapping_settings = dict(settings)
        mapping_settings["schema_name"] = None
        settings_to_resolve = mapping_settings
    resolved_settings = resolve_router_settings(settings_to_resolve)
    fork_mutation_dependencies = _validate_mutation_dependencies(mutation_dependencies)

    raw_max_fork_body_bytes: object = max_fork_body_bytes
    if raw_max_fork_body_bytes is not None:
        if (
            isinstance(raw_max_fork_body_bytes, bool)
            or not isinstance(raw_max_fork_body_bytes, int)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime validation rejects untyped callers of the public factory.
            or raw_max_fork_body_bytes < 1
        ):
            raise ValueError(
                f"max_fork_body_bytes must be a positive integer, got {raw_max_fork_body_bytes!r}"
            )
        effective_max_fork_body_bytes = raw_max_fork_body_bytes
    else:
        effective_max_fork_body_bytes = _DEFAULT_FORK_MAX_BODY_BYTES

    for hook_name, hook in (
        ("authorize_run", authorize_run),
        ("authorize_list_runs", authorize_list_runs),
        ("authorize_job", authorize_job),
    ):
        if hook is not None and not is_async_callable(hook):
            raise TypeError(
                f"{hook_name} must be an async def callable (coroutine function, "
                "bound async method, functools.partial wrapping one, or callable "
                f"object with async def __call__), got {type(hook).__name__}"
            )

    if auth_dependency is None:
        if not resolved_settings.is_dev_environment and resolved_settings.runs_require_auth:
            raise RuntimeError(
                "runs router requires auth_dependency in non-dev environments "
                "(set TASKQ_RUNS_REQUIRE_AUTH=false when loading the router settings "
                "to disable)"
            )
        suppressed_by = (
            "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
            if resolved_settings.is_dev_environment
            else "TASKQ_RUNS_REQUIRE_AUTH is false, so the fail-closed startup check was suppressed"
        )
        logger.warning(
            "runs-router-no-auth",
            environment=resolved_settings.environment,
            detail=(
                "the runs router is being served with no authentication: "
                f"{suppressed_by}. The run review, step I/O, decision, diff, fork, "
                "and job lineage endpoints are reachable by anyone who can reach "
                "this port. Pass auth_dependency to create_router, or set "
                "TASKQ_ENVIRONMENT to the real environment when loading the "
                "router settings so startup fails closed."
            ),
        )

    reject_client_resource_conflicts(
        client=client,
        pg_pool=pg_pool,
        resolve_pg_pool=resolve_pg_pool,
        router_name="runs",
        client_resources="PostgreSQL pool, schema, and live pool resolver",
    )
    effective_schema = require_schema(
        resolve_client_schema(schema, client, resolved_settings.schema_name)
    )
    if client is not None:
        resolve_pg_pool = client_pool_resolver(client)
    if pg_pool is None and resolve_pg_pool is None:
        raise ValueError(
            "runs create_router: pass pg_pool or resolve_pg_pool; the routes "
            "have nothing to read without a PostgreSQL pool"
        )

    acquire_timeout = resolved_settings.admin_acquire_timeout

    def _constructed_pool() -> asyncpg.Pool | None:
        return pg_pool

    _resolve_pool: Callable[..., Any] = (
        resolve_pg_pool if resolve_pg_pool is not None else _constructed_pool
    )

    def _get_pool(pool: asyncpg.Pool | None = Depends(_resolve_pool)) -> asyncpg.Pool:
        if pool is None:
            logger.warning("runs-postgres-unavailable", reason="pool_unavailable")
            raise _postgres_unavailable()
        return pool

    def _build_reviewer(pool: asyncpg.Pool) -> RunReviewer:
        from taskq.workflows import RunReviewer

        return RunReviewer(
            pool,
            effective_schema,
            workflow_app=workflow_app,
            acquire_timeout=acquire_timeout,
        )

    def _build_inspector(pool: asyncpg.Pool) -> JobInspector:
        return JobInspector(pool, effective_schema, acquire_timeout=acquire_timeout)

    async def _authorize_run_request(
        request: Request, run_id: UUID, action: RunAction, *, deadline: float
    ) -> None:
        if authorize_run is not None:
            await _require_authorization(
                functools.partial(authorize_run, request, run_id, action),
                operation="run",
                resource_id=run_id,
                deadline=deadline,
            )

    async def _authorize_job_request(request: Request, job_id: UUID, *, deadline: float) -> None:
        if authorize_job is not None:
            await _require_authorization(
                functools.partial(authorize_job, request, job_id, "read"),
                operation="job",
                resource_id=job_id,
                deadline=deadline,
            )

    async def _authorize_diff_runs(
        request: Request,
        run_a: UUID,
        run_b: UUID,
        *,
        deadline: float,
        include_io: bool = False,
    ) -> None:
        """Authorize a diff read on both runs; step-I/O diffs also need ``read_io``.

        The metadata-only diff authorizes ``"diff"``; a step-I/O diff
        (``include_io=True``) additionally authorizes ``"read_io"`` on both
        runs, so a legacy default-allow hook that denied ``read_io`` keeps
        denying the redacted input/result/capture/upstream views instead of
        silently exposing them after an upgrade.
        """
        if authorize_run is None:
            return
        unique_ids = list(dict.fromkeys((run_a, run_b)))
        actions: tuple[RunAction, ...] = ("diff", "read_io") if include_io else ("diff",)
        checks = [
            (run_id, functools.partial(authorize_run, request, run_id, action))
            for run_id in unique_ids
            for action in actions
        ]
        await _require_all_authorizations(checks, operation="run_diff", deadline=deadline)

    async def _related_run_authorization(
        request: Request, run_ids: Sequence[UUID], *, operation: str, deadline: float
    ) -> dict[UUID, bool]:
        unique_ids = list(dict.fromkeys(run_ids))
        if authorize_run is None or not unique_ids:
            return dict.fromkeys(unique_ids, True)
        checks = [
            (related_id, functools.partial(authorize_run, request, related_id, "read"))
            for related_id in unique_ids
        ]
        flags = await _authorized_flags(checks, operation=operation, deadline=deadline)
        return dict(zip(unique_ids, flags, strict=True))

    async def _cache_provenance_authorization(
        request: Request,
        responses: Sequence[BaseModel],
        *,
        deadline: float,
        fallback_to_job_authorizer: bool = False,
    ) -> dict[UUID, bool]:
        source_ids: list[UUID] = []
        for response in responses:
            if isinstance(response, TraceEventResponse):
                decision = response.decision
                source_id = None if decision is None else _decision_source_run_id(decision)
            elif isinstance(response, StepSummaryResponse):
                source_id = _cache_source_run_id(response.wf_cache_hit, "run_id")
            elif isinstance(response, DecisionRecordResponse):
                source_id = _decision_source_run_id(response)
            else:
                source_id = None
            if source_id is not None:
                source_ids.append(source_id)
        if authorize_run is not None:
            return await _related_run_authorization(
                request, source_ids, operation="cache_provenance", deadline=deadline
            )
        unique_ids = list(dict.fromkeys(source_ids))
        if not fallback_to_job_authorizer or authorize_job is None or not unique_ids:
            return dict.fromkeys(unique_ids, True)
        checks = [
            (related_id, functools.partial(authorize_job, request, related_id, "read"))
            for related_id in unique_ids
        ]
        flags = await _authorized_flags(checks, operation="cache_provenance", deadline=deadline)
        return dict(zip(unique_ids, flags, strict=True))

    def _withhold_denied_cache_provenance[T: BaseModel](
        response: T, allowed: Mapping[UUID, bool]
    ) -> T:
        if isinstance(response, TraceEventResponse):
            if response.decision is None:
                return response
            decision = _withhold_denied_cache_provenance(response.decision, allowed)
            if decision is response.decision:
                return response
            return response.model_copy(update={"decision": decision})
        if isinstance(response, StepSummaryResponse):
            source_id = _cache_source_run_id(response.wf_cache_hit, "run_id")
            if source_id is None or allowed.get(source_id, False):
                return response
            receipt = dict(response.wf_cache_hit or {})
            receipt.pop("run_id", None)
            return response.model_copy(
                update={
                    "wf_cache_hit": receipt,
                    "cache_provenance_incomplete": True,
                }
            )
        if isinstance(response, DecisionRecordResponse):
            source_id = _decision_source_run_id(response)
            if source_id is None or allowed.get(source_id, False):
                return response
            data = dict(cast("Mapping[str, object]", response.data))
            data.pop("source_run_id", None)
            update: dict[str, Any] = {"data": data}
            if response.name == "run.forked":
                update["family_links_incomplete"] = True
            else:
                update["cache_provenance_incomplete"] = True
            return response.model_copy(update=update)
        return response

    async def _run_summary_responses(
        request: Request, items: Sequence[RunSummary], *, deadline: float
    ) -> list[RunSummaryResponse]:
        responses = [RunSummaryResponse.model_validate(item) for item in items]
        if authorize_run is None:
            return responses
        related_ids: list[UUID] = []
        for item in items:
            if item.parent_flow_id is not None:
                related_ids.append(cast("UUID", item.parent_flow_id))
            if item.forked_from_run_id is not None:
                related_ids.append(cast("UUID", item.forked_from_run_id))
        allowed = await _related_run_authorization(
            request, related_ids, operation="run_list_links", deadline=deadline
        )
        filtered: list[RunSummaryResponse] = []
        for item, response in zip(items, responses, strict=True):
            update: dict[str, Any] = {}
            parent_id = cast("UUID | None", item.parent_flow_id)
            if parent_id is not None and not allowed[parent_id]:
                update["parent_flow_id"] = None
            forked_from_run_id = cast("UUID | None", item.forked_from_run_id)
            if forked_from_run_id is not None and not allowed[forked_from_run_id]:
                update["forked_from_run_id"] = None
            if update:
                update["family_links_incomplete"] = True
                response = response.model_copy(update=update)
            filtered.append(response)
        return filtered

    async def _run_review_response(
        request: Request, run: RunReview, *, deadline: float
    ) -> RunReviewResponse:
        response = RunReviewResponse.model_validate(run)
        update: dict[str, Any] = {}
        if response.error_message is not None:
            redacted_error = redact_text(response.error_message)
            if redacted_error != response.error_message:
                update["error_message"] = redacted_error
        links_incomplete = run.child_flow_ids_truncated
        if authorize_run is None:
            if links_incomplete:
                update["family_links_incomplete"] = True
            return response.model_copy(update=update) if update else response
        cascade_source_id = _cascade_cancel_source_run_id(run.error_message)
        related_ids: list[UUID] = []
        if run.parent_flow_id is not None:
            related_ids.append(cast("UUID", run.parent_flow_id))
        bounded_child_ids = run.child_flow_ids
        related_ids.extend(cast("UUID", child_id) for child_id in bounded_child_ids)
        forked_from_run_id = cast("UUID | None", run.forked_from_run_id)
        if forked_from_run_id is not None:
            related_ids.append(forked_from_run_id)
        if cascade_source_id is not None:
            related_ids.append(cascade_source_id)
        for hold in response.holds:
            hold_child_id = _child_hold_run_id(hold.signal_name)
            if hold_child_id is not None:
                related_ids.append(hold_child_id)
        allowed = await _related_run_authorization(
            request, related_ids, operation="run_links", deadline=deadline
        )
        parent_id = cast("UUID | None", run.parent_flow_id)
        if parent_id is not None and not allowed[parent_id]:
            update.update(
                parent_flow_id=None,
                parent_node_id=None,
                parent_step_key=None,
            )
            links_incomplete = True
        child_flow_ids = [
            cast("UUID", child_id)
            for child_id in bounded_child_ids
            if allowed[cast("UUID", child_id)]
        ]
        if len(child_flow_ids) != len(run.child_flow_ids):
            update["child_flow_ids"] = child_flow_ids
            links_incomplete = True
        if forked_from_run_id is not None and not allowed[forked_from_run_id]:
            update["forked_from_run_id"] = None
            links_incomplete = True
        if cascade_source_id is not None and not allowed[cascade_source_id]:
            update["error_message"] = _WITHHELD_CASCADE_CANCEL_MESSAGE
            links_incomplete = True
        scrubbed_holds: list[HoldSummaryResponse] = []
        holds_changed = False
        for hold in response.holds:
            hold_child_id = _child_hold_run_id(hold.signal_name)
            if hold_child_id is not None and not allowed[hold_child_id]:
                scrubbed_holds.append(
                    hold.model_copy(update={"signal_name": _WITHHELD_CHILD_HOLD_SIGNAL})
                )
                holds_changed = True
            else:
                scrubbed_holds.append(hold)
        if holds_changed:
            update["holds"] = scrubbed_holds
            links_incomplete = True
        if links_incomplete:
            update["family_links_incomplete"] = True
        return response.model_copy(update=update) if update else response

    async def _require_run_exists(reviews: RunReviewer, run_id: UUID) -> None:
        if not await reviews.run_exists(run_id):
            raise HTTPException(status_code=404, detail="run not found")

    class _RunsRoute(route_class):
        """Translate boundary failures and stamp every response uncacheable."""

        def get_route_handler(self) -> Callable[..., Any]:
            original_handler = super().get_route_handler()

            async def runs_route_handler(request: Request) -> Any:
                try:
                    response = await original_handler(request)
                except AdminPoolUnavailableError as exc:
                    logger.warning(
                        "runs-postgres-unavailable",
                        reason="client_closed",
                        error_type=type(exc).__name__,
                    )
                    return _error_response(503, _PG_UNAVAILABLE_DETAIL, _RETRY_AFTER_HEADERS)
                except _POSTGRES_OUTAGE_EXCEPTIONS as exc:
                    logger.warning(
                        "runs-postgres-unavailable",
                        reason="database_outage",
                        error_type=type(exc).__name__,
                        exc_info=exc,
                    )
                    return _error_response(503, _PG_UNAVAILABLE_DETAIL, _RETRY_AFTER_HEADERS)
                except RequestValidationError as exc:
                    return _error_response(
                        422,
                        jsonable_encoder(
                            [
                                {
                                    key: value
                                    for key, value in error.items()
                                    if key not in {"input", "url"}
                                }
                                for error in exc.errors()
                            ]
                        ),
                    )
                except StarletteHTTPException as exc:
                    return _error_response(
                        exc.status_code,
                        jsonable_encoder(exc.detail),
                        exc.headers,
                    )
                except Exception as exc:
                    logger.error(
                        "runs-request-failed",
                        error_type=type(exc).__name__,
                        exc_info=exc,
                    )
                    return _error_response(500, "internal server error")
                response.headers["Cache-Control"] = "no-store"
                return response

            return runs_route_handler

    router_kwargs: dict[str, Any] = {
        "tags": ["runs"],
        "route_class": _RunsRoute,
        "default_response_class": _OrjsonJSONResponse,
        "include_in_schema": include_in_schema,
        "dependencies": [Depends(_capture_principal_dependency(auth_dependency))],
    }
    router = APIRouter(**router_kwargs)
    forks_enabled = allow_forks and workflow_app is not None

    async def _require_forks_enabled() -> None:
        if not forks_enabled:
            raise HTTPException(
                status_code=403,
                detail="fork mutations are disabled; enable allow_forks and configure workflow_app",
            )

    # ------------------------------------------------------------------
    # Workflow run routes
    # ------------------------------------------------------------------

    @router.get("/runs", response_model=RunPageResponse)
    async def list_runs(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        workflow: str | None = Query(default=None, min_length=1),
        status: JobStatus | None = Query(default=None),
        forked_from_run_id: UUID | None = Query(default=None),
        cursor: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=_MAX_RUNS_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> RunPageResponse:
        """List workflow runs in creation order (newest first)."""
        auth_deadline = _request_auth_deadline()
        if authorize_run is not None and authorize_list_runs is None:
            raise HTTPException(
                status_code=403,
                detail="run collection authorization is required when authorize_run is configured",
            )
        if authorize_list_runs is not None:
            await _require_authorization(
                functools.partial(authorize_list_runs, request),
                operation="run_list",
                resource_id=None,
                deadline=auth_deadline,
            )
        reviews = _build_reviewer(pool)
        if authorize_run is None:
            try:
                page = await reviews.list_runs(
                    workflow=workflow,
                    status=status,
                    forked_from_run_id=forked_from_run_id,
                    cursor=cursor,
                    limit=limit,
                )
            except InvalidQueryError as exc:
                raise _bad_request(exc) from exc
            return RunPageResponse(
                items=await _run_summary_responses(request, page.items, deadline=auth_deadline),
                next_cursor=page.next_cursor,
            )
        window_limit = _authorized_window_size(limit)
        try:
            window = await reviews.list_runs(
                workflow=workflow,
                status=status,
                forked_from_run_id=forked_from_run_id,
                cursor=cursor,
                limit=window_limit,
            )
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc

        checks = [
            (
                item.run_id,
                functools.partial(authorize_run, request, item.run_id, "read"),
            )
            for item in window.items
        ]
        allowed = await _authorized_flags(checks, operation="run_list", deadline=auth_deadline)
        included, needs_cursor, truncated = _select_authorized_page(
            window.items,
            allowed,
            limit=limit,
            db_has_more=window.next_cursor is not None,
        )
        next_cursor = reviews.cursor_for_run(included[-1]) if needs_cursor and included else None
        return RunPageResponse(
            items=await _run_summary_responses(request, included, deadline=auth_deadline),
            next_cursor=next_cursor,
            truncated=truncated,
        )

    @router.get("/runs/{run_id}", response_model=RunReviewResponse)
    async def get_run(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> RunReviewResponse:
        """Return one workflow run's summary, derived status, links, and holds."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read", deadline=auth_deadline)
        reviews = _build_reviewer(pool)
        run = await reviews.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="run not found")
        return await _run_review_response(request, run, deadline=auth_deadline)

    @router.get("/runs/{run_id}/forks", response_model=ForkLinkPageResponse)
    async def list_run_forks(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        cursor: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=_MAX_RUNS_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> ForkLinkPageResponse:
        """List one keyset page of a run's child forks, omitting denied children."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read", deadline=auth_deadline)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_id)
        if authorize_run is None:
            try:
                page = await reviews.list_forks(run_id, cursor=cursor, limit=limit)
            except InvalidQueryError as exc:
                raise _bad_request(exc) from exc
            return ForkLinkPageResponse(
                items=[_fork_link_response(item) for item in page.items],
                next_cursor=page.next_cursor,
            )
        window_limit = _authorized_window_size(limit)
        try:
            window = await reviews.list_forks(run_id, cursor=cursor, limit=window_limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        checks = [
            (
                item.run_id,
                functools.partial(authorize_run, request, item.run_id, "read"),
            )
            for item in window.items
        ]
        allowed = await _authorized_flags(checks, operation="run_forks", deadline=auth_deadline)
        included, needs_cursor, truncated = _select_authorized_page(
            window.items,
            allowed,
            limit=limit,
            db_has_more=window.next_cursor is not None,
        )
        next_cursor = reviews.cursor_for_fork(included[-1]) if needs_cursor and included else None
        return ForkLinkPageResponse(
            items=[_fork_link_response(item) for item in included],
            next_cursor=next_cursor,
            truncated=truncated,
        )

    @router.post(
        "/runs/{run_id}/forks",
        response_model=ForkRunResponse,
        status_code=201,
        responses={
            200: {"model": ForkRunResponse, "description": "Idempotently adopted an existing fork"},
            400: {
                "model": RunsErrorResponse,
                "description": "Malformed header (Content-Length, Idempotency-Key)",
            },
            401: {
                "model": RunsErrorResponse,
                "description": "Missing or invalid credentials (auth_dependency)",
            },
            403: {
                "model": RunsErrorResponse,
                "description": "Fork mutations disabled, run not authorized, or "
                "auth_dependency returned no principal identity",
            },
            404: {"model": RunsErrorResponse, "description": "Source run not found"},
            409: {
                "description": "Run key reused with a different request, or unsatisfied source state",
                "content": _problem_details_content(),
            },
            413: {
                "model": RunsErrorResponse,
                "description": "Request body over the configured byte limit",
            },
            415: {"model": RunsErrorResponse, "description": "Content-Type is not JSON"},
            422: {
                "model": RunsValidationErrorResponse,
                "description": "Invalid request body or override validation refusal",
            },
            429: {
                "description": "Active-run admission backpressure; retry later",
                "content": _problem_details_content(),
            },
            503: {"model": RunsErrorResponse, "description": "PostgreSQL unavailable"},
            504: {
                "description": "A fork phase exceeded its bound; retry with the same Idempotency-Key",
                "content": _problem_details_content(),
            },
        },
        include_in_schema=include_in_schema and forks_enabled,
        dependencies=[Depends(_require_forks_enabled), *fork_mutation_dependencies],
        # The header and body are read manually inside the handler (after auth,
        # the fork gate, run authorization, and the principal gate) so missing
        # or duplicate headers return 400 and unauthenticated callers never
        # buffer body bytes. The OpenAPI contract declares both explicitly.
        openapi_extra={
            "parameters": [
                {
                    "name": "Idempotency-Key",
                    "in": "header",
                    "required": True,
                    "description": (
                        "Caller-supplied idempotency key "
                        "(1 to 128 visible ASCII characters, no control characters)."
                    ),
                    "schema": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "pattern": r"^[\x21-\x7e]{1,128}$",
                    },
                }
            ],
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": ForkRunRequest.model_json_schema()}},
            },
        },
    )
    async def create_fork(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> JSONResponse:
        """Create or idempotently adopt a forked run from a terminal source run."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "fork", deadline=auth_deadline)
        principal = getattr(request.state, "principal", None)
        if auth_dependency is not None and extract_fork_principal_identity(principal) is None:
            # Fail closed: a configured auth dependency that yields no
            # usable identity must never hash every authenticated caller
            # into the anonymous run-key namespace (distinct principals
            # would adopt each other's forks and share audit attribution).
            logger.warning(
                "runs-fork-principal-missing",
                run_id=str(run_id),
                principal_type=type(principal).__name__,
            )
            raise HTTPException(
                status_code=403,
                detail="fork mutations require auth_dependency to return a principal identity",
            )
        try:
            raw_idempotency_key = single_idempotency_key_header(request)
        except HTTPException as exc:
            raise _flatten_body_error_detail(exc) from exc
        validated_key = _validate_idempotency_key(raw_idempotency_key)

        # Bounded body read, strictly after the auth/disabled/authorization/
        # principal gates: an unauthenticated, disabled, unauthorized, or
        # unidentified caller never forces a body byte to be read or
        # buffered. The shared body-boundary helpers raise dict details
        # ({"error": code, "detail": message}) so each surface can re-emit
        # in its own envelope; this surface's envelope is a string detail.
        try:
            validate_json_post_headers(request, effective_max_fork_body_bytes)
            bounded_request = bounded_body_request(request, effective_max_fork_body_bytes)
            raw_body = await bounded_request.body()
        except HTTPException as exc:
            raise _flatten_body_error_detail(exc) from exc
        try:
            decoded_body: object = _json_loads(raw_body)
        except ValueError as exc:
            raise RequestValidationError(
                [{"type": "json_invalid", "loc": ["body"], "msg": str(exc)}]
            ) from exc
        try:
            payload = ForkRunRequest.model_validate(decoded_body)
        except PydanticValidationError as exc:
            # Re-raised as RequestValidationError so the route boundary
            # emits the sanitized 422 envelope (input and url stripped).
            raise RequestValidationError(exc.errors()) from exc

        from taskq.actor_config import UNSET
        from taskq.exceptions import BackpressureError
        from taskq.workflows import (
            ForkOverrideValidationError,
            ForkPlanTooLargeError,
            ForkRequestConflictError,
            ForkSourceNotFoundError,
            ForkSourceNotTerminalError,
            ForkSourceStateError,
            ForkTimeoutError,
            ForkWorkflowMismatchError,
            StepOverride,
            StepTarget,
            UnsupportedForkTargetError,
            WorkflowForkError,
        )

        parsed_overrides: list[StepOverride] | None = None
        if payload.overrides is not None:
            try:
                parsed_overrides = [
                    StepOverride(StepTarget.parse(key), value)
                    for key, value in payload.overrides.items()
                ]
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=422, detail=_safe_fork_error_detail(exc)) from exc

        run_key = _fork_http_run_key(run_id, fork_principal_identity(principal), validated_key)
        input_value: object = payload.input if "input" in payload.model_fields_set else UNSET
        reviews = _build_reviewer(pool)
        try:
            result = await reviews.fork_run(
                JobId(run_id),
                overrides=parsed_overrides,
                from_steps=tuple(payload.from_steps),
                input=input_value,
                run_key=run_key,
                priority=payload.priority,
                max_active_runs=payload.max_active_runs,
                bypass_cache=payload.bypass_cache,
                principal=principal,
                reason=payload.reason,
            )
        except (ForkRequestConflictError, ForkSourceNotTerminalError, ForkSourceStateError) as exc:
            return _problem_response(
                409,
                title="Conflict",
                detail=_safe_fork_error_detail(exc),
            )
        except ForkSourceNotFoundError as exc:
            raise HTTPException(status_code=404, detail=_safe_fork_error_detail(exc)) from exc
        except ForkTimeoutError as exc:
            return _problem_response(
                504,
                title="Gateway Timeout",
                detail=_safe_fork_error_detail(exc),
                headers=_RETRY_AFTER_HEADERS,
            )
        except BackpressureError as exc:
            return _problem_response(
                429,
                title="Too Many Requests",
                detail=_safe_fork_error_detail(exc),
                headers=_RETRY_AFTER_HEADERS,
            )
        except (
            ForkWorkflowMismatchError,
            ForkOverrideValidationError,
            UnsupportedForkTargetError,
            ForkPlanTooLargeError,
            WorkflowForkError,
        ) as exc:
            raise HTTPException(status_code=422, detail=_safe_fork_error_detail(exc)) from exc

        response_body = _fork_run_response(result).model_dump(mode="json")
        if result.claim.created:
            location = request.url_for("get_run", run_id=str(result.claim.flow_id)).path
            return _OrjsonJSONResponse(
                status_code=201,
                content=response_body,
                headers={"Location": location},
            )
        return _OrjsonJSONResponse(status_code=200, content=response_body)

    @router.get("/runs/{run_a}/diff/{run_b}", response_model=RunDiffResponse)
    async def diff_runs(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_a: UUID,
        run_b: UUID,
        request: Request,
        value_target: list[str] | None = Query(default=None),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> RunDiffResponse:
        """Compare runs by metadata and hash, with optional in-database value comparison."""
        auth_deadline = _request_auth_deadline()
        await _authorize_diff_runs(request, run_a, run_b, deadline=auth_deadline)
        targets = _parse_value_targets(value_target or ())
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_a)
        if run_b != run_a:
            await _require_run_exists(reviews, run_b)
        diff = await reviews.diff_runs(run_a, run_b, value_targets=targets)
        return _run_diff_response(diff)

    @router.get(
        "/runs/{run_a}/diff/{run_b}/steps/{step_key}",
        response_model=StepDiffViewResponse,
    )
    async def diff_step(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_a: UUID,
        run_b: UUID,
        step_key: str,
        request: Request,
        map_index: int | None = Query(default=None, ge=0, le=BIGINT_MAX),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> StepDiffViewResponse:
        """Compare one step across two runs using redacted, walk-budgeted views."""
        auth_deadline = _request_auth_deadline()
        await _authorize_diff_runs(request, run_a, run_b, deadline=auth_deadline, include_io=True)
        target = _parse_target(step_key, map_index)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_a)
        if run_b != run_a:
            await _require_run_exists(reviews, run_b)
        view = await reviews.diff_step(
            run_a, run_b, target, max_total_bytes=_DIFF_UPSTREAM_TOTAL_BYTES
        )
        if view.a is None and view.b is None:
            raise HTTPException(status_code=404, detail="step not found")
        a_response = None if view.a is None else _step_io_view_response(view.a)
        b_response = None if view.b is None else _step_io_view_response(view.b)
        responses: list[BaseModel] = []
        if a_response is not None:
            responses.append(a_response)
        if b_response is not None:
            responses.append(b_response)
        allowed = await _cache_provenance_authorization(request, responses, deadline=auth_deadline)
        if a_response is not None:
            a_response = _withhold_denied_cache_provenance(a_response, allowed)
        if b_response is not None:
            b_response = _withhold_denied_cache_provenance(b_response, allowed)
        return _step_diff_view_response(view, a=a_response, b=b_response)

    @router.get("/runs/{run_id}/input", response_model=BoundedValueResponse)
    async def get_run_input(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> BoundedValueResponse:
        """Return the run input redacted and walk-budgeted for display."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read_io", deadline=auth_deadline)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_id)
        view = await reviews.get_run_input_view(run_id)
        return BoundedValueResponse.model_validate(view)

    @router.get("/runs/{run_id}/steps", response_model=StepSummaryPageResponse)
    async def list_steps(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        cursor: str | UUID | None = Query(default=None),
        limit: int = Query(default=200, ge=1, le=_MAX_STEPS_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> StepSummaryPageResponse:
        """List a run's workflow step summaries without reading payload or result."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read", deadline=auth_deadline)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_id)
        try:
            page = await reviews.list_steps(run_id, cursor=cursor, limit=limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        responses = [
            _redact_step_error(StepSummaryResponse.model_validate(item)) for item in page.items
        ]
        allowed = await _cache_provenance_authorization(request, responses, deadline=auth_deadline)
        return StepSummaryPageResponse(
            items=[_withhold_denied_cache_provenance(item, allowed) for item in responses],
            next_cursor=page.next_cursor,
        )

    @router.get("/runs/{run_id}/trace", response_model=TraceEventPageResponse)
    async def get_trace(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        cursor: str | None = Query(default=None),
        limit: int = Query(default=200, ge=1, le=_MAX_TRACE_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> TraceEventPageResponse:
        """List a run's chronological step lifecycle and decision trace."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read", deadline=auth_deadline)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_id)
        try:
            page = await reviews.get_trace(run_id, cursor=cursor, limit=limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        responses = [TraceEventResponse.model_validate(item) for item in page.items]
        allowed = await _cache_provenance_authorization(request, responses, deadline=auth_deadline)
        return TraceEventPageResponse(
            items=[_withhold_denied_cache_provenance(item, allowed) for item in responses],
            next_cursor=page.next_cursor,
            decisions_possibly_pruned=page.decisions_possibly_pruned,
        )

    @router.get(
        "/runs/{run_id}/steps/{step_key}/io",
        response_model=StepIOViewResponse,
    )
    async def get_step_io(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        step_key: str,
        request: Request,
        map_index: int | None = Query(default=None, ge=0, le=BIGINT_MAX),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> StepIOViewResponse:
        """Return one step's redacted, walk-budgeted I/O and resolved upstream inputs."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read_io", deadline=auth_deadline)
        target = _parse_target(step_key, map_index)
        reviews = _build_reviewer(pool)
        view = await reviews.get_step_io_view(run_id, target)
        if view is None:
            raise HTTPException(status_code=404, detail="step not found")
        response = _redact_step_error(StepIOViewResponse.model_validate(view))
        allowed = await _cache_provenance_authorization(request, [response], deadline=auth_deadline)
        return _withhold_denied_cache_provenance(response, allowed)

    @router.get("/runs/{run_id}/decisions", response_model=DecisionPageResponse)
    async def list_run_decisions(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        run_id: UUID,
        request: Request,
        step_key: str | None = Query(default=None, min_length=1),
        map_index: int | None = Query(default=None, ge=0, le=BIGINT_MAX),
        cursor: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=_MAX_DECISIONS_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> DecisionPageResponse:
        """List a run's durable decisions, optionally filtered to one step."""
        auth_deadline = _request_auth_deadline()
        await _authorize_run_request(request, run_id, "read", deadline=auth_deadline)
        target = _decision_target(step_key, map_index)
        reviews = _build_reviewer(pool)
        await _require_run_exists(reviews, run_id)
        try:
            page = await reviews.list_decisions(run_id, target=target, cursor=cursor, limit=limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        responses = [DecisionRecordResponse.model_validate(item) for item in page.items]
        allowed = await _cache_provenance_authorization(request, responses, deadline=auth_deadline)
        return DecisionPageResponse(
            items=[_withhold_denied_cache_provenance(item, allowed) for item in responses],
            next_cursor=page.next_cursor,
            decisions_possibly_pruned=page.decisions_possibly_pruned,
        )

    # ------------------------------------------------------------------
    # Job lineage and decision routes
    # ------------------------------------------------------------------

    @router.get("/jobs/{job_id}/tree", response_model=JobTreeResponse)
    async def get_job_tree(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: UUID,
        request: Request,
        max_nodes: int = Query(default=_MAX_TREE_NODES, ge=1, le=_MAX_TREE_NODES),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> JobTreeResponse:
        """Return the actor lineage tree around one job."""
        auth_deadline = _request_auth_deadline()
        await _authorize_job_request(request, job_id, deadline=auth_deadline)
        inspector = _build_inspector(pool)
        tree = await inspector.get_job_tree(job_id, max_nodes=max_nodes)
        if tree is None:
            raise HTTPException(status_code=404, detail="job not found")
        if authorize_job is None:
            return JobTreeResponse.model_validate(tree)
        related_ids: list[UUID] = []
        seen_ids: set[UUID] = {job_id}
        for node in tree.nodes:
            related_id = cast("UUID", node.job_id)
            if related_id in seen_ids:
                continue
            seen_ids.add(related_id)
            related_ids.append(related_id)
        checks = [
            (
                related_id,
                functools.partial(authorize_job, request, related_id, "read"),
            )
            for related_id in related_ids
        ]
        allowed_flags = await _authorized_flags(
            checks, operation="job_tree", deadline=auth_deadline
        )
        allowed_by_job_id: dict[UUID, bool] = {job_id: True}
        for (related_id, _), allowed in zip(checks, allowed_flags, strict=True):
            allowed_by_job_id[related_id] = allowed
        return _prune_tree_response(
            tree,
            requested_job_id=job_id,
            allowed_by_job_id=allowed_by_job_id,
        )

    @router.get("/jobs/{job_id}/children", response_model=LineageChildrenPageResponse)
    async def list_children(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: UUID,
        request: Request,
        cursor: str | UUID | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=_MAX_CHILDREN_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> LineageChildrenPageResponse:
        """List one page of a job's direct hot-table children."""
        auth_deadline = _request_auth_deadline()
        await _authorize_job_request(request, job_id, deadline=auth_deadline)
        inspector = _build_inspector(pool)
        if authorize_job is None:
            try:
                page = await inspector.list_children(job_id, cursor=cursor, limit=limit)
            except InvalidQueryError as exc:
                raise _bad_request(exc) from exc
            return LineageChildrenPageResponse(
                items=[LineageNodeResponse.model_validate(item) for item in page.items],
                next_cursor=page.next_cursor,
            )
        window_limit = _authorized_window_size(limit)
        try:
            window = await inspector.list_children(job_id, cursor=cursor, limit=window_limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        checks = [
            (
                child.job_id,
                functools.partial(authorize_job, request, child.job_id, "read"),
            )
            for child in window.items
        ]
        allowed = await _authorized_flags(checks, operation="job_children", deadline=auth_deadline)
        included, needs_cursor, truncated = _select_authorized_page(
            window.items,
            allowed,
            limit=limit,
            db_has_more=window.next_cursor is not None,
        )
        next_cursor = str(included[-1].job_id) if needs_cursor and included else None
        responses = [LineageNodeResponse.model_validate(item) for item in included]
        root_ids = list(
            dict.fromkeys(
                cast("UUID", item.root_job_id)
                for item in included
                if item.root_job_id is not None and item.root_job_id != job_id
            )
        )
        root_checks = [
            (root_id, functools.partial(authorize_job, request, root_id, "read"))
            for root_id in root_ids
        ]
        root_flags = await _authorized_flags(
            root_checks, operation="job_children_roots", deadline=auth_deadline
        )
        root_allowed = dict(zip(root_ids, root_flags, strict=True))
        filtered: list[LineageNodeResponse] = []
        for item, response in zip(included, responses, strict=True):
            root_id = cast("UUID | None", item.root_job_id)
            if root_id is not None and root_id != job_id and not root_allowed[root_id]:
                response = response.model_copy(update={"root_job_id": job_id})
                truncated = True
            filtered.append(response)
        return LineageChildrenPageResponse(
            items=filtered,
            next_cursor=next_cursor,
            truncated=truncated,
        )

    @router.get("/jobs/{job_id}/decisions", response_model=DecisionPageResponse)
    async def list_job_decisions(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: UUID,
        request: Request,
        cursor: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=_MAX_DECISIONS_LIMIT),
        pool: asyncpg.Pool = Depends(_get_pool),
    ) -> DecisionPageResponse:
        """List one page of a job's durable recorded decisions."""
        auth_deadline = _request_auth_deadline()
        await _authorize_job_request(request, job_id, deadline=auth_deadline)
        inspector = _build_inspector(pool)
        try:
            page = await inspector.list_decisions(job_id, cursor=cursor, limit=limit)
        except InvalidQueryError as exc:
            raise _bad_request(exc) from exc
        responses = [DecisionRecordResponse.model_validate(item) for item in page.items]
        allowed = await _cache_provenance_authorization(
            request, responses, deadline=auth_deadline, fallback_to_job_authorizer=True
        )
        return DecisionPageResponse(
            items=[_withhold_denied_cache_provenance(item, allowed) for item in responses],
            next_cursor=page.next_cursor,
            decisions_possibly_pruned=page.decisions_possibly_pruned,
        )

    return router

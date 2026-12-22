"""Workflow run inspection: summaries, traces, decisions, and resolved step I/O.

:class:`RunReviewer` is the public inspection service for workflow runs. It
reads summary, trace, and decision views without ever projecting ``payload`` or
``result`` (zero TOAST reads), and loads full step I/O on demand through a
two-tier bounded parent hydration pass: a zero-TOAST parent manifest followed by
ordered ``WHERE id = ANY($1::uuid[])`` batches whose count and bytes are bounded.

Trusted raw Python callers use :meth:`RunReviewer.get_run_input` and
:meth:`RunReviewer.get_step_io`. Presentation callers (HTTP and Admin) use
:meth:`RunReviewer.get_run_input_view` and :meth:`RunReviewer.get_step_io_view`,
which are always redacted through the shared chain plus the workflow's
``redact=`` hook when a ``workflow_app`` is supplied and walk-budgeted with
:class:`~taskq._io_redact.WalkBudget`.

Every PostgreSQL read runs inside its own bounded checkout and a
``REPEATABLE READ READ ONLY`` transaction carrying a server-side
``statement_timeout``. :meth:`RunReviewer.iter_step_inputs` fetches each parent
batch in a separate bounded checkout and releases it before yielding, so caller
processing or cancellation never holds a transaction or a pooled connection.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal, cast
from uuid import UUID

import asyncpg

from taskq._decisions import DecisionPage, DecisionRecord, Page
from taskq._ids import canonical_job_id
from taskq._io_redact import BoundedValueView, WalkBudget, bounded_value_view, redact_text
from taskq._json import dumps_jsonb_str
from taskq._json import loads as _json_loads
from taskq._query import InvalidQueryError
from taskq._timestamps import parse_iso_utc
from taskq.actor_config import UNSET
from taskq.backend._protocol import (
    EVENT_KIND_DECISION,
    JOB_STATUS_VALUES,
    EventRow,
    JobId,
    JobStatus,
)
from taskq.backend._records import jsonb_to_dict
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.connections import CheckoutPool
from taskq.constants import BIGINT_MAX, require_schema
from taskq.inspection import (
    bounded_read_session,
    coerce_job_id,
    encode_decision_cursor,
    parse_decision_cursor,
    parse_job_cursor,
    probe_decisions_possibly_pruned,
    statement_timeout_ms,
    validate_limit,
    validate_timeout,
)
from taskq.obs._otel import record_workflow_fork_duration
from taskq.workflows._cache import result_hash_metadata
from taskq.workflows._sql_diff import DiffSql, diff_sql
from taskq.workflows._sql_fork import fork_sql
from taskq.workflows._sql_review import ReviewSql, review_sql
from taskq.workflows._status import (
    WorkflowStatus,
    WorkflowStatusFacts,
    derive_workflow_status_from_facts,
)
from taskq.workflows.api._runner_codec import decode_flow_input, decode_result, truncation_marker
from taskq.workflows.api._runner_errors import WorkflowResultDetailUnavailableError
from taskq.workflows.api._sql_runner import INPUT_KEY, ITEM_KEY, WF_ARGS_KEY
from taskq.workflows.diff import (
    ClassifiedStep,
    DiffRow,
    ForkLink,
    RunDiff,
    StepDiff,
    StepDiffOp,
    StepDiffView,
    build_step_diff_ops_detailed,
    classify_step_pair,
    parse_value_targets,
    plan_value_comparisons,
    unknown_comparison_pair,
)
from taskq.workflows.fork import (
    FORK_WRITE_TIMEOUT_SECONDS,
    ForkRunResult,
    ForkSourceNotFoundError,
    ForkWorkflowMismatchError,
    classify_fork_phase_timeout,
    execute_fork,
    normalize_run_key_argument,
)
from taskq.workflows.targets import StepOverride, StepTarget, StepTargetLike

if TYPE_CHECKING:
    from taskq.workflows.api._app import WorkflowApp

__all__ = [
    "ForkLink",
    "HoldSummary",
    "OmittedReason",
    "ResolvedInput",
    "ResolvedStepIO",
    "RunDiff",
    "RunReview",
    "RunReviewer",
    "RunSummary",
    "StepDiff",
    "StepDiffOp",
    "StepDiffView",
    "StepIOView",
    "StepSummary",
    "TraceEvent",
    "TraceKind",
    "TracePage",
    "UpstreamInput",
]

type OmittedReason = Literal[
    "budget_exceeded",
    "parent_limit",
    "result_expired",
    "not_succeeded",
]
"""Why an upstream parent value was omitted from a resolved I/O view."""
type TraceKind = Literal["step.created", "step.started", "step.finished", "decision"]
"""The kinds of row in a run's chronological execution trace."""
#: The bound checkout/pool-acquire default (matches the sibling inspection read seams).
_DEFAULT_ACQUIRE_TIMEOUT_S: Final[float] = 5.0
_DEFAULT_WALK_BUDGET: Final[WalkBudget] = WalkBudget()
DEFAULT_STATEMENT_TIMEOUT_S: Final[float] = 5.0
#: Service cap on the steps one ``diff_runs`` call classifies; the exact
#: total is still reported through :attr:`RunDiff.total_steps`.
DEFAULT_DIFF_MAX_STEPS: Final[int] = 2_000
#: Default aggregate upstream-hydration budget for one ``diff_step`` side
#: (matches the node panel's ``_PANEL_UPSTREAM_TOTAL_BYTES``).
_DEFAULT_DIFF_UPSTREAM_TOTAL_BYTES: Final[int] = 2 * 1024 * 1024
_INLINE_PARENT_BATCH_SIZE: Final[int] = 16
_MAX_RUN_HOLDS: Final[int] = 100
_MAX_RUN_CHILD_FLOW_LINKS: Final[int] = 100
_INT64_MAX: Final[int] = BIGINT_MAX
_INPUT_PAYLOAD_KEYS: Final[frozenset[str]] = frozenset({INPUT_KEY, WF_ARGS_KEY, ITEM_KEY})


@dataclass(frozen=True, slots=True)
class RunSummary:
    """One row of a workflow-run collection page (zero payload/result reads)."""

    run_id: JobId
    workflow: str | None
    actor: str
    queue: str
    root_status: JobStatus
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    parent_flow_id: JobId | None = None
    forked_from_run_id: JobId | None = None


@dataclass(frozen=True, slots=True)
class HoldSummary:
    """One hold row's payload-free summary inside a run review."""

    hold_id: JobId
    node_key: str
    signal_name: str
    hold_epoch: int
    map_index: int | None
    status: str
    created_at: datetime
    expires_at: datetime | None = None
    resolved_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class RunReview:
    """One run's summary facts, derived status, family links, and holds."""

    run_id: JobId
    workflow: str | None
    actor: str
    queue: str
    root_status: JobStatus
    derived_status: WorkflowStatus
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    cancel_requested_at: datetime | None
    error_class: str | None
    error_message: str | None
    parent_flow_id: JobId | None
    parent_node_id: JobId | None
    parent_step_key: str | None
    child_flow_ids: tuple[JobId, ...]
    step_count: int
    steps_by_status: dict[str, int]
    holds: tuple[HoldSummary, ...]
    child_flow_ids_truncated: bool = False
    holds_truncated: bool = False
    forked_from_run_id: JobId | None = None


@dataclass(frozen=True, slots=True)
class StepSummary:
    """One workflow step row's metadata-only summary (zero TOAST reads)."""

    job_id: JobId
    step_key: str
    status: JobStatus
    map_index: int | None = None
    parent_id: JobId | None = None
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


@dataclass(frozen=True, slots=True)
class ResolvedInput:
    """One raw upstream parent input in a target step's resolved I/O."""

    parent_id: JobId
    step_key: str
    status: JobStatus
    map_index: int | None = None
    result_size_bytes: int | None = None
    value: object | None = None
    omitted_reason: OmittedReason | None = None


@dataclass(frozen=True, slots=True)
class UpstreamInput:
    """One presentation upstream parent input in a :class:`StepIOView`."""

    parent_id: JobId
    step_key: str
    status: JobStatus
    map_index: int | None = None
    result_size_bytes: int | None = None
    value: BoundedValueView | None = None
    omitted_reason: OmittedReason | None = None


@dataclass(frozen=True, slots=True)
class ResolvedStepIO(StepSummary):
    """Trusted raw Python input/output/capture plus resolved upstream inputs."""

    input: object | None = None
    result: object | None = None
    capture: dict[str, object] | None = None
    capture_attempt: int | None = None
    capture_status: str | None = None
    capture_suppressed: bool = False
    capture_pruned: bool = False
    upstream: tuple[ResolvedInput, ...] = ()


@dataclass(frozen=True, slots=True)
class StepIOView(StepSummary):
    """The always-redacted, walk-budgeted presentation step I/O view."""

    input: BoundedValueView | None = None
    result: BoundedValueView | None = None
    capture: BoundedValueView | None = None
    capture_attempt: int | None = None
    capture_status: str | None = None
    capture_suppressed: bool = False
    capture_pruned: bool = False
    upstream: tuple[UpstreamInput, ...] = ()


@dataclass(frozen=True, slots=True)
class TraceEvent:
    """One chronological entry in a run's execution trace.

    ``status`` is the row's terminal/current status on ``step.finished`` and
    decision events; the earlier lifecycle timestamps carry ``None`` because
    the row does not store point-in-time historical statuses.
    """

    occurred_at: datetime
    kind: TraceKind
    job_id: JobId
    step_key: str | None
    map_index: int | None = None
    status: JobStatus | None = None
    decision: DecisionRecord | None = None

    @property
    def name(self) -> str:
        """The decision name, or the lifecycle event kind for non-decision rows."""
        return self.decision.name if self.decision is not None else self.kind

    @property
    def origin(self) -> str | None:
        """The decision origin (``actor`` or ``engine``), or ``None`` for lifecycle rows."""
        return self.decision.origin if self.decision is not None else None

    @property
    def outcome(self) -> str | None:
        """The decision outcome, or ``None`` for lifecycle rows."""
        return self.decision.outcome if self.decision is not None else None

    @property
    def reason(self) -> str | None:
        """The decision reason, or ``None`` when absent or not a decision."""
        return self.decision.reason if self.decision is not None else None

    @property
    def data(self) -> object:
        """The decision's redacted data payload, or ``None`` for lifecycle rows."""
        return self.decision.data if self.decision is not None else None


@dataclass(frozen=True, slots=True)
class TracePage(Page[TraceEvent]):
    """One chronological page of execution trace events plus retention state.

    ``decisions_possibly_pruned`` mirrors :class:`~taskq.DecisionPage`: it is
    true when event retention may have removed earlier decision events for
    this run, so a trace without decisions is not mistaken for a run that
    never recorded any.
    """

    decisions_possibly_pruned: bool = False


@dataclass(frozen=True, slots=True)
class _ParentManifestRow:
    parent_id: JobId
    step_key: str
    map_index: int | None
    status: JobStatus
    result_size_bytes: int | None
    result_missing: bool


@dataclass(frozen=True, slots=True)
class _RawStepIO:
    summary: StepSummary
    workflow: str | None
    input: object | None
    result: object | None
    capture: dict[str, object] | None
    capture_attempt: int | None
    capture_status: str | None
    capture_suppressed: bool
    capture_pruned: bool
    upstream: tuple[ResolvedInput, ...]
    result_collect_truncated: bool = False
    upstream_collect_truncated: frozenset[JobId] = frozenset()


_COLLECT_TRUNCATED_NOTE: Final[str] = (
    "stored collect was truncated at the persistence cap; remaining items stay in detail rows"
)


def _mark_collect_truncated(
    view: BoundedValueView | None,
    *,
    truncated: bool,
) -> BoundedValueView | None:
    if view is None or not truncated:
        return view
    note = (
        f"{view.note}; {_COLLECT_TRUNCATED_NOTE}"
        if view.note is not None
        else _COLLECT_TRUNCATED_NOTE
    )
    return replace(view, truncated=True, note=note)


def _row_job_id(value: object) -> JobId:
    if isinstance(value, UUID):
        return JobId(value)
    return JobId(UUID(str(value)))


def _validate_batch_size(batch_size: object) -> int:
    if isinstance(batch_size, bool) or not isinstance(batch_size, int):
        raise TypeError(f"batch_size must be an int, got {type(batch_size).__name__}")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size}")
    return batch_size


def _validate_non_negative_optional(value: object, *, what: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int or None, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{what} must be non-negative, got {value}")
    return value


def _validate_non_negative_int(value: object, *, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{what} must be non-negative, got {value}")
    return value


def _validate_filter_text(value: object, *, what: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{what} must be a str or None, got {type(value).__name__}")
    if not value:
        raise InvalidQueryError(f"{what} must be non-empty")
    if "\x00" in value:
        raise InvalidQueryError(f"{what} must not contain NUL bytes")
    return value


def _validate_budget(budget: object) -> WalkBudget:
    if not isinstance(budget, WalkBudget):
        raise TypeError(f"budget must be a WalkBudget, got {type(budget).__name__}")
    return budget


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    return int(cast("int", value))


def _optional_str(value: object) -> str | None:
    if value is None:
        return None
    return str(value)


def _json_object(raw: object) -> dict[str, object] | None:
    if isinstance(raw, dict):
        return cast("dict[str, object]", raw)
    if isinstance(raw, str):
        try:
            decoded: object = _json_loads(raw)
        except ValueError:
            return None
        return cast("dict[str, object]", decoded) if isinstance(decoded, dict) else None
    return None


def _decode_result_value(raw: object, *, node_id: JobId, step_key: str) -> object:
    if raw is None:
        return None
    try:
        return decode_result(raw, node_id=node_id, step_key=step_key)
    except WorkflowResultDetailUnavailableError:
        # The review surface still shows a malformed/non-envelope result rather
        # than refusing the whole row; the engine's decode contract is pinned in
        # its own seam and this fallback only unwraps a non-dict json scalar/list.
        return cast("object", _json_loads(raw) if isinstance(raw, str) else raw)


def _fetch_limit(limit: int) -> int:
    return min(limit + 1, _INT64_MAX)


def _parse_trace_cursor(cursor: object) -> tuple[datetime, str] | None:
    if cursor is None:
        return None
    if not isinstance(cursor, str):
        raise TypeError(f"cursor must be a str or None, got {type(cursor).__name__}")
    occurred_text, separator, sort_key = cursor.rpartition("|")
    if not separator or not sort_key:
        raise InvalidQueryError(f"cursor must be a canonical trace cursor, got {cursor!r}")
    if "\x00" in sort_key:
        raise InvalidQueryError("trace cursor must not contain NUL bytes")
    try:
        occurred_at = parse_iso_utc(occurred_text, require_offset=True)
    except ValueError as exc:
        raise InvalidQueryError(f"trace cursor is invalid: {exc}") from exc
    return occurred_at, sort_key


def _parse_fork_cursor(cursor: object) -> tuple[datetime, JobId] | None:
    if cursor is None:
        return None
    if not isinstance(cursor, str):
        raise TypeError(f"cursor must be a str or None, got {type(cursor).__name__}")
    created_text, separator, run_text = cursor.rpartition("|")
    if not separator or not run_text:
        raise InvalidQueryError(f"cursor must be a canonical fork cursor, got {cursor!r}")
    run_id = canonical_job_id(run_text)
    if run_id is None:
        raise InvalidQueryError(f"cursor must be a canonical fork cursor, got {cursor!r}")
    try:
        created_at = parse_iso_utc(created_text, require_offset=True)
    except ValueError as exc:
        raise InvalidQueryError(f"fork cursor is invalid: {exc}") from exc
    return created_at, run_id


def _encode_fork_cursor(created_at: datetime, run_id: JobId) -> str:
    return f"{created_at.isoformat()}|{run_id}"


def _metadata_str_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(item for item in cast("list[object]", value) if isinstance(item, str))


def _fork_link_from_record(rec: asyncpg.Record, source_run: JobId) -> ForkLink:
    fork_meta = _json_object(rec["wf_fork"]) or {}
    forked_from = canonical_job_id(fork_meta.get("forked_from_run_id")) or source_run
    reason_raw = fork_meta.get("reason")
    # Redacted at the library boundary like every sibling presentation DTO
    # (StepIOView.error_message, DecisionRecord.reason): an operator-supplied
    # reason can carry credential-shaped text, and direct RunReviewer callers
    # must never see it unredacted.
    return ForkLink(
        run_id=JobId(rec["id"]),
        forked_from_run_id=forked_from,
        workflow=_optional_str(rec["workflow"]),
        status=cast("JobStatus", str(rec["status"])),
        created_at=rec["created_at"],
        finished_at=rec["finished_at"],
        overridden_steps=_metadata_str_tuple(fork_meta.get("overridden_steps")),
        from_steps=_metadata_str_tuple(fork_meta.get("from_steps")),
        input_replaced=fork_meta.get("input_replaced") is True,
        reason=redact_text(reason_raw) if isinstance(reason_raw, str) else None,
    )


def _diff_row_from_record(
    rec: asyncpg.Record,
    *,
    side: Literal["a", "b"],
    parents_hash: str | None,
) -> DiffRow:
    """Decode one side of a paired run-steps record into a :class:`DiffRow`.

    The paired query prefixes every side column with ``a_``/``b_``; error
    text arrives as an md5 receipt (the SQL projection never ships the raw
    string), and the parent set arrives as the aggregated ``parents_hash``
    receipt.
    """
    return DiffRow(
        job_id=JobId(rec[f"{side}_id"]),
        step_key=str(rec["step_key"]),
        map_index=_optional_int(rec["map_index"]),
        status=cast("JobStatus", str(rec[f"{side}_status"])),
        error_class=_optional_str(rec[f"{side}_error_class"]),
        error_message=_optional_str(rec[f"{side}_error_message"]),
        code_version=_optional_str(rec[f"{side}_code_version"]),
        result_size_bytes=_optional_int(rec[f"{side}_result_size_bytes"]),
        result_present=bool(rec[f"{side}_result_present"]),
        wf_result_hash=_json_object(rec[f"{side}_wf_result_hash"]),
        wf_fork_seed=_json_object(rec[f"{side}_wf_fork_seed"]),
        wf_route=_json_object(rec[f"{side}_wf_route"]),
        wf_skip=_json_object(rec[f"{side}_wf_skip"]),
        wf_exit=_json_object(rec[f"{side}_wf_exit"]),
        wf_loop_outcome=_json_object(rec[f"{side}_wf_loop_outcome"]),
        wf_collect_truncated=_json_object(rec[f"{side}_wf_collect_truncated"]),
        blocking_reason=_optional_str(rec[f"{side}_blocking_reason"]),
        parents_hash=parents_hash,
    )


def _run_summary_from_record(rec: asyncpg.Record) -> RunSummary:
    return RunSummary(
        run_id=JobId(rec["id"]),
        workflow=_optional_str(rec["workflow"]),
        actor=str(rec["actor"]),
        queue=str(rec["queue"]),
        root_status=cast("JobStatus", rec["status"]),
        created_at=rec["created_at"],
        started_at=rec["started_at"],
        finished_at=rec["finished_at"],
        cancel_requested_at=rec["cancel_requested_at"],
        parent_flow_id=canonical_job_id(rec["parent_flow_id_text"]),
        forked_from_run_id=canonical_job_id(rec["forked_from_run_id_text"]),
    )


def _hold_summary_from_record(rec: asyncpg.Record) -> HoldSummary:
    return HoldSummary(
        hold_id=JobId(rec["id"]),
        node_key=str(rec["node_key"]),
        signal_name=str(rec["signal_name"]),
        hold_epoch=int(rec["hold_epoch"]),
        map_index=_optional_int(rec["map_index"]),
        status=str(rec["status"]),
        created_at=rec["created_at"],
        expires_at=rec["expires_at"],
        resolved_at=rec["resolved_at"],
    )


def _step_summary_from_record(rec: asyncpg.Record) -> StepSummary:
    return StepSummary(
        job_id=JobId(rec["id"]),
        step_key=str(rec["step_key"]),
        status=cast("JobStatus", rec["status"]),
        map_index=_optional_int(rec["map_index"]),
        parent_id=None if rec["parent_id"] is None else _row_job_id(rec["parent_id"]),
        attempt=int(rec["attempt"] or 0),
        max_attempts=int(rec["max_attempts"] or 1),
        created_at=rec["created_at"],
        started_at=rec["started_at"],
        finished_at=rec["finished_at"],
        error_class=_optional_str(rec["error_class"]),
        error_message=_optional_str(rec["error_message"]),
        blocking_reason=_optional_str(rec["blocking_reason"]),
        wf_route=_json_object(rec["wf_route"]),
        wf_skip=_json_object(rec["wf_skip"]),
        wf_exit=_json_object(rec["wf_exit"]),
        wf_loop_outcome=_json_object(rec["wf_loop_outcome"]),
        wf_cache_hit=_json_object(rec["wf_cache_hit"]),
        wf_collect_truncated=_json_object(rec["wf_collect_truncated"]),
        wf_result_hash=_json_object(rec["wf_result_hash"]),
        result_size_bytes=_optional_int(rec["result_size_bytes"]),
        has_result=bool(rec["has_result"]),
    )


def _parent_manifest_row_from_record(rec: asyncpg.Record) -> _ParentManifestRow:
    return _ParentManifestRow(
        parent_id=JobId(rec["id"]),
        step_key=str(rec["step_key"]),
        map_index=_optional_int(rec["map_index"]),
        status=cast("JobStatus", rec["status"]),
        result_size_bytes=_optional_int(rec["result_size_bytes"]),
        result_missing=bool(rec["result_missing"]),
    )


def _trace_event_from_record(rec: asyncpg.Record) -> TraceEvent:
    kind = str(rec["kind"])
    occurred_at: datetime = rec["occurred_at"]
    job_id = JobId(rec["job_id"])
    step_key = _optional_str(rec["step_key"])
    map_index = _optional_int(rec["map_index"])
    status = cast("JobStatus | None", rec["status"])
    if kind == "decision":
        event_id = int(rec["decision_event_id"])
        detail = jsonb_to_dict(rec["detail"], column="job_events.detail") or {}
        record = DecisionRecord.from_event(
            EventRow(
                event_id=event_id,
                job_id=job_id,
                occurred_at=occurred_at,
                kind=EVENT_KIND_DECISION,
                detail=detail,
            )
        )
        return TraceEvent(
            occurred_at=occurred_at,
            kind="decision",
            job_id=job_id,
            step_key=step_key,
            map_index=map_index,
            status=status,
            decision=record,
        )
    return TraceEvent(
        occurred_at=occurred_at,
        kind=cast("TraceKind", kind),
        job_id=job_id,
        step_key=step_key,
        map_index=map_index,
        status=status,
    )


def _plan_parent_hydration(
    manifest: Sequence[_ParentManifestRow],
    *,
    max_parents: int | None,
    max_parent_bytes: int | None,
    max_total_bytes: int | None,
) -> tuple[list[tuple[_ParentManifestRow, OmittedReason | None]], list[_ParentManifestRow]]:
    """Choose which manifest parents hydrate inline and name the rest honestly."""
    plan: list[tuple[_ParentManifestRow, OmittedReason | None]] = []
    selected: list[_ParentManifestRow] = []
    hydrated = 0
    used_bytes = 0
    for row in manifest:
        if row.status != "succeeded":
            plan.append((row, "not_succeeded"))
            continue
        if row.result_missing:
            plan.append((row, "result_expired"))
            continue
        if max_parents is not None and hydrated >= max_parents:
            plan.append((row, "parent_limit"))
            continue
        size = row.result_size_bytes
        if size is None:
            # An unknown size cannot be charged honestly against a byte
            # budget, so a bounded plan fails closed rather than treating
            # it as free.
            if max_parent_bytes is not None or max_total_bytes is not None:
                plan.append((row, "budget_exceeded"))
                continue
            size = 0
        if max_parent_bytes is not None and size > max_parent_bytes:
            plan.append((row, "budget_exceeded"))
            continue
        if max_total_bytes is not None and used_bytes + size > max_total_bytes:
            plan.append((row, "budget_exceeded"))
            continue
        plan.append((row, None))
        selected.append(row)
        hydrated += 1
        used_bytes += size
    return plan, selected


def _map_target_idempotency_keys(run_id: JobId, step_key: str, map_index: int) -> list[str]:
    """Candidate idempotency keys written by engine map/emit/sweep paths."""
    keys = [
        f"wf:{run_id}:emit:{map_index}:{step_key}",
        f"wf:{step_key}:{map_index}",
    ]
    if ".item" in step_key:
        parent_step_key = step_key.split(".item", 1)[0]
        if parent_step_key:
            keys.insert(0, f"wf:{run_id}:{parent_step_key}:{step_key}:{map_index}")
    return keys


def _manifest_omission_reason(row: _ParentManifestRow) -> OmittedReason | None:
    if row.status != "succeeded":
        return "not_succeeded"
    if row.result_missing:
        return "result_expired"
    return None


class RunReviewer:
    """Read workflow run summaries, traces, decisions, and resolved step I/O.

    Construct with a PostgreSQL pool and schema (the same positional convention
    as :class:`~taskq.workflows.api._hitl.HitlClient`). Supplying
    ``workflow_app`` enables the workflow's declared ``redact=`` hook on the
    presentation views; omitting it keeps the built-in redaction chain only.
    """

    def __init__(
        self,
        pool: CheckoutPool,
        schema: str,
        *,
        workflow_app: WorkflowApp | None = None,
        acquire_timeout: float | None = None,
    ) -> None:
        require_schema(schema)
        self._pool = pool
        self._schema = schema
        self._sql: ReviewSql = review_sql(schema)
        self._diff_sql: DiffSql = diff_sql(schema)
        self._workflow_app = workflow_app
        self._acquire_timeout = validate_timeout(
            _DEFAULT_ACQUIRE_TIMEOUT_S if acquire_timeout is None else acquire_timeout,
            what="acquire_timeout",
        )
        self._statement_timeout_ms = statement_timeout_ms(DEFAULT_STATEMENT_TIMEOUT_S)
        self._redact_hooks: dict[str, Callable[[str], str]] = {}

    async def fork_run(
        self,
        source_run_id: JobId,
        *,
        overrides: Mapping[StepTargetLike, object] | Sequence[StepOverride] | None = None,
        from_steps: Collection[StepTargetLike] = (),
        input: object = UNSET,
        key: str | None = None,
        run_key: str | None = None,
        priority: int | None = None,
        max_active_runs: int | None = None,
        bypass_cache: bool = True,
        principal: object = None,
        reason: str | None = None,
        write_timeout: float | None = None,
    ) -> ForkRunResult:
        """Fork a terminal run, resolving its workflow through ``workflow_app``.

        The source root's declared workflow name is resolved against the
        reviewer's ``workflow_app`` before any write transaction opens; an
        absent app or unknown workflow raises
        :class:`~taskq.workflows.ForkWorkflowMismatchError`. Requires a
        terminal source (``succeeded``, ``failed``, or ``cancelled``) and at
        least one of ``overrides``, ``from_steps``, or an explicit ``input``
        (with ``UNSET`` as the omission sentinel). See
        :meth:`FlowRunner.fork_run` and the run review guide for the full
        contract and typed refusals.
        """
        from taskq.workflows._sql import WorkflowSql

        fork_started = time.perf_counter()
        outcome = "error"
        try:
            run = coerce_job_id(source_run_id, what="source_run_id")
            normalized_run_key = normalize_run_key_argument(key, run_key)
            effective_write_timeout = validate_timeout(
                FORK_WRITE_TIMEOUT_SECONDS if write_timeout is None else write_timeout,
                what="write_timeout",
            )
            resolution_deadline = asyncio.timeout(effective_write_timeout)
            sql = fork_sql(self._schema)
            async with self._read_session() as conn:
                resolution_started = time.perf_counter()
                try:
                    async with resolution_deadline:
                        root = await conn.fetchrow(sql.source_root, run)
                except (
                    asyncpg.exceptions.QueryCanceledError,
                    asyncpg.exceptions.LockNotAvailableError,
                    TimeoutError,
                ) as exc:
                    outcome = "timeout"
                    raise classify_fork_phase_timeout(
                        exc,
                        source_run_id=run,
                        workflow=None,
                        phase="preflight",
                        phase_started=resolution_started,
                        deadline=resolution_deadline,
                        deadline_s=effective_write_timeout,
                        statement_timeout_ms=self._statement_timeout_ms,
                        lock_timeout_ms=None,
                    ) from exc
            if root is None:
                raise ForkSourceNotFoundError(run)
            raw_metadata: object = root["metadata"]
            decoded: object = (
                _json_loads(raw_metadata) if isinstance(raw_metadata, str) else raw_metadata
            )
            metadata: dict[str, object] = (
                cast("dict[str, object]", decoded) if isinstance(decoded, dict) else {}
            )
            workflow = metadata.get("workflow")
            workflow_name = workflow if isinstance(workflow, str) else None
            if (
                self._workflow_app is None
                or workflow_name is None
                or not self._workflow_app.has(workflow_name)
            ):
                raise ForkWorkflowMismatchError(
                    run,
                    expected_workflow=None,
                    source_workflow=workflow_name,
                )
            compiled = self._workflow_app.get(workflow_name)
        except BaseException:
            # The reviewer has one resolution read before execute_fork. Record
            # early exits here, then hand the same start instant to the engine
            # so successful calls produce one observation for the whole lifecycle.
            record_workflow_fork_duration(
                time.perf_counter() - fork_started,
                outcome=outcome,
            )
            raise
        return await execute_fork(
            compiled,
            self._pool,
            self._schema,
            source_run_id=run,
            overrides=overrides,
            from_steps=from_steps,
            input=input,
            key=None,
            run_key=normalized_run_key,
            priority=priority,
            max_active_runs=max_active_runs,
            bypass_cache=bypass_cache,
            principal=principal,
            reason=reason,
            acquire_timeout=self._acquire_timeout,
            write_timeout=write_timeout,
            wsql=WorkflowSql.build(self._schema),
            lifecycle_started=fork_started,
        )

    @asynccontextmanager
    async def _read_session(self) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy]:
        async with bounded_read_session(
            self._pool,
            "run_reviewer",
            acquire_timeout=self._acquire_timeout,
            statement_timeout_ms=self._statement_timeout_ms,
        ) as conn:
            yield conn

    def _hook_for(self, workflow_name: str | None) -> Callable[[str], str] | None:
        if self._workflow_app is None or not workflow_name:
            return None
        cached = self._redact_hooks.get(workflow_name)
        if cached is not None:
            return cached
        app = self._workflow_app
        if not app.has(workflow_name):
            return None
        compiled = app.get(workflow_name)
        hook = getattr(compiled, "redact", None)
        if not callable(hook):
            return None
        typed_hook = cast("Callable[[str], str]", hook)
        self._redact_hooks[workflow_name] = typed_hook
        return typed_hook

    @staticmethod
    def cursor_for_run(summary: RunSummary) -> str:
        """Return the opaque keyset cursor that anchors the next run page on *summary*."""
        return str(summary.run_id)

    @staticmethod
    def cursor_for_fork(link: ForkLink) -> str:
        """Return the opaque keyset cursor that anchors the next fork page on *link*."""
        return _encode_fork_cursor(link.created_at, link.run_id)

    async def list_runs(
        self,
        *,
        workflow: str | None = None,
        status: str | None = None,
        forked_from_run_id: JobId | UUID | str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> Page[RunSummary]:
        """Return one creation-order keyset page of workflow runs (zero TOAST reads).

        ``workflow`` and ``forked_from_run_id`` combine as one metadata
        containment filter served by ``jobs_metadata_gin_idx``.
        """
        workflow_filter = _validate_filter_text(workflow, what="workflow")
        status_filter = _validate_filter_text(status, what="status")
        fork_filter = (
            None
            if forked_from_run_id is None
            else coerce_job_id(forked_from_run_id, what="forked_from_run_id")
        )
        after = parse_job_cursor(cursor)
        page_limit = validate_limit(limit)
        if status_filter is not None and status_filter not in JOB_STATUS_VALUES:
            return Page(items=[], next_cursor=None)
        metadata_filter: dict[str, object] = {}
        if workflow_filter is not None:
            metadata_filter["workflow"] = workflow_filter
        if fork_filter is not None:
            metadata_filter["wf_fork"] = {"forked_from_run_id": str(fork_filter)}
        metadata_json = None if not metadata_filter else dumps_jsonb_str(metadata_filter)
        fetch_limit = _fetch_limit(page_limit)
        async with self._read_session() as conn:
            if metadata_json is None:
                if after is None:
                    rows = await conn.fetch(self._sql.runs_page, status_filter, fetch_limit)
                else:
                    rows = await conn.fetch(
                        self._sql.runs_page_after, status_filter, after, fetch_limit
                    )
            elif after is None:
                rows = await conn.fetch(
                    self._sql.runs_page_metadata, metadata_json, status_filter, fetch_limit
                )
            else:
                rows = await conn.fetch(
                    self._sql.runs_page_metadata_after,
                    metadata_json,
                    status_filter,
                    after,
                    fetch_limit,
                )
        has_more = len(rows) > page_limit
        page_rows = rows[:page_limit]
        items = [_run_summary_from_record(row) for row in page_rows]
        next_cursor = self.cursor_for_run(items[-1]) if has_more and items else None
        return Page(items=items, next_cursor=next_cursor)

    async def list_forks(
        self,
        run_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = 50,
    ) -> Page[ForkLink]:
        """Return one ``(created_at, id)`` keyset page of child forks of *run_id*.

        Child forks are ordered newest first. ``cursor_for_fork(link)`` anchors
        the next page on one ``ForkLink``.
        """
        run = coerce_job_id(run_id, what="run_id")
        after = _parse_fork_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = _fetch_limit(page_limit)
        containment = dumps_jsonb_str({"wf_fork": {"forked_from_run_id": str(run)}})
        async with self._read_session() as conn:
            if after is None:
                rows = await conn.fetch(self._diff_sql.forks_page, containment, fetch_limit)
            else:
                rows = await conn.fetch(
                    self._diff_sql.forks_page_after,
                    containment,
                    after[0],
                    after[1],
                    fetch_limit,
                )
        has_more = len(rows) > page_limit
        page_rows = rows[:page_limit]
        items = [_fork_link_from_record(row, run) for row in page_rows]
        next_cursor = (
            _encode_fork_cursor(items[-1].created_at, items[-1].run_id)
            if has_more and items
            else None
        )
        return Page(items=items, next_cursor=next_cursor)

    async def diff_runs(
        self,
        run_a: JobId | UUID | str,
        run_b: JobId | UUID | str,
        *,
        value_targets: Collection[StepTargetLike] = (),
        max_value_bytes: int = 8 * 1024 * 1024,
        max_steps: int = DEFAULT_DIFF_MAX_STEPS,
    ) -> RunDiff:
        """Compare two runs by metadata and result hashes without reading values.

        The compared steps are capped at *max_steps* (the exact total is
        reported through ``total_steps``/``truncated``); rows beyond the cap
        never touch metadata or TOAST, and error text is compared as an md5
        receipt rather than crossing the wire. Classification is symmetric
        across ``(a, b)`` and ``(b, a)``; paired status, error, route, code,
        and structural-metadata differences are never masked by fork
        provenance. ``unchanged_seeded`` requires linked copy provenance: a
        direct copy, a sibling copy of the same source row, or a fork of a
        fork copying an overridden source.

        ``value_status`` uses ``wf_result_hash`` only when both rows carry the
        same algorithm version. Direct or shared copied-value provenance can
        establish ``seeded_identical`` even for a legacy source, but differing
        comparable hashes still report ``different`` when a source was replayed
        after forking. Other legacy pre-hash rows remain ``unknown``; a legacy
        row with no stored ``result_size_bytes`` still holds a comparable
        result, while ``unavailable`` marks a side with no persisted result at
        all. Matching ``result_size_bytes`` alone never establishes equality.

        When ``value_targets`` is supplied (up to 16), legacy or
        hash-mismatched ``unknown`` targets resolve through one batched
        in-PostgreSQL ``a.result = b.result`` comparison bounded by
        ``max_value_bytes``; legacy rows without a stored size get their exact
        size computed inside PostgreSQL before the budget is charged, overflow
        targets report ``too_large``, and result bytes never cross the wire.
        """
        run_a_id = coerce_job_id(run_a, what="run_a")
        run_b_id = coerce_job_id(run_b, what="run_b")
        targets = parse_value_targets(value_targets)
        byte_cap = _validate_non_negative_int(max_value_bytes, what="max_value_bytes")
        step_cap = _validate_non_negative_int(max_steps, what="max_steps")
        if step_cap < 1:
            raise ValueError(f"max_steps must be >= 1, got {max_steps}")

        async with self._read_session() as conn:
            pair_rows = await conn.fetch(self._diff_sql.run_steps, run_a_id, run_b_id, step_cap)
            total_steps = int(pair_rows[0]["total_steps"]) if pair_rows else 0
            selected_ids: list[JobId] = []
            for rec in pair_rows:
                if rec["a_id"] is not None:
                    selected_ids.append(JobId(rec["a_id"]))
                if rec["b_id"] is not None:
                    selected_ids.append(JobId(rec["b_id"]))
            parents_hash_by_child: dict[JobId, str] = {}
            if selected_ids:
                edge_rows = await conn.fetch(self._diff_sql.run_edges, selected_ids)
                parents_hash_by_child = {
                    JobId(rec["child_id"]): str(rec["parents_hash"]) for rec in edge_rows
                }

            rows_by_run: dict[JobId, dict[tuple[str, int | None], DiffRow]] = {
                run_a_id: {},
                run_b_id: {},
            }
            for rec in pair_rows:
                key = (str(rec["step_key"]), _optional_int(rec["map_index"]))
                if rec["a_id"] is not None:
                    by_key = rows_by_run[run_a_id]
                    by_key[key] = _diff_row_from_record(
                        rec, side="a", parents_hash=parents_hash_by_child.get(JobId(rec["a_id"]))
                    )
                if rec["b_id"] is not None:
                    by_key = rows_by_run[run_b_id]
                    by_key[key] = _diff_row_from_record(
                        rec, side="b", parents_hash=parents_hash_by_child.get(JobId(rec["b_id"]))
                    )

            rows_a = rows_by_run[run_a_id]
            rows_b = rows_by_run[run_b_id]
            keys = sorted(
                rows_a.keys() | rows_b.keys(),
                key=lambda key: (key[0], key[1] is not None, key[1] if key[1] is not None else 0),
            )
            classified: list[ClassifiedStep] = []
            for key in keys:
                left = rows_a.get(key)
                right = rows_b.get(key)
                structural, value = classify_step_pair(left, right)
                classified.append((left, right, structural, value))

            index_by_key = {key: index for index, key in enumerate(keys)}
            # Legacy rows can hold a real result while result_size_bytes is
            # NULL; resolve the exact sizes for exactly the pairs a value
            # comparison could charge before the budget is planned. The
            # default run diff stays zero-detoast; this targeted query
            # computes the sizes inside PostgreSQL and transfers only the
            # numbers, using the same effective-size fragment the fork
            # preflight charges.
            legacy_size_ids: list[JobId] = []
            for target in targets:
                pair = unknown_comparison_pair(target, index_by_key, classified)
                if pair is None:
                    continue
                for row in pair[1:]:
                    if row.result_size_bytes is None:
                        legacy_size_ids.append(row.job_id)
            resolved_sizes: dict[JobId, int] = {}
            if legacy_size_ids:
                size_rows = await conn.fetch(self._diff_sql.result_sizes, legacy_size_ids)
                resolved_sizes = {
                    JobId(rec["id"]): int(rec["result_size_bytes"])
                    for rec in size_rows
                    if rec["result_size_bytes"] is not None
                }
            updates, pending_compare = plan_value_comparisons(
                targets,
                index_by_key,
                classified,
                max_value_bytes=byte_cap,
                resolved_sizes=resolved_sizes,
            )

            if pending_compare:
                comparison_rows = await conn.fetch(
                    self._diff_sql.compare_results,
                    [item[0] for item in pending_compare],
                    [item[1] for item in pending_compare],
                    [item[2] for item in pending_compare],
                )
                for rec in comparison_rows:
                    index = int(rec["ord"])
                    if not bool(rec["available"]):
                        updates[index] = "unavailable"
                    elif rec["equal"] is True:
                        updates[index] = "equal"
                    elif rec["equal"] is False:
                        updates[index] = "different"
                    else:
                        updates[index] = "unavailable"

        steps: list[StepDiff] = []
        for index, key in enumerate(keys):
            left, right, structural, value = classified[index]
            steps.append(
                StepDiff(
                    step_key=key[0],
                    map_index=key[1],
                    structural_status=structural,
                    value_status=updates.get(index, value),
                    a_job_id=None if left is None else left.job_id,
                    b_job_id=None if right is None else right.job_id,
                    a_status=None if left is None else left.status,
                    b_status=None if right is None else right.status,
                )
            )
        return RunDiff(
            run_a=run_a_id,
            run_b=run_b_id,
            steps=tuple(steps),
            total_steps=total_steps,
        )

    async def diff_step(
        self,
        run_a: JobId | UUID | str,
        run_b: JobId | UUID | str,
        target: StepTargetLike,
        *,
        budget: WalkBudget = _DEFAULT_WALK_BUDGET,
        max_diff_ops: int = 256,
        max_total_bytes: int | None = _DEFAULT_DIFF_UPSTREAM_TOTAL_BYTES,
    ) -> StepDiffView:
        """Diff one step's redacted, walk-budgeted presentation views.

        Both step views load exclusively through ``get_step_io_view``, with
        the built-in redaction, the workflow's ``redact=`` hook, and walk
        budgeting. The result emits a deterministic list of ``StepDiffOp``
        path operations (``path``, ``kind``, ``a_value``, ``b_value``) capped
        at ``max_diff_ops``. ``StepDiffView.truncated`` is true when the
        operation limit stopped the structural diff, the value walk budget cut
        one or more inspected values (input, result, capture, or any hydrated
        upstream), or an upstream parent was omitted by the byte budget or the
        parent-count limit (``omitted_reason="budget_exceeded"`` or
        ``"parent_limit"``), so identical bounded prefixes are never reported
        as full equality. Parents omitted because they never succeeded or
        their result expired carry no comparable value and do not mark the
        diff truncated.

        *max_total_bytes* bounds the aggregate upstream hydration per side
        (``None`` leaves it unbounded); parents over the bound appear with
        ``omitted_reason="budget_exceeded"`` and remain represented in the
        structural path diff, which also compares ``has_result`` so a persisted
        JSON ``null`` and an absent result are never equated.
        """
        run_a_id = coerce_job_id(run_a, what="run_a")
        run_b_id = coerce_job_id(run_b, what="run_b")
        parsed_target = StepTarget.parse(target)
        validated_budget = _validate_budget(budget)
        validated_max_ops = _validate_non_negative_int(max_diff_ops, what="max_diff_ops")
        validated_max_total = _validate_non_negative_optional(
            max_total_bytes, what="max_total_bytes"
        )
        left = await self.get_step_io_view(
            run_a_id, parsed_target, budget=validated_budget, max_total_bytes=validated_max_total
        )
        right = await self.get_step_io_view(
            run_b_id, parsed_target, budget=validated_budget, max_total_bytes=validated_max_total
        )
        ops, ops_truncated, truncated = build_step_diff_ops_detailed(
            left, right, max_diff_ops=validated_max_ops
        )
        return StepDiffView(
            run_a=run_a_id,
            run_b=run_b_id,
            target=parsed_target,
            a=left,
            b=right,
            ops=ops,
            truncated=truncated,
            ops_truncated=ops_truncated,
        )

    async def run_exists(self, run_id: JobId | UUID | str) -> bool:
        """Return whether *run_id* names a workflow root without loading its node rollup."""
        run = coerce_job_id(run_id, what="run_id")
        async with self._read_session() as conn:
            root = await conn.fetchrow(self._sql.run_root, run)
        return root is not None

    async def get_run(self, run_id: JobId | UUID | str) -> RunReview | None:
        """Return one run's summary, derived status, bounded family links, and holds.

        Node status and counts are computed in PostgreSQL, so the query never
        streams the full node set into Python. Hold summaries and child flow
        links are each bounded at 100 rows and carry explicit truncation
        flags; the derived status still reads every node and held signal.
        """
        run = coerce_job_id(run_id, what="run_id")
        async with self._read_session() as conn:
            root = await conn.fetchrow(self._sql.run_root, run)
            if root is None:
                return None
            node_summary = await conn.fetchrow(self._sql.run_node_summary, run)
            hold_rows = await conn.fetch(self._sql.run_holds, run, _MAX_RUN_HOLDS + 1)
            child_rows = await conn.fetch(
                self._sql.run_child_flows, run, _MAX_RUN_CHILD_FLOW_LINKS + 1
            )

        if node_summary is None:
            raise RuntimeError("run node summary query returned no row")
        raw_counts = (
            jsonb_to_dict(
                node_summary["steps_by_status"], column="run_node_summary.steps_by_status"
            )
            or {}
        )
        steps_by_status = {
            str(status): int(cast("int", count)) for status, count in sorted(raw_counts.items())
        }
        derived = derive_workflow_status_from_facts(
            WorkflowStatusFacts(
                node_count=int(node_summary["step_count"]),
                has_running=bool(node_summary["has_running"]),
                has_unabsorbed_failed=bool(node_summary["has_unabsorbed_failed"]),
                has_blocked=bool(node_summary["has_blocked"]),
                all_complete=bool(node_summary["all_complete"]),
                has_cancelled=bool(node_summary["has_cancelled"]),
            )
        )
        holds = tuple(_hold_summary_from_record(row) for row in hold_rows[:_MAX_RUN_HOLDS])
        child_flow_ids = tuple(
            _row_job_id(row["cid"]) for row in child_rows[:_MAX_RUN_CHILD_FLOW_LINKS]
        )
        return RunReview(
            run_id=JobId(root["id"]),
            workflow=_optional_str(root["workflow"]),
            actor=str(root["actor"]),
            queue=str(root["queue"]),
            root_status=cast("JobStatus", root["status"]),
            derived_status=derived,
            created_at=root["created_at"],
            started_at=root["started_at"],
            finished_at=root["finished_at"],
            cancel_requested_at=root["cancel_requested_at"],
            error_class=_optional_str(root["error_class"]),
            error_message=_optional_str(root["error_message"]),
            parent_flow_id=canonical_job_id(root["parent_flow_id_text"]),
            parent_node_id=canonical_job_id(root["parent_node_id_text"]),
            parent_step_key=_optional_str(root["parent_step_key"]),
            forked_from_run_id=canonical_job_id(root["forked_from_run_id_text"]),
            child_flow_ids=child_flow_ids,
            step_count=int(node_summary["step_count"]),
            steps_by_status=steps_by_status,
            holds=holds,
            child_flow_ids_truncated=len(child_rows) > _MAX_RUN_CHILD_FLOW_LINKS,
            holds_truncated=len(hold_rows) > _MAX_RUN_HOLDS,
        )

    async def list_steps(
        self,
        run_id: JobId | UUID | str,
        *,
        cursor: str | UUID | None = None,
        limit: int = 200,
    ) -> Page[StepSummary]:
        """Return one creation-order keyset page of step summaries (zero TOAST reads)."""
        run = coerce_job_id(run_id, what="run_id")
        after = parse_job_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = _fetch_limit(page_limit)
        async with self._read_session() as conn:
            if after is None:
                rows = await conn.fetch(self._sql.steps_page, run, fetch_limit)
            else:
                rows = await conn.fetch(self._sql.steps_page_after, run, after, fetch_limit)
        has_more = len(rows) > page_limit
        page_rows = rows[:page_limit]
        items = [_step_summary_from_record(row) for row in page_rows]
        next_cursor = str(items[-1].job_id) if has_more and items else None
        return Page(items=items, next_cursor=next_cursor)

    async def get_trace(
        self,
        run_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = 200,
    ) -> TracePage:
        """Return one chronological page of step lifecycle and decision events."""
        run = coerce_job_id(run_id, what="run_id")
        after = _parse_trace_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = _fetch_limit(page_limit)
        async with self._read_session() as conn:
            rows = await conn.fetch(
                self._sql.trace_page,
                run,
                None if after is None else after[0],
                None if after is None else after[1],
                fetch_limit,
            )
            decision_times = tuple(
                row["occurred_at"] for row in rows if str(row["kind"]) == "decision"
            )
            possibly_pruned = await probe_decisions_possibly_pruned(
                conn,
                schema=self._schema,
                context_sql=self._sql.decisions_context,
                target_id=run,
                decision_times=decision_times,
            )
        has_more = len(rows) > page_limit
        page_rows = rows[:page_limit]
        items = [_trace_event_from_record(row) for row in page_rows]
        next_cursor: str | None = None
        if has_more and page_rows:
            last = page_rows[-1]
            next_cursor = f"{last['occurred_at'].isoformat()}|{last['sort_key']}"
        return TracePage(
            items=items,
            next_cursor=next_cursor,
            decisions_possibly_pruned=possibly_pruned,
        )

    async def get_run_input(self, run_id: JobId | UUID | str) -> object:
        """Return the run's trusted raw Python input (``None`` when absent)."""
        run = coerce_job_id(run_id, what="run_id")
        async with self._read_session() as conn:
            row = await conn.fetchrow(self._sql.root_payload, run)
        if row is None:
            return None
        return decode_flow_input(row["payload"])

    async def get_run_input_view(
        self,
        run_id: JobId | UUID | str,
        *,
        budget: WalkBudget = _DEFAULT_WALK_BUDGET,
    ) -> BoundedValueView:
        """Return the run input redacted and walk-budgeted for presentation."""
        run = coerce_job_id(run_id, what="run_id")
        validated_budget = _validate_budget(budget)
        async with self._read_session() as conn:
            row = await conn.fetchrow(self._sql.root_payload, run)
        if row is None:
            raw_input: object = None
            workflow: str | None = None
        else:
            raw_input = decode_flow_input(row["payload"])
            workflow = _optional_str(row["workflow"])
        hook = self._hook_for(workflow)
        return bounded_value_view(raw_input, budget=validated_budget, redact=hook)

    async def list_decisions(
        self,
        run_id: JobId | UUID | str,
        *,
        target: StepTarget | str | tuple[str, int] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> DecisionPage:
        """Return one keyset page of durable decisions for a run, optionally step-scoped."""
        run = coerce_job_id(run_id, what="run_id")
        parsed_target = None if target is None else StepTarget.parse(target)
        after = parse_decision_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = _fetch_limit(page_limit)
        step_filter = None if parsed_target is None else parsed_target.step_key
        map_filter = (
            None
            if parsed_target is None or parsed_target.map_index is None
            else str(parsed_target.map_index)
        )
        iteration_filter = (
            None
            if parsed_target is None or parsed_target.iteration is None
            else str(parsed_target.iteration)
        )
        async with self._read_session() as conn:
            if after is None:
                rows = await conn.fetch(
                    self._sql.decisions_page,
                    run,
                    EVENT_KIND_DECISION,
                    step_filter,
                    map_filter,
                    iteration_filter,
                    fetch_limit,
                )
            else:
                rows = await conn.fetch(
                    self._sql.decisions_page_after,
                    run,
                    EVENT_KIND_DECISION,
                    step_filter,
                    map_filter,
                    iteration_filter,
                    after.occurred_at,
                    after.event_id,
                    fetch_limit,
                )
            events = tuple(
                EventRow(
                    event_id=int(row["event_id"]),
                    job_id=JobId(row["job_id"]),
                    occurred_at=row["occurred_at"],
                    kind=EVENT_KIND_DECISION,
                    detail=jsonb_to_dict(row["detail"], column="job_events.detail") or {},
                )
                for row in rows
            )
            possibly_pruned = await probe_decisions_possibly_pruned(
                conn,
                schema=self._schema,
                context_sql=self._sql.decisions_context,
                target_id=run,
                decision_times=tuple(event.occurred_at for event in events),
            )
        has_more = len(events) > page_limit
        page_events = events[:page_limit]
        records = [DecisionRecord.from_event(event) for event in page_events]
        next_cursor = encode_decision_cursor(page_events[-1]) if has_more and page_events else None
        return DecisionPage(
            items=records,
            next_cursor=next_cursor,
            decisions_possibly_pruned=possibly_pruned,
        )

    async def get_step_io(
        self,
        run_id: JobId | UUID | str,
        target: StepTarget | str | tuple[str, int],
        *,
        include_upstream: bool = True,
        max_parents: int | None = None,
        max_total_bytes: int = 64 * 1024 * 1024,
    ) -> ResolvedStepIO | None:
        """Return the trusted raw Python I/O and resolved upstream inputs for one step."""
        parsed_target = StepTarget.parse(target)
        validated_max_parents = _validate_non_negative_optional(max_parents, what="max_parents")
        validated_max_total = _validate_non_negative_int(max_total_bytes, what="max_total_bytes")
        raw = await self._load_target_io(
            run_id,
            parsed_target,
            include_upstream=include_upstream,
            max_parents=validated_max_parents,
            max_parent_bytes=None,
            max_total_bytes=validated_max_total,
        )
        if raw is None:
            return None
        summary = raw.summary
        return ResolvedStepIO(
            job_id=summary.job_id,
            step_key=summary.step_key,
            status=summary.status,
            map_index=summary.map_index,
            parent_id=summary.parent_id,
            attempt=summary.attempt,
            max_attempts=summary.max_attempts,
            created_at=summary.created_at,
            started_at=summary.started_at,
            finished_at=summary.finished_at,
            error_class=summary.error_class,
            error_message=summary.error_message,
            blocking_reason=summary.blocking_reason,
            wf_route=summary.wf_route,
            wf_skip=summary.wf_skip,
            wf_exit=summary.wf_exit,
            wf_loop_outcome=summary.wf_loop_outcome,
            wf_cache_hit=summary.wf_cache_hit,
            wf_collect_truncated=summary.wf_collect_truncated,
            wf_result_hash=summary.wf_result_hash,
            result_size_bytes=summary.result_size_bytes,
            has_result=summary.has_result,
            input=raw.input,
            result=raw.result,
            capture=raw.capture,
            capture_attempt=raw.capture_attempt,
            capture_status=raw.capture_status,
            capture_suppressed=raw.capture_suppressed,
            capture_pruned=raw.capture_pruned,
            upstream=raw.upstream,
        )

    async def get_step_io_view(
        self,
        run_id: JobId | UUID | str,
        target: StepTarget | str | tuple[str, int],
        *,
        include_upstream: bool = True,
        max_parents: int | None = 50,
        max_parent_bytes: int = 512 * 1024,
        max_total_bytes: int | None = None,
        budget: WalkBudget = _DEFAULT_WALK_BUDGET,
    ) -> StepIOView | None:
        """Return the always-redacted, walk-budgeted presentation I/O for one step."""
        parsed_target = StepTarget.parse(target)
        validated_max_parents = _validate_non_negative_optional(max_parents, what="max_parents")
        validated_max_bytes = _validate_non_negative_int(max_parent_bytes, what="max_parent_bytes")
        validated_max_total = _validate_non_negative_optional(
            max_total_bytes, what="max_total_bytes"
        )
        validated_budget = _validate_budget(budget)
        raw = await self._load_target_io(
            run_id,
            parsed_target,
            include_upstream=include_upstream,
            max_parents=validated_max_parents,
            max_parent_bytes=validated_max_bytes,
            max_total_bytes=validated_max_total,
        )
        if raw is None:
            return None
        hook = self._hook_for(raw.workflow)

        def _view(value: object | None, *, present: bool | None = None) -> BoundedValueView | None:
            if present is False or (present is None and value is None):
                return None
            return bounded_value_view(value, budget=validated_budget, redact=hook)

        upstream_views: list[UpstreamInput] = []
        for item in raw.upstream:
            if item.omitted_reason is not None:
                upstream_views.append(
                    UpstreamInput(
                        parent_id=item.parent_id,
                        step_key=item.step_key,
                        status=item.status,
                        map_index=item.map_index,
                        result_size_bytes=item.result_size_bytes,
                        value=None,
                        omitted_reason=item.omitted_reason,
                    )
                )
            else:
                upstream_views.append(
                    UpstreamInput(
                        parent_id=item.parent_id,
                        step_key=item.step_key,
                        status=item.status,
                        map_index=item.map_index,
                        result_size_bytes=item.result_size_bytes,
                        value=_mark_collect_truncated(
                            bounded_value_view(item.value, budget=validated_budget, redact=hook),
                            truncated=item.parent_id in raw.upstream_collect_truncated,
                        ),
                        omitted_reason=None,
                    )
                )
        # Capture persisted after the built-in chain and workflow hook. Reapply
        # only the built-in display chain so a non-idempotent hook runs once.
        capture_view = (
            None
            if raw.capture is None
            else bounded_value_view(raw.capture, budget=validated_budget)
        )
        summary = raw.summary
        error_message = (
            None if summary.error_message is None else redact_text(summary.error_message)
        )
        return StepIOView(
            job_id=summary.job_id,
            step_key=summary.step_key,
            status=summary.status,
            map_index=summary.map_index,
            parent_id=summary.parent_id,
            attempt=summary.attempt,
            max_attempts=summary.max_attempts,
            created_at=summary.created_at,
            started_at=summary.started_at,
            finished_at=summary.finished_at,
            error_class=summary.error_class,
            error_message=error_message,
            blocking_reason=summary.blocking_reason,
            wf_route=summary.wf_route,
            wf_skip=summary.wf_skip,
            wf_exit=summary.wf_exit,
            wf_loop_outcome=summary.wf_loop_outcome,
            wf_cache_hit=summary.wf_cache_hit,
            wf_collect_truncated=summary.wf_collect_truncated,
            wf_result_hash=summary.wf_result_hash,
            result_size_bytes=summary.result_size_bytes,
            has_result=summary.has_result,
            input=_view(raw.input),
            result=_mark_collect_truncated(
                _view(raw.result, present=summary.has_result),
                truncated=raw.result_collect_truncated,
            ),
            capture=capture_view,
            capture_attempt=raw.capture_attempt,
            capture_status=raw.capture_status,
            capture_suppressed=raw.capture_suppressed,
            capture_pruned=raw.capture_pruned,
            upstream=tuple(upstream_views),
        )

    async def iter_step_inputs(
        self,
        run_id: JobId | UUID | str,
        target: StepTarget | str | tuple[str, int],
        *,
        batch_size: int = _INLINE_PARENT_BATCH_SIZE,
    ) -> AsyncIterator[ResolvedInput]:
        """Stream every upstream parent input in bounded batches without holding a checkout.

        Each hydration batch runs in its own bounded ``READ ONLY`` checkout
        that is released before any item is yielded, so caller validation or
        cancellation never holds a transaction or a connection.
        """
        run = coerce_job_id(run_id, what="run_id")
        parsed_target = StepTarget.parse(target)
        size = _validate_batch_size(batch_size)
        job_id = await self._fetch_target_job_id(run, parsed_target)
        if job_id is None:
            return
        manifest = await self._fetch_parent_manifest(job_id)
        for start in range(0, len(manifest), size):
            chunk = manifest[start : start + size]
            eligible_ids = [
                row.parent_id
                for row in chunk
                if row.status == "succeeded" and not row.result_missing
            ]
            raw_values: dict[JobId, object] = {}
            if eligible_ids:
                raw_values = await self._fetch_parent_values(eligible_ids)
            decoded: dict[JobId, object] = {}
            for row in chunk:
                if row.parent_id in raw_values:
                    raw_value = raw_values[row.parent_id]
                    if raw_value is not None:
                        decoded[row.parent_id] = _decode_result_value(
                            raw_value,
                            node_id=row.parent_id,
                            step_key=row.step_key,
                        )
            for row in chunk:
                omission = _manifest_omission_reason(row)
                if omission is None and row.parent_id not in decoded:
                    omission = "result_expired"
                yield ResolvedInput(
                    parent_id=row.parent_id,
                    step_key=row.step_key,
                    status=row.status,
                    map_index=row.map_index,
                    result_size_bytes=row.result_size_bytes,
                    value=None if omission is not None else decoded[row.parent_id],
                    omitted_reason=omission,
                )

    async def _fetch_map_target_row(
        self,
        conn: asyncpg.pool.PoolConnectionProxy,
        run: JobId,
        step_key: str,
        map_index: int,
        *,
        id_only: bool,
    ) -> asyncpg.Record | None:
        key_sql = (
            self._sql.step_target_id_map_by_key if id_only else self._sql.step_target_map_by_key
        )
        rec = await conn.fetchrow(
            key_sql,
            run,
            step_key,
            map_index,
            f"workflow:{run}",
            _map_target_idempotency_keys(run, step_key, map_index),
        )
        if rec is not None:
            return rec
        ledger_sql = (
            self._sql.step_target_id_map_by_ledger
            if id_only
            else self._sql.step_target_map_by_ledger
        )
        rec = await conn.fetchrow(ledger_sql, run, step_key, map_index)
        if rec is not None:
            return rec
        fallback_sql = self._sql.step_target_id_map if id_only else self._sql.step_target_map
        return await conn.fetchrow(fallback_sql, run, step_key, map_index)

    async def _fetch_target_job_id(self, run: JobId, target: StepTarget) -> JobId | None:
        async with self._read_session() as conn:
            if target.map_index is None:
                rec = await conn.fetchrow(self._sql.step_target_id_static, run, target.step_key)
            else:
                rec = await self._fetch_map_target_row(
                    conn, run, target.step_key, target.map_index, id_only=True
                )
        return None if rec is None else _row_job_id(rec["id"])

    async def _fetch_parent_manifest(self, job_id: JobId) -> tuple[_ParentManifestRow, ...]:
        async with self._read_session() as conn:
            rows = await conn.fetch(self._sql.parent_manifest, job_id)
        return tuple(_parent_manifest_row_from_record(row) for row in rows)

    async def _fetch_parent_values(self, ids: Sequence[JobId]) -> dict[JobId, object]:
        async with self._read_session() as conn:
            rows = await conn.fetch(self._sql.hydrate_parents, list(ids))
        return {JobId(row["id"]): row["result"] for row in rows}

    async def _load_target_io(
        self,
        run_id: JobId | UUID | str,
        target: StepTarget,
        *,
        include_upstream: bool,
        max_parents: int | None,
        max_parent_bytes: int | None,
        max_total_bytes: int | None,
    ) -> _RawStepIO | None:
        run = coerce_job_id(run_id, what="run_id")
        async with self._read_session() as conn:
            if target.map_index is None:
                rec = await conn.fetchrow(self._sql.step_target_static, run, target.step_key)
            else:
                rec = await self._fetch_map_target_row(
                    conn, run, target.step_key, target.map_index, id_only=False
                )
            if rec is None:
                return None
            job_id = _row_job_id(rec["id"])
            workflow = _optional_str(rec["workflow"])
            summary = _step_summary_from_record(rec)
            target_result = rec["result"]
            capture: dict[str, object] | None = None
            capture_attempt: int | None = None
            capture_status: str | None = None
            capture_pruned = False
            if target.iteration is not None:
                iteration_key = f"{target.step_key}.iter{target.iteration}"
                iteration_row = await conn.fetchrow(
                    self._sql.iteration_ledger, job_id, iteration_key
                )
                if iteration_row is None:
                    return None
                target_result = iteration_row["result"]
                capture = _json_object(iteration_row["capture"])
                iteration_status = cast("JobStatus", str(iteration_row["status"]))
                if capture is not None:
                    capture_attempt = int(iteration_row["attempt"])
                    capture_status = iteration_status
                iteration_succeeded = iteration_status == "succeeded"
                iteration_terminal = iteration_status in TERMINAL_STATUSES
                iteration_doc = _json_object(target_result)
                iteration_result_json = (
                    None
                    if target_result is None
                    else dumps_jsonb_str(
                        _json_loads(target_result)
                        if isinstance(target_result, str)
                        else target_result
                    )
                )
                summary = replace(
                    summary,
                    status=iteration_status,
                    attempt=int(iteration_row["attempt"]),
                    error_class=_optional_str(iteration_row["error_class"]),
                    error_message=_optional_str(iteration_row["error_message"]),
                    started_at=iteration_row["created_at"],
                    finished_at=iteration_row["updated_at"] if iteration_terminal else None,
                    has_result=target_result is not None,
                    result_size_bytes=(
                        None
                        if iteration_result_json is None
                        else len(iteration_result_json.encode("utf-8"))
                    ),
                    # The row carries the loop's final transition. An iteration
                    # target must describe the ledger iteration being returned.
                    wf_loop_outcome=(
                        {
                            "outcome": (
                                "done"
                                if iteration_doc is not None and iteration_doc.get("done") is True
                                else "refine"
                            ),
                            "iteration": target.iteration,
                        }
                        if iteration_succeeded
                        else None
                    ),
                    wf_result_hash=(
                        None
                        if iteration_result_json is None or not iteration_succeeded
                        else result_hash_metadata(iteration_result_json)
                    ),
                )
            else:
                capture_row = await conn.fetchrow(
                    self._sql.ledger_after_terminal_capture_failed, job_id
                )
                if capture_row is None:
                    capture_row = await conn.fetchrow(
                        self._sql.ledger_after_terminal_capture, job_id
                    )
                if capture_row is not None:
                    capture = _json_object(capture_row["capture"])
                    if capture is not None:
                        capture_attempt = int(capture_row["attempt"])
                        capture_status = str(capture_row["status"])
                if capture is None and summary.status == "failed" and summary.attempt > 0:
                    context = await conn.fetchrow(self._sql.capture_pruned_context, job_id, run)
                    has_ledger = bool(context["has_ledger"]) if context is not None else False
                    root_status = (
                        _optional_str(context["root_status"]) if context is not None else None
                    )
                    capture_pruned = (
                        not has_ledger
                        and root_status is not None
                        and root_status in TERMINAL_STATUSES
                    )
            capture_suppressed = (
                target.iteration is None
                and summary.status == "failed"
                and capture is None
                and not capture_pruned
            )
            payload_doc = _json_object(rec["payload"])
            raw_input: object | None = None
            if payload_doc is not None:
                wired = {
                    key: value for key, value in payload_doc.items() if key in _INPUT_PAYLOAD_KEYS
                }
                if wired:
                    raw_input = wired
            result_collect_truncated = (
                target_result is not None and truncation_marker(target_result)[0]
            ) or (summary.wf_collect_truncated is not None)
            raw_result = (
                None
                if target_result is None
                else _decode_result_value(target_result, node_id=job_id, step_key=target.step_key)
            )
            upstream: tuple[ResolvedInput, ...] = ()
            upstream_collect_truncated: set[JobId] = set()
            if include_upstream:
                manifest_rows = await conn.fetch(self._sql.parent_manifest, job_id)
                manifest = tuple(_parent_manifest_row_from_record(row) for row in manifest_rows)
                # The parent manifest stays zero-TOAST. When a byte budget
                # applies and legacy NULL-size rows appear within the bounded
                # hydration window, resolve only that bounded window's sizes
                # in PostgreSQL; any legacy row beyond the window stays NULL
                # and fails closed in _plan_parent_hydration.
                if max_parent_bytes is not None or max_total_bytes is not None:
                    size_window = (
                        _INLINE_PARENT_BATCH_SIZE
                        if max_parents is None
                        else min(max_parents, _INLINE_PARENT_BATCH_SIZE)
                    )
                    legacy_candidate_ids: list[JobId] = []
                    eligible_seen = 0
                    for row in manifest:
                        if row.status != "succeeded" or row.result_missing:
                            continue
                        if eligible_seen >= size_window:
                            break
                        eligible_seen += 1
                        if row.result_size_bytes is None:
                            legacy_candidate_ids.append(row.parent_id)
                    if legacy_candidate_ids:
                        size_rows = await conn.fetch(
                            self._diff_sql.result_sizes, legacy_candidate_ids
                        )
                        resolved_sizes = {
                            JobId(size_row["id"]): int(size_row["result_size_bytes"])
                            for size_row in size_rows
                            if size_row["result_size_bytes"] is not None
                        }
                        if resolved_sizes:
                            manifest = tuple(
                                replace(
                                    row,
                                    result_size_bytes=resolved_sizes.get(
                                        row.parent_id, row.result_size_bytes
                                    ),
                                )
                                for row in manifest
                            )
                plan, selected = _plan_parent_hydration(
                    manifest,
                    max_parents=max_parents,
                    max_parent_bytes=max_parent_bytes,
                    max_total_bytes=max_total_bytes,
                )
                selected_ids = [row.parent_id for row in selected]
                raw_by_id: dict[JobId, object] = {}
                for start in range(0, len(selected_ids), _INLINE_PARENT_BATCH_SIZE):
                    batch = selected_ids[start : start + _INLINE_PARENT_BATCH_SIZE]
                    rows = await conn.fetch(self._sql.hydrate_parents, batch)
                    for row in rows:
                        raw_by_id[JobId(row["id"])] = row["result"]
                resolved: list[ResolvedInput] = []
                for row, reason in plan:
                    if reason is not None:
                        resolved.append(
                            ResolvedInput(
                                parent_id=row.parent_id,
                                step_key=row.step_key,
                                status=row.status,
                                map_index=row.map_index,
                                result_size_bytes=row.result_size_bytes,
                                value=None,
                                omitted_reason=reason,
                            )
                        )
                        continue
                    raw_parent = raw_by_id.get(row.parent_id)
                    if raw_parent is None:
                        resolved.append(
                            ResolvedInput(
                                parent_id=row.parent_id,
                                step_key=row.step_key,
                                status=row.status,
                                map_index=row.map_index,
                                result_size_bytes=row.result_size_bytes,
                                value=None,
                                omitted_reason="result_expired",
                            )
                        )
                        continue
                    if truncation_marker(raw_parent)[0]:
                        upstream_collect_truncated.add(row.parent_id)
                    resolved.append(
                        ResolvedInput(
                            parent_id=row.parent_id,
                            step_key=row.step_key,
                            status=row.status,
                            map_index=row.map_index,
                            result_size_bytes=row.result_size_bytes,
                            value=_decode_result_value(
                                raw_parent,
                                node_id=row.parent_id,
                                step_key=row.step_key,
                            ),
                            omitted_reason=None,
                        )
                    )
                upstream = tuple(resolved)
        return _RawStepIO(
            summary=summary,
            workflow=workflow,
            input=raw_input,
            result=raw_result,
            capture=capture,
            capture_attempt=capture_attempt,
            capture_status=capture_status,
            capture_suppressed=capture_suppressed,
            capture_pruned=capture_pruned,
            upstream=upstream,
            result_collect_truncated=result_collect_truncated,
            upstream_collect_truncated=frozenset(upstream_collect_truncated),
        )

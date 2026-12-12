"""Dead-letter queue admin pages: browse open episodes, inspect one, act on it.

The page-level contract: the list and detail views are read-only and render on
every deployment, while redrive and discard are opt-in mutations. Redrive
carries a second gate (``TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE``) because re-queuing
failed work is not the same act as cancelling a job; discard only closes an
episode and never runs anything, so it rides the shared actions gate alone.

Every mutation delegates to the ``Backend`` dead-letter verbs. The domain
vocabulary -- refusal statuses, filter predicates, the cursor codec -- comes
from :mod:`taskq.dlq`, so this module maps outcomes onto HTTP and the audit
trail and never re-derives what a refusal is. The one rule it owns: a refusal
is reported as a refusal (a ``409`` naming the operator's correct next step),
never as a bare success redirect.
"""

from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import urlencode
from uuid import UUID

import structlog
from asyncpg.exceptions import UndefinedTableError
from fastapi import Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from jinja2 import Environment

from taskq._ids import new_uuid
from taskq.backend._protocol import JobRow
from taskq.dlq import (
    DEAD_LETTER_OWNER_KINDS,
    DEAD_LETTER_REASONS,
    WORKFLOW_RETRY_COMMAND_PLACEHOLDER,
    DeadLetterEntry,
    DeadLetterFilter,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveStatus,
    decode_dead_letter_cursor,
    parse_dead_letter_owner_kind,
    parse_dead_letter_reason,
    workflow_retry_command,
)
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web.admin._audit import (
    ACTION_DLQ_DISCARD,
    ACTION_DLQ_REDRIVE,
    TARGET_TYPE_DEAD_LETTER,
    principal_subject,
    record_admin_action_safe,
)
from taskq.web.admin._constants import parse_text_filter, reject_unknown_query_params
from taskq.web.admin._factory import (
    AdminRouter,
    get_admin_pool,
    get_backend,
    get_base_path,
    get_csrf_token,
    get_principal,
    get_read_backend,
    get_realtime_ctx,
    get_schema,
    get_settings,
    get_templates,
    refresh_admin_clock_offset,
    require_actions_enabled,
    require_dlq_redrive_enabled,
    validate_csrf,
)
from taskq.web.admin._pool_backend import AdminMutationBackend, AdminReadBackend

logger = structlog.get_logger("taskq.web.admin.dead_letters")

_PAGE_SIZE_DEFAULT = 50
_PAGE_SIZE_MAX = 200
_BULK_LIMIT_DEFAULT = 100
_BULK_LIMIT_MAX = 1000

_DLQ_NOT_INSTALLED_TEXT = (
    "The dead-letter queue is not installed in this schema: run taskq migrate up "
    "to add it (migration 01.00.48)."
)

# The filter fields the pages declare, and the parser that narrows each one, in
# the order the forms render them. The list query, the bulk form bodies, and
# the audit rows' criteria all derive from this one mapping, so a filter the UI
# offers is a filter the audit records. The GET inputs in dead_letters.html are
# the one manual sync point; its bulk hidden fields iterate this mapping's keys.
_FILTER_PARSERS: Mapping[str, Callable[[str | None], Any]] = {
    "actor": lambda value: parse_text_filter(value, "actor"),
    "queue": lambda value: parse_text_filter(value, "queue"),
    "error_class": lambda value: parse_text_filter(value, "error_class"),
    "dlq_reason": lambda value: _closed_choice(value, parse_dead_letter_reason, "dlq_reason"),
    "owner_kind": lambda value: _closed_choice(value, parse_dead_letter_owner_kind, "owner_kind"),
}

_FILTER_FIELDS: tuple[str, ...] = tuple(_FILTER_PARSERS)

# Every form field each bulk operation accepts. A typo in a filter name would
# otherwise be dropped by the parser and the operation would silently run
# against a wider set than the operator asked for; the fail-closed target
# contract refuses the submission instead.
_BULK_REDRIVE_FIELDS: frozenset[str] = frozenset(
    {"csrf_token", "confirm_all_open", "limit", *_FILTER_FIELDS}
)
_BULK_DISCARD_FIELDS: frozenset[str] = frozenset(
    {"csrf_token", "confirm_all_open", "limit", "reason", *_FILTER_FIELDS}
)

# The single-entry redrive refusals, keyed by the backend's closed vocabulary
# (``RedriveStatus``). Each names the operator's correct next step; a refusal
# that only said "no" would leave them guessing.
_REFUSAL_MESSAGES: dict[RedriveStatus, str] = {
    "not_open": (
        "This dead letter is already closed, so it cannot be redriven. "
        "Only open episodes are redrivable."
    ),
    "source_unavailable": (
        "The source job is missing from both jobs and jobs_archive (purged), so there is "
        "nothing to clone. Discard the episode to close it."
    ),
    "skipped_batch_member": (
        "This episode belongs to a batch. Its members are retried together by the batch "
        "owner, so re-enqueue the batch rather than redriving one member."
    ),
    "skipped_deadline_required": (
        "The source retries indefinitely and its deadline has already elapsed, so the "
        "redrive needs a new deadline budget: run "
        "taskq dlq redrive <dead_letter_id> --time-budget 30m."
    ),
    "skipped_singleton_active": (
        "An active singleton job for this actor blocks the redrive. Wait for it to finish, "
        "then redrive again."
    ),
}

_DISCARD_NOT_APPLIED = (
    "Nothing was discarded: no open episode matched that id (it does not exist, or it was "
    "already closed)."
)

_NO_BULK_TARGET = (
    "A bulk operation must name its target: set at least one filter "
    "(actor, queue, error class, reason, owner kind) or confirm that every open entry "
    "should be targeted."
)


@dataclass(frozen=True, slots=True)
class _RedriveSummary:
    """One bulk redrive's visible outcome: what landed and what was refused."""

    examined: int
    redriven: int
    refused: int
    refusals: tuple[tuple[str, int], ...]
    retry_commands: tuple[str, ...]
    action: Literal["redrive"] = "redrive"


@dataclass(frozen=True, slots=True)
class _DiscardSummary:
    """One bulk discard's visible outcome."""

    discarded: int
    action: Literal["discard"] = "discard"


@dataclass(frozen=True, slots=True)
class _ListView:
    """Everything the list template renders, read through one backend call."""

    entries: list[DeadLetterEntry]
    next_page_url: str | None
    installed: bool
    refresh_unavailable: bool = False


# ── input narrowing ────────────────────────────────────────────────────


def _text(value: object, field: str) -> str | None:
    """One form/query text value, blank normalized to ``None``.

    NUL bytes are refused by :func:`parse_text_filter` (the shared boundary
    guard every admin filter uses), so a poisoned value is a clean 400 rather
    than an opaque driver error.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise HTTPException(status_code=400, detail=f"{field} must be a text field")
    return value if value.strip() else None


def _filter_values(values: Mapping[str, object]) -> dict[str, str | None]:
    """Every declared filter field, read out of one query or form mapping."""
    return {field: _text(values.get(field), field) for field in _FILTER_FIELDS}


def _closed_choice[T](value: str | None, parse: Callable[[str], T], field: str) -> T | None:
    """Narrow a closed-set value through the domain parser that owns it."""
    if value is None:
        return None
    try:
        return parse(value)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{field}: {exc}") from exc


def _dead_letter_filter(values: Mapping[str, str | None]) -> DeadLetterFilter:
    """Build the filter the list and the bulk forms share.

    One parse for both surfaces: the rows the page shows and the set a bulk
    action targets are the same predicate set by construction.
    """
    return DeadLetterFilter(
        **{field: parse(values.get(field)) for field, parse in _FILTER_PARSERS.items()}
    )


def _filter_criteria(filters: DeadLetterFilter) -> dict[str, str]:
    """The non-empty predicates, as the audit row and the hidden form carry them."""
    criteria: dict[str, str | None] = {field: getattr(filters, field) for field in _FILTER_FIELDS}
    return {field: value for field, value in criteria.items() if value is not None}


def _bounded_int(raw: str | None, *, field: str, default: int, maximum: int) -> int:
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise HTTPException(
            status_code=400, detail=f"{field} must be an integer, got {raw!r}"
        ) from None
    if not 1 <= value <= maximum:
        raise HTTPException(
            status_code=400, detail=f"{field} must be between 1 and {maximum}, got {value}"
        )
    return value


def _replay_request_id(form: Mapping[str, object]) -> UUID | None:
    """The redrive form's idempotency token, validated at the route boundary.

    The rendered forms always submit a fresh UUID, so a replay of the same
    page (a double-click, a browser retry) is recognised by the backend and
    answers without cloning a second job. Direct callers that omit the field
    get ``None`` -- ``Backend.redrive_dead_letter`` documents that as legal
    (no replay detection) -- but a malformed value is refused here rather than
    reaching the backend, where it could only be dropped or crash.
    """
    raw = form.get("request_id")
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise HTTPException(status_code=400, detail="request_id must be a text field")
    text = raw.strip()
    if not text:
        return None
    try:
        return UUID(text)
    except ValueError:
        raise HTTPException(
            status_code=400, detail=f"request_id must be a UUID, got {text!r}"
        ) from None


def _reject_unknown_form_fields(form: Mapping[str, object], allowed: frozenset[str]) -> None:
    """Refuse form fields the operation does not declare.

    Mirrors :func:`taskq.web.admin._constants.reject_unknown_query_params`: a
    mistyped filter would be dropped by the parser and the bulk operation would
    run against a wider set than the operator asked for, so the submission
    fails closed instead.
    """
    unknown = sorted(set(form) - allowed)
    if unknown:
        raise HTTPException(
            status_code=400,
            detail=(
                f"unknown form field(s): {unknown!r}; accepted: {sorted(allowed)!r}. "
                "A field the operation does not declare is refused, never silently ignored."
            ),
        )


def _target_id(criteria: dict[str, str], *, all_open: bool) -> str:
    """The audit row's target: which open set the operation aimed at."""
    if all_open:
        return "all-open"
    return ",".join(f"{field}={value}" for field, value in criteria.items())


def _list_url(
    base_path: str, filters: DeadLetterFilter, *, limit: int, cursor: str | None = None
) -> str:
    """A page URL that carries the filters and the keyset cursor."""
    params = _filter_criteria(filters)
    params["limit"] = str(limit)
    if cursor is not None:
        params["cursor"] = cursor
    return f"{base_path}/dead-letters?{urlencode(params)}"


# ── outcome rendering ──────────────────────────────────────────────────


def _refusal_detail(outcome: RedriveOutcome, *, base_path: str, workflows_enabled: bool) -> str:
    """The 409 body for a hard refusal: what happened and what to do instead.

    ``workflows_enabled`` decides whether the workflow-owned episode names the
    run as a link target; with the workflow surface switched off the run id and
    the CLI retry stay (both are true), but the dead ``/workflows/...`` path is
    not offered.
    """
    if outcome.status == "skipped_workflow_owned":
        parts = [
            "This episode belongs to a workflow node, whose retry is owned by the workflow "
            "engine so its ledger claim and run state stay coherent."
        ]
        if outcome.flow_id is None:
            parts.append(
                f"Retry the node through the workflow engine: {WORKFLOW_RETRY_COMMAND_PLACEHOLDER}."
            )
            return " ".join(parts)
        parts.append(
            f"The run is at {base_path}/workflows/{outcome.flow_id}."
            if workflows_enabled
            else f"The run is {outcome.flow_id}."
        )
        command = workflow_retry_command(outcome.flow_id, outcome.step_key)
        if command is not None:
            parts.append(f"Retry the node with: {command}.")
        return " ".join(parts)
    return _REFUSAL_MESSAGES.get(
        outcome.status,
        f"The redrive was refused ({outcome.status}); the queue is unchanged.",
    )


def _redrive_summary(result: RedriveBatchResult) -> _RedriveSummary:
    refusals = Counter(outcome.status for outcome in result.outcomes if outcome.is_refusal)
    commands = sorted(
        {
            command
            for command in (
                workflow_retry_command(outcome.flow_id, outcome.step_key)
                for outcome in result.outcomes
            )
            if command is not None
        }
    )
    return _RedriveSummary(
        examined=len(result.outcomes),
        redriven=result.redriven,
        refused=sum(refusals.values()),
        refusals=tuple(sorted(refusals.items())),
        retry_commands=tuple(commands),
    )


def _bulk_failure_detail(action: str) -> str:
    verb = "redriven" if action == "redrive" else "discarded"
    return (
        f"The bulk {action} failed. Earlier batches may already have been {verb}, and this "
        "response cannot tell you how far it got: re-check the list before retrying. "
        "This failure was logged."
    )


# ── shared reads and renders ───────────────────────────────────────────


async def _read_list(
    backend: AdminReadBackend,
    filters: DeadLetterFilter,
    *,
    limit: int,
    cursor: str | None,
    base_path: str,
) -> _ListView:
    """Read one open page; ``installed=False`` on a pre-``01.00.48`` schema."""
    try:
        page = await backend.list_dead_letters(filters, limit=limit, cursor=cursor)
    except UndefinedTableError:
        logger.debug("dead-letter-entries-table-missing")
        return _ListView(entries=[], next_page_url=None, installed=False)
    next_page_url = (
        None
        if page.next_cursor is None
        else _list_url(base_path, filters, limit=limit, cursor=page.next_cursor)
    )
    return _ListView(entries=page.entries, next_page_url=next_page_url, installed=True)


async def _read_list_post_commit(
    backend: AdminReadBackend,
    filters: DeadLetterFilter,
    *,
    limit: int,
    base_path: str,
    action: Literal["redrive", "discard"],
) -> _ListView:
    """Re-read the list after a committed bulk mutation, degrading cleanly on 503.

    Once the bulk mutation has committed, a saturated admin read pool must not
    turn the completed action into a generic 503 failure response. Return a
    degraded view so the handler renders the exact committed summary alongside
    a reload prompt.
    """
    try:
        return await _read_list(backend, filters, limit=limit, cursor=None, base_path=base_path)
    except HTTPException as exc:
        if exc.status_code != 503:
            raise
        logger.warning(
            "admin-dlq-post-mutation-list-unavailable",
            action=action,
            detail=str(exc.detail)[:200],
        )
        return _ListView(
            entries=[],
            next_page_url=None,
            installed=True,
            refresh_unavailable=True,
        )


def _render_list(
    tmpl: Environment,
    *,
    view: _ListView,
    filter_values: dict[str, str],
    limit: int,
    bulk_limit: int,
    summary: _RedriveSummary | _DiscardSummary | None,
    realtime_ctx: tuple[str, str],
    csrf_token: str,
    settings: TaskQSettings,
    backend_configured: bool,
    refresh_list_url: str | None = None,
) -> HTMLResponse:
    if view.refresh_unavailable and not refresh_list_url:
        raise ValueError("refresh_list_url is required when rendering a degraded dead-letter list")
    realtime_mode, mode_label = realtime_ctx
    html = tmpl.get_template("dead_letters.html").render(
        entries=view.entries,
        filter_values=filter_values,
        limit=limit,
        bulk_limit=bulk_limit,
        page_limit_max=_PAGE_SIZE_MAX,
        next_page_url=view.next_page_url,
        dlq_installed=view.installed,
        dlq_not_installed_text=_DLQ_NOT_INSTALLED_TEXT,
        list_refresh_unavailable=view.refresh_unavailable,
        refresh_list_url=refresh_list_url,
        dlq_reasons=sorted(DEAD_LETTER_REASONS),
        owner_kinds=sorted(DEAD_LETTER_OWNER_KINDS),
        filter_fields=_FILTER_FIELDS,
        summary=summary,
        csrf_token=csrf_token,
        # A fresh idempotency token per rendered form: resubmitting the same
        # rendered page (a double-click, a browser retry) replays one request
        # id instead of cloning the job twice.
        new_request_id=new_uuid,
        admin_actions_enabled=settings.admin_actions_enabled,
        dlq_redrive_enabled=settings.admin_ui_allow_dlq_redrive,
        backend_configured=backend_configured,
        workflow_retry_command=workflow_retry_command,
        realtime_mode=realtime_mode,
        mode_label=mode_label,
        # These pages carry form input an operator types (filters, a discard
        # reason) and a one-shot bulk summary; a meta refresh would wipe both
        # mid-edit.
        suppress_refresh=True,
    )
    return HTMLResponse(content=html)


# ── routes ─────────────────────────────────────────────────────────────


def register(router: AdminRouter) -> None:
    """Attach the dead-letter pages and mutation routes to *router*."""

    @router.get("/dead-letters", response_class=HTMLResponse)
    async def dead_letters_page(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        request: Request,
        limit: str | None = None,
        cursor: str | None = None,
        backend: AdminReadBackend = Depends(get_read_backend),
        mutation_backend: AdminMutationBackend | None = Depends(get_backend),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        settings: TaskQSettings = Depends(get_settings),
        base_path: str = Depends(get_base_path),
    ) -> HTMLResponse:
        reject_unknown_query_params(request, (*_FILTER_FIELDS, "limit", "cursor"))
        filters = _dead_letter_filter(_filter_values(request.query_params))
        page_limit = _bounded_int(
            _text(limit, "limit"),
            field="limit",
            default=_PAGE_SIZE_DEFAULT,
            maximum=_PAGE_SIZE_MAX,
        )
        if cursor is not None:
            try:
                decode_dead_letter_cursor(cursor)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=f"cursor: {exc}") from exc

        view = await _read_list(
            backend, filters, limit=page_limit, cursor=cursor, base_path=base_path
        )
        return _render_list(
            tmpl,
            view=view,
            filter_values=_filter_criteria(filters),
            limit=page_limit,
            # The bulk default is independent of the GET default; a larger
            # explicit page bound remains a valid bulk bound.
            bulk_limit=max(page_limit, _BULK_LIMIT_DEFAULT),
            summary=None,
            realtime_ctx=realtime_ctx,
            csrf_token=csrf_token,
            settings=settings,
            backend_configured=mutation_backend is not None,
        )

    @router.get("/dead-letters/{dead_letter_id}", response_class=HTMLResponse)
    async def dead_letter_detail(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        dead_letter_id: UUID,
        backend: AdminReadBackend = Depends(get_read_backend),
        mutation_backend: AdminMutationBackend | None = Depends(get_backend),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        installed = True
        entry: DeadLetterEntry | None = None
        source: JobRow | None = None
        try:
            entry = await backend.get_dead_letter(dead_letter_id)
            if entry is not None:
                # get() falls back to jobs_archive, so a pruned source still
                # reads here when the archive tier kept it; None means both
                # tiers are gone -- the condition the source_unavailable banner
                # names.
                source = await backend.get(entry.source_job_id)
        except UndefinedTableError:
            logger.debug("dead-letter-entries-table-missing")
            installed = False

        if installed and entry is None:
            raise HTTPException(status_code=404, detail=f"Dead letter {dead_letter_id} not found")

        realtime_mode, mode_label = realtime_ctx
        html = tmpl.get_template("dead_letter_detail.html").render(
            entry=entry,
            source=source,
            source_unavailable=installed and entry is not None and source is None,
            workflow_retry_command=(
                None if entry is None else workflow_retry_command(entry.flow_id, entry.step_key)
            ),
            dlq_installed=installed,
            dlq_not_installed_text=_DLQ_NOT_INSTALLED_TEXT,
            csrf_token=csrf_token,
            # The redrive form's idempotency token, minted per render so a
            # resubmitted page replays one request id rather than cloning twice.
            new_request_id=new_uuid,
            admin_actions_enabled=settings.admin_actions_enabled,
            dlq_redrive_enabled=settings.admin_ui_allow_dlq_redrive,
            backend_configured=mutation_backend is not None,
            realtime_mode=realtime_mode,
            mode_label=mode_label,
            suppress_refresh=True,
        )
        return HTMLResponse(content=html)

    @router.post("/dead-letters/{dead_letter_id}/redrive")
    async def dead_letter_redrive(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        dead_letter_id: UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _redrive_gate: None = Depends(require_dlq_redrive_enabled),
        _csrf: None = Depends(validate_csrf),
        backend: AdminMutationBackend | None = Depends(get_backend),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )
        request_id = _replay_request_id(await request.form())

        outcome = await backend.redrive_dead_letter(
            dead_letter_id, request_id=request_id, actor_by=principal_subject(principal)
        )
        if outcome.status == "not_found":
            raise HTTPException(status_code=404, detail=f"Dead letter {dead_letter_id} not found")
        if outcome.status == "redriven":
            audit_detail: dict[str, Any] = {"status": outcome.status}
            if outcome.redriven_job_id is not None:
                audit_detail["redriven_job_id"] = str(outcome.redriven_job_id)
            await record_admin_action_safe(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_DLQ_REDRIVE,
                target_type=TARGET_TYPE_DEAD_LETTER,
                target_id=str(dead_letter_id),
                detail=audit_detail,
            )
            return RedirectResponse(
                url=f"{base_path}/dead-letters/{dead_letter_id}", status_code=303
            )
        if outcome.status == "already_redriven":
            # Nothing landed in this call, so there is nothing new to audit: the
            # row and its linkage belong to the request that actually redrove it.
            return RedirectResponse(
                url=f"{base_path}/dead-letters/{dead_letter_id}", status_code=303
            )
        # Every other status is a hard refusal: the source and the entry are
        # untouched, so no success audit row is written and the operator is
        # told which verb owns the row instead.
        raise HTTPException(
            status_code=409,
            detail=_refusal_detail(
                outcome, base_path=base_path, workflows_enabled=router.workflows_enabled
            ),
        )

    @router.post("/dead-letters/{dead_letter_id}/discard")
    async def dead_letter_discard(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        dead_letter_id: UUID,
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        backend: AdminMutationBackend | None = Depends(get_backend),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
    ) -> RedirectResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )
        reason = _discard_reason(await request.form())

        result = await backend.discard_dead_letters(
            [dead_letter_id], reason=reason, actor_by=principal_subject(principal)
        )
        if result.discarded == 0:
            raise HTTPException(status_code=409, detail=_DISCARD_NOT_APPLIED)

        await record_admin_action_safe(
            pool,
            schema=schema,
            principal=principal,
            action=ACTION_DLQ_DISCARD,
            target_type=TARGET_TYPE_DEAD_LETTER,
            target_id=str(dead_letter_id),
            reason=reason,
        )
        return RedirectResponse(url=f"{base_path}/dead-letters/{dead_letter_id}", status_code=303)

    @router.post("/dead-letters/redrive", response_class=HTMLResponse)
    async def dead_letters_redrive_bulk(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _redrive_gate: None = Depends(require_dlq_redrive_enabled),
        _csrf: None = Depends(validate_csrf),
        backend: AdminMutationBackend | None = Depends(get_backend),
        read_backend: AdminReadBackend = Depends(get_read_backend),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )
        filters, all_open, limit = _bulk_target(await request.form(), _BULK_REDRIVE_FIELDS)

        try:
            result = await backend.redrive_dead_letters(
                filters, limit=limit, actor_by=principal_subject(principal)
            )
        except Exception as exc:
            await _record_bulk_failure(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_DLQ_REDRIVE,
                filters=filters,
                all_open=all_open,
                limit=limit,
                log_event="admin-dlq-bulk-redrive-failed",
                error=exc,
            )
            headers = dict(exc.headers) if isinstance(exc, HTTPException) and exc.headers else None
            raise HTTPException(
                status_code=503,
                detail=_bulk_failure_detail("redrive"),
                headers=headers,
            ) from exc

        summary = _redrive_summary(result)
        if summary.redriven:
            await _record_bulk_audit(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_DLQ_REDRIVE,
                filters=filters,
                all_open=all_open,
                detail={
                    "limit": limit,
                    "examined": summary.examined,
                    "redriven": summary.redriven,
                    "refused": dict(summary.refusals),
                },
            )
        # The bulk bound is deliberately wider than the browsable page cap.
        # Keep the response's filter controls and cursor links valid for GET.
        page_limit = min(limit, _PAGE_SIZE_MAX)
        view = await _read_list_post_commit(
            read_backend,
            filters,
            limit=page_limit,
            base_path=base_path,
            action="redrive",
        )
        if not view.refresh_unavailable:
            # The response renders entered-at ages, and the router-level
            # dependency skips POST: refresh this app's offset here, before the
            # render.
            await refresh_admin_clock_offset(request, pool)
        return _render_list(
            tmpl,
            view=view,
            filter_values=_filter_criteria(filters),
            limit=page_limit,
            bulk_limit=limit,
            summary=summary,
            realtime_ctx=realtime_ctx,
            csrf_token=csrf_token,
            settings=settings,
            backend_configured=True,
            refresh_list_url=(
                _list_url(base_path, filters, limit=page_limit)
                if view.refresh_unavailable
                else None
            ),
        )

    @router.post("/dead-letters/discard", response_class=HTMLResponse)
    async def dead_letters_discard_bulk(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        request: Request,
        _actions: None = Depends(require_actions_enabled),
        _csrf: None = Depends(validate_csrf),
        backend: AdminMutationBackend | None = Depends(get_backend),
        read_backend: AdminReadBackend = Depends(get_read_backend),
        pool: BoundedPool = Depends(get_admin_pool),
        schema: str = Depends(get_schema),
        base_path: str = Depends(get_base_path),
        principal: Any = Depends(get_principal),
        tmpl: Environment = Depends(get_templates),
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
        csrf_token: str = Depends(get_csrf_token),
        settings: TaskQSettings = Depends(get_settings),
    ) -> HTMLResponse:
        if backend is None:
            raise HTTPException(
                status_code=503, detail="Backend not configured for admin operations"
            )
        form = await request.form()
        filters, all_open, limit = _bulk_target(form, _BULK_DISCARD_FIELDS)
        reason = _discard_reason(form)

        try:
            result = await backend.discard_dead_letters(
                filters, reason=reason, actor_by=principal_subject(principal), limit=limit
            )
        except Exception as exc:
            await _record_bulk_failure(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_DLQ_DISCARD,
                filters=filters,
                all_open=all_open,
                limit=limit,
                reason=reason,
                log_event="admin-dlq-bulk-discard-failed",
                error=exc,
            )
            headers = dict(exc.headers) if isinstance(exc, HTTPException) and exc.headers else None
            raise HTTPException(
                status_code=503,
                detail=_bulk_failure_detail("discard"),
                headers=headers,
            ) from exc

        if result.discarded:
            await _record_bulk_audit(
                pool,
                schema=schema,
                principal=principal,
                action=ACTION_DLQ_DISCARD,
                filters=filters,
                all_open=all_open,
                reason=reason,
                detail={"limit": limit, "discarded": result.discarded},
            )
        page_limit = min(limit, _PAGE_SIZE_MAX)
        view = await _read_list_post_commit(
            read_backend,
            filters,
            limit=page_limit,
            base_path=base_path,
            action="discard",
        )
        if not view.refresh_unavailable:
            # The response renders entered-at ages, and the router-level
            # dependency skips POST: refresh this app's offset here, before the
            # render.
            await refresh_admin_clock_offset(request, pool)
        return _render_list(
            tmpl,
            view=view,
            filter_values=_filter_criteria(filters),
            limit=page_limit,
            bulk_limit=limit,
            summary=_DiscardSummary(discarded=result.discarded),
            realtime_ctx=realtime_ctx,
            csrf_token=csrf_token,
            settings=settings,
            backend_configured=True,
            refresh_list_url=(
                _list_url(base_path, filters, limit=page_limit)
                if view.refresh_unavailable
                else None
            ),
        )


# ── bulk helpers (module level: the handlers stay one story each) ───────


def _bulk_target(
    form: Mapping[str, object], allowed: frozenset[str]
) -> tuple[DeadLetterFilter, bool, int]:
    """Parse and fail-closed-validate a bulk operation's target.

    The target is either at least one filter predicate or the explicit all-open
    confirmation (the UI's twin of the CLI's ``--all``). Anything else --
    including an undeclared field -- is refused before the backend is invoked,
    so a typo can never widen a bulk operation into an unfiltered sweep.
    """
    _reject_unknown_form_fields(form, allowed)
    # HTML checkboxes omit an unchecked control and send this exact value when
    # checked. Other values (notably a form serializer's "false") are not
    # consent to widen the operation beyond its filters.
    all_open = _text(form.get("confirm_all_open"), "confirm_all_open") == "on"
    # The all-open confirmation names its own target ("every open entry,
    # ignoring the page's filters"), so it replaces the submitted filters
    # rather than combining with them: a checkbox that said "ignore filters"
    # while the filters still narrowed the sweep would be a lie in the form.
    filters = _dead_letter_filter({} if all_open else _filter_values(form))
    if not all_open and not filters.has_predicates():
        raise HTTPException(status_code=400, detail=_NO_BULK_TARGET)
    limit = _bounded_int(
        _text(form.get("limit"), "limit"),
        field="limit",
        default=_BULK_LIMIT_DEFAULT,
        maximum=_BULK_LIMIT_MAX,
    )
    return filters, all_open, limit


def _discard_reason(form: Mapping[str, object]) -> str:
    """The operator's required reason for closing an episode.

    Blank is a 422 (there would be nothing attributable to record); a NUL byte
    is the shared boundary guard's clean 400. Every closed entry carries this
    text, so an empty one would make the closure unattributable.
    """
    raw = form.get("reason")
    if not isinstance(raw, str) or not raw.strip():
        raise HTTPException(
            status_code=422,
            detail=(
                "A reason is required to discard a dead letter: it is recorded on the "
                "closed entry and in the audit trail."
            ),
        )
    reason = raw.strip()
    parse_text_filter(reason, "reason")
    return reason


async def _record_bulk_audit(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    action: str,
    filters: DeadLetterFilter,
    all_open: bool,
    detail: dict[str, Any],
    reason: str | None = None,
) -> None:
    """One summary row per bulk operation, carrying the target it ran against.

    Post-commit by construction (each backend batch commits itself), so the row
    rides ``record_admin_action_safe``: an audit insert failure logs and counts,
    it never reports the already-committed mutation as failed.
    """
    criteria = _filter_criteria(filters)
    await record_admin_action_safe(
        pool,
        schema=schema,
        principal=principal,
        action=action,
        target_type=TARGET_TYPE_DEAD_LETTER,
        target_id=_target_id(criteria, all_open=all_open),
        reason=reason,
        detail={"filters": criteria, "all_open": all_open, **detail},
    )


async def _record_bulk_failure(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    action: str,
    filters: DeadLetterFilter,
    all_open: bool,
    limit: int,
    log_event: str,
    error: BaseException,
    reason: str | None = None,
) -> None:
    """Record a bulk failure truthfully, with no fabricated counts.

    The backend commits bounded batches non-atomically, and a failure can land
    before the first write (an initial checkout or statement error) or between
    batches. This call cannot tell which: it holds only the request context
    and the error type, so it records exactly those. The counters are
    deliberately absent and the status says ``failed_unknown`` -- asserting
    that earlier batches landed would be a guess, and an invented count would
    be worse.
    """
    logger.warning(
        log_event,
        action=action,
        target_id=_target_id(_filter_criteria(filters), all_open=all_open),
        limit=limit,
        error_type=type(error).__name__,
        error=str(error)[:200],
    )
    await _record_bulk_audit(
        pool,
        schema=schema,
        principal=principal,
        action=action,
        filters=filters,
        all_open=all_open,
        reason=reason,
        detail={"limit": limit, "status": "failed_unknown", "error_type": type(error).__name__},
    )

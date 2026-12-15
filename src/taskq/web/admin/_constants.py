"""Shared constants for the admin package's list pages and SSE streams."""

from collections.abc import Collection, Mapping
from datetime import datetime, timedelta

from fastapi import HTTPException, Request

from taskq._json import check_no_nul_str
from taskq._timestamps import parse_iso_utc
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import (
    _MAX_TAG_LENGTH,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the enqueue-side tag length contract rather than redefining a drifting copy of it.
)
from taskq.insights import INSIGHTS_WINDOWS

# The status closed sets are the state machine's own (statemachine.py is
# their single home and the prune sweep's archive encoding): deriving them
# here, never hand-copying the string sets, means a status added to the
# machine follows without this module's copy drifting out from under the
# admin pages' filters.
_TERMINAL_STATUSES: frozenset[str] = TERMINAL_STATUSES
_ACTIVE_STATUSES: frozenset[str] = ACTIVE_STATUSES
_ALL_STATUSES: frozenset[str] = _TERMINAL_STATUSES | _ACTIVE_STATUSES
_PAGE_SIZE: int = 50
_FETCH_SIZE: int = _PAGE_SIZE + 1

#: Consecutive LISTEN/poll failures before an admin SSE stream terminates
#: instead of spinning indefinitely on keepalives while holding its SSE
#: slot. One shared bound for every admin stream tail (the state feed's
#: LISTEN reconnects, the flow progress listener, the run stream's bounded
#: polls) — the "how long do we keep a degraded stream alive" policy is one
#: decision, not three that drift apart.
MAX_STREAM_CONSECUTIVE_FAILURES: int = 3

# ── The one source for the status colors ────────────────────────────────
# Both renderers of a status's color read these: the server (job_card's
# ``status_badge`` macro, via the Jinja globals the factory registers) and
# the client (admin.js derives its STATUS_COLORS / CHIP_COLORS /
# BADGE_CLASSES maps from the JSON blob _base.html emits). Four
# hand-maintained copies - three in admin.js, one in the macro - drifted
# exactly the way copies do; a status whose chip the JS knows but the
# server does not renders two different colors on one page. A new status
# gains an entry here or nowhere.
STATUS_CHIP_CLASSES: dict[str, str] = {
    "pending": "bg-gray-100 text-gray-700 dark:bg-gray-700 dark:text-gray-300",
    "scheduled": "bg-purple-100 text-purple-700 dark:bg-purple-900 dark:text-purple-300",
    "running": "bg-yellow-100 text-yellow-700 dark:bg-yellow-900 dark:text-yellow-300",
    "succeeded": "bg-green-100 text-green-700 dark:bg-green-900 dark:text-green-300",
    "failed": "bg-red-100 text-red-700 dark:bg-red-900 dark:text-red-300",
    "cancelled": "bg-orange-100 text-orange-700 dark:bg-orange-900 dark:text-orange-300",
    "crashed": "bg-red-100 text-red-700 dark:bg-red-900 dark:text-red-300",
    "abandoned": "bg-gray-100 text-gray-500 dark:bg-gray-800 dark:text-gray-400",
    # skipped is a workflow node status (not a job state-machine member):
    # informational — the branch that did not run — so it reads sky,
    # distinct from failed's red and pending's gray.
    "skipped": "bg-sky-100 text-sky-700 dark:bg-sky-900 dark:text-sky-300",
}

STATUS_TEXT_CLASSES: dict[str, str] = {
    "pending": "text-gray-600 dark:text-gray-400",
    "scheduled": "text-purple-600 dark:text-purple-400",
    "running": "text-yellow-600 dark:text-yellow-400",
    "succeeded": "text-green-600 dark:text-green-400",
    "failed": "text-red-600 dark:text-red-400",
    "cancelled": "text-orange-600 dark:text-orange-400",
    "crashed": "text-red-600 dark:text-red-400",
    "abandoned": "text-gray-500 dark:text-gray-500",
    "skipped": "text-sky-600 dark:text-sky-400",
}

# The badge chip's structural classes, prefixed to the status's color set
# wherever a status renders as a rounded badge (the macro and the JS map
# derive identically from it).
BADGE_CHIP_BASE: str = "inline-flex items-center px-2 py-0.5 rounded-full text-xs font-medium "


#: The insights window the fleet views open on when the operator has not
#: picked one: the recency view, not the whole retained history (the module
#: deliberately has no all-time entry, because on hypertables all-time is the
#: archive retention).
DEFAULT_INSIGHTS_WINDOW: str = "24h"


def resolve_insights_window(raw: str) -> timedelta:
    """Resolve an insights window selector to a duration; 400s on unknown values.

    Anything the fleet views accept must name a window in
    :data:`~taskq.insights.INSIGHTS_WINDOWS`: a typo that silently fell back to
    a default would show an operator one recency view while the URL claimed
    another, the wrong-but-plausible answer rather than a clean input error
    (the same closed-set treatment :func:`parse_job_statuses` gives status
    filters). Shared here rather than per route because ``/insights`` and
    ``/api/fleet`` read the same window from the same closed set.
    """
    try:
        return INSIGHTS_WINDOWS[raw]
    except KeyError:
        raise HTTPException(
            status_code=400,
            detail=(f"unknown insights window: {raw!r}; allowed: {', '.join(INSIGHTS_WINDOWS)}"),
        ) from None


def parse_job_statuses(raw: list[str], *, default: list[str] | None = None) -> list[str]:
    """Validate and return the requested status list; raises HTTPException on bad input.

    When *raw* is empty, returns *default* (or all terminal statuses when
    *default* is ``None``). Values outside the closed set are rejected;
    what survives is deduplicated in first-occurrence order, which alone
    bounds the returned list to the set's 8 members however long *raw* is.
    """
    invalid = [s for s in raw if s not in _ALL_STATUSES]
    if invalid:
        raise HTTPException(
            status_code=400,
            detail=f"invalid status value(s): {invalid!r}; allowed: {sorted(_ALL_STATUSES)!r}",
        )
    if not raw:
        return default if default is not None else sorted(_TERMINAL_STATUSES)
    seen: set[str] = set()
    deduped: list[str] = []
    for s in raw:
        if s not in seen:
            seen.add(s)
            deduped.append(s)
    return deduped


def parse_text_filter(raw: str | None, what: str) -> str | None:
    """Validate a scalar text filter; raises HTTPException on a NUL.

    Every admin list filter is bound as a ``text`` parameter, and
    PostgreSQL rejects a NUL in a ``text`` value with
    ``CharacterNotInRepertoireError`` (SQLSTATE 22021), an opaque 500
    from deep inside the driver. This is the admin-route counterpart of
    the client path's ``JobFilter``/``EnqueueArgs`` NUL guards
    (:func:`taskq._json.check_no_nul_str`): reject at parse time with a
    clean 400 instead. *raw* is returned unchanged (``None`` included) ,
    blank-normalization stays each route's own concern.
    """
    if raw is None:
        return None
    try:
        check_no_nul_str(raw, what=what)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return raw


def parse_time_filter(raw: str | None, what: str) -> datetime | None:
    """Parse an optional absolute ISO-8601 timestamp filter into a UTC datetime.

    The admin jobs list binds ``time_from``/``time_to`` against
    ``$n::timestamptz`` parameters, and asyncpg's timestamptz encoder accepts
    only ``datetime`` instances; binding the raw query string would surface as
    an opaque 500 DataError. This helper delegates to :func:`parse_iso_utc` and
    raises HTTP 400 on malformed values. ``None`` or blank/whitespace-only
    values return ``None`` (a submitted-but-empty form field clears the filter).
    The result is always timezone-aware UTC so every bind uses the same zone
    regardless of the server's local timezone.
    """
    if raw is None or not raw.strip():
        return None
    try:
        return parse_iso_utc(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"{what} is not a valid ISO 8601 timestamp: {raw!r}",
        ) from exc


def parse_cursor_timestamp(raw: str, name: str) -> datetime:
    """Parse a required ISO-8601 cursor timestamp into a UTC datetime.

    Unlike :func:`parse_time_filter`, a cursor component has already passed
    presence and pairing checks and must never normalize blank or
    whitespace-only strings to ``None`` (which would silently reset pagination
    to page 1). Raises HTTP 400 on blank, whitespace-only, or malformed values.
    """
    if not raw.strip():
        raise HTTPException(
            status_code=400,
            detail=f"{name} is not a valid ISO 8601 timestamp: {raw!r}",
        )
    try:
        return parse_iso_utc(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"{name} is not a valid ISO 8601 timestamp: {raw!r}",
        ) from exc


def parse_job_tags(raw: str | None) -> list[str] | None:
    """Parse the comma-joined ``tags`` filter; raises HTTPException on bad input.

    Returns ``None`` when *raw* is empty/absent (no filter). Items are
    stripped and deduplicated (first-occurrence order) and each item is
    capped at the enqueue-side ``_MAX_TAG_LENGTH``, the stored tags can
    never exceed it, so a longer filter term can never match anything.
    There is deliberately no cap on the item *count*: the parse is O(n)
    over a query string the URL length already bounds and the ``text[]``
    bind is flat, so a cap would only make a legitimate wide overlap
    query unexpressible. A NUL in an item is rejected here because the
    list is bound as ``text[]``, the same SQLSTATE-22021 class
    :func:`parse_text_filter` guards for scalar filters.
    """
    if not raw:
        return None
    items = [t.strip() for t in raw.split(",") if t.strip()]
    for t in items:
        if len(t) > _MAX_TAG_LENGTH:
            raise HTTPException(
                status_code=400,
                detail=f"tag filter exceeds {_MAX_TAG_LENGTH} characters: {t[:64]!r}…",
            )
        try:
            check_no_nul_str(t, what="tag filter item")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    seen: set[str] = set()
    deduped: list[str] = []
    for t in items:
        if t not in seen:
            seen.add(t)
            deduped.append(t)
    return deduped or None


def reject_unknown_query_params(request: Request, allowed: Collection[str]) -> None:
    """Refuse query parameters the page does not declare with a clean 400.

    FastAPI drops undeclared query parameters, so a mistyped filter
    (``actr`` typed for ``actor``) would otherwise render the page
    200-UNFILTERED: the operator's ask silently ignored, and the
    unfiltered render read as the answer to it. The admin pages refuse
    instead -- the same
    clean-400 contract the declared filters' own parsers serve -- naming
    the offending keys and what the page accepts.
    """
    unknown = sorted(set(request.query_params) - set(allowed))
    if unknown:
        raise HTTPException(
            status_code=400,
            detail=(
                f"unknown filter parameter(s): {unknown!r}; accepted: "
                f"{sorted(allowed)!r}. A filter the page does not declare is "
                "refused, never silently ignored."
            ),
        )


def reject_unknown_form_fields(form: Mapping[str, object], allowed: Collection[str]) -> None:
    """Refuse form fields the operation does not declare.

    The POST twin of :func:`reject_unknown_query_params`: a mistyped field
    would be dropped by the parser and the mutation would run against a wider
    target than the operator submitted, so the submission fails closed instead.
    """
    unknown = sorted(set(form) - set(allowed))
    if unknown:
        raise HTTPException(
            status_code=400,
            detail=(
                f"unknown form field(s): {unknown!r}; accepted: {sorted(allowed)!r}. "
                "A field the operation does not declare is refused, never silently ignored."
            ),
        )


def form_text(value: object, field: str) -> str | None:
    """One form or query text value, blank normalized to ``None``.

    The NUL half of the boundary guard is :func:`parse_text_filter`'s, at each
    field's own parse site; this only refuses a non-text value (a file upload,
    a repeated control) that no text filter can mean.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise HTTPException(status_code=400, detail=f"{field} must be a text field")
    return value if value.strip() else None

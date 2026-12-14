"""Operator bulk cancel: the review target, its confirmation digest, and its audit row.

The admin's ``/jobs/bulk-cancel`` pair is a review-then-write surface, so the
two halves have to agree exactly about which jobs they mean. This module owns
that agreement:

* :func:`parse_bulk_cancel_target` turns the jobs list's filter query into the
  :class:`~taskq.backend._protocol.JobFilter` the write will run with, and
  reports which of the list's filters it had to drop. A bulk cancel can only
  promise the operands the write predicate understands; anything else would
  silently widen the target, so the dropped ones are named on the review page
  instead of being applied or ignored in silence.
* The population agreement itself is a ``Backend`` contract
  (:meth:`~taskq.backend._protocol.Backend.list_cancel_candidates`): the
  review and the POST both probe the configured backend at ``max + 1``, so
  the number the page shows and the write it authorises describe one
  population out of one store.
* :func:`bulk_cancel_review_digest` and :func:`parse_reviewed_digest` bind
  the confirmation to the exact reviewed set. A count cannot: queue churn
  can swap one reviewed job for another matching one while the count stays
  identical, so the confirmation carries a digest of the reviewed eligible
  ids and the POST re-derives it from its own probe before writing. The
  digest is a consistency check on the reviewed set, not a replacement for
  CSRF or authorization.
* :func:`record_bulk_cancel_summary` and :func:`record_bulk_cancel_failure`
  write the one ``admin_audit`` row a bulk run leaves: a summary against
  ``job_set``, never a fabricated per-job count.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, cast
from uuid import UUID

from fastapi import HTTPException

from taskq.audit import ACTION_JOB_BULK_CANCEL, TARGET_TYPE_JOB_SET
from taskq.backend._protocol import BulkCancelResult, IdentityKey, JobFilter, JobStatus
from taskq.web._pool import BoundedPool
from taskq.web.admin._audit import record_admin_action_safe
from taskq.web.admin._constants import (
    parse_job_statuses,
    parse_job_tags,
    parse_text_filter,
)

__all__ = [
    "BULK_CANCEL_DROPPED_LABELS",
    "BULK_CANCEL_FILTER_PARAMS",
    "BULK_CANCEL_FORM_FIELDS",
    "BULK_CANCEL_MAPPED_PARAMS",
    "BulkCancelTarget",
    "bulk_cancel_review_digest",
    "parse_bulk_cancel_target",
    "parse_reviewed_digest",
    "record_bulk_cancel_failure",
    "record_bulk_cancel_summary",
]

#: The jobs-list filters a bulk cancel carries into its write predicate.
BULK_CANCEL_MAPPED_PARAMS: Final[tuple[str, ...]] = ("queue", "status", "identity_key", "tags")

#: The jobs-list filters a bulk cancel cannot express, with the label the
#: review page names them by. They are carried from ``/jobs`` for exactly one
#: reason: to tell the operator what the review page is leaving out.
BULK_CANCEL_DROPPED_LABELS: Final[dict[str, str]] = {
    "actor": "Actor",
    "error_class": "Error class",
    "fairness_key": "Fairness key",
    "search": "Search",
    "time_from": "Created from",
    "time_range": "Time range",
    "time_to": "Created to",
}

#: Every query parameter the review page declares: the tab it refuses, the
#: mapped operands, and the dropped filters it names.
BULK_CANCEL_FILTER_PARAMS: Final[tuple[str, ...]] = (
    "tab",
    *BULK_CANCEL_MAPPED_PARAMS,
    *BULK_CANCEL_DROPPED_LABELS,
)

#: The only form fields a bulk-cancel POST may carry. A field outside this set
#: would be dropped by the parser, so the run would target a wider set than the
#: operator submitted; the route refuses it instead.
BULK_CANCEL_FORM_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "csrf_token",
        "confirm",
        "reviewed_digest",
        "reason",
        *BULK_CANCEL_MAPPED_PARAMS,
        *BULK_CANCEL_DROPPED_LABELS,
    }
)

#: A sha256 hex digest, the only shape the reviewed-set field may carry.
_REVIEW_DIGEST: Final = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class BulkCancelTarget:
    """What a bulk cancel was asked to cancel, and what it had to leave out."""

    job_filter: JobFilter
    """The filter the write runs with: only the mapped operands."""

    operands: tuple[tuple[str, str], ...]
    """The mapped operands as ``(parameter, value)``, one pair per form value.

    The review page's hidden inputs and its back link carry these pairs plus
    :attr:`dropped_operands`, so the confirmed form and the write describe one
    filter while retaining the widening's context.
    """

    dropped: tuple[tuple[str, str], ...]
    """The submitted filters this surface cannot express, ``(label, value)``."""

    dropped_operands: tuple[tuple[str, str], ...]
    """The dropped filters as their original ``(parameter, value)`` pairs.

    These travel through confirmation and the back link as context only. They
    never enter :attr:`job_filter` or the write predicate.
    """

    @property
    def predicates(self) -> tuple[tuple[str, str], ...]:
        """The mapped operands labelled for display."""
        return tuple((_OPERAND_LABELS[param], value) for param, value in self.operands)

    @property
    def audit_predicates(self) -> dict[str, str | list[str]]:
        """The target for audit, preserving every repeated status operand."""
        grouped: dict[str, str | list[str]] = {}
        for label, value in self.predicates:
            existing = grouped.get(label)
            if existing is None:
                grouped[label] = value
            elif isinstance(existing, list):
                existing.append(value)
            else:
                grouped[label] = [existing, value]
        return grouped

    @property
    def target_id(self) -> str:
        """The audit row's target: which job set the run aimed at."""
        return ",".join(f"{label}={value}" for label, value in self.predicates)


#: How the review page and the audit row name each mapped operand.
_OPERAND_LABELS: Final[dict[str, str]] = {
    "queue": "Queue",
    "status": "Status",
    "identity_key": "Identity key",
    "tags": "Tags (any of)",
}


def parse_bulk_cancel_target(
    values: Mapping[str, str],
    statuses: Sequence[str],
) -> BulkCancelTarget:
    """Resolve the jobs-list filter to the bulk cancel's write target.

    *values* holds the scalar filter fields as submitted (``queue``,
    ``identity_key``, ``tags``, the dropped ones) and *statuses* the repeated
    ``status`` values. Fails closed with ``400`` when nothing the write
    understands was submitted: an empty filter would cancel the deployment.

    An absent ``status`` is deliberately NOT the jobs list's implicit default.
    The list's default is a rendering convenience (show live work when the
    operator chose no status), not a choice anyone made, and treating it as a
    predicate would let a review page cancel a status set the operator never
    picked.
    """
    queue = parse_text_filter(values.get("queue"), "queue") or None
    identity_key = parse_text_filter(values.get("identity_key"), "identity_key") or None
    tags = parse_job_tags(values.get("tags"))
    # Explicit statuses only: an empty tuple means "no status predicate", which
    # the write eligibility predicate already narrows to the cancellable states.
    # The cast is the closed-set parser's guarantee narrowed once here:
    # parse_job_statuses rejects anything outside the state machine's statuses.
    explicit_statuses = tuple(
        cast("list[JobStatus]", parse_job_statuses(list(statuses), default=[]))
    )

    job_filter = JobFilter(
        queue=queue,
        status=explicit_statuses or None,
        # parse_text_filter is the operator's own identity key text; IdentityKey
        # is the protocol's nominal type for it, declared here rather than
        # trusted from the route.
        identity_key=IdentityKey(identity_key) if identity_key is not None else None,
        tags=tuple(tags) if tags else None,
    )
    if not job_filter.has_predicates():
        raise _empty_target_error(values)

    operands: list[tuple[str, str]] = []
    if queue is not None:
        operands.append(("queue", queue))
    # One pair per status: the review page posts them as repeated fields, the
    # same shape the jobs list's status combobox submits.
    operands.extend(("status", status) for status in explicit_statuses)
    if identity_key is not None:
        operands.append(("identity_key", identity_key))
    if tags:
        operands.append(("tags", ",".join(tags)))

    dropped: list[tuple[str, str]] = []
    dropped_operands: list[tuple[str, str]] = []
    for name, label in BULK_CANCEL_DROPPED_LABELS.items():
        raw = values.get(name)
        if raw is None or not raw.strip():
            continue
        # Displayed only, never bound to SQL; the NUL guard is the same
        # boundary check every other admin text filter runs.
        value = (parse_text_filter(raw, name) or "").strip()
        dropped.append((label, value))
        dropped_operands.append((name, value))
    return BulkCancelTarget(
        job_filter=job_filter,
        operands=tuple(operands),
        dropped=tuple(dropped),
        dropped_operands=tuple(dropped_operands),
    )


def bulk_cancel_review_digest(job_ids: Iterable[UUID]) -> str:
    """The digest of a reviewed eligible set: sha256 over its canonical encoding.

    The encoding is deterministic by construction: the ids sorted (so the
    probe's unspecified order cannot change the answer) and each rendered in
    its canonical text form, one per line (a separator no UUID text form
    contains, so no two sets can encode alike). The confirmation carries this
    digest of the set the review page showed; the POST re-derives it from its
    own probe, so any change in the reviewed population - a job leaving it,
    a different job arriving, the count alone surviving - is refused.
    """
    canonical = "\n".join(str(job_id) for job_id in sorted(job_ids))
    return hashlib.sha256(canonical.encode()).hexdigest()


def parse_reviewed_digest(raw: object) -> str:
    """Parse the confirmation's reviewed-set digest, refusing every other shape.

    A missing or malformed digest is a submission without its review context
    (the field only ever travels from a rendered review page), answered with
    ``400`` rather than a ``409`` about freshness: the request never carried
    a review to be stale.
    """
    text = raw if isinstance(raw, str) else ""
    if _REVIEW_DIGEST.fullmatch(text) is None:
        raise HTTPException(
            status_code=400,
            detail=(
                "The bulk-cancel confirmation must carry the digest of the reviewed "
                "target (reviewed_digest). Review the current jobs and confirm from "
                "the review page."
            ),
        )
    return text


async def record_bulk_cancel_summary(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    target: BulkCancelTarget,
    limit: int,
    reason: str | None,
    reviewed_digest: str,
    duration_ms: float,
    result: BulkCancelResult,
) -> None:
    """Record the one summary row a completed bulk cancel leaves.

    Post-commit by construction (each batch of the drain commits itself), so the
    row rides :func:`record_admin_action_safe`: an audit insert that cannot land
    is logged and counted, and never reported as a failed mutation of rows that
    already committed.
    """
    await record_admin_action_safe(
        pool,
        schema=schema,
        principal=principal,
        action=ACTION_JOB_BULK_CANCEL,
        target_type=TARGET_TYPE_JOB_SET,
        target_id=target.target_id,
        reason=reason,
        detail={
            "predicates": target.audit_predicates,
            "dropped_filters": dict(target.dropped),
            "limit": limit,
            "reviewed_digest": reviewed_digest,
            "duration_ms": duration_ms,
            "cancelled_directly": result.cancelled_directly,
            "cancel_requested": result.cancel_requested,
            "cap_reached": result.cap_reached,
        },
    )


async def record_bulk_cancel_failure(
    pool: BoundedPool,
    *,
    schema: str,
    principal: Any,
    target: BulkCancelTarget,
    limit: int,
    reason: str | None,
    reviewed_digest: str,
    duration_ms: float,
    error: BaseException,
) -> None:
    """Record a failed bulk cancel truthfully, with no fabricated counts.

    The drain commits bounded batches non-atomically and a failure can land
    before the first write or between batches; this call cannot tell which, so
    it records the request context, elapsed drain duration, reviewed digest,
    and error type, and nothing else. The status says ``failed_unknown``
    because asserting that earlier batches landed (or did not) would be a
    guess, and an invented count would be worse.
    """
    await record_admin_action_safe(
        pool,
        schema=schema,
        principal=principal,
        action=ACTION_JOB_BULK_CANCEL,
        target_type=TARGET_TYPE_JOB_SET,
        target_id=target.target_id,
        reason=reason,
        detail={
            "predicates": target.audit_predicates,
            "dropped_filters": dict(target.dropped),
            "limit": limit,
            "reviewed_digest": reviewed_digest,
            "duration_ms": duration_ms,
            "status": "failed_unknown",
            "error_type": type(error).__name__,
        },
    )


def _empty_target_error(values: Mapping[str, str]) -> HTTPException:
    """The refusal for a filter with no operand the write understands.

    It names the filters that WERE supplied, all of which this surface cannot
    express, so the operator is not left guessing why a page they reached from
    a filtered list refuses to cancel anything.
    """
    supplied = sorted(name for name, value in values.items() if value and value.strip())
    problem = (
        "No filters were submitted"
        if not supplied
        else f"The submitted filters ({supplied!r}) cannot be expressed here"
    )
    return HTTPException(
        status_code=400,
        detail=(
            "A bulk cancel needs at least one filter it can apply: queue, status, "
            f"identity_key, or tags. {problem}, so cancelling would widen the target "
            "to every matching job in the deployment. Narrow the list on the jobs page "
            "with a queue, status, identity key, or tags and review again."
        ),
    )

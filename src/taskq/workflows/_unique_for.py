"""Windowed run deduplication for a workflow (``unique_for`` + ``identity_key``).

``unique_for`` is the workflow producer's answer to a bursty trigger: "at most
one run of this workflow for this business entity in this period". The entity
is the caller's ``identity_key`` (stored on the run's root row), the period is
the caller's window, and ``unique_states`` decides which run states count as a
match (the default includes ``succeeded`` because completed work is what the
window exists to detect). Committed ``pending`` workflow roots are always
excluded regardless of ``unique_states`` because they represent interrupted
creates whose node rows never committed.

The pairing rule is the vanilla one and is enforced identically here: a window
without an identity is a documented no-op, never an error. What the contract
forbids is SILENCE, so the create warns once per runner
(:class:`WorkflowUniqueForNoIdentityWarner`) and then proceeds exactly as an
undeclared workflow would.

The dedupe itself is a check-then-insert under one advisory lock per
``(workflow, identity_key)``. The lock is why the check is trustworthy: under
read committed two producers of the same identity run the preflight before
either commits, both see nothing, and both insert — which is precisely what
the window exists to prevent. The lock spans the preflight and the create's
insert (both in the caller's one transaction), so racers serialize on the
identity rather than on the whole workflow; different identities use different
identity locks, subject to rare hash collisions.

The window bound is evaluated by PostgreSQL (``statement_timestamp()``) rather
than by the caller's clock, so the window is one server-side statement's
interval and is pushed into ``jobs_wf_root_identity_idx``'s ``created_at DESC``
key — see ``FLOW_UNIQUE_FOR_PREFLIGHT_SQL``.

The bounded wait for that lock raises :class:`UniqueForLockTimeoutError`,
deliberately not a ``BackpressureError``: the contention scope is one
identity's producers, nothing about capacity is wrong, and the outcome the
wait existed to produce is usually the dedup return the retry will now get.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Final, cast

from taskq._advisory import acquire_advisory_xact_lock_bounded
from taskq.backend._protocol import JOB_STATUS_VALUES, ConnLike, JobId, JobStatus
from taskq.exceptions import UniqueForLockTimeoutError
from taskq.obs import get_logger
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.ledger import TERMINAL_JOB_STATUSES, RunClaim

__all__ = [
    "DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS",
    "WorkflowUniqueForNoIdentityWarner",
    "acquire_unique_for_lock",
    "find_run_within_window",
    "resolve_unique_for_window",
    "resolve_unique_states",
    "unique_for_lock_key",
    "validate_identity_key",
    "validate_unique_for",
    "validate_unique_states",
]

logger = get_logger(__name__)

#: Bounded wait for the per-identity dedupe lock, the same 5 s starting point
#: as the vanilla enqueue's ``DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS``: the holder's
#: critical section is one preflight SELECT plus one create, so a realistic
#: burst still drains inside the budget and the bound only bites on a holder
#: that is genuinely stuck. ``<= 0`` waits indefinitely (the shared acquire's
#: GUC convention).
DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS: Final[float] = 5_000.0


def validate_unique_for(value: object, *, what: str) -> timedelta:
    """Validate a dedupe window: a positive ``timedelta``.

    A non-timedelta is refused rather than coerced: ``unique_for`` is compared
    against a server-side interval, so a bare number would silently mean
    something other than what the caller wrote. A zero or negative window can
    never match a row (``created_at`` is in the past), so it is a declaration
    bug, not an "always dedupe" request.
    """
    if not isinstance(value, timedelta):
        raise ValueError(f"{what} must be a datetime.timedelta; got {type(value).__name__}")
    if value <= timedelta(0):
        raise ValueError(
            f"{what} must be a positive window (a run is matched when it was created "
            f"less than this ago); got {value!r}"
        )
    return value


def resolve_unique_for_window(
    declared: timedelta | None,
    override: timedelta | None,
    *,
    workflow: str,
) -> timedelta | None:
    """The effective dedupe window for one create: the caller's override when
    given, else the workflow's declaration.

    Same precedence as the vanilla enqueue's per-call arms. ``None`` on both =
    no window declared, the shipped behaviour. Unlike ``max_active_runs`` a
    per-call window may widen or narrow the declaration freely: the window is
    one create's own dedupe question, not a workflow-wide capacity invariant.
    """
    if declared is not None:
        declared = validate_unique_for(
            declared, what=f"the workflow {workflow!r}'s unique_for declaration"
        )
    if override is None:
        return declared
    return validate_unique_for(override, what=f"the run of {workflow!r}'s unique_for")


def validate_unique_states(value: object, *, what: str) -> tuple[JobStatus, ...]:
    """Validate a match-state set: a non-empty tuple of known job statuses.

    Every member is checked against the canonical ``JobStatus`` members, so a
    typo'd state is refused at the boundary instead of quietly matching
    nothing (an empty match set would turn the window into a no-op while
    looking armed).
    """
    if not isinstance(value, tuple) or not value:
        raise ValueError(f"{what} must be a non-empty tuple of job statuses; got {value!r}")
    members = cast("tuple[object, ...]", value)
    invalid = [
        state for state in members if not isinstance(state, str) or state not in JOB_STATUS_VALUES
    ]
    if invalid:
        raise ValueError(
            f"{what} names unknown job statuses {invalid!r}; the vocabulary is "
            f"{sorted(JOB_STATUS_VALUES)!r}"
        )
    return cast("tuple[JobStatus, ...]", value)


def resolve_unique_states(
    declared: Sequence[JobStatus],
    override: Sequence[JobStatus] | None,
    *,
    workflow: str,
) -> tuple[JobStatus, ...]:
    """The effective match-state set for one create: the caller's override
    when given, else the workflow's declaration (which defaults to
    ``DEFAULT_UNIQUE_STATES``)."""
    if override is not None:
        return validate_unique_states(override, what=f"the run of {workflow!r}'s unique_states")
    return validate_unique_states(declared, what=f"the workflow {workflow!r}'s unique_states")


def validate_identity_key(value: object, *, what: str) -> str:
    """Validate the identity a window dedupes on: a non-blank string.

    Whitespace-only is refused rather than trimmed: an identity is a business
    key the caller owns, and silently rewriting it would dedupe two spellings
    of one entity that the caller believes are distinct.
    """
    if not isinstance(value, str):
        raise ValueError(f"{what} must be a string; got {type(value).__name__}")
    if not value.strip():
        raise ValueError(
            f"{what} must be a non-blank string: it is the identity the unique_for "
            "window dedupes on, and a blank key would dedupe every blank-keyed run "
            "against every other"
        )
    return value


class WorkflowUniqueForNoIdentityWarner:
    """Warn-once tracker for creates that declare ``unique_for`` without an
    ``identity_key``.

    The adjudicated contract for the pairing hole, mirrored from the vanilla
    ``UniqueForNoIdentityWarner``: ``unique_for`` without ``identity_key`` is a
    documented no-op (the dedupe requires both) that WARNs and creates a fresh
    run, never raises. What the contract forbids is SILENCE: a caller asking
    for single-flight must be told the knob enforced nothing.

    One instance per runner, never module-global: a process-wide set would
    couple test isolation to execution order and carry one deployment's
    warning into another's.
    """

    def __init__(self) -> None:
        self._warned_workflows: set[str] = set()

    def maybe_warn(self, *, workflow: str, unique_for: timedelta) -> None:
        """Emit the warn-once event for this workflow, or stay quiet when it
        already fired. ``unique_for`` must be non-None, the call site's
        condition guarantees it."""
        if workflow in self._warned_workflows:
            return
        self._warned_workflows.add(workflow)
        logger.warning(
            "workflow_unique_for_ignored",
            kind="workflow_unique_for_ignored",
            workflow=workflow,
            unique_for_seconds=unique_for.total_seconds(),
            reason="unique_for is set but identity_key was not provided at create; "
            "unique_for is a no-op without an identity_key",
        )


def unique_for_lock_key(schema: str, workflow: str, identity_key: str) -> str:
    """The dedupe lock's key: one (workflow, identity) pair, one schema."""
    return f"taskq:wf:unique_for:{schema}:{workflow}:{identity_key}"


async def acquire_unique_for_lock(
    conn: ConnLike,
    *,
    schema: str,
    workflow: str,
    identity_key: str,
    timeout_ms: float,
) -> None:
    """Take the identity's dedupe lock for the rest of the create transaction.

    Raises :class:`UniqueForLockTimeoutError` when the bounded wait expires:
    the preflight never ran, so nothing was inserted and the caller's correct
    response is to retry the same create — by then the winner's row is
    typically committed and the retry dedupes against it, which is the outcome
    the wait existed to produce. Deliberately NOT recorded as backpressure:
    identity contention is not a capacity signal; the warning above is the
    workflow's signal.
    """
    if not await acquire_advisory_xact_lock_bounded(
        conn,
        unique_for_lock_key(schema, workflow, identity_key),
        timeout_ms=timeout_ms,
    ):
        logger.warning(
            "workflow_unique_for_lock_timeout",
            workflow=workflow,
            schema=schema,
            identity_key=identity_key,
            lock_timeout_ms=timeout_ms,
        )
        raise UniqueForLockTimeoutError(
            actor=workflow,
            identity_key=identity_key,
            timeout_ms=timeout_ms,
        )


async def find_run_within_window(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    workflow: str,
    scope: str,
    identity_key: str,
    states: tuple[JobStatus, ...],
    window: timedelta,
) -> RunClaim | None:
    """The newest run of this identity inside *window*, as the claim a
    deduplicated create hands back, or ``None`` when the window is clear.

    *scope* is the workflow's immutable run scope (``workflow-run:<name>``),
    so the identity is never shared across workflows. *states* is the caller's
    match set: a run whose root is in another state is not this identity's
    answer for the window and the create proceeds. A committed ``pending``
    root is never returned, whatever *states* says: a pending workflow root is
    the interrupted-create signature (its node pass never committed), so the
    window skips it and the create proceeds, the same rule
    :func:`~taskq.workflows._admission.adopt_committed_run` applies to explicit
    run keys.

    A matched terminal run is reported at WARNING: the identity stays pinned to
    a run that will never do this work again for the rest of the window, which
    an operator needs to be able to see. A live match is ordinary single-flight
    operation and reports at INFO.
    """
    row = await conn.fetchrow(
        wsql.flow_unique_for_preflight,
        scope,
        identity_key,
        list(states),
        window,
    )
    if row is None:
        return None
    claim = RunClaim(
        flow_id=JobId(row["id"]),
        created=False,
        status=str(row["status"]),
        required_worker_schema=row["required_worker_schema"],
        dedup_reason="unique_for",
    )
    fields: dict[str, object] = {
        "kind": "workflow_unique_for_deduplicated",
        "workflow": workflow,
        "flow_id": str(claim.flow_id),
        "status": claim.status,
        "identity_key": identity_key,
        "unique_for_seconds": window.total_seconds(),
        "dedup_reason": claim.dedup_reason,
    }
    if claim.status in TERMINAL_JOB_STATUSES:
        logger.warning("workflow_unique_for_deduplicated", **fields)
    else:
        logger.info("workflow_unique_for_deduplicated", **fields)
    return claim

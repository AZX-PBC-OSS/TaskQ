"""Bounded active-run admission for a workflow (``max_active_runs``).

A workflow root's cap bounds every NON-TERMINAL run of that workflow —
``pending``, ``scheduled`` and ``running`` alike, so a HITL-held or
backpressure-parked run still occupies its slot. That is deliberately wider
than the vanilla ``max_pending`` count (``pending`` + ``scheduled`` only):
a workflow root flips to ``running`` inside its own create transaction, so a
cap that ignored ``running`` would never bind at all.

The enforcement is a per-workflow advisory lock plus an exact count, taken in
the caller's create transaction:

1. acquire ``taskq:wf:max_active_runs:<schema>:<workflow>`` (bounded);
2. re-check an explicit ``run_key`` — a replay of an already-committed run is
   adopted without consuming capacity or failing at saturation, and a
   committed ``pending`` root (an interrupted create) may complete without
   being counted again, because its own row already occupies the slot;
3. count the workflow's live roots and refuse when the effective cap is
   already reached.

Producers of one workflow serialize on the lock, so the count-then-insert is
atomic; different workflows never contend because the scope is the workflow
itself. The lock is held for the rest of the create transaction, which is
why static graph creation is set-based: the hold is meant to be a few
milliseconds even on a wide graph.

``max_active_runs=0`` is legal and refuses every fresh run (a workflow
switched off without redeploying). Per-call overrides may only TIGHTEN the
declared cap — an override above it would silently defeat the declaration,
so it is refused with ``ValueError`` at the boundary.
"""

from __future__ import annotations

from typing import Any, Final

from taskq._advisory import acquire_advisory_xact_lock_bounded
from taskq.backend._protocol import ConnLike, JobId
from taskq.exceptions import MaxActiveRunsExceededError, MaxActiveRunsLockTimeoutError
from taskq.obs import get_logger, record_backpressure_error
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.ledger import RunClaim

__all__ = [
    "DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS",
    "admit_active_run",
    "adopt_committed_run",
    "max_active_runs_lock_key",
    "read_named_run",
    "resolve_max_active_runs",
    "validate_max_active_runs",
]

logger = get_logger(__name__)

#: Bounded wait for the per-workflow admission lock, mirroring the vanilla
#: ``max_pending`` budget (``backend/_enqueue.py``): a producer that cannot
#: even reach the count within this budget gets the typed backpressure error
#: rather than parking an HTTP request or a worker indefinitely.
DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS: Final[float] = 5_000.0


def validate_max_active_runs(value: object, *, what: str) -> int:
    """Validate a workflow active-run cap: an exact ``int >= 0``.

    ``bool`` is refused rather than coerced (``True`` would silently mean a
    cap of 1), and so are strings/floats: the cap governs durable admissions,
    so a coercible value at the boundary is a caller bug, not a configuration.
    """
    if type(value) is not int:
        raise ValueError(
            f"{what} must be an exact int (bool and coercible values are refused); "
            f"got {type(value).__name__}"
        )
    if value < 0:
        raise ValueError(f"{what} must be >= 0 (0 refuses every fresh run); got {value}")
    return value


def resolve_max_active_runs(
    declared: int | None,
    override: int | None,
    *,
    workflow: str,
) -> int | None:
    """The effective cap for one create: the declaration, tightened by the
    caller's override.

    ``None`` on both = unbounded (no admission lock, no count — the shipped
    behaviour for workflows that declare no cap). An override may lower the
    declared cap for priority load-shedding; raising it would let one call
    defeat the workflow-wide invariant, so it is refused. A workflow-declared
    cap cannot be disabled per call: omitting the override inherits it, and
    ``None`` is the "not overridden" spelling rather than an "unbounded"
    request.
    """
    if declared is not None:
        declared = validate_max_active_runs(
            declared, what=f"the workflow {workflow!r}'s max_active_runs declaration"
        )
    if override is None:
        return declared
    override = validate_max_active_runs(override, what=f"the run of {workflow!r}'s max_active_runs")
    if declared is not None and override > declared:
        raise ValueError(
            f"the run of {workflow!r} requested max_active_runs={override}, above the "
            f"workflow's declared cap {declared}. A per-call override may only tighten "
            "the declared cap: raising (or disabling) it would let one caller defeat "
            "the workflow-wide admission invariant. Declare the larger cap on the "
            "workflow, or pass an override at or below it"
        )
    return override


def max_active_runs_lock_key(schema: str, workflow: str) -> str:
    """The admission lock's key: one workflow's producers, one schema."""
    return f"taskq:wf:max_active_runs:{schema}:{workflow}"


async def read_named_run(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    scope: str,
    run_key: str,
) -> RunClaim | None:
    """The run an explicit run key names, as a claim, or ``None`` when it
    names nothing.

    A returned claim whose status is ``pending`` is the interrupted-create
    signature: the root committed without its node pass, so it is not a run
    yet — the caller's retry completes it (and the insert path, not this read,
    is where that happens).
    """
    row = await conn.fetchrow(wsql.flow_run_read, scope, run_key)
    if row is None:
        return None
    return _named_run_claim(row)


async def adopt_committed_run(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    scope: str,
    run_key: str,
) -> RunClaim | None:
    """The lock-free run-key fast path: an explicit key whose committed run
    already exists is adopted without touching the admission lock.

    This is the webhook-retry-storm path: a replay under a saturated
    workflow returns the existing run instead of queueing behind (or being
    refused by) capacity it does not consume. A ``pending`` root is NOT
    adopted here: a committed pending root is the orphan signature (a create
    whose node pass never committed), and the caller's retry must complete
    its node rows instead of returning it nodeless.
    """
    claim = await read_named_run(conn, wsql, scope=scope, run_key=run_key)
    if claim is None or claim.status == "pending":
        return None
    return claim


def _named_run_claim(row: Any) -> RunClaim:
    """The claim a root named by an explicit run key hands back to its
    replay."""
    return RunClaim(
        flow_id=JobId(row["id"]),
        created=False,
        status=str(row["status"]),
        required_worker_schema=row["required_worker_schema"],
        dedup_reason="run_key",
    )


async def admit_active_run(
    conn: ConnLike,
    wsql: WorkflowSql,
    *,
    workflow: str,
    scope: str,
    cap: int,
    timeout_ms: float,
    run_key: str | None = None,
) -> RunClaim | None:
    """Take a slot under *cap* for one fresh run of *workflow*.

    Returns the adopted claim when an explicit *run_key* names a committed
    run found by the post-lock re-check (the caller must not create), else
    ``None`` — the slot is available and the caller's insert may proceed
    while the lock is still held.

    Raises :class:`MaxActiveRunsLockTimeoutError` when the bounded wait for
    the admission lock expires (the cap was never observed) and
    :class:`MaxActiveRunsExceededError` when the observed count is already at
    the cap. Both are :class:`~taskq.exceptions.BackpressureError` subclasses
    and both are counted on ``taskq.backpressure.errors`` under their own
    bounded kinds.
    """
    lock_key = max_active_runs_lock_key(wsql.schema, workflow)
    if not await acquire_advisory_xact_lock_bounded(conn, lock_key, timeout_ms=timeout_ms):
        logger.warning(
            "workflow-max-active-runs-lock-timeout",
            workflow=workflow,
            schema=wsql.schema,
            lock_timeout_ms=timeout_ms,
        )
        record_backpressure_error(workflow, kind="max_active_runs_lock_timeout")
        raise MaxActiveRunsLockTimeoutError(workflow=workflow, timeout_ms=timeout_ms)
    if run_key is not None:
        # Authoritative re-check under the lock: the lock-free fast path read
        # a snapshot that may predate a concurrent create's commit, and a
        # duplicate key must neither consume a slot nor fail at saturation.
        row = await conn.fetchrow(wsql.flow_run_read, scope, run_key)
        if row is not None:
            if str(row["status"]) == "pending":
                # The named row is an interrupted create (its root committed
                # without the node pass). This caller's insert completes that
                # run instead of adding one, so it needs no new slot — and
                # refusing it at the cap would strand the key on an orphan
                # the reaper can only fail.
                return None
            return _named_run_claim(row)
    active_runs = int(await conn.fetchval(wsql.flow_active_run_count, scope) or 0)
    if active_runs >= cap:
        record_backpressure_error(workflow, kind="max_active_runs")
        raise MaxActiveRunsExceededError(
            workflow=workflow,
            active_runs=active_runs,
            max_active_runs=cap,
        )
    return None

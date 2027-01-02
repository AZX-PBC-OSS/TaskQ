"""Terminal exception handlers for the consumer.

The five exception-to-terminal-state routers (timeout, snooze, retry_after,
reservation denied, generic exception) live here.  Each handler maps a
raised exception to the appropriate backend terminal write, span event,
and structured log entry.

Failure-logging contract.  The names below are the event strings as
emitted, alert on them verbatim:

- ``state-change``, INFO, lifecycle transitions.
- ``job_timeout`` / ``job_exception``, WARNING, every attempt (retryable
  or terminal), with full error_class/error_message/error_traceback.
- ``job-failed``, ERROR, exactly once per dead job, emitted by all five
  handlers after the terminal write persists.
- ``terminal-write-retry``, WARNING, one per retried attempt of a
  terminal write that hit an infra error (attempt number, wait, cause).
- ``terminal-write-ack-lost-recovered``, WARNING, the write whose
  acknowledgement was lost had in fact committed, and the read-back
  answered with its outcome instead of the fence-miss sentinel.
- ``terminal-write-ack-check-failed``, WARNING, the one bounded read-back
  that follows an exhausted retry budget could not run (timeout or infra
  error), so the write is reported failed with that uncertainty visible.
- ``terminal-write-failed``, ERROR, infra write failure after the retry
  budget is spent.

Note the spelling split: this module emits ``job-failed`` hyphenated (the
prevailing convention elsewhere in the tree) but ``job_timeout`` /
``job_exception`` in snake_case.  That inconsistency is real and is left
alone deliberately, event names are an observable contract that
operators' alert rules already match on, and the project-wide naming
convention (kebab vs snake vs OTel dotted namespaces) is an open
decision.  Renaming them belongs to that decision, not to a docstring
fix; until then this list tells the truth about what is emitted.

:func:`_dispatch_exception` consolidates the exception dispatch logic
shared between ``consume_one_job`` and ``_consume_transactional``.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Final, Literal
from uuid import UUID

import asyncpg
import structlog
from opentelemetry import trace

from taskq._json import sanitize_nul_str
from taskq._shield import shield_with_retrieval
from taskq.backend._protocol import (
    Backend,
    ErrorInfo,
    JobRow,
)
from taskq.backend._protocol import (
    DenialReason as BackendDenialReason,
)
from taskq.backend._protocol import (
    SnoozeOutcome as BackendSnoozeOutcome,
)
from taskq.constants import (
    ERROR_CLASS_DEADLINE_EXCEEDED,
    ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED,
    TERMINAL_WRITE_BUDGET_SECS,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical seconds behind _TERMINAL_WRITE_BUDGET: the settings layer's release-park lease floor reserves exactly this much, so the number is shared rather than re-declared.
)
from taskq.exceptions import (
    IsolatedActorError,
    ReservationUnavailable,
    RetryAfter,
    Snooze,
    unwrap_system_exit,
)
from taskq.obs import (
    ErrorReporter,
    ExceptionText,
    ScrubbedText,
    invoke_error_reporter,
    log_state_change,
    record_attempt_failure,
    record_job_timeout,
    record_reservation_denial,
    render_exception,
    safe_str,
    safe_traceback_text,
    safe_type_name,
)
from taskq.ratelimit.registry import report_partition_denial
from taskq.retry import (
    ActorConfigLike,
    JobRetryState,
    Retry,
    apply_jitter,
    decide_after_failure,
    invoke_on_retry_exhausted,
    reservation_denial_backoff,
    safe_mark_failed_or_retry,
)
from taskq.settings import WorkerSettings
from taskq.worker._terminal_ack_recovery import (
    AckRecovery,
    failed_ack_recovery,
    retry_ack_recovery,
    retry_after_ack_recovery,
    snoozed_ack_recovery,
)

if TYPE_CHECKING:
    import redis.asyncio as redis_async
    from pydantic import BaseModel

    from taskq.context import JobContext
    from taskq.progress._buffer import _ProgressBuffer
    from taskq.worker.deps import WorkerDeps

type AttemptOutcome = Literal[
    "succeeded",
    "failed",
    "cancelled",
    "scheduled",
    "noop",
]

__all__ = [
    "AttemptOutcome",
    "_AttemptFencedOut",
    "_StartToCloseExceededError",
    "_TerminalWriteFailed",
    "_disown_job",
    "_dispatch_exception",
    "_handle_generic_exception",
    "_handle_reservation_class_denied",
    "_handle_retry_after",
    "_handle_snooze",
    "_handle_timeout",
    "_log_terminal_write_failed",
    "_report_snooze_deadline_exceeded",
    "_terminal_write_with_retry",
]

# Infra failures during the terminal-write itself (DB connection drop,
# timeout acquiring a pool connection, socket errors, pool/conn
# lifecycle refusals), as opposed to the actor's own exception, which
# is what decide_after_failure/error_info describe. These must not be
# treated as "the actor failed with this exception": doing so would
# overwrite the real error_info and re-run the retry decision against
# the wrong exception type. See `_log_terminal_write_failed`.
#
# asyncpg.InterfaceError is the pool/conn lifecycle family the dispatch
# release path and POOL_INFRA_EXCEPTIONS already classify as
# infrastructure: a bounded pool close (worker teardown, credential
# rotation drain) terminates or releases the slot connection underneath
# an in-flight dispatch, and the fallback terminal write then hits a
# closed pool or a released proxy, teardown infrastructure, never a
# job outcome; letting it escape paints a job failure that never
# happened (drain mode counts it as exit 3).
_TERMINAL_WRITE_INFRA_EXCEPTIONS: tuple[type[BaseException], ...] = (
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    OSError,
    TimeoutError,
)


_TERMINAL_WRITE_ATTEMPTS: Final[int] = 4
"""How many times one terminal write is attempted before it is reported
as failed. Four: enough to ride out a connection reset, a pool-acquire
timeout or a failover of a few hundred milliseconds. The heartbeat keeps
renewing the lease for the whole window (the job is disowned only after
the budget is spent), so the lock lease cannot lapse mid-retry."""

_TERMINAL_WRITE_BACKOFF: Final[tuple[timedelta, ...]] = (
    timedelta(milliseconds=50),
    timedelta(milliseconds=200),
    timedelta(milliseconds=800),
)
"""The wait before the second, third and fourth attempt. Geometric and
just over a second in total: a blip that has not cleared by then is an
outage the lease-reclaim path owns, and every attempt past it converts
into an at-least-once re-run of work that already finished, so the
window is worth a little more than the quarter-second a bare connection
reset needs."""

_TERMINAL_WRITE_BUDGET: Final[timedelta] = timedelta(seconds=TERMINAL_WRITE_BUDGET_SECS)
"""Wall time, from the first attempt, within which a retry may still be
started, and the bound on the acknowledgement read-back that follows an
exhausted budget. Attempts alone do not bound the window: against a
black-holed Postgres each attempt costs a full statement timeout, and
counting to four would hold the consumer slot for four of them. A retry
whose wait would end past the budget is not made. One statement timeout
at the default settings, a write still failing after that long is an
outage, not a blip. The seconds are canonical in taskq.constants: the
settings layer's release-park lease floor reserves exactly this much of
the termination budget for this write, and the two must not drift."""

_TERMINAL_WRITE_JITTER: Final[float] = 0.25
"""Spread on each backoff wait, so every consumer slot that hit the same
blip does not re-issue its write on the same tick."""


async def _terminal_write_with_retry[T](
    write: Callable[[], Awaitable[T]],
    *,
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    write_name: str,
    monotonic: Callable[[], float] = time.monotonic,
    is_fence_miss: Callable[[T], bool] | None = None,
    recover_committed: Callable[[], Awaitable[T | None]] | None = None,
) -> T:
    """Run one pool-path terminal write, retrying the infra-failure family.

    *write* builds the backend call afresh per attempt (a coroutine can be
    awaited once). Each attempt runs under ``shield_with_retrieval`` so an
    external cancel never strands an in-flight statement, and only
    :data:`_TERMINAL_WRITE_INFRA_EXCEPTIONS` is retried, a fence outcome
    (``None``, ``"noop"``) is the backend's answer and returns
    as-is, and any other exception is a defect that stays loud on the
    first raise. The budget is both :data:`_TERMINAL_WRITE_ATTEMPTS` and
    :data:`_TERMINAL_WRITE_BUDGET` of wall time (read from *monotonic*),
    whichever is spent first. The final infra failure propagates
    unchanged, so every caller's existing ``terminal-write-failed``
    handling is the terminal outcome of an exhausted budget.

    *is_fence_miss* and *recover_committed* are the recovery pair for the
    lost-acknowledgement shape (see
    :mod:`taskq.worker._terminal_ack_recovery`), and both are optional so a
    caller without them keeps the plain retry contract. When both are
    given, a fence miss on an attempt after the first asks the read-back
    whether the earlier attempt actually committed and answers with its
    outcome; a read-back that raises an infra error enters this same retry
    loop instead of degrading to a fence miss. An exhausted budget gets one
    final read-back bounded by the wall time left, and a read-back that
    cannot run is logged before the original infra error propagates. A
    first-attempt fence miss never runs the read-back: it means the row
    moved before this worker ever wrote it.

    Not for ``*_with_conn`` writes: those run on the job's own transaction
    connection, and an infra error there has already aborted the
    transaction, re-issuing the statement on it cannot land.
    """
    started = monotonic()
    budget_s = _TERMINAL_WRITE_BUDGET.total_seconds()
    for attempt in range(1, _TERMINAL_WRITE_ATTEMPTS + 1):
        try:
            result = await shield_with_retrieval(write())
            if (
                is_fence_miss is not None
                and recover_committed is not None
                and attempt > 1
                and is_fence_miss(result)
            ):
                remaining_s = budget_s - (monotonic() - started)
                if remaining_s <= 0:
                    raise TimeoutError("terminal write recovery budget exhausted")
                recovered = await shield_with_retrieval(
                    asyncio.wait_for(recover_committed(), timeout=remaining_s)
                )
                if recovered is not None:
                    _log_ack_lost(log, job, write_name=write_name, attempt=attempt)
                    return recovered
            return result
        except _TERMINAL_WRITE_INFRA_EXCEPTIONS as infra_exc:
            wait: timedelta | None = None
            if attempt < _TERMINAL_WRITE_ATTEMPTS:
                wait = apply_jitter(_TERMINAL_WRITE_BACKOFF[attempt - 1], _TERMINAL_WRITE_JITTER)
                elapsed = monotonic() - started
                if elapsed + wait.total_seconds() > budget_s:
                    log.warning(
                        "terminal-write-retry-budget-exhausted",
                        kind="terminal_write_retry_budget_exhausted",
                        job_id=str(job.id),
                        actor=job.actor,
                        write=write_name,
                        attempt=attempt,
                        elapsed_ms=int(elapsed * 1000),
                        budget_ms=int(budget_s * 1000),
                        infra_error_class=safe_type_name(infra_exc),
                        infra_error_message=str(infra_exc),
                    )
                    wait = None
            if wait is None:
                if recover_committed is not None:
                    recovered = await _read_back_after_exhausted_budget(
                        recover_committed,
                        log=log,
                        job=job,
                        write_name=write_name,
                        attempt=attempt,
                        remaining_s=budget_s - (monotonic() - started),
                    )
                    if recovered is not None:
                        _log_ack_lost(log, job, write_name=write_name, attempt=attempt)
                        return recovered
                raise
            log.warning(
                "terminal-write-retry",
                kind="terminal_write_retry",
                job_id=str(job.id),
                actor=job.actor,
                write=write_name,
                attempt=attempt,
                max_attempts=_TERMINAL_WRITE_ATTEMPTS,
                retry_in_ms=int(wait.total_seconds() * 1000),
                infra_error_class=safe_type_name(infra_exc),
                infra_error_message=str(infra_exc),
            )
            await asyncio.sleep(wait.total_seconds())
    raise AssertionError("unreachable: the attempt loop returns or raises")


def _log_ack_lost(
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    *,
    write_name: str,
    attempt: int,
) -> None:
    """Report a terminal write whose lost acknowledgement the read-back recovered."""
    log.warning(
        "terminal-write-ack-lost-recovered",
        kind="terminal_write_ack_lost_recovered",
        job_id=str(job.id),
        actor=job.actor,
        write=write_name,
        attempt=attempt,
    )


async def _read_back_after_exhausted_budget[T](
    recover_committed: Callable[[], Awaitable[T | None]],
    *,
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    write_name: str,
    attempt: int,
    remaining_s: float,
) -> T | None:
    """The one bounded read-back a terminal write gets once its retry budget is spent.

    The write that just failed may have committed with its acknowledgement
    lost, the one case where reporting it failed would skip the work the
    commit implies (the success hook, the terminal publication, the consumed
    metrics). The read is bounded by what is left of the wall-time budget, so
    the check can never extend the window the budget exists to bound; a spent
    budget skips the check rather than overrunning it. A check that cannot
    run, by timeout or infrastructure error, is logged with the exception
    class only and answers ``None``, leaving the caller's failure path with
    the original error as its cause.
    """
    if remaining_s <= 0:
        return None
    try:
        return await shield_with_retrieval(
            asyncio.wait_for(recover_committed(), timeout=remaining_s)
        )
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as check_exc:
        log.warning(
            "terminal-write-ack-check-failed",
            kind="terminal_write_ack_check_failed",
            job_id=str(job.id),
            actor=job.actor,
            write=write_name,
            attempt=attempt,
            infra_error_class=safe_type_name(check_exc),
        )
        return None


class _TerminalWriteFailed(BaseException):
    """Control-flow sentinel: a success-path terminal write failed with an infra error.

    Raised by the consumer's success paths (``mark_succeeded``,
    ``mark_succeeded_with_conn``) when the DB write raises an infra
    exception.  Extends :class:`BaseException` (not :class:`Exception`) so
    it propagates past the generic ``except Exception`` dispatch clauses
    without being re-dispatched into ``_handle_generic_exception``, which
    would misclassify the infra error as the actor's failure.

    The actor already succeeded. Usually the job stays ``running`` and is
    reclaimed via lock-lease expiry; after a lost acknowledgement its row
    may instead be committed without the worker having confirmed that.
    """

    def __init__(self, infra_exc: BaseException) -> None:
        self.infra_exc = infra_exc
        super().__init__("terminal write failed")


class _AttemptFencedOut(BaseException):
    """Control-flow sentinel: the attempt's terminal write matched no row.

    Raised inside the transactional success path when
    ``mark_succeeded_with_conn`` returns ``None``, the fencing predicate
    (``id`` + ``status='running'`` + ``locked_by_worker`` + attempt epoch)
    matched nothing, so the row moved underneath this attempt (a lease
    reclaim re-pended it and a later attempt owns it now). Raised, not
    returned, because the actor's writes share the open transaction: the
    raise is what rolls them back instead of committing side effects for
    an attempt the system never recorded as terminated.

    Extends :class:`BaseException` (not :class:`Exception`) so it
    propagates past the generic ``except Exception`` dispatch clauses
    without being re-dispatched into ``_handle_generic_exception``, a
    fenced-out write is not the actor's failure, and routing it there
    would issue a second, also-fenced terminal write and misreport the
    attempt. The consumer's transactional wrapper catches it by name and
    reports ``"noop"`` (the outcome batch policy and the dispatch metrics
    already treat as "nothing was this dispatch's to move").
    """


class _StartToCloseExceededError(TimeoutError):
    """Typed marker for the MACHINERY's ``start_to_close`` expiry.

    The deadline enforcement raises this subclass, never a bare
    ``TimeoutError``, and :func:`_dispatch_exception` routes it (alone) to
    :func:`_handle_timeout`. A bare ``TimeoutError`` reaching
    ``_dispatch_exception`` is therefore always the ACTOR's own, and takes
    the ordinary generic-failure path: its own ``error_class``, its own
    retry classification, no ``job_timeout`` log line, no
    ``taskq.jobs.timeouts{kind="start_to_close"}`` increment.

    Why the split exists: ``asyncio.wait_for`` propagates a body-raised
    ``TimeoutError`` and its own deadline expiry through the exact same
    exception type, so the consumer could not tell them apart. The
    conflation is dramatiq #791's shape: a body that raises (or catches
    and re-raises) ``TimeoutError`` as part of its own logic (a nested
    ``wait_for``, a socket read, a futures timeout) was misreported as a
    start_to_close hit, miscounted on the timeouts metric, and logged with
    the machinery's ``job_timeout`` line while the deadline was never
    near. The row truthfully carries ``"TimeoutError"`` either way (the
    handler stamps the deadline class for the sentinel, the generic path
    stamps the body's own type name, and both read ``TimeoutError``), but
    the ROUTING and the observability now track who raised it.

    The name is private on purpose: body code must not be able to raise
    the machinery's marker and buy the deadline's special handling.
    """


async def _failed_or_retry_write(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    error_info: ErrorInfo,
    retry_delay: timedelta | None,
    *,
    progress_seq: int,
    progress_state: dict[str, object] | None,
    log: structlog.stdlib.BoundLogger,
) -> JobRow | None:
    """The mark_failed_or_retry terminal write under the retry budget
    (see :func:`_terminal_write_with_retry`); returns the persisted row,
    or None when the write fenced out.

    *retry_delay* selects the read-back predicate the write's own retrying
    arm needs, so both direct callers (the timeout and generic-exception
    handlers) share one recovery-aware write rather than restating it.
    """
    ack: AckRecovery[JobRow | None] = (
        retry_ack_recovery(backend, job, error_info)
        if retry_delay is not None
        else failed_ack_recovery(backend, job, error_info)
    )
    return await _terminal_write_with_retry(
        lambda: safe_mark_failed_or_retry(
            backend,
            job.id,
            worker_id,
            error_info,
            retry_delay,
            progress_seq=progress_seq,
            progress_state=progress_state,
            log=log,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        log=log,
        job=job,
        write_name="mark_failed_or_retry",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )


def _log_terminal_write_failed(
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    job_exc: BaseException | None,
    infra_exc: BaseException,
) -> None:
    """Log a terminal-write infra failure without mutating job state.

    No committed outcome was confirmed. Ordinarily the row is left in
    ``running`` for lock-lease expiry and the crash sweep, but a lost
    acknowledgement can leave it committed when the final read-back is
    inconclusive or fails. This is intentionally not re-dispatched into
    ``_handle_generic_exception`` (that would classify the *infra*
    exception as the actor's failure, discarding the real one and
    re-running the retry decision against the wrong exception type).

    When *job_exc* is ``None`` (success-path), ``actor_succeeded=True`` is
    logged to distinguish it from the error-path case where the actor
    itself raised.
    """
    log.error(
        "terminal-write-failed",
        kind="terminal-write-failed",
        job_id=str(job.id),
        actor=job.actor,
        actor_succeeded=job_exc is None,
        job_error_class=(
            job_exc.remote_error_class
            if isinstance(job_exc, IsolatedActorError)
            else (safe_type_name(job_exc) if job_exc is not None else None)
        ),
        # Why safe_str: job_exc is the actor's own exception, its __str__
        # can raise, and this log runs inside the terminal-write failure
        # handler - a raising str() here would escape the handler with a
        # fresh TypeError instead of logging the infra failure.
        job_error_message=(
            job_exc.remote_error_message
            if isinstance(job_exc, IsolatedActorError)
            else (safe_str(job_exc) if job_exc is not None else None)
        ),
        job_error_traceback=(
            job_exc.remote_error_traceback
            if isinstance(job_exc, IsolatedActorError)
            else (_format_exc(job_exc) if job_exc is not None else None)
        ),
        infra_error_class=safe_type_name(infra_exc),
        infra_error_message=str(infra_exc),
        infra_error_traceback=_format_exc(infra_exc),
    )


def _disown_job(disowned_jobs: "set[UUID] | None", job: JobRow) -> None:
    """Record that this worker is done with *job* but could not move its row.

    Called wherever a terminal write's retry budget is spent without a
    confirmed committed outcome. The row is ordinarily left ``running``
    under this worker's lock, but a lost acknowledgement can leave it
    committed. The heartbeat excludes the recorded ids from lease renewal
    (see ``WorkerDeps.disowned_jobs``), which is what turns "lock-lease
    expiry reclaims it" from a promise into the actual recovery when the
    row is still running. ``None`` is a caller with no worker deps ,
    a direct test invocation, and nothing to record into.
    """
    if disowned_jobs is not None:
        disowned_jobs.add(job.id)


def _format_exc(exc: BaseException) -> str:
    """Format *exc*'s traceback from the explicit exception object.

    ``traceback.format_exc()`` formats the *ambient* active exception and
    silently degrades to ``'NoneType: None\\n'`` when the handler runs
    outside an ``except`` block (direct calls in tests; any future
    refactored call site that defers handling). Formatting the explicit
    parameter matches :func:`_log_terminal_write_failed` and is immune to
    call-site structure.
    """
    return safe_traceback_text(exc)


def _log_job_failed(
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    *,
    cause: str,
    error_class: str,
    error_message: str | None = None,
    error_traceback: str | None = None,
    **context: object,
) -> None:
    """Emit ``job-failed``, the single ERROR event for a dead job.

    Alerting contract: exactly one ``job-failed`` per terminal
    (non-retryable) failure, emitted by all five handlers *after* the
    terminal write persists, never on the retry path, never on infra
    write failure (that is ``terminal-write-failed``), never on ownership
    mismatch (our write did not land; the job is not dead by our hand).

    ``cause`` is the terminal classification (``Fail.error_class`` or the
    backend tri-state cause); ``error_class`` is the concrete exception
    class. ``None``-valued optionals are omitted from the event, not
    logged as null, so synthesized-cause sites keep their exact field set.
    """
    fields: dict[str, object] = {
        "job_id": str(job.id),
        "actor": job.actor,
        "attempt": job.attempt,
        "cause": cause,
        "error_class": error_class,
    }
    if error_message is not None:
        fields["error_message"] = error_message
    if error_traceback is not None:
        fields["error_traceback"] = error_traceback
    fields.update(context)
    log.error("job-failed", **fields)


async def _post_write_row(backend: Backend, job: JobRow) -> JobRow:
    """Re-read the job row a terminal hook is handed, post-write.

    The snooze-family terminal writes return a tri-state string (unlike
    ``mark_failed_or_retry``, which returns the written row), so the
    post-write world a hook inspects, status, error_class, the standing
    attempt, is re-read here. A re-read that fails with an infra error
    or finds no row degrades to the dispatch-time row: the terminal
    write already landed, and misreporting it as a terminal-write
    failure, or dropping the hooks entirely, would be worse than
    handing the hooks the stale snapshot.
    """
    reread_log: structlog.stdlib.BoundLogger = structlog.get_logger("taskq.worker.hooks")
    try:
        updated = await backend.get(job.id)
    except _TERMINAL_WRITE_INFRA_EXCEPTIONS as exc:
        reread_log.warning(
            "terminal-hook-row-reread-failed",
            kind="terminal_hook_row_reread_failed",
            job_id=str(job.id),
            error_class=safe_type_name(exc),
        )
        return job
    if updated is None:
        reread_log.warning(
            "terminal-hook-row-reread-missing",
            kind="terminal_hook_row_reread_missing",
            job_id=str(job.id),
        )
        return job
    return updated


async def _report_terminal_failure(
    *,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    job: JobRow,
    updated_row: JobRow,
    exc: BaseException,
    error_info: ErrorInfo,
    cause: str,
    actor_config: ActorConfigLike,
    error_reporter: ErrorReporter | None,
    log_message: str | None = None,
    log_traceback: str | None = None,
    bucket_name: str | None = None,
    consume_budget: bool | None = None,
    snooze_count: int | None = None,
) -> None:
    """Announce a failure the terminal write just made final, once, and
    the same way however the job got there.

    The span event, the ``running -> failed`` state change, the
    ``job-failed`` ERROR line, the ``on_retry_exhausted`` hook and the
    :class:`ErrorReporter` are the whole set of terminal-failure signals;
    every terminal path (the decision's own Fail, a Retry the row's
    ``schedule_to_close`` deadline refused at the write, a snooze,
    reservation denial or RetryAfter the write terminalised) funnels
    through here, so no terminal failure is silent to the alerting
    contract or to the reporter.

    The transition is terminal by definition, so the state change always
    announces ``retryable=False``; there is no retry after a
    ``running -> failed`` write to describe. ``cause`` is the terminal
    classification (``Fail.error_class`` or the backend tri-state cause)
    and is emitted on both the state change and ``job-failed``;
    ``error_info.error_class`` stays the concrete exception class on
    ``job-failed`` and on the span event whenever ``cause`` is not the
    deadline class. The ``None`` optionals carry the path-specific
    context (bucket, budget, snooze count, rendered error text); a
    ``None`` is omitted from the event, not logged as null, so
    synthesized-cause sites keep their exact field set.
    """
    span.add_event(
        "lifecycle.failed",
        attributes={
            "from_state": "running",
            "to_state": "failed",
            "error_class": cause
            if cause == ERROR_CLASS_DEADLINE_EXCEEDED
            else error_info.error_class,
        },
    )
    state_change_extra: dict[str, object] = {}
    if bucket_name is not None:
        state_change_extra["bucket_name"] = bucket_name
    if consume_budget is not None:
        state_change_extra["consume_budget"] = consume_budget
    log_state_change(
        log,
        from_state="running",
        to_state="failed",
        # The terminal classification, not the exception's type name: the
        # two agree everywhere except a carrier/sentinel (the SystemExit
        # carrier, the start_to_close marker) and the write's own
        # deadline refusal, whose private names are never audit trail.
        cause=cause,
        retryable=False,
        **state_change_extra,
    )
    job_failed_extra: dict[str, object] = {}
    if bucket_name is not None:
        job_failed_extra["bucket_name"] = bucket_name
    if consume_budget is not None:
        job_failed_extra["consume_budget"] = consume_budget
    if snooze_count is not None:
        job_failed_extra["snooze_count"] = snooze_count
    _log_job_failed(
        log,
        job,
        cause=cause,
        error_class=error_info.error_class,
        error_message=log_message,
        error_traceback=log_traceback,
        **job_failed_extra,
    )
    await invoke_on_retry_exhausted(
        actor_config.on_retry_exhausted,
        updated_row,
        exc,
        actor_config.on_retry_exhausted_timeout,
        log=log,
    )
    await invoke_error_reporter(error_reporter, updated_row, exc, log=log)


async def _handle_timeout(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    exc: TimeoutError,
    actor_config: ActorConfigLike,
    max_retry_backoff: timedelta,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    progress_seq: int = 0,
    progress_state: dict[str, object] | None = None,
    *,
    error_reporter: ErrorReporter | None = None,
    text: ExceptionText | None = None,
    ctx: "JobContext[BaseModel] | None" = None,
    deps: "WorkerDeps | None" = None,
    settings: WorkerSettings | None = None,
) -> AttemptOutcome:
    """Route a ``start_to_close`` timeout to its retry decision and terminal write.

       *text* is the rendering the ``attempt.N`` span already made of *exc* when
       the exception escaped the span; rendered here when the caller has none.

    *ctx* / *deps* / *settings* carry the exit-proof hold: the write
       below re-pends the row, and a sync actor's executor thread, detached by
       the ``wait_for`` cancel, unreachable from the loop, may still be
       executing its body. Before anything re-pends, the handler parks on the
       job's tracked exit handles exactly as the interrupt path does
       (:func:`taskq.worker._consumer._interrupted_actor_hold`): a provable
       exit inside the bounded window re-pends with the decision's own retry
       delay; a thread still alive at the window's expiry defers the re-pend
       behind the release hold. With no *ctx* (a direct handler call in a
       test) there is nothing to consult and the write is immediate.
    """
    if text is None:
        text = render_exception(exc)
    # The message and traceback are derived from an uncontrolled exception:
    # rejecting them (the ErrorInfo guard's job for caller-supplied text)
    # would strand the very job the text describes, the terminal write must
    # land with the defect visible as an escape sequence. The render-once
    # text is the single scrub every channel shares, and its guarded
    # safe_str/format calls cannot raise inside this handler (a TimeoutError
    # subclass raised by actor code can carry a __str__ that raises; an
    # unguarded conversion here would escape the classification and strand
    # the row running until lease expiry). Both durable columns get
    # scrubbed text -- the message DETAIL-dropped and credential-masked, the
    # traceback credential-masked with DETAIL row values kept inside the
    # database trust boundary -- and the NUL escape runs after the scrub.
    # The sentinel is the machinery's expiry; the row reports the deadline
    # class, not the private marker's own name. A body-raised TimeoutError
    # never reaches this handler (the dispatcher routes it to the generic
    # path), so the stamp below stays the exception's own (guarded) name
    # there.
    error_class = (
        "TimeoutError" if isinstance(exc, _StartToCloseExceededError) else safe_type_name(exc)
    )
    # One emptiness predicate for both channels: an argless
    # _StartToCloseExceededError() (or a message the scrub strips to nothing)
    # reports the machinery's own "start_to_close" name in the stored row and
    # the log line alike, never a bare "name: " with the diagnostic missing.
    message = text.message
    error_info = ErrorInfo(
        error_class=error_class,
        error_message=message.nul_escaped() if message else "start_to_close",
        error_traceback=sanitize_nul_str(text.raw_stacktrace),
    )
    # The log channel leaves the trust boundary and carries the scrubbed text;
    # the fallback name is a constant, not exception text, so it needs neither.
    log_message = message.log_escaped() if message else "start_to_close"
    log_traceback = text.stacktrace.log_escaped()
    log.warning(
        "job_timeout",
        job_id=str(job.id),
        actor=job.actor,
        attempt=job.attempt,
        error_class=error_info.error_class,
        error_message=log_message,
        error_traceback=log_traceback,
    )
    record_job_timeout(job.actor, kind="start_to_close")
    job_state = JobRetryState(
        attempt=job.attempt,
        max_attempts=job.max_attempts,
        retry_kind=job.retry_kind,
        schedule_to_close=job.schedule_to_close,
        start_to_close=job.start_to_close,
    )
    decision = decide_after_failure(
        actor_config,
        exc,
        job_state,
        max_retry_backoff=max_retry_backoff,
    )
    record_attempt_failure(job.actor, error_info.error_class, retryable=isinstance(decision, Retry))
    # The exit-proof hold, the interrupt path's own machinery reused:
    # the write below re-pends the row, and a sync actor detached by the
    # wait_for cancel may still be executing in its executor thread. Park on
    # the tracked exit handles, bounded by _actor_exit_wait_budget: hold=0
    # on a provable exit inside the window, otherwise the release hold. A
    # runtime timeout has no shutdown anchor, so the park's bound is the
    # cleanup grace and the deferral below is a bound, not a proof, the
    # promise scoping in docs/architecture.md says exactly that. A
    # cancellation landing on the park ends the waiting, never the write
    # (the interrupt path's contract: the row must not be left running on
    # this path's account).
    exit_hold = timedelta(0)
    if ctx is not None:
        from taskq.worker._consumer import (  # pyright: ignore[reportPrivateUsage]  # Why: a lazy import: _consumer imports this module at import time, and the interrupt path's hold computation is the one being reused, not a second one.
            _interrupted_actor_hold,
        )

        exit_hold = await _interrupted_actor_hold(ctx, deps=deps, settings=settings)
    if isinstance(decision, Retry):
        retry_delay = decision.retry_delay
        if exit_hold > retry_delay:
            # The thread outlived the park: the re-pend is claimable while
            # the actor may still run, so the decision's delay is raised to
            # the release hold, the same exit window the interrupt path's
            # release is parked behind.
            retry_delay = exit_hold
        updated_row = await _failed_or_retry_write(
            backend,
            job,
            worker_id,
            error_info,
            retry_delay,
            progress_seq=progress_seq,
            progress_state=progress_state,
            log=log,
        )
        if updated_row is None:
            # Fenced out: the row moved underneath this attempt (a reclaim
            # race), so nothing was scheduled, announce nothing. The live
            # attempt's own write records the real transition.
            log.debug(
                "consume-timeout-noop",
                from_state="running",
                to_state="noop",
                cause=error_info.error_class,
            )
            return "noop"
        if updated_row.status == "failed":
            # The write's deadline arm refused the retry: the row's
            # schedule_to_close lies before the next dispatch, so the
            # backend landed it failed with DeadlineExceeded, a terminal
            # failure, reported exactly like a Fail decision.
            record_job_timeout(job.actor, kind="schedule_to_close")
            await _report_terminal_failure(
                span=span,
                log=log,
                job=job,
                updated_row=updated_row,
                exc=exc,
                error_info=error_info,
                log_message=log_message,
                log_traceback=log_traceback,
                cause=ERROR_CLASS_DEADLINE_EXCEEDED,
                actor_config=actor_config,
                error_reporter=error_reporter,
            )
            return "failed"
        span.add_event(
            "lifecycle.scheduled",
            attributes={
                "from_state": "running",
                "to_state": "scheduled",
                "error_class": error_info.error_class,
            },
        )
        log_state_change(
            log,
            from_state="running",
            to_state="scheduled",
            cause=error_info.error_class,
        )
        return "scheduled"
    else:
        updated_row = await _failed_or_retry_write(
            backend,
            job,
            worker_id,
            error_info,
            None,
            progress_seq=progress_seq,
            progress_state=progress_state,
            log=log,
        )
        if updated_row is None:
            # Fenced out, see the retry branch above.
            log.debug(
                "consume-timeout-noop",
                from_state="running",
                to_state="noop",
                cause=error_info.error_class,
            )
            return "noop"
        await _report_terminal_failure(
            span=span,
            log=log,
            job=job,
            updated_row=updated_row,
            exc=exc,
            error_info=error_info,
            log_message=log_message,
            log_traceback=log_traceback,
            # The sentinel-normalized class is the terminal classification
            # here: the decision names the exception's own type, which for
            # the machinery's expiry is the private marker, and private
            # names are never audit trail. Only TimeoutError shapes route
            # to this handler, so for every other input the normalized
            # class equals the decision's class.
            cause=error_info.error_class,
            actor_config=actor_config,
            error_reporter=error_reporter,
        )
        return "failed"


async def _report_snooze_deadline_exceeded(
    *,
    backend: Backend,
    job: JobRow,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike,
    error_reporter: ErrorReporter | None,
    include_snooze_count: bool = False,
    bucket_name: str | None = None,
) -> None:
    """Report the terminal failure ``mark_snoozed`` landed by returning
    ``"failed"`` (the row's ``schedule_to_close`` passed before the
    deferral could).

    The failure is synthesized, not raised by actor code: the terminal
    classification is the deadline class on every signal, with no error
    text, and the hook row is re-read post-write so the
    ``on_retry_exhausted`` hook and the :class:`ErrorReporter` see the
    row as it now stands. The deferral counter rides ``job-failed`` only
    when asked for, the denying bucket rides both log events, and the
    metric stays in this adapter ahead of the shared report.
    """
    record_job_timeout(job.actor, kind="schedule_to_close")
    hook_row = await _post_write_row(backend, job)
    deadline_exc = TimeoutError(ERROR_CLASS_DEADLINE_EXCEEDED)
    await _report_terminal_failure(
        span=span,
        log=log,
        job=job,
        updated_row=hook_row,
        exc=deadline_exc,
        error_info=ErrorInfo(
            error_class=ERROR_CLASS_DEADLINE_EXCEEDED,
            error_message="",
            error_traceback=None,
        ),
        cause=ERROR_CLASS_DEADLINE_EXCEEDED,
        actor_config=actor_config,
        error_reporter=error_reporter,
        bucket_name=bucket_name,
        snooze_count=hook_row.snooze_count if include_snooze_count else None,
    )


async def _handle_snooze(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    s: Snooze,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike,
    progress_seq: int = 0,
    progress_state: dict[str, object] | None = None,
    *,
    error_reporter: ErrorReporter | None = None,
) -> AttemptOutcome:
    # The row's snooze_count column is the deferral counter, the
    # backend's snooze arm increments it; no metadata mirror is merged
    # here (one source of truth).
    ack = snoozed_ack_recovery(backend, job, outcome="snoozed")
    tri = await _terminal_write_with_retry(
        lambda: backend.mark_snoozed(
            job.id,
            worker_id,
            s.delay,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        log=log,
        job=job,
        write_name="mark_snoozed",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )
    if tri == "scheduled":
        span.add_event(
            "lifecycle.scheduled",
            attributes={
                "from_state": "running",
                "to_state": "scheduled",
                "delay_seconds": s.delay.total_seconds(),
            },
        )
        log_state_change(
            log,
            from_state="running",
            to_state="scheduled",
            cause="Snooze",
            delay_seconds=s.delay.total_seconds(),
        )
        return "scheduled"
    elif tri == "failed":
        await _report_snooze_deadline_exceeded(
            backend=backend,
            job=job,
            span=span,
            log=log,
            actor_config=actor_config,
            error_reporter=error_reporter,
            include_snooze_count=True,
        )
        return "failed"
    else:
        log.debug(
            "consume-snooze-noop",
            from_state="running",
            to_state="noop",
            cause="Snooze",
        )
        return "noop"


async def _handle_retry_after(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    r: RetryAfter,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike,
    progress_seq: int = 0,
    progress_state: dict[str, object] | None = None,
    *,
    error_reporter: ErrorReporter | None = None,
) -> AttemptOutcome:
    ack = retry_after_ack_recovery(backend, job, consume_budget=r.consume_budget, delay=r.delay)
    tri = await _terminal_write_with_retry(
        lambda: backend.mark_retry_after(
            job.id,
            worker_id,
            r.delay,
            consume_budget=r.consume_budget,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        ),
        log=log,
        job=job,
        write_name="mark_retry_after",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )
    if tri == "scheduled":
        span.add_event(
            "lifecycle.scheduled",
            attributes={
                "from_state": "running",
                "to_state": "scheduled",
                "delay_seconds": r.delay.total_seconds(),
                "consume_budget": r.consume_budget,
            },
        )
        log_state_change(
            log,
            from_state="running",
            to_state="scheduled",
            cause="RetryAfter",
            delay_seconds=r.delay.total_seconds(),
            consume_budget=r.consume_budget,
        )
        return "scheduled"
    elif tri in ("failed:DeadlineExceeded", "failed:MaxAttemptsExceeded"):
        cause = tri.split(":", maxsplit=1)[1]
        if cause == ERROR_CLASS_DEADLINE_EXCEEDED:
            record_job_timeout(job.actor, kind="schedule_to_close")
        hook_row = await _post_write_row(backend, job)
        failure_exc = (
            TimeoutError(ERROR_CLASS_DEADLINE_EXCEEDED)
            if cause == ERROR_CLASS_DEADLINE_EXCEEDED
            else RuntimeError(ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED)
        )
        await _report_terminal_failure(
            span=span,
            log=log,
            job=job,
            updated_row=hook_row,
            exc=failure_exc,
            error_info=ErrorInfo(
                error_class=cause,
                error_message="",
                error_traceback=None,
            ),
            cause=cause,
            actor_config=actor_config,
            error_reporter=error_reporter,
            consume_budget=r.consume_budget,
        )
        return "failed"
    else:
        log.debug(
            "consume-retry-after-noop",
            from_state="running",
            to_state="noop",
            cause="RetryAfter",
        )
        return "noop"


async def _handle_reservation_class_denied(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    e: ReservationUnavailable,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    actor_config: ActorConfigLike,
    *,
    awaiting_prefix: str,
    outcome: BackendSnoozeOutcome,
    debug_event: str,
    progress_seq: int = 0,
    progress_state: dict[str, object] | None = None,
    error_reporter: ErrorReporter | None = None,
    denial_reason: BackendDenialReason = "capacity",
) -> AttemptOutcome:
    # Every denial a worker fields is counted before anything else: the
    # denial itself is the operational signal (a saturated bucket), and
    # the outcome of the snooze write below must never be able to lose
    # it. Labeled by source only, bucket names are caller-derived and
    # unbounded, so they are not a dimension (see obs/_otel.py). A
    # per-partition denial additionally gets its own counter and event with
    # the queue and truncated digest (never the fairness key or full bucket),
    # so an operator can tell a saturated tenant from a saturated queue
    # without a per-tenant time series.
    record_reservation_denial(e.bucket_name, e.source)
    report_partition_denial(e)
    # A reservation concurrency refusal prices the earliest unexpired lease,
    # which is the crash bound rather than a live holder's completion time;
    # parking for a full lease strands the job past capacity that frees
    # moments later. Reschedule on the shared short growing jittered ladder
    # (keyed on the denial counter), never past the lease hint so a bucket
    # with a shorter lease is not stretched beyond its expiry. Uniform for
    # every unexpired held slot refusal: acquire carries no holder-liveness
    # verdict, and dead-worker slot reclaim stays its own mechanism. Rate-limit
    # denials and key_capacity guardrails keep the raw retry_after hint, spread
    # by the actor's retry jitter: every fielder of the same hint would
    # otherwise re-attempt in lockstep. Timing-only either way: the result is
    # advisory, never an admission or budget decision, and the snooze arm's
    # MIN_DEFERRAL_INTERVAL floor still applies downstream.
    if e.source == "reservation" and e.reason != "key_capacity":
        retry_after = reservation_denial_backoff(job.rate_limit_blocked_count, cap=e.retry_after)
    else:
        retry_after = apply_jitter(e.retry_after, actor_config.retry.jitter)
    ack = snoozed_ack_recovery(backend, job, outcome=outcome)
    tri = await _terminal_write_with_retry(
        lambda: backend.mark_snoozed(
            job.id,
            worker_id,
            retry_after,
            metadata_update={"awaiting": f"{awaiting_prefix}{e.bucket_name}"},
            outcome=outcome,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
            denial_reason=denial_reason,
        ),
        log=log,
        job=job,
        write_name="mark_snoozed",
        is_fence_miss=ack.is_fence_miss,
        recover_committed=ack.recover_committed,
    )
    if tri == "scheduled":
        span.add_event(
            "lifecycle.scheduled",
            attributes={
                "from_state": "running",
                "to_state": "scheduled",
                "bucket_name": e.bucket_name,
                "delay_seconds": retry_after.total_seconds(),
            },
        )
        log_state_change(
            log,
            from_state="running",
            to_state="scheduled",
            cause="ReservationUnavailable",
            bucket_name=e.bucket_name,
            delay_seconds=retry_after.total_seconds(),
        )
        return "scheduled"
    elif tri == "failed":
        await _report_snooze_deadline_exceeded(
            backend=backend,
            job=job,
            span=span,
            log=log,
            actor_config=actor_config,
            error_reporter=error_reporter,
            bucket_name=e.bucket_name,
        )
        return "failed"
    else:
        log.debug(
            debug_event,
            from_state="running",
            to_state="noop",
            cause="ReservationUnavailable",
        )
    return "noop"


async def _handle_generic_exception(
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    e: BaseException,
    actor_config: ActorConfigLike,
    max_retry_backoff: timedelta,
    span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    progress_seq: int = 0,
    progress_state: dict[str, object] | None = None,
    *,
    error_reporter: ErrorReporter | None = None,
    text: ExceptionText | None = None,
) -> AttemptOutcome:
    """Route an actor exception to its retry decision and terminal write.

    *text* is the rendering the ``attempt.N`` span already made of *e* when
    the exception escaped the span; rendered here when the caller has none.
    """
    if isinstance(e, IsolatedActorError):
        error_class = e.remote_error_class
        error_info = ErrorInfo(
            error_class=error_class,
            error_message=sanitize_nul_str(e.remote_error_message),
            error_traceback=sanitize_nul_str(e.remote_error_traceback),
        )
        log_message = ScrubbedText(e.remote_error_message).log_escaped()
        log_traceback = ScrubbedText(e.remote_error_traceback).log_escaped()
    else:
        if text is None:
            text = render_exception(e)
        # The message and traceback are derived from an uncontrolled exception:
        # rejecting them (the ErrorInfo guard's job for caller-supplied text)
        # would strand the very job the text describes, so the terminal write
        # must land with the defect visible as an escape sequence. Why the
        # render-once text and not a fresh safe_str: `render_exception` is the
        # single scrub every channel shares, and its guarded `safe_str`/format
        # calls cannot raise inside this handler (an unguarded conversion
        # would convert here, escaping the classification and stranding the
        # row running until lease expiry). Both durable columns get scrubbed
        # text: the message DETAIL-dropped and credential-masked, the
        # traceback credential-masked with DETAIL row values kept for the
        # operator inside the database trust boundary. NUL escaping runs
        # AFTER the scrub (ScrubbedText.nul_escaped's ordering): the
        # credential mask's keyword boundary is a lookbehind for a non-word
        # character, and escaping first would let a password behind a NUL
        # ride the escape's trailing "0".
        error_class = safe_type_name(e)
        error_info = ErrorInfo(
            error_class=error_class,
            error_message=text.message.nul_escaped(),
            error_traceback=sanitize_nul_str(text.raw_stacktrace),
        )
        # The log channel leaves the trust boundary and carries the scrubbed text.
        log_message = text.message.log_escaped()
        log_traceback = text.stacktrace.log_escaped()
    log.warning(
        "job_exception",
        job_id=str(job.id),
        actor=job.actor,
        attempt=job.attempt,
        error_class=error_info.error_class,
        error_message=log_message,
        error_traceback=log_traceback,
    )
    job_state = JobRetryState(
        attempt=job.attempt,
        max_attempts=job.max_attempts,
        retry_kind=job.retry_kind,
        schedule_to_close=job.schedule_to_close,
        start_to_close=job.start_to_close,
    )
    decision = decide_after_failure(actor_config, e, job_state, max_retry_backoff=max_retry_backoff)
    record_attempt_failure(job.actor, error_info.error_class, retryable=isinstance(decision, Retry))
    if isinstance(decision, Retry):
        updated_row = await _failed_or_retry_write(
            backend,
            job,
            worker_id,
            error_info,
            decision.retry_delay,
            progress_seq=progress_seq,
            progress_state=progress_state,
            log=log,
        )
        if updated_row is None:
            # Fenced out: the row moved underneath this attempt (a reclaim
            # race), so nothing was scheduled, announce nothing. The live
            # attempt's own write records the real transition.
            log.debug(
                "consume-exception-noop",
                from_state="running",
                to_state="noop",
                cause=error_class,
            )
            return "noop"
        if updated_row.status == "failed":
            # The write's deadline arm refused the retry, see
            # _handle_timeout's retry branch.
            record_job_timeout(job.actor, kind="schedule_to_close")
            await _report_terminal_failure(
                span=span,
                log=log,
                job=job,
                updated_row=updated_row,
                exc=e,
                error_info=error_info,
                log_message=log_message,
                log_traceback=log_traceback,
                cause=ERROR_CLASS_DEADLINE_EXCEEDED,
                actor_config=actor_config,
                error_reporter=error_reporter,
            )
            return "failed"
        span.add_event(
            "lifecycle.scheduled",
            attributes={
                "from_state": "running",
                "to_state": "scheduled",
                "error_class": error_class,
            },
        )
        log_state_change(
            log,
            from_state="running",
            to_state="scheduled",
            cause=error_class,
        )
        return "scheduled"
    else:
        updated_row = await _failed_or_retry_write(
            backend,
            job,
            worker_id,
            error_info,
            None,
            progress_seq=progress_seq,
            progress_state=progress_state,
            log=log,
        )
        if updated_row is None:
            # Fenced out, see the retry branch above.
            log.debug(
                "consume-exception-noop",
                from_state="running",
                to_state="noop",
                cause=error_class,
            )
            return "noop"
        await _report_terminal_failure(
            span=span,
            log=log,
            job=job,
            updated_row=updated_row,
            exc=e,
            error_info=error_info,
            log_message=log_message,
            log_traceback=log_traceback,
            cause=decision.error_class,
            actor_config=actor_config,
            error_reporter=error_reporter,
        )
        return "failed"


async def _dispatch_exception(
    exc: BaseException,
    *,
    backend: Backend,
    job: JobRow,
    worker_id: UUID,
    actor_config: ActorConfigLike,
    max_retry_backoff: timedelta,
    consumer_span: trace.Span,
    log: structlog.stdlib.BoundLogger,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    worker_pool: "asyncpg.Pool | None",
    settings: WorkerSettings | None,
    redis_client: "redis_async.Redis | None",
    pre_handler: Callable[[], None] | None = None,
    error_reporter: ErrorReporter | None = None,
    text: ExceptionText | None = None,
    disowned_jobs: "set[UUID] | None" = None,
    ctx: "JobContext[BaseModel] | None" = None,
    deps: "WorkerDeps | None" = None,
) -> AttemptOutcome:
    """Route *exc* to the appropriate terminal handler via ``_run_terminal_path``.

        Consolidates the 6 exception handler blocks that were duplicated between
        ``consume_one_job`` and ``_consume_transactional``.  When *pre_handler*
        is provided (transactional path), it is called before each handler to
        discard the sub-enqueue buffer.

        *error_reporter* is forwarded to each handler so it can invoke
        :func:`~taskq.obs.invoke_error_reporter` alongside
        :func:`~taskq.retry.invoke_on_retry_exhausted` when a job reaches a
        terminal failure state.

        *text* is the rendering the ``attempt.N`` span already made of *exc*
        when the exception escaped it (the autonomous path); the handlers that
        report a traceback reuse it rather than rendering a second time. The
        transactional path catches inside the span and passes none, and only
        those handlers render, so a snooze never pays for a traceback.

        *disowned_jobs* is the worker's disowned set, handed to
        ``_run_terminal_path`` for the exhausted-write path.

        *ctx* / *deps* are forwarded to the timeout handler's exit-proof hold
    : the re-pend its write performs must wait for a detached sync
        actor's provable exit, which only the job's tracked handles can attest.
    """
    from taskq.worker._consumer import _run_terminal_path

    exc = unwrap_system_exit(exc)

    if pre_handler is not None:
        pre_handler()

    if isinstance(exc, _StartToCloseExceededError):
        # only the machinery's own start_to_close marker routes here. A
        # bare TimeoutError (the actor body raised its own: a nested
        # wait_for, a socket read, a futures timeout) falls through to the
        # generic failure path, its own error_class and its own retry
        # classification, with no job_timeout log line and no
        # taskq.jobs.timeouts increment: the dramatiq #791 conflation,
        # where the time-limit machinery's internal use of TimeoutError
        # absorbed the body's own and every such body error was
        # misreported as a deadline hit.
        return await _run_terminal_path(
            job=job,
            worker_id=worker_id,
            progress_buffers=progress_buffers,
            worker_pool=worker_pool,
            settings=settings,
            redis_client=redis_client,
            disowned_jobs=disowned_jobs,
            job_log=log,
            ctx=ctx,
            handler=_handle_timeout,
            handler_args=(
                backend,
                job,
                worker_id,
                exc,
                actor_config,
                max_retry_backoff,
                consumer_span,
                log,
            ),
            handler_kwargs={
                "error_reporter": error_reporter,
                "text": text,
                "ctx": ctx,
                "deps": deps,
                "settings": settings,
            },
            status="failed",
            terminal=True,
            outcome="failed",
            job_exc=exc,
        )

    if isinstance(exc, Snooze):
        return await _run_terminal_path(
            job=job,
            worker_id=worker_id,
            progress_buffers=progress_buffers,
            worker_pool=worker_pool,
            settings=settings,
            redis_client=redis_client,
            disowned_jobs=disowned_jobs,
            job_log=log,
            ctx=ctx,
            handler=_handle_snooze,
            handler_args=(backend, job, worker_id, exc, consumer_span, log, actor_config),
            handler_kwargs={"error_reporter": error_reporter},
            status="scheduled",
            terminal=False,
            outcome="scheduled",
            job_exc=exc,
        )

    if isinstance(exc, RetryAfter):
        return await _run_terminal_path(
            job=job,
            worker_id=worker_id,
            progress_buffers=progress_buffers,
            worker_pool=worker_pool,
            settings=settings,
            redis_client=redis_client,
            disowned_jobs=disowned_jobs,
            job_log=log,
            ctx=ctx,
            handler=_handle_retry_after,
            handler_args=(backend, job, worker_id, exc, consumer_span, log, actor_config),
            handler_kwargs={"error_reporter": error_reporter},
            status="scheduled",
            terminal=False,
            outcome="scheduled",
            job_exc=exc,
        )

    if isinstance(exc, ReservationUnavailable):
        return await _run_terminal_path(
            job=job,
            worker_id=worker_id,
            progress_buffers=progress_buffers,
            worker_pool=worker_pool,
            settings=settings,
            redis_client=redis_client,
            disowned_jobs=disowned_jobs,
            job_log=log,
            ctx=ctx,
            handler=_handle_reservation_class_denied,
            handler_args=(backend, job, worker_id, exc, consumer_span, log, actor_config),
            handler_kwargs={
                "awaiting_prefix": "reservation:",
                "outcome": "reservation_denied",
                "debug_event": "consume-reservation-denied-noop",
                "error_reporter": error_reporter,
            },
            status="scheduled",
            terminal=False,
            outcome="scheduled",
            job_exc=exc,
        )

    return await _run_terminal_path(
        job=job,
        worker_id=worker_id,
        progress_buffers=progress_buffers,
        worker_pool=worker_pool,
        settings=settings,
        redis_client=redis_client,
        disowned_jobs=disowned_jobs,
        job_log=log,
        ctx=ctx,
        handler=_handle_generic_exception,
        handler_args=(
            backend,
            job,
            worker_id,
            exc,
            actor_config,
            max_retry_backoff,
            consumer_span,
            log,
        ),
        handler_kwargs={"error_reporter": error_reporter, "text": text},
        status="failed",
        terminal=True,
        outcome="failed",
        job_exc=exc,
    )

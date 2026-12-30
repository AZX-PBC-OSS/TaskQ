"""Recognise a terminal write whose commit outlived its acknowledgement.

A pool-path terminal write can commit on Postgres and still surface as an
infrastructure error: the socket dies after the server processed the
statement, so the worker never sees the acknowledgement. The write's own
retry then re-runs the fenced statement against a row that already left
``running``, the fence matches nothing, and the retry answers with the
fence-miss sentinel (``None`` / ``"noop"``). That answer is
indistinguishable, at the call site, from a genuine lease-reclaim fence
miss, and reading it as one skips the success-side work of a job that
actually committed: the ``on_success`` hook, the terminal state-change
publication, and the consumed-message and process-duration metrics.

The factories here build the pair of callbacks
:func:`taskq.worker._handlers._terminal_write_with_retry` runs on that
ambiguity. ``is_fence_miss`` names the sentinel of the write's own result
vocabulary, and ``recover_committed`` reads the row back through the
existing :meth:`~taskq.backend._protocol.Backend.get` and answers the
outcome the write would have returned had its acknowledgement arrived:
the row itself for the row-returning terminal writes, the written row
for ``mark_failed_or_retry``, the tri-state branch for the deferral
family.

Every read-back predicate below is derived from the exact columns its
statement writes, and fails closed: a row that does not prove the
transition answers ``None``, the caller keeps the fence-miss sentinel, and
the row stays the arbiter. The predicates exist because several statement
families write the same terminal shape (a ``failed`` row stamped
``DeadlineExceeded`` is written by the retry deadline arm, the snooze and
retry-after deadline arms, the reclaim sweep, and the shutdown release),
so a predicate may only claim an outcome when its family's own discriminator
is present. Shared conjuncts come first: the row must still carry this
attempt's ``claim_epoch`` and have released its lock, which every terminal
and deferral arm does. The family predicates still have to reject the
same-epoch rows a reclaim sweep can leave behind.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal, assert_never

from taskq._json import sanitize_surrogates
from taskq.backend._protocol import Backend, ErrorInfo, JobRow, SnoozeOutcome
from taskq.backend._sql_fragments import (
    DEADLINE_EXCEEDED_MESSAGE,
    DEADLINE_RETRY_EXCEEDED_MESSAGE,
)
from taskq.constants import (
    BUDGET_EXHAUSTED_MESSAGE,
    CANCEL_ORIGIN_COOPERATIVE,
    CANCEL_ORIGIN_FORCED,
    CANCEL_ORIGIN_UNREQUESTED,
    ERROR_CLASS_DEADLINE_EXCEEDED,
    ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED,
)
from taskq.obs import record_job_interrupted

__all__ = [
    "AckRecovery",
    "cancelled_ack_recovery",
    "failed_ack_recovery",
    "interrupted_ack_recovery",
    "retry_ack_recovery",
    "retry_after_ack_recovery",
    "snoozed_ack_recovery",
    "succeeded_ack_recovery",
]

# The tri-state result vocabularies of the three terminal writes that report a
# string outcome. They mirror the ``Backend`` protocol's inline return
# literals, and drift is caught by the type checker at the call sites, where
# _terminal_write_with_retry's result type comes from the write's own
# annotation.
type SnoozeWriteResult = Literal["scheduled", "failed", "noop"]
type RetryAfterWriteResult = Literal[
    "scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"
]
type InterruptWriteResult = Literal["pending", "scheduled", "failed:DeadlineExceeded", "noop"]

#: The cancel origins a ``mark_cancelled`` commit can stamp: the row's own
#: evidence (a request at phase 1, a forced escalation at phase 2, or neither)
#: decides which, so all three are admissible. Sweep-cancel leaves the marker
#: unset, and the pending-cancel and abandoned markers belong to other writers,
#: so their presence means this write did not commit.
_CANCEL_ORIGINS: frozenset[str] = frozenset(
    {CANCEL_ORIGIN_COOPERATIVE, CANCEL_ORIGIN_FORCED, CANCEL_ORIGIN_UNREQUESTED}
)


@dataclass(frozen=True, slots=True)
class AckRecovery[T]:
    """The two callbacks that let a terminal write survive a lost ack.

    ``is_fence_miss`` reads the write's own result vocabulary, and
    ``recover_committed`` re-reads the row and answers the outcome the write
    would have returned, or ``None`` when the row does not prove it.
    """

    is_fence_miss: Callable[[T], bool]
    recover_committed: Callable[[], Awaitable[T | None]]


# ── Fence-miss sentinels, one per result vocabulary ────────────────────


def _row_is_none(row: JobRow | None) -> bool:
    """``None`` as a fenced-out write's answer: the row-returning terminal
    writes (``mark_succeeded``, ``mark_succeeded_with_conn``,
    ``mark_cancelled``) return ``None`` when their fence matched no row,
    and ``mark_failed_or_retry``'s safe wrapper turns its ownership
    mismatch into ``None``."""
    return row is None


def _outcome_is_noop(outcome: str) -> bool:
    return outcome == "noop"


# ── Shared read-back machinery ─────────────────────────────────────────


def _claim_released(row: JobRow, job: JobRow) -> bool:
    """The conjuncts every read-back requires before a family predicate runs.

    The row must still be this attempt's claim (the ``claim_epoch`` fence, so
    a re-claim that advanced the epoch is never mistaken for our commit) and
    must have released its lock, which every terminal and deferral arm does.
    """
    return (
        row.claim_epoch == job.claim_epoch
        and row.locked_by_worker is None
        and row.lock_expires_at is None
    )


def _row_read_back[R](
    backend: Backend,
    job: JobRow,
    classify: Callable[[JobRow], R | None],
    on_committed: Callable[[JobRow], None] | None = None,
) -> Callable[[], Awaitable[R | None]]:
    """Build the read-back callback for one family's *classify* predicate.

    *on_committed* re-runs the write's non-durable side effect for the row
    the read-back credits. Only the interruption release has one (its
    released counter is emitted by the statement's own return path, which a
    lost acknowledgement skips). The other factories only classify the row
    and return its committed outcome.
    """

    async def recover_committed() -> R | None:
        row = await backend.get(job.id)
        if row is None or not _claim_released(row, job):
            return None
        outcome = classify(row)
        if outcome is not None and on_committed is not None:
            on_committed(row)
        return outcome

    return recover_committed


def _stored_text_matches(stored: str | None, written: str | None) -> bool:
    """Compare stored error text with what the write was handed.

    Postgres binds derived error text through
    :func:`~taskq._json.sanitize_surrogates` (an unencodable codepoint would
    otherwise fail the bind as a misread infra error), while the in-memory
    twin stores the text verbatim, so an escaped copy of the written value is
    the second acceptable spelling rather than a mismatch.
    """
    if written is None:
        return stored is None
    escaped: str = sanitize_surrogates(written)
    return stored in (written, escaped)


def _attempt_stands(row: JobRow, job: JobRow) -> bool:
    """The un-refunded attempt epoch, shared by every terminal arm.

    The deferral arms refund the claim's increment instead, and read the
    refunded epoch themselves.
    """
    return row.attempt == job.attempt


def _finished(row: JobRow) -> bool:
    return row.finished_at is not None


# ── mark_succeeded ─────────────────────────────────────────────────────


def succeeded_ack_recovery(backend: Backend, job: JobRow) -> AckRecovery[JobRow | None]:
    """Read back a committed ``mark_succeeded``.

    Archived rows are eligible: :meth:`Backend.get` falls back to
    ``jobs_archive``, and a pruned terminal row is still proof the write
    landed. A newer claim (a higher ``claim_epoch``) or an operator
    ``retry_job`` re-pend (status ``pending``) does not match.

    The recovered answer is the recovered terminal row for the attempt,
    read back through :meth:`Backend.get`; because it is a later read, it
    can reflect subsequent permitted edits and result-expiry shaping
    rather than guaranteeing the exact fields the write itself produced.
    The ``on_success`` hook receives this attempt's terminal row on the
    lost-ack path too.
    """

    def classify(row: JobRow) -> JobRow | None:
        if _finished(row) and _attempt_stands(row, job) and row.status == "succeeded":
            return row
        return None

    return AckRecovery(
        is_fence_miss=_row_is_none,
        recover_committed=_row_read_back(backend, job, classify),
    )


# ── mark_failed_or_retry: the terminal failed arm ──────────────────────


def failed_ack_recovery(
    backend: Backend, job: JobRow, error_info: ErrorInfo
) -> AckRecovery[JobRow | None]:
    """Read back a committed terminal ``mark_failed_or_retry``.

    The row must carry this attempt's own failure text, and the
    ``DeadlineExceeded`` / ``DEADLINE_EXCEEDED_MESSAGE`` / no-traceback
    signature is rejected outright: the reclaim sweep and the shutdown
    release stamp exactly that shape, so accepting it would attribute a
    deadline the actor never raised to the actor's failure.
    """

    def classify(row: JobRow) -> JobRow | None:
        if row.status != "failed" or not _attempt_stands(row, job) or not _finished(row):
            return None
        if (
            row.error_class == ERROR_CLASS_DEADLINE_EXCEEDED
            and row.error_message == DEADLINE_EXCEEDED_MESSAGE
            and row.error_traceback is None
        ):
            return None
        committed = (
            row.error_class == error_info.error_class
            and _stored_text_matches(row.error_message, error_info.error_message)
            and _stored_text_matches(row.error_traceback, error_info.error_traceback)
        )
        return row if committed else None

    return AckRecovery(
        is_fence_miss=_row_is_none,
        recover_committed=_row_read_back(backend, job, classify),
    )


# ── mark_failed_or_retry: the retried arm ──────────────────────────────


def retry_ack_recovery(
    backend: Backend, job: JobRow, error_info: ErrorInfo
) -> AckRecovery[JobRow | None]:
    """Read back a committed retrying ``mark_failed_or_retry``.

    Two arms can commit: the retried arm (status ``scheduled``, this
    attempt's epoch standing, the actor's error class, no interrupt bump) and
    the deadline arm, which refuses the retry and lands the row ``failed``
    with its own uniquely-written message. Status ``pending`` never matches
    even though the retried arm could produce it in principle: the backend
    floors the retry delay at ``MIN_DEFERRAL_INTERVAL``, so a ``pending`` row
    is the reclaim sweep's shape, not this write's.
    """

    def classify(row: JobRow) -> JobRow | None:
        if not _attempt_stands(row, job):
            return None
        if row.status == "scheduled":
            committed = (
                not _finished(row)
                and row.interrupt_count == job.interrupt_count
                and row.error_class == error_info.error_class
            )
            return row if committed else None
        if row.status == "failed":
            committed = _finished(row) and row.error_message == DEADLINE_RETRY_EXCEEDED_MESSAGE
            return row if committed else None
        return None

    return AckRecovery(
        is_fence_miss=_row_is_none,
        recover_committed=_row_read_back(backend, job, classify),
    )


# ── mark_cancelled ─────────────────────────────────────────────────────


def cancelled_ack_recovery(backend: Backend, job: JobRow) -> AckRecovery[JobRow | None]:
    """Read back a committed ``mark_cancelled``.

    The origin marker is not pinned to the dispatch-time snapshot: an
    operator cancel request can arrive while the actor runs, so the row's own
    evidence decides between the three cancel origins.

    The recovered answer is the recovered terminal row for the attempt,
    read back through :meth:`Backend.get`; because it is a later read, it
    can reflect subsequent permitted edits rather than guaranteeing the
    exact fields the write itself produced. The ``on_cancel`` hook
    receives this attempt's terminal row on the lost-ack path too.
    """

    def classify(row: JobRow) -> JobRow | None:
        if (
            row.status == "cancelled"
            and _attempt_stands(row, job)
            and _finished(row)
            and row.error_class in _CANCEL_ORIGINS
        ):
            return row
        return None

    return AckRecovery(
        is_fence_miss=_row_is_none,
        recover_committed=_row_read_back(backend, job, classify),
    )


# ── mark_snoozed ───────────────────────────────────────────────────────


def snoozed_ack_recovery(
    backend: Backend, job: JobRow, *, outcome: SnoozeOutcome
) -> AckRecovery[SnoozeWriteResult]:
    """Read back a committed ``mark_snoozed``.

    The deferral arms refund the claim's increment, so the committed row
    carries ``job.attempt - 1``. The three-way counter match for snoozed,
    denied, and released outcomes separates the commit from every other
    writer of a ``scheduled`` row. The deadline arm's plain-snooze shape is
    byte-identical
    to the reclaim sweep's and the shutdown release's, so it fails closed; a
    denied job's deadline failure is recoverable only because its
    ``rate_limit_blocked_count`` bump is unique to this statement.
    """

    def classify(row: JobRow) -> SnoozeWriteResult | None:
        if row.status in ("scheduled", "pending"):
            if row.attempt != job.attempt - 1 or _finished(row):
                return None
            if outcome == "snoozed":
                committed = (
                    row.snooze_count == job.snooze_count + 1
                    and row.rate_limit_blocked_count == job.rate_limit_blocked_count
                )
            elif outcome in ("reservation_denied", "rate_limit_denied"):
                committed = (
                    row.rate_limit_blocked_count == job.rate_limit_blocked_count + 1
                    and row.snooze_count == job.snooze_count
                )
            elif outcome == "released":
                committed = (
                    row.snooze_count == job.snooze_count
                    and row.rate_limit_blocked_count == job.rate_limit_blocked_count
                )
            else:
                # A fifth deferral outcome is a decision nobody wrote a
                # read-back predicate for; refuse to guess one.
                assert_never(outcome)
            return "scheduled" if committed else None
        if (
            row.status == "failed"
            and outcome in ("reservation_denied", "rate_limit_denied")
            and _attempt_stands(row, job)
            and _finished(row)
            and row.error_message == DEADLINE_EXCEEDED_MESSAGE
            and row.rate_limit_blocked_count == job.rate_limit_blocked_count + 1
        ):
            return "failed"
        return None

    return AckRecovery(
        is_fence_miss=_outcome_is_noop,
        recover_committed=_row_read_back(backend, job, classify),
    )


# ── mark_retry_after ───────────────────────────────────────────────────


async def _has_consuming_retry_after_attempt(backend: Backend, job: JobRow) -> bool:
    """Confirm the attempt row that ``mark_retry_after_consume_true`` writes atomically.

    A zero-delay consuming ``RetryAfter`` lands ``status = 'pending'``, the same
    status a reclaim sweep or heartbeat isolate stamps when re-pending a row.
    Checking the attempt record written in the same statement separates them on
    both PostgreSQL and ``InMemoryBackend``: a consuming ``RetryAfter`` records
    ``outcome = 'snoozed'`` with ``error_class = 'RetryAfter'`` for this claim's
    ``(attempt, started_at)``, whereas reclaim and isolate record
    ``outcome = 'crashed'``.
    """
    if job.started_at is None:
        return False
    attempts = await backend.get_attempts(job.id)
    return any(
        att.attempt == job.attempt
        and att.started_at == job.started_at
        and att.outcome == "snoozed"
        and att.error_class == "RetryAfter"
        for att in attempts
    )


def retry_after_ack_recovery(
    backend: Backend, job: JobRow, *, consume_budget: bool, delay: timedelta
) -> AckRecovery[RetryAfterWriteResult]:
    """Read back a committed ``mark_retry_after``.

    The consuming arm keeps the attempt epoch and adds an attempt row; the
    non-consuming arm refunds the epoch and bumps ``snooze_count``. A positive
    consuming delay lands ``scheduled``, while a zero consuming delay lands
    ``pending`` and clears ``last_heartbeat_at`` alongside its ``RetryAfter``
    attempt row, which separates it from a reclaim sweep's ``pending`` row. A
    consuming retry can also refuse on budget, and only that arm writes
    ``MaxAttemptsExceeded`` with the budget message. The deadline arm fails
    closed: its row shape is byte-identical to the reclaim sweep's and the
    shutdown release's.
    """

    async def recover_committed() -> RetryAfterWriteResult | None:
        row = await backend.get(job.id)
        if row is None or not _claim_released(row, job):
            return None
        if row.status == "failed":
            committed = (
                _attempt_stands(row, job)
                and _finished(row)
                and row.error_class == ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED
                and row.error_message == BUDGET_EXHAUSTED_MESSAGE
            )
            return "failed:MaxAttemptsExceeded" if committed else None
        if consume_budget:
            if (
                not _attempt_stands(row, job)
                or row.interrupt_count != job.interrupt_count
                or _finished(row)
            ):
                return None
            if row.status == "scheduled":
                return "scheduled"
            if (
                row.status == "pending"
                and delay <= timedelta(0)
                and row.last_heartbeat_at is None
                and await _has_consuming_retry_after_attempt(backend, job)
            ):
                return "scheduled"
            return None
        committed = (
            row.status in ("scheduled", "pending")
            and row.attempt == job.attempt - 1
            and row.snooze_count == job.snooze_count + 1
            and not _finished(row)
        )
        return "scheduled" if committed else None

    return AckRecovery(
        is_fence_miss=_outcome_is_noop,
        recover_committed=recover_committed,
    )


# ── mark_interrupted ───────────────────────────────────────────────────


def interrupted_ack_recovery(backend: Backend, job: JobRow) -> AckRecovery[InterruptWriteResult]:
    """Read back a committed ``mark_interrupted``.

    The release arm keeps the attempt epoch (an interruption is not a
    refunded deferral) and bumps ``interrupt_count``; the status says whether
    the release parked behind a hold. The deadline arm fails closed, its row
    shape being shared with the reclaim sweep and the shutdown release.

    The release counter is re-established here because the statement emits
    it on its own return path, which a lost acknowledgement never reaches.
    The emission is claim-keyed, so the shutdown's two release writers
    observing the same claim still produce one increment.
    """

    def classify(row: JobRow) -> InterruptWriteResult | None:
        committed = (
            row.status in ("pending", "scheduled")
            and _attempt_stands(row, job)
            and row.interrupt_count == job.interrupt_count + 1
            and not _finished(row)
        )
        if not committed:
            return None
        return "pending" if row.status == "pending" else "scheduled"

    def account(row: JobRow) -> None:
        record_job_interrupted(
            row.actor,
            held=row.status == "scheduled",
            job_id=job.id,
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        )

    return AckRecovery(
        is_fence_miss=_outcome_is_noop,
        recover_committed=_row_read_back(backend, job, classify, on_committed=account),
    )

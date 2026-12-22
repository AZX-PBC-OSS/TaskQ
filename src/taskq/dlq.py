"""Dead-letter queue carriers and vocabulary.

A dead letter is a *reference* to a terminal job that cannot be retried
without operator intervention, together with the structural reason it
landed there. The entry deliberately duplicates no payload, traceback, or
result: the single source of truth for the job's data stays the ``jobs``
row (with ``jobs_archive`` as the fallback tier). This module therefore
holds only immutable scalars and is importable without a database driver,
so :mod:`taskq.testing` can mirror the same contract without pulling
``asyncpg`` into its import graph.

The module lives at the package root rather than under
``taskq.backend`` because both the production backend and the in-memory
mirror own the vocabulary, and neither may depend on the other. It also
owns the driver-free statement that samples the OPEN episode population
(:data:`_QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE`), because three callers
execute that one text: the backend's bounded summary read, the
maintenance leader's depth/age gauges, and
:func:`taskq.insights.fetch_open_dead_letter_summary`. Keeping it here
is what lets ``taskq.insights`` stay asyncpg-free.

Cursor encoding is the project's ``iso|uuid`` keyset shape, the same one
:func:`taskq.backend._cursor.encode_batch_cursor` uses. It is duplicated
here (two lines) rather than imported because ``taskq.backend._cursor``
imports the protocol module, which imports this one; importing it back
would create a cycle. The DLQ pagination tests pin this codec's behaviour
on both backends.
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, get_args
from uuid import UUID

from taskq._timestamps import parse_iso_utc
from taskq.constants import check_max_attempts_domain

if TYPE_CHECKING:
    # Annotations only: ``taskq.backend._protocol`` imports these carriers
    # at runtime, so a runtime import here would be circular.
    from taskq.backend._protocol import JobId

__all__ = [
    "DEAD_LETTER_OWNER_KINDS",
    "DEAD_LETTER_REASONS",
    "DEAD_LETTER_SOURCE_STATUSES",
    "DEAD_LETTER_STATES",
    "REDRIVE_METADATA_STRIP_KEYS",
    "WORKFLOW_RETRY_COMMAND_PLACEHOLDER",
    "DeadLetterEntry",
    "DeadLetterFilter",
    "DeadLetterOwnerKind",
    "DeadLetterPage",
    "DeadLetterReason",
    "DeadLetterSourceStatus",
    "DeadLetterState",
    "DeadLetterSummary",
    "DiscardBatchResult",
    "RedriveBatchResult",
    "RedriveOutcome",
    "RedriveSourceFacts",
    "RedriveStatus",
    "classify_dead_letter_reason",
    "classify_redrive_refusal",
    "decode_dead_letter_cursor",
    "encode_dead_letter_cursor",
    "parse_dead_letter_owner_kind",
    "parse_dead_letter_reason",
    "parse_dead_letter_source_status",
    "parse_dead_letter_state",
    "validate_redrive_arguments",
    "workflow_retry_command",
]


type DeadLetterReason = Literal[
    "poison",
    "deadline_exceeded",
    "crashed",
    "non_retryable",
    "retries_exhausted",
    "failed",
]
"""Structural reason a job was dead-lettered.

The ladder is ordered and evaluated top-down by both backends (the PG
trigger in ``01.00.48_02_pre_dead_letter_trigger.sql`` and
:func:`classify_dead_letter_reason` in the in-memory mirror), so a job
carrying two applicable labels always reports the earlier one:

1. ``poison`` — the payload/result could not be decoded, encoded, or
   validated across the execution boundary (``CorruptJobDataError``,
   ``PayloadValidationError``, ``ResultTooLarge``, ``UnencodableValue``,
   ``IsolatedPayloadTooLargeError``, ``IsolatedResultValidationError``).
   Retrying cannot help until the data or schema contract is fixed.
2. ``deadline_exceeded`` — the ``schedule_to_close`` budget elapsed.
3. ``crashed`` — the worker owning the attempt disappeared.
4. ``non_retryable`` — the actor declared the outcome non-retryable.
5. ``retries_exhausted`` — the attempt counter reached its ceiling.
6. ``failed`` — any other terminal failure.
"""

DEAD_LETTER_REASONS: Final[frozenset[str]] = frozenset(get_args(DeadLetterReason.__value__))
"""Runtime membership set of :data:`DeadLetterReason`."""

type DeadLetterState = Literal["open", "redriven", "discarded", "source_reopened"]
"""Lifecycle of one dead-letter episode.

``open`` is the only live state; the other three are closed outcomes.
``source_reopened`` is written automatically when the source job leaves
``failed``/``crashed`` (an operator retry of the source row), so the
entry and the source can never disagree about whether the episode is
still unresolved.
"""

DEAD_LETTER_STATES: Final[frozenset[str]] = frozenset(get_args(DeadLetterState.__value__))
"""Runtime membership set of :data:`DeadLetterState`."""

type DeadLetterOwnerKind = Literal["vanilla", "workflow_node"]
"""Who owns the failed row.

``workflow_node`` entries are never redriven through this surface: a
workflow node is retried through the workflow engine so its ledger claim
and run state stay coherent. The entry still records the failure so an
operator can see it.
"""

DEAD_LETTER_OWNER_KINDS: Final[frozenset[str]] = frozenset(get_args(DeadLetterOwnerKind.__value__))
"""Runtime membership set of :data:`DeadLetterOwnerKind`."""

type DeadLetterSourceStatus = Literal["failed", "crashed"]
"""The only terminal statuses that create an entry."""

DEAD_LETTER_SOURCE_STATUSES: Final[frozenset[str]] = frozenset(
    get_args(DeadLetterSourceStatus.__value__)
)
"""Runtime membership set of :data:`DeadLetterSourceStatus`."""

type RedriveStatus = Literal[
    "redriven",
    "already_redriven",
    "would_redrive",
    "not_found",
    "not_open",
    "source_unavailable",
    "skipped_workflow_owned",
    "skipped_batch_member",
    "skipped_deadline_required",
    "skipped_singleton_active",
]
"""Outcome of one dead-letter redrive attempt.

``redriven`` and ``already_redriven`` are the successful outcomes,
``would_redrive`` is a bulk dry-run preview, and every other status is a
refusal that leaves the source job and the episode unchanged.
"""
REDRIVE_METADATA_STRIP_KEYS: Final[tuple[str, ...]] = (
    "batch_id",
    "wf_emit_reservation",
    "blocking_reason",
    "wf_deferral",
    "wf_emit_backpressure",
    "wf_not_draining",
    "cancel_phase",
    "peer_cancel",
)
"""Source-metadata keys owned by a finished episode.

The clone starts clean, the same strip the PG ``retry_job`` statement
applies. Shared so the PG SQL renderer and the in-memory mirror cannot
drift apart on which keys an episode owns.
"""

_WORKFLOW_RETRY_VERB: Final[tuple[str, ...]] = ("taskq", "flows", "retry")

WORKFLOW_RETRY_COMMAND_PLACEHOLDER: Final[str] = " ".join(
    (*_WORKFLOW_RETRY_VERB, "<flow_id>", "<step_key>")
)
"""The workflow-retry verb with its arguments unquoted.

A refusal that cannot name the episode's flow and step still has to name the
verb that owns it. Built from the same tokens as
:func:`workflow_retry_command` (never ``shlex.join`` of the placeholders,
which would quote ``<flow_id>`` into a command that cannot be pasted).
"""


def workflow_retry_command(flow_id: str | None, step_key: str | None) -> str | None:
    """The copy-pastable verb that retries one workflow node.

    ``None`` when the episode names no node: a caller then falls back to
    :data:`WORKFLOW_RETRY_COMMAND_PLACEHOLDER` rather than printing a command
    with a hole in it. Ids are arbitrary text (a flow id can carry a space or
    a shell metacharacter), so the command is shell-quoted.
    """
    if flow_id is None or step_key is None:
        return None
    return shlex.join((*_WORKFLOW_RETRY_VERB, flow_id, step_key))


def _parse_closed(value: str, allowed: frozenset[str], what: str) -> str:
    if value not in allowed:
        raise ValueError(f"invalid {what}: {value!r}; expected one of {sorted(allowed)}")
    return value


def parse_dead_letter_reason(value: str) -> DeadLetterReason:
    """Narrow a stored ``dlq_reason`` to :data:`DeadLetterReason`.

    Raises :class:`ValueError` on drift from the persisted vocabulary so a
    hand-edited or pre-migration row fails loudly at the read boundary
    rather than being trusted.
    """
    return _parse_closed(value, DEAD_LETTER_REASONS, "dead-letter reason")  # type: ignore[return-value]  # Why: the membership check above proves the Literal value.


def parse_dead_letter_state(value: str) -> DeadLetterState:
    """Narrow a stored episode state to :data:`DeadLetterState`.

    Raises:
        ValueError: The value is outside the persisted vocabulary.
    """
    return _parse_closed(value, DEAD_LETTER_STATES, "dead-letter state")  # type: ignore[return-value]  # Why: the membership check above proves the Literal value.


def parse_dead_letter_owner_kind(value: str) -> DeadLetterOwnerKind:
    """Narrow a stored owner kind to :data:`DeadLetterOwnerKind`.

    Raises:
        ValueError: The value is outside the persisted vocabulary.
    """
    return _parse_closed(value, DEAD_LETTER_OWNER_KINDS, "dead-letter owner kind")  # type: ignore[return-value]  # Why: the membership check above proves the Literal value.


def parse_dead_letter_source_status(value: str) -> DeadLetterSourceStatus:
    """Narrow a stored source status to :data:`DeadLetterSourceStatus`.

    Raises:
        ValueError: The value is outside the persisted vocabulary.
    """
    return _parse_closed(value, DEAD_LETTER_SOURCE_STATUSES, "dead-letter source status")  # type: ignore[return-value]  # Why: the membership check above proves the Literal value.


_POISON_ERROR_CLASSES: Final[frozenset[str]] = frozenset(
    {
        "CorruptJobDataError",
        "IsolatedPayloadTooLargeError",
        "IsolatedResultValidationError",
        "PayloadValidationError",
        "ResultTooLarge",
        "UnencodableValue",
    }
)


def classify_dead_letter_reason(
    *,
    error_class: str | None,
    status: DeadLetterSourceStatus,
    retry_kind: str,
    attempt: int,
    max_attempts: int,
) -> DeadLetterReason:
    """The structural reason ladder shared by both backends.

    The PG trigger embeds the same ladder in SQL; a parity test drives
    both backends through the same terminal writes so the two spellings
    cannot drift. Order matters — see :data:`DeadLetterReason`.
    """
    if error_class in _POISON_ERROR_CLASSES:
        return "poison"
    if error_class == "DeadlineExceeded":
        return "deadline_exceeded"
    if status == "crashed":
        return "crashed"
    if retry_kind == "non_retryable":
        return "non_retryable"
    if attempt >= max_attempts:
        return "retries_exhausted"
    return "failed"


def encode_dead_letter_cursor(entered_at: datetime, dead_letter_id: UUID) -> str:
    """Encode the ``(entered_at DESC, dead_letter_id DESC)`` keyset cursor."""
    return f"{entered_at.isoformat()}|{dead_letter_id}"


def decode_dead_letter_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Decode a dead-letter cursor to the columns' own Python types.

    Returning an aware-UTC ``datetime`` and a ``UUID`` — not the raw text — is
    required: asyncpg infers each placeholder's type from its ``::`` cast
    and refuses a ``str`` for ``timestamptz``/``uuid``, and normalizing to UTC
    here turns offset-induced range overflow into ``ValueError`` before bind.
    """
    parts = cursor.split("|", 1)
    if len(parts) != 2:
        raise ValueError(f"Invalid dead-letter cursor format: {cursor!r}")
    entered_at = parse_iso_utc(parts[0], require_offset=True)
    return entered_at, UUID(parts[1])


@dataclass(frozen=True, slots=True)
class DeadLetterEntry:
    """Read-model of one ``dead_letter_entries`` row.

    Every field is an immutable scalar, so a returned entry can never
    alias mutable storage. The job's payload, error text, and result are
    *not* here by design: use ``source_job_id`` to read the source row
    through ``get`` (which falls back to ``jobs_archive``).
    """

    dead_letter_id: UUID
    source_job_id: JobId
    source_attempt: int
    source_finished_at: datetime | None
    actor: str
    queue: str
    error_class: str | None
    original_status: DeadLetterSourceStatus
    dlq_reason: DeadLetterReason
    owner_kind: DeadLetterOwnerKind
    flow_id: str | None
    step_key: str | None
    has_batch_id: bool
    entered_at: datetime
    state: DeadLetterState
    request_id: UUID | None = None
    """Caller idempotency token; its repeated redrive returns ``already_redriven``."""
    redriven_job_id: UUID | None = None
    closed_at: datetime | None = None
    closed_by: str | None = None
    close_reason: str | None = None


@dataclass(frozen=True, slots=True)
class DeadLetterFilter:
    """Predicates for the DLQ read and bulk redrive/discard surfaces.

    Pagination is a property of the *call* (``limit`` / ``cursor``), not
    the filter: the same predicate set drives a paginated list and an
    unpaginated bounded bulk write, exactly as :class:`JobFilter` does for
    ``list_jobs`` and ``cancel_where``. A filter with no predicates is
    legal here because the DLQ surface is open-set scoped: every operation
    already implies ``state = 'open'``, so there is no unbounded table-wide
    mutation to guard against.
    """

    actor: str | None = None
    queue: str | None = None
    error_class: str | None = None
    dlq_reason: DeadLetterReason | None = None
    owner_kind: DeadLetterOwnerKind | None = None
    source_job_id: JobId | None = None

    def has_predicates(self) -> bool:
        """Whether at least one predicate narrows the open set.

        The operator surfaces use it to reject a bulk redrive/discard that
        named no target at all. New predicate fields MUST be added here and
        in ``taskq.backend._dlq_read._filter_conditions``; the two are kept
        in sync manually, the :meth:`JobFilter.has_predicates` contract.
        """
        return (
            self.actor is not None
            or self.queue is not None
            or self.error_class is not None
            or self.dlq_reason is not None
            or self.owner_kind is not None
            or self.source_job_id is not None
        )


@dataclass(frozen=True, slots=True)
class DeadLetterPage:
    """One keyset page of open dead letters, newest first."""

    entries: list[DeadLetterEntry]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class DeadLetterSummary:
    """Bounded operational snapshot of the open dead-letter queue.

    ``open_count`` is exact when ``truncated`` is false. When the open
    population exceeds the caller's ``sample_cap`` the true depth is only
    known to be greater than the cap, so ``open_count`` reports the sampled
    floor (``sample_cap``) with ``truncated`` true rather than claiming an
    unbounded count. The leader gauge publishes its raw look-ahead depth
    instead, saturating at ``DEAD_LETTER_DEPTH_SAMPLE_CAP + 1``.

    ``oldest_open_age_seconds`` is the age of the oldest *open* episode, so
    it is exact even when the depth is truncated: ``None`` when no episode
    is open (never a fabricated ``0.0``), a non-negative float otherwise.
    ``installed`` is false only for a positively identified pre-``01.00.48``
    installation whose schema has no ``dead_letter_entries`` table yet; every
    other reason the table cannot be read raises instead.
    """

    installed: bool
    open_count: int
    truncated: bool
    sample_cap: int
    oldest_open_age_seconds: float | None


# The open-episode sample: the cap-bounded depth and the oldest open
# episode, one statement so both readings describe the same moment ($1 is
# the caller's sample cap plus one look-ahead row).
#
# BOTH arms are served by ``dead_letter_entries_open_entered_idx`` (partial
# on ``state = 'open'``, keyed ``entered_at DESC, dead_letter_id DESC``)
# and read a bounded number of index tuples: the depth arm stops at the
# ``LIMIT`` and the age arm is a ``min()`` the planner answers with one
# backward index tuple. The explicit ``ORDER BY`` on the depth arm's index
# keys is load-bearing, not decoration: without it the planner answers the
# bare ``WHERE state = 'open'`` with a sequential scan once the open
# population looks cheap to walk, exactly the unbounded read the cap exists
# to prevent (``tests/test_dlq_leader_observability.py`` pins the plan).
#
# The age arm is its own aggregate subquery rather than a same-level
# ``EXTRACT(... - min(entered_at))``: the MIN/MAX index optimization only
# applies to a bare aggregate target, so a same-level subtraction would
# walk the whole open index to compute the minimum. The timestamp itself is
# the row's identity for both consumers (the backend publishes the derived
# age, the insights read publishes both), so it is selected once and the
# age is one server-side expression over it.
# ``statement_timestamp()`` (stable) is the same two-clock rule the sibling
# samplers follow, and the subtraction itself is server-side, so the age is
# measured on the database clock. ``min()`` over an empty population is
# NULL, which callers publish as no open episode (never a fabricated age).
_QUERY_DEAD_LETTER_SAMPLE_SQL_TEMPLATE = (
    "SELECT depth_arm.depth, "
    "oldest_arm.oldest_open_at, "
    "EXTRACT(EPOCH FROM (statement_timestamp() - oldest_arm.oldest_open_at))::float8 "
    "AS oldest_age_seconds "
    "FROM (SELECT count(*) AS depth FROM ("
    'SELECT 1 FROM "{schema}".dead_letter_entries '
    "WHERE state = 'open' "
    "ORDER BY entered_at DESC, dead_letter_id DESC "
    "LIMIT $1) AS capped) AS depth_arm, "
    "(SELECT min(entered_at) AS oldest_open_at "
    'FROM "{schema}".dead_letter_entries '
    "WHERE state = 'open') AS oldest_arm"
)

#: The transaction-local planner settings that keep the sample an ordered
#: index walk (see the template's comment). A practically unbounded LIMIT
#: otherwise prices a bitmap scan plus sort above that walk, so both
#: alternatives are disabled and ``force_custom_plan`` replans against the
#: tables' CURRENT shape: a generic plan formed while the open population
#: was small cannot outlive it. The sort pin also keeps time-ordered UUIDv7
#: ids on the open-entered index rather than the narrower open-source one.
#: Every GUC resets with the transaction, so this statement is only
#: meaningful inside one (the callers open it).
DEAD_LETTER_SAMPLE_PLAN_CONTROLS_SQL: Final[str] = (
    "SELECT set_config('plan_cache_mode', 'force_custom_plan', true), "
    "set_config('enable_bitmapscan', 'off', true), "
    "set_config('enable_sort', 'off', true)"
)


@dataclass(frozen=True, slots=True)
class RedriveOutcome:
    """What one redrive attempt did, and why it did nothing.

    ``redriven_job_id`` is set for ``redriven`` and ``already_redriven``;
    ``flow_id``/``step_key`` are carried on ``skipped_workflow_owned`` so
    the operator client can name the workflow retry verb instead of
    guessing.

    The refused statuses are deliberately distinct so an operator can tell
    a row that needs a different action (a workflow retry, a batch
    re-enqueue, a deadline decision, a singleton wait) from a row that
    vanished. None is silently reported as success, and none mutates the
    source row or the entry.
    """

    dead_letter_id: UUID
    status: RedriveStatus
    redriven_job_id: UUID | None = None
    flow_id: str | None = None
    step_key: str | None = None

    @property
    def ok(self) -> bool:
        """Whether this outcome represents a live or already-completed redrive."""
        return self.status in ("redriven", "already_redriven")

    @property
    def is_preview(self) -> bool:
        """Whether this outcome is a dry run's answer, not a mutation."""
        return self.status == "would_redrive"

    @property
    def is_refusal(self) -> bool:
        """Whether the queue was left untouched because the episode is not redrivable.

        The complement of :attr:`ok` and :attr:`is_preview`, so an operator
        surface asks the outcome what happened instead of re-listing the
        status literals (``not_found`` is refused here too: nothing was done).
        """
        return not self.ok and not self.is_preview


@dataclass(frozen=True, slots=True)
class RedriveSourceFacts:
    """The source-row facts the shared refusal policy needs.

    Both backends normalise their source read into this shape so the refusal
    order and predicates are evaluated once, in :func:`classify_redrive_refusal`,
    instead of being hand-mirrored in SQL-record and ``JobRow`` code.
    """

    step_key: str | None
    has_batch_id: bool
    retry_kind: str
    deadline_elapsed: bool
    flow_id: str | None = None


def validate_redrive_arguments(*, max_attempts: int | None, time_budget: timedelta | None) -> None:
    """Validate the shared redrive knobs at both backend boundaries."""
    if max_attempts is not None:
        check_max_attempts_domain(max_attempts)
    if time_budget is not None and time_budget < timedelta(0):
        raise ValueError(f"time_budget must not be negative, got {time_budget!r}")


def classify_redrive_refusal(
    entry: DeadLetterEntry,
    source: RedriveSourceFacts,
    *,
    time_budget: timedelta | None,
) -> RedriveOutcome | None:
    """The hard refusals, in contract order, shared by both backends.

    A refusal never mutates the source or the entry. Each status names the
    operator's correct next action: workflow retry, batch re-enqueue, or an
    explicit deadline budget.
    """
    if entry.owner_kind == "workflow_node" or source.step_key is not None:
        return RedriveOutcome(
            dead_letter_id=entry.dead_letter_id,
            status="skipped_workflow_owned",
            flow_id=entry.flow_id or source.flow_id,
            step_key=entry.step_key or source.step_key,
        )
    if entry.has_batch_id or source.has_batch_id:
        return RedriveOutcome(
            dead_letter_id=entry.dead_letter_id,
            status="skipped_batch_member",
        )
    if source.retry_kind == "indefinite" and time_budget is None and source.deadline_elapsed:
        return RedriveOutcome(
            dead_letter_id=entry.dead_letter_id,
            status="skipped_deadline_required",
        )
    return None


@dataclass(frozen=True, slots=True)
class RedriveBatchResult:
    """Outcomes of a bounded bulk redrive, one per examined entry."""

    outcomes: tuple[RedriveOutcome, ...]
    dry_run: bool = False

    @property
    def redriven(self) -> int:
        """Entries this call created a clone for (or found already redriven)."""
        return sum(1 for outcome in self.outcomes if outcome.ok)


@dataclass(frozen=True, slots=True)
class DiscardBatchResult:
    """Entries closed as discarded by one bounded bulk discard."""

    dead_letter_ids: tuple[UUID, ...]
    dry_run: bool = False

    @property
    def discarded(self) -> int:
        """Number of dead-letter entries closed or previewed for discard."""
        return len(self.dead_letter_ids)

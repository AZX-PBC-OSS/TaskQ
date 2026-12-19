"""Structured decision records: validation, redaction, bounds, and persistence.

Actors and workflow steps record durable, redacted decisions into the
``job_events`` ledger (``kind='decision'``) through the internal
:class:`DecisionSink` seam, which the PostgreSQL and in-memory backends
implement without widening the public ``Backend`` protocol.

This module is neutral core: it depends only on other neutral modules so
``import taskq`` never pulls in ``taskq.workflows``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, Protocol, cast

import structlog
from pydantic import BaseModel
from tors import truncate_to_bounds

from taskq._io_redact import bounded_value_view, redact_json_doc, redact_text
from taskq._json import (
    NUL_JSONB_ERROR,
    _encoded_has_nul,  # pyright: ignore[reportPrivateUsage]  # Why: the byte-level NUL scan runs on the bytes already encoded for the size check - a second encode of the same dict would pay the walk twice.
    check_no_nul_str,
    dumps,
)
from taskq.backend._protocol import EVENT_KIND_DECISION, EventRow, JobId
from taskq.obs._otel import record_decision_persist_failure
from taskq.obs._redact_exc import safe_exception_message

type DecisionOrigin = Literal["actor", "engine"]
type DecisionDroppedReason = Literal["attempt_limit_exceeded", "no_sink"]

#: The persisted envelope's schema version. Bumped only for a breaking shape
#: change; readers reject a version they do not understand.
DECISION_ENVELOPE_VERSION: Final[int] = 1

MAX_DECISION_OUTCOME_CHARS: Final[int] = 128
MAX_DECISION_REASON_CHARS: Final[int] = 1_024
MAX_DECISION_ALTERNATIVES: Final[int] = 32
MAX_DECISION_ALTERNATIVE_CHARS: Final[int] = 128
MAX_DECISION_CORRELATION_KEY_CHARS: Final[int] = 128
MAX_DECISION_DATA_BYTES: Final[int] = 8 * 1024
MAX_ACTOR_DECISIONS_PER_ATTEMPT: Final[int] = 64

#: The explicit marker a truncated ``data`` value carries.
DECISION_DATA_TRUNCATED_MARKER: Final[str] = "__truncated__"
#: The visible suffix an over-long redacted scalar carries.
_DECISION_TRUNCATION_SUFFIX: Final[str] = "… [truncated]"

_DECISION_NAME_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z][A-Za-z0-9_.:-]{0,127}$")

#: Structured log event names; classified in ``taskq.obs._structlog``.
DECISION_PERSIST_FAILED_EVENT: Final[str] = "decision-persist-failed"
DECISION_ATTEMPT_LIMIT_EVENT: Final[str] = "decision-attempt-limit-exceeded"
DECISION_NO_SINK_EVENT: Final[str] = "decision-dropped-no-sink"


def _shown(value: object) -> str:
    """A short, safe rendering of a rejected argument (never a huge blob)."""
    text = repr(value)
    return text if len(text) <= 80 else text[:77] + "…"


class DecisionSink(Protocol):
    """Internal persistence seam for decision records.

    Implemented by the PostgreSQL and in-memory backends; deliberately not on
    the public ``Backend`` protocol. ``append_decision_event`` appends one
    ``job_events`` row with ``kind='decision'`` carrying the version-1
    envelope and returns the new row's ``event_id``.
    """

    async def append_decision_event(self, job_id: JobId, envelope: dict[str, object]) -> int:
        """Persist one decision envelope for *job_id*; return its event id."""
        ...


def as_decision_sink(candidate: object) -> DecisionSink | None:
    """Return *candidate* as a :class:`DecisionSink` when it carries the seam."""
    if callable(getattr(candidate, "append_decision_event", None)):
        return cast("DecisionSink", candidate)
    return None


@dataclass(frozen=True, slots=True)
class DecisionReceipt:
    """The outcome of one :meth:`JobContext.record_decision` call.

    ``persisted`` is true only when the row landed; a dropped decision names
    why in ``dropped_reason`` and a failed write names the exception class in
    ``error_class`` (the underlying cause is logged with the job context).
    """

    persisted: bool
    event_id: int | None = None
    dropped_reason: DecisionDroppedReason | None = None
    error_class: str | None = None


@dataclass(frozen=True, slots=True)
class DecisionRecord:
    """One decision read back from the durable ``job_events`` ledger.

    ``job_id``, ``event_id`` and ``occurred_at`` are the row's coordinates;
    the remaining fields are the version-1 envelope's content.
    """

    job_id: JobId
    event_id: int
    occurred_at: datetime
    origin: DecisionOrigin
    name: str
    outcome: str
    reason: str | None = None
    alternatives: tuple[str, ...] = ()
    correlation_key: str | None = None
    data: object = None
    step_key: str | None = None
    map_index: int | None = None
    attempt: int | None = None
    claim_epoch: int | None = None
    iteration: int | None = None

    @classmethod
    def from_event(cls, event: EventRow) -> DecisionRecord:
        """Decode a ``kind='decision'`` :class:`EventRow` into a record.

        Raises :class:`ValueError` when the row is not a decision row or its
        envelope is malformed or carries an unsupported version.
        """
        if event.kind != EVENT_KIND_DECISION:
            raise ValueError(
                f"expected a {EVENT_KIND_DECISION!r} event row, got kind {event.kind!r}"
            )
        detail = event.detail
        version = detail.get("version")
        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version != DECISION_ENVELOPE_VERSION
        ):
            raise ValueError(
                f"unsupported decision envelope version {version!r}; "
                f"expected {DECISION_ENVELOPE_VERSION}"
            )
        origin = detail.get("origin")
        if origin not in ("actor", "engine"):
            raise ValueError(
                f"decision envelope origin must be 'actor' or 'engine', got {origin!r}"
            )
        name = detail.get("name")
        outcome = detail.get("outcome")
        if not isinstance(name, str) or not isinstance(outcome, str):
            raise ValueError("decision envelope must carry string name and outcome")
        raw_alternatives = detail.get("alternatives")
        if raw_alternatives is None:
            alternatives: tuple[str, ...] = ()
        elif isinstance(raw_alternatives, list | tuple):
            items: list[str] = []
            for item in cast("list[object] | tuple[object, ...]", raw_alternatives):
                if not isinstance(item, str):
                    raise ValueError("decision envelope alternatives must be strings")
                items.append(item)
            alternatives = tuple(items)
        else:
            raise ValueError("decision envelope alternatives must be a list of strings")
        return cls(
            job_id=JobId(event.job_id),
            event_id=event.event_id,
            occurred_at=event.occurred_at,
            origin=origin,
            name=name,
            outcome=outcome,
            reason=_optional_envelope_str(detail, "reason"),
            alternatives=alternatives,
            correlation_key=_optional_envelope_str(detail, "correlation_key"),
            data=detail.get("data"),
            step_key=_optional_envelope_str(detail, "step_key"),
            map_index=_optional_envelope_int(detail, "map_index"),
            attempt=_optional_envelope_int(detail, "attempt"),
            claim_epoch=_optional_envelope_int(detail, "claim_epoch"),
            iteration=_optional_envelope_int(detail, "iteration"),
        )


def _optional_envelope_str(detail: dict[str, object], key: str) -> str | None:
    value = detail.get(key)
    if value is not None and not isinstance(value, str):
        raise ValueError(
            f"decision envelope {key} must be a string or null, got {type(value).__name__}"
        )
    return value


def _optional_envelope_int(detail: dict[str, object], key: str) -> int | None:
    value = detail.get(key)
    if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
        raise ValueError(
            f"decision envelope {key} must be an integer or null, got {type(value).__name__}"
        )
    return value


@dataclass(frozen=True, slots=True)
class Page[T]:
    """One keyset-paginated page of inspection results.

    ``items`` holds this page's rows and ``next_cursor`` is the opaque keyset
    token for the next page, or ``None`` when there are no more rows.
    """

    items: list[T]
    next_cursor: str | None = None


@dataclass(frozen=True, slots=True)
class DecisionPage(Page[DecisionRecord]):
    """One keyset-paginated page of durable decision records.

    ``decisions_possibly_pruned`` is true when event retention may have
    deleted earlier decisions the job recorded: either a row-level prune
    since the job was created, or the armed TimescaleDB chunk-drop policy's
    horizon, or an ambiguous retention probe. It is conservative: false
    proves no decision of this job was deleted by retention in the observed
    prune and policy horizons.
    """

    decisions_possibly_pruned: bool = False


@dataclass(slots=True)
class DecisionAttemptState:
    """Per-attempt decision bookkeeping owned by one execution context.

    Constructed fresh per attempt (never shared across worker slots): the
    actor-emission counter enforces the 64-per-attempt cap, and the two
    latches keep each once-per-attempt notice to one log line.
    """

    actor_decisions: int = 0
    attempt_limit_notified: bool = False
    no_sink_notified: bool = False


@dataclass(frozen=True, slots=True)
class DecisionCoordinates:
    """The job and workflow coordinates stamped onto a decision envelope."""

    job_id: JobId
    origin: DecisionOrigin = "actor"
    step_key: str | None = None
    map_index: int | None = None
    attempt: int | None = None
    claim_epoch: int | None = None
    iteration: int | None = None


def _validate_name(name: object) -> str:
    if not isinstance(name, str):
        raise TypeError(f"decision name must be a str, got {type(name).__name__}")
    if not _DECISION_NAME_PATTERN.fullmatch(name):
        raise ValueError(
            "decision name must be 1-128 characters matching "
            f"^[A-Za-z][A-Za-z0-9_.:-]{{0,127}}$, got {_shown(name)}"
        )
    return name


def _validate_outcome(outcome: object) -> str:
    if not isinstance(outcome, str):
        raise TypeError(f"decision outcome must be a str, got {type(outcome).__name__}")
    if not outcome:
        raise ValueError("decision outcome must be a non-empty str")
    check_no_nul_str(outcome, what="decision outcome")
    if len(outcome) > MAX_DECISION_OUTCOME_CHARS:
        raise ValueError(
            f"decision outcome must be at most {MAX_DECISION_OUTCOME_CHARS} characters, "
            f"got {len(outcome)}"
        )
    return outcome


def _validate_optional_str(value: object, *, what: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"decision {what} must be a str or None, got {type(value).__name__}")
    check_no_nul_str(value, what=f"decision {what}")
    return value


def _validate_alternatives(alternatives: object) -> list[str]:
    if alternatives is None:
        return []
    if isinstance(alternatives, str | bytes | bytearray) or not isinstance(alternatives, Sequence):
        raise TypeError("decision alternatives must be a sequence of strings")
    alternative_count = len(cast("Sequence[object]", alternatives))
    if alternative_count > MAX_DECISION_ALTERNATIVES:
        raise ValueError(
            f"decision alternatives must have at most {MAX_DECISION_ALTERNATIVES} entries, "
            f"got {alternative_count}"
        )
    values = list(cast("Sequence[object]", alternatives))
    validated: list[str] = []
    for index, item in enumerate(values):
        if not isinstance(item, str):
            raise TypeError(
                f"decision alternatives[{index}] must be a str, got {type(item).__name__}"
            )
        if not item:
            raise ValueError(f"decision alternatives[{index}] must be non-empty")
        check_no_nul_str(item, what=f"decision alternatives[{index}]")
        if len(item) > MAX_DECISION_ALTERNATIVE_CHARS:
            raise ValueError(
                f"decision alternatives[{index}] must be at most "
                f"{MAX_DECISION_ALTERNATIVE_CHARS} characters, got {len(item)}"
            )
        validated.append(item)
    return validated


def _normalize_data(data: object) -> tuple[dict[str, object] | None, bool]:
    """Validate *data* and return ``(normalized_mapping, exceeds_byte_cap)``.

    JSON-encoding and the NUL scan run once here, before any redaction or
    bounded walk, so an unencodable or NUL-carrying value raises to the
    caller immediately.
    """
    if data is None:
        return None, False
    if isinstance(data, BaseModel):
        raw: dict[str, object] = data.model_dump(mode="json")
    elif isinstance(data, Mapping):
        raw = cast("dict[str, object]", dict(cast("Mapping[object, object]", data)))
    else:
        raise TypeError(f"decision data must be a mapping or BaseModel, got {type(data).__name__}")
    encoded = dumps(raw)
    if _encoded_has_nul(encoded):
        raise ValueError(NUL_JSONB_ERROR)
    return raw, len(encoded) > MAX_DECISION_DATA_BYTES


def _bound_redacted_text(text: str, limit_chars: int) -> str:
    """Bound an already-redacted scalar to *limit_chars* with a visible marker."""
    if len(text) <= limit_chars:
        return text
    suffix = _DECISION_TRUNCATION_SUFFIX
    head = truncate_to_bounds(text, max(limit_chars - len(suffix), 0), boundary="grapheme")
    return head + suffix


def _fit_truncated_data(redacted_text: str, *, note: str | None) -> dict[str, object]:
    """Pack the longest prefix of *redacted_text* into a marked 8 KiB envelope.

    The preview is a prefix of the already-redacted JSON text, and the whole
    envelope is measured by encoding it, so the byte cap holds even when JSON
    escaping inflates the prefix.
    """

    def build(limit_chars: int) -> dict[str, object]:
        prefix = (
            truncate_to_bounds(redacted_text, limit_chars, boundary="grapheme")
            if limit_chars > 0
            else ""
        )
        envelope: dict[str, object] = {
            DECISION_DATA_TRUNCATED_MARKER: True,
            "preview": prefix,
        }
        if note is not None:
            envelope["note"] = note
        return envelope

    # Previewing more characters than the byte cap can never fit (each
    # character encodes to at least one byte), so the search stays bounded
    # even when a redact hook inflated the text.
    low, high = 0, min(len(redacted_text), MAX_DECISION_DATA_BYTES)
    best = build(0)
    while low <= high:
        mid = (low + high) // 2
        candidate = build(mid)
        if len(dumps(candidate)) <= MAX_DECISION_DATA_BYTES:
            best = candidate
            low = mid + 1
        else:
            high = mid - 1
    return best


def _bounded_decision_data(
    raw: dict[str, object],
    *,
    raw_exceeds_cap: bool,
    redact: Callable[[str], str] | None,
) -> object:
    """Redact *raw* and enforce the 8 KiB decision data cap.

    Payloads within the 8 KiB raw cap are redacted directly without the
    display walker's smaller 8,000-char pre-trim so structured data up to
    ``MAX_DECISION_DATA_BYTES`` persists intact. Oversized mappings run
    through the bounded pre-trim first so a multi-megabyte input never pays
    an unbounded walk. Whenever the raw or redacted JSON exceeds
    ``MAX_DECISION_DATA_BYTES``, the stored value is an explicit
    ``{"__truncated__": true, "preview": ...}`` envelope whose own JSON
    encoding fits the cap.
    """
    if not raw_exceeds_cap:
        redacted = redact_json_doc(raw, redact=redact)
        redacted_encoded = dumps(redacted)
        if len(redacted_encoded) <= MAX_DECISION_DATA_BYTES:
            return redacted
        redacted_prefix = redacted_encoded[: MAX_DECISION_DATA_BYTES * 4].decode(
            "utf-8", errors="ignore"
        )
        return _fit_truncated_data(redacted_prefix, note=None)
    view = bounded_value_view(raw, redact=redact)
    redacted_encoded = dumps(view.value)
    # Four bytes per character is the worst UTF-8 expansion: this prefix
    # always yields at least MAX_DECISION_DATA_BYTES characters when the
    # full text is longer, without decoding an unbounded inflated body.
    redacted_prefix = redacted_encoded[: MAX_DECISION_DATA_BYTES * 4].decode(
        "utf-8", errors="ignore"
    )
    return _fit_truncated_data(redacted_prefix, note=view.note)


@dataclass(frozen=True, slots=True)
class _ValidatedDecision:
    name: str
    outcome: str
    reason: str | None
    correlation_key: str | None
    alternatives: list[str]
    data: dict[str, object] | None
    data_exceeds_cap: bool


def _validate_decision(
    *,
    name: object,
    outcome: object,
    reason: object,
    correlation_key: object,
    alternatives: object,
    data: object,
) -> _ValidatedDecision:
    validated_name = _validate_name(name)
    validated_outcome = _validate_outcome(outcome)
    validated_reason = _validate_optional_str(reason, what="reason")
    validated_correlation_key = _validate_optional_str(correlation_key, what="correlation_key")
    validated_alternatives = _validate_alternatives(alternatives)
    normalized_data, raw_data_exceeds_cap = _normalize_data(data)
    return _ValidatedDecision(
        name=validated_name,
        outcome=validated_outcome,
        reason=validated_reason,
        correlation_key=validated_correlation_key,
        alternatives=validated_alternatives,
        data=normalized_data,
        data_exceeds_cap=raw_data_exceeds_cap,
    )


def _build_envelope(
    *,
    coordinates: DecisionCoordinates,
    name: str,
    outcome: str,
    reason: str | None,
    alternatives: list[str],
    correlation_key: str | None,
    data: object | None,
) -> dict[str, object]:
    return {
        "version": DECISION_ENVELOPE_VERSION,
        "origin": coordinates.origin,
        "name": name,
        "outcome": outcome,
        "reason": reason,
        "alternatives": alternatives,
        "correlation_key": correlation_key,
        "data": data,
        "step_key": coordinates.step_key,
        "map_index": coordinates.map_index,
        "attempt": coordinates.attempt,
        "claim_epoch": coordinates.claim_epoch,
        "iteration": coordinates.iteration,
    }


def _encode_envelope(
    validated: _ValidatedDecision,
    *,
    coordinates: DecisionCoordinates,
    redact: Callable[[str], str] | None,
) -> dict[str, object]:
    redacted_outcome = _bound_redacted_text(
        redact_text(validated.outcome, redact=redact), MAX_DECISION_OUTCOME_CHARS
    )
    redacted_reason = (
        None
        if validated.reason is None
        else _bound_redacted_text(
            redact_text(validated.reason, redact=redact), MAX_DECISION_REASON_CHARS
        )
    )
    redacted_correlation_key = (
        None
        if validated.correlation_key is None
        else _bound_redacted_text(
            redact_text(validated.correlation_key, redact=redact),
            MAX_DECISION_CORRELATION_KEY_CHARS,
        )
    )
    redacted_alternatives = [
        _bound_redacted_text(redact_text(item, redact=redact), MAX_DECISION_ALTERNATIVE_CHARS)
        for item in validated.alternatives
    ]
    prepared_data = (
        None
        if validated.data is None
        else _bounded_decision_data(
            validated.data, raw_exceeds_cap=validated.data_exceeds_cap, redact=redact
        )
    )
    return _build_envelope(
        coordinates=coordinates,
        name=validated.name,
        outcome=redacted_outcome,
        reason=redacted_reason,
        alternatives=redacted_alternatives,
        correlation_key=redacted_correlation_key,
        data=prepared_data,
    )


def prepare_decision_envelope(
    *,
    coordinates: DecisionCoordinates,
    name: str,
    outcome: str,
    reason: str | None = None,
    alternatives: Sequence[str] | None = None,
    data: Mapping[str, object] | BaseModel | None = None,
    correlation_key: str | None = None,
    redact: Callable[[str], str] | None = None,
) -> dict[str, object]:
    """Validate, redact, bound, and encode one decision envelope without persisting.

    Shared by :func:`record_decision` and batch engine emitters so every
    persisted record carries the same validated version-1 envelope and bounds.
    """
    validated = _validate_decision(
        name=name,
        outcome=outcome,
        reason=reason,
        correlation_key=correlation_key,
        alternatives=alternatives,
        data=data,
    )
    return _encode_envelope(validated, coordinates=coordinates, redact=redact)


def log_decision_persist_failure(
    log: structlog.stdlib.BoundLogger,
    *,
    decision_name: str,
    exc: Exception,
) -> str:
    """Log the classified persistence warning and bump its metric.

    Returns the exception class name carried on the receipt.
    """
    error_class = type(exc).__name__
    log.warning(
        DECISION_PERSIST_FAILED_EVENT,
        kind="decision",
        decision_name=decision_name,
        error_class=error_class,
        error_message=safe_exception_message(exc),
    )
    record_decision_persist_failure(error_class)
    return error_class


async def record_decision(
    *,
    sink: DecisionSink | None,
    state: DecisionAttemptState,
    log: structlog.stdlib.BoundLogger,
    coordinates: DecisionCoordinates,
    redact: Callable[[str], str] | None = None,
    name: str,
    outcome: str,
    reason: str | None = None,
    alternatives: Sequence[str] | None = None,
    data: Mapping[str, object] | BaseModel | None = None,
    correlation_key: str | None = None,
) -> DecisionReceipt:
    """Validate, redact, bound, and persist one decision record.

    Shared by :meth:`taskq.context.JobContext.record_decision` and the
    workflow step context. Validation and bounds run before any persistence
    attempt, so malformed arguments raise immediately even on an unwired
    context. Sink failures are caught, logged as a classified warning, and
    counted in ``taskq.decision.persist_failures``; they never fail the actor.
    """
    validated = _validate_decision(
        name=name,
        outcome=outcome,
        reason=reason,
        correlation_key=correlation_key,
        alternatives=alternatives,
        data=data,
    )

    if coordinates.origin == "actor":
        if state.actor_decisions >= MAX_ACTOR_DECISIONS_PER_ATTEMPT:
            if not state.attempt_limit_notified:
                state.attempt_limit_notified = True
                log.warning(
                    DECISION_ATTEMPT_LIMIT_EVENT,
                    kind="decision",
                    limit=MAX_ACTOR_DECISIONS_PER_ATTEMPT,
                    attempt=coordinates.attempt,
                )
            return DecisionReceipt(persisted=False, dropped_reason="attempt_limit_exceeded")
        state.actor_decisions += 1

    if sink is None:
        if not state.no_sink_notified:
            state.no_sink_notified = True
            log.debug(DECISION_NO_SINK_EVENT, kind="decision")
        return DecisionReceipt(persisted=False, dropped_reason="no_sink")

    envelope = _encode_envelope(validated, coordinates=coordinates, redact=redact)
    try:
        event_id = await sink.append_decision_event(coordinates.job_id, envelope)
    except Exception as exc:  # Why: sink/database errors are best-effort and must never fail the actor; BaseException (cancellation, shutdown) still propagates.
        error_class = log_decision_persist_failure(log, decision_name=validated.name, exc=exc)
        return DecisionReceipt(persisted=False, error_class=error_class)
    return DecisionReceipt(persisted=True, event_id=event_id)

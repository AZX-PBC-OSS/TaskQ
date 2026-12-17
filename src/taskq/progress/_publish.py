"""Redis fire-and-forget publish helpers for progress events.

Failure emission contract: every failed publish round trip bumps the
``progress.publish_failures`` counter once per channel the round trip
covered (the per-attempt aggregate, the observable that outages are
alerted on), but the ``progress-publish-failure`` WARNING is window-gated
to one per channel per window, a sustained Redis death fails every publish
attempt of every job, and a warning line per attempt is a log flood, not a
signal. The counter's ``channel`` label is drawn from a fixed vocabulary
(:data:`_ChannelLabel`), never from a job or root id, so a fleet with any
number of trees keeps one series per label.
"""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from time import monotonic
from typing import TYPE_CHECKING, Final, Literal
from uuid import UUID

import structlog

from taskq.constants import progress_channel, progress_global_channel, progress_root_channel
from taskq.obs import get_logger, record_progress_publish_failure
from taskq.progress._buffer import _ProgressBuffer
from taskq.progress._events import ProgressEvent

if TYPE_CHECKING:
    from collections.abc import Callable

    import redis.asyncio as redis_async

    from taskq.backend._protocol import JobId
    from taskq.settings import WorkerSettings

__all__ = [
    "_publish_event_channels",
    "_publish_progress_event",
    "_publish_progress_event_coalesced",
    "_publish_state_change_event",
]

_log: structlog.stdlib.BoundLogger = get_logger(__name__)

type _ChannelLabel = Literal["per_job", "root", "global"]
"""The bounded set of channel labels the failure observables carry."""

_PUBLISH_TIMEOUT_S: Final[float] = 1.0
"""Bounded worst-case wait for any progress publish round trip."""

_PUBLISH_FAILURE_LOG_WINDOW_S: Final[float] = 60.0
"""Window gating the progress-publish-failure WARNING, the same bound
the registry's keyed heal-failure emission applies to a failure that
repeats on every attempt. The OTel counter stays the per-attempt
aggregate."""

_publish_failure_warned: dict[str, float] = {}
"""Monotonic stamp of the last emitted publish-failure WARNING, keyed by
channel label (bounded: the three-value channel vocabulary)."""


def _publish_failure_warning_due(channel_labels: tuple[str, ...]) -> bool:
    """One WARNING per channel per window; every failure still counts.

    A multi-channel publish's single failed round trip covers every channel
    it buffered, so its caller passes all covered labels: the warning fires
    when any covered channel is outside the window and the stamp then
    covers all of them.
    """
    now = monotonic()
    stamps = [_publish_failure_warned.get(label) for label in channel_labels]
    if all(s is not None and now - s < _PUBLISH_FAILURE_LOG_WINDOW_S for s in stamps):
        return False
    for label in channel_labels:
        _publish_failure_warned[label] = now
    return True


def _failure_identity(job_id: UUID, actor: str, seq: int, status: str | None) -> dict[str, object]:
    """The event-identifying fields of a ``progress-publish-failure`` WARNING.

    Built only on the failure path, a publish that succeeds never
    formats them, and ``status`` appears only for state-change events,
    which are the only ones that carry one.
    """
    fields: dict[str, object] = {"job_id": str(job_id), "actor": actor, "seq": seq}
    if status is not None:
        fields["status"] = status
    return fields


def _event_channels(
    settings: "WorkerSettings", job_id: UUID, root_job_id: "JobId | None"
) -> tuple[tuple[_ChannelLabel, str], ...]:
    """Every channel this job's event belongs on, in publish order.

    The per-job channel always applies. A descendant job (its row names a
    root other than itself) adds the root-tree channel, so a subscriber
    watching the root sees the whole tree without one subscription per
    child. The schema-wide channel is opt-in by settings. A standalone job
    and a root job therefore publish exactly what they did before the tree
    channel existed, and a descendant adds one pipelined command.
    """
    channels: list[tuple[_ChannelLabel, str]] = [
        ("per_job", progress_channel(settings.schema_name, job_id))
    ]
    if root_job_id is not None and root_job_id != job_id:
        channels.append(("root", progress_root_channel(settings.schema_name, root_job_id)))
    if settings.progress_publish_global:
        channels.append(("global", progress_global_channel(settings.schema_name)))
    return tuple(channels)


def _report_publish_failure(
    channels: Sequence[tuple[_ChannelLabel, str]],
    exc: BaseException,
    *,
    job_id: UUID,
    actor: str,
    seq: int,
    status: str | None,
) -> None:
    """Emit the failure observables for one failed publish round trip.

    A single-channel publish reports the channel it addressed under
    ``channel`` (the shape the runbook's log query and alert history read);
    a pipelined one reports the list under ``channels``. Either way the
    window gate stamps every covered label, so a sustained outage yields at
    most one WARNING per channel per window, and the counter gains one
    increment per covered channel - both channel-level delivery failures are
    true statements about one failed round trip.
    """
    labels = tuple(label for label, _ in channels)
    if _publish_failure_warning_due(labels):
        warning: dict[str, object] = {
            "kind": "progress_publish_failure",
            "error_type": type(exc).__name__,
            **_failure_identity(job_id, actor, seq, status),
        }
        if len(channels) == 1:
            warning["channel"] = channels[0][1]
        else:
            warning["channels"] = [channel for _label, channel in channels]
        _log.warning("progress-publish-failure", **warning)
    for label in labels:
        record_progress_publish_failure(
            channel=label,
            error_type=type(exc).__name__,
        )


async def _publish_event_channels(
    redis_client: "redis_async.Redis",  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; type arg cannot be supplied without a stubs update.
    channels: Sequence[tuple[_ChannelLabel, str]],
    event_json: str,
    *,
    job_id: UUID,
    actor: str,
    seq: int,
    status: str | None = None,
) -> None:
    """Fire-and-forget publish of one event to *channels*. Never raises.

    One channel goes out as a single ``publish``. Two or more are buffered
    locally and leave with one ``execute`` on a
    ``pipeline(transaction=False)``: as separate awaited ``publish`` calls,
    every event paid one sequential round trip per channel, and one
    worst-case timeout budget each. The pipeline is non-transactional on
    purpose: the publishes have no ordering dependency and no atomicity
    requirement, so MULTI/EXEC would add two extra commands and an EXEC
    reply for nothing. Fan-out is O(1) in the job's event rate: the number
    of commands is bounded by the channel vocabulary, never by the tree
    size.

    ``job_id`` / ``actor`` / ``status`` identify the event on the failure
    WARNING only (see :func:`_failure_identity`).
    """
    try:
        if len(channels) == 1:
            await asyncio.wait_for(
                redis_client.publish(channels[0][1], event_json), timeout=_PUBLISH_TIMEOUT_S
            )
        else:
            async with redis_client.pipeline(transaction=False) as pipe:
                for _label, channel in channels:
                    pipe.publish(channel, event_json)
                await asyncio.wait_for(pipe.execute(), timeout=_PUBLISH_TIMEOUT_S)
    except Exception as exc:
        _report_publish_failure(channels, exc, job_id=job_id, actor=actor, seq=seq, status=status)


async def _publish_progress_event(
    redis_client: "redis_async.Redis",  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; type arg cannot be supplied without a stubs update.
    settings: "WorkerSettings",
    actor: str,
    job_id: UUID,
    *,
    parent_id: "JobId | None",
    root_job_id: "JobId | None",
    step: int | None,
    percent: float | None,
    detail: str | None,
    data: dict[str, object] | None,
    seq: int,
) -> None:
    """Build a kind='progress' event and publish it to its channels.

    ``parent_id`` / ``root_job_id`` are the publishing job's lineage, taken
    from its running context; a standalone job's event omits both and its
    channels are the per-job (and optional global) ones alone.
    """
    try:
        event = ProgressEvent(
            kind="progress",
            job_id=job_id,
            parent_id=parent_id,
            root_job_id=root_job_id,
            actor=actor,
            ts=datetime.now(UTC),
            seq=seq,
            status="running",
            step=step,
            percent=percent,
            detail=detail,
            data=data,
            terminal=False,
        )
        event_json = event.model_dump_json(exclude_none=True)
    except Exception as exc:
        _log.warning(
            "progress-publish-failure",
            kind="progress_publish_failure",
            job_id=str(job_id),
            seq=seq,
            error_type=type(exc).__name__,
        )
        record_progress_publish_failure(
            channel="per_job",
            error_type=type(exc).__name__,
        )
        return

    await _publish_event_channels(
        redis_client,
        _event_channels(settings, job_id, root_job_id),
        event_json,
        job_id=job_id,
        actor=actor,
        seq=seq,
    )


async def _publish_progress_event_coalesced(
    redis_client: "redis_async.Redis",  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; type arg cannot be supplied without a stubs update.
    settings: "WorkerSettings",
    actor: str,
    job_id: UUID,
    buffer: _ProgressBuffer,
    *,
    parent_id: "JobId | None",
    root_job_id: "JobId | None",
    step: int | None,
    percent: float | None,
    detail: str | None,
    data: dict[str, object] | None,
    seq: int,
    redis_client_getter: "Callable[[], redis_async.Redis | None] | None" = None,
) -> None:
    """Publish one progress event under the per-job in-flight gate.

    ``ctx.progress()`` fires at actor call rate, and an uncoalesced
    publish per call costs one Redis round trip per call (the Postgres
    side has coalesced into the flush buffer all along). This wrapper
    keeps at most one publish in flight per job: a progress call that
    lands while one is running only latches its event on the buffer's
    ``pending_publish`` (set by the caller, see ``JobContext.progress``),
    and the in-flight task re-publishes the latched event when its round
    trip lands, draining the latch until it stays empty.

    ``redis_client_getter`` is the worker's live client lookup: every
    round trip in this task - the initial publish and each latched drain
    iteration - resolves through it rather than reusing a client captured
    at dispatch time, because the credential reload swaps and closes
    ``WorkerDeps.redis_client`` while the body runs. ``redis_client`` is
    the fallback for callers with no such owner. A lookup answering
    ``None`` (fan-out switched off, or no owner) skips that best-effort
    publish; the latch is still drained and the gate still clears.

    The latch is the no-lost-final guarantee: a trailing progress call
    always reaches the channel, either directly (gate free) or through
    the latch (the in-flight task drains it before releasing the gate).
    Residual: intermediate events published while the gate is busy are
    skipped, a live subscriber sees the coalesced tail instead of every
    step (the consumer seq-discard discipline already treats any event
    as replaceable by a later seq), and if this task is CANCELLED
    (worker shutdown does not drain the latch, it abandons the tasks) a
    latched event is lost with it: the terminal state-change publish and
    the durable Postgres flush still carry the final state.

    The lineage fields describe the publishing job, not the individual
    call, so the latched drain re-publishes them unchanged.
    """

    def _current_client() -> "redis_async.Redis | None":
        """The client this round trip publishes through, resolved on every use."""
        if redis_client_getter is not None:
            return redis_client_getter()
        return redis_client

    try:
        current_client = _current_client()
        if current_client is not None:
            await _publish_progress_event(
                current_client,
                settings,
                actor,
                job_id,
                parent_id=parent_id,
                root_job_id=root_job_id,
                step=step,
                percent=percent,
                detail=detail,
                data=data,
                seq=seq,
            )
        while buffer.pending_publish is not None:
            # Read, clear, then publish: a progress call landing during the
            # round trip below latches a newer event on the buffer, and the
            # next iteration publishes that one.
            pending = buffer.pending_publish
            buffer.pending_publish = None
            current_client = _current_client()
            if current_client is None:
                continue
            await _publish_progress_event(
                current_client,
                settings,
                actor,
                job_id,
                parent_id=parent_id,
                root_job_id=root_job_id,
                step=pending.step,
                percent=pending.percent,
                detail=pending.detail,
                data=pending.data,
                seq=pending.seq,
            )
    finally:
        # Cleared with no await since the last round trip completed, so no
        # progress call can observe a free gate with this task's latch
        # still unread: the task either drained it or it is empty.
        buffer.publish_in_flight = False


async def _publish_state_change_event(
    redis_client: "redis_async.Redis | None",
    settings: "WorkerSettings",
    job_id: UUID,
    actor: str,
    progress_buffers: "dict[UUID, _ProgressBuffer] | None",
    *,
    parent_id: "JobId | None",
    root_job_id: "JobId | None",
    status: str,
    terminal: bool,
    _override_seq: int | None = None,
    _override_pending_state: dict[str, object] | None = None,
) -> None:
    """Publish a kind='state_change' event to the job's channels.

    Parameters are explicit (no WorkerDeps struct) for consistency with the
    rest of the progress module. ``actor`` is passed from ``job.actor`` at
    each call site, and ``parent_id`` / ``root_job_id`` from the job row's
    lineage, so a descendant's transition reaches the root-tree channel and
    a standalone job's adds no tree channel. The ``_override_seq`` and
    ``_override_pending_state`` parameters carry the seq and state the
    caller's terminal/requeue write already computed, so every terminal
    publish site passes them and the wire event carries exactly the
    consumed seq the ``mark_*`` write SETs durably; the cancel/interrupted
    sites need them for the same reason the other terminal sites do (the
    buffer has already been popped or the state captured before the publish
    runs). The running transition passes neither and reads the buffer's head
    directly.

    State-change events CONSUME the next seq value: the seq is a strict
    total order over the job's whole event stream, so the event carries
    one past the buffer's head (the caller's terminal/requeue write
    computes and durably SETs the same value), strictly greater than
    every earlier event on the stream. A seq-cursor consumer deduping
    by seq alone therefore treats it as a new event, never a duplicate
    of the progress event before it.
    """
    if redis_client is None:
        return

    if _override_seq is not None or _override_pending_state is not None:
        # The caller's terminal/requeue write computed the seq (and usually
        # the state) it already durably set: publish exactly those. A None
        # state means the write had no state delta to carry - a successful
        # pre-terminal flush retires the buffer (delta into base_seq,
        # flushed keys deleted from pending_state), so
        # _seq_and_state_after_flush_attempt legitimately returns None
        # there. Falling back to the buffer read would publish the retired
        # head, which is the last event's seq: the wire would duplicate the
        # progress event before the state change and drop the consumed seq
        # the mark_* write SETs, so a seq-cursor consumer discards the
        # state-change event as a duplicate of the event before it.
        pending_state = dict(_override_pending_state) if _override_pending_state is not None else {}
        seq = _override_seq if _override_seq is not None else 0
    else:
        buffer = progress_buffers.get(job_id) if progress_buffers is not None else None
        # Read in place: the event is built synchronously from four
        # .get() reads before anything else can touch the buffer, so a
        # defensive copy would only cost.
        pending_state = buffer.pending_state if buffer is not None else {}
        seq = (buffer.base_seq + buffer.pending_seq_delta) if buffer is not None else 0

    try:
        event = ProgressEvent(
            kind="state_change",
            job_id=job_id,
            parent_id=parent_id,
            root_job_id=root_job_id,
            actor=actor,
            ts=datetime.now(UTC),
            seq=seq,
            status=status,
            step=pending_state.get("step"),  # type: ignore[arg-type]  # Why: pending_state is dict[str, object]; field types (int, float, str, dict) are runtime-correct but pyright cannot verify the narrowing through a generic dict.
            percent=pending_state.get("percent"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            detail=pending_state.get("detail"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            data=pending_state.get("data"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
            terminal=terminal,
        )
        event_json = event.model_dump_json(exclude_none=True)
    except Exception as exc:
        _log.warning(
            "progress-publish-failure",
            kind="progress_publish_failure",
            job_id=str(job_id),
            seq=seq,
            error_type=type(exc).__name__,
        )
        record_progress_publish_failure(
            channel="per_job",
            error_type=type(exc).__name__,
        )
        return

    await _publish_event_channels(
        redis_client,
        _event_channels(settings, job_id, root_job_id),
        event_json,
        job_id=job_id,
        actor=actor,
        seq=seq,
        status=status,
    )

"""Durability cursor primitives shared by every resumable event stream.

``TaskQ.watch_reclaims`` and the lifecycle ``TaskQ.watch_events`` both tail
``job_events`` from a caller-persisted cursor, and both owe the same three
guarantees. They live here, once, so the two streams cannot drift:

* **The retention-gap gate** (:class:`RetentionGapGate`). Retention
  deletes events by age, cursor position irrelevant, and records its highest
  deleted id in ``job_events_prune_state.pruned_through_id``. A resumed or
  live-tail cursor strictly behind that watermark lost events that can never
  be re-delivered, so the stream ends loudly with
  :class:`~taskq.exceptions.EventRetentionGapError` rather than skipping to
  live. A replay instead retains its initial watermark as its baseline.
* **The race-free poll** (:meth:`RetentionGapGate.poll`). Checking the
  watermark once before the scan is not enough: a sweep that commits between
  the check and the scan deletes rows the scan then never sees, and the
  consumer advances past them. The poll re-reads the watermark after the scan
  and refuses the page when the horizon moved past the pre-poll cursor.
* **The visibility-delay risk probe** (:func:`probe_visibility_risk` and its
  cadence gate :func:`maybe_probe_visibility_risk`). Both cursor protocols
  assume a ``job_events`` writer commits within the trailing-watermark margin.
  Nothing in SQL enforces that, so the probe reports writers that violate it
  on a slow cadence, with bounded waits and logged failures rather than
  terminating delivery.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Protocol

import structlog

from taskq.backend._protocol import Backend
from taskq.exceptions import EventRetentionGapError

__all__ = [
    "VISIBILITY_PROBE_TIMEOUT",
    "VISIBILITY_RISK_CHECK_INTERVAL",
    "EventCursorSource",
    "RetentionGapGate",
    "maybe_probe_visibility_risk",
    "probe_visibility_risk",
]

logger = structlog.get_logger("taskq.client._event_cursor")


class EventCursorSource(Protocol):
    """The client surface a durability cursor reads: just its backend.

    Narrower than ``JobsClient`` on purpose - the cursor primitives make no
    pool, settings, or transport decision - and structural, so a monitoring
    loop or a test can hand in any holder of a :class:`Backend`.
    """

    @property
    def backend(self) -> Backend: ...


VISIBILITY_RISK_CHECK_INTERVAL = 60.0
"""Cadence (seconds) between built-in visibility-delay risk probes.

One extra ``pg_locks`` / ``pg_stat_activity`` query per watcher per interval.
Module-level so tests can shrink it. The probe is a no-op on backends that do
not implement the diagnostic (e.g. ``InMemoryBackend``), so every transport
shares it unconditionally.
"""


VISIBILITY_PROBE_TIMEOUT = 5.0
"""Timeout for a single visibility-risk probe query, in seconds.

The probe runs inline on the delivery loop, so it must be timeboxed: pool
exhaustion or a slow catalog scan must stall the watcher for at most this
long. A monitoring path must never take down the delivery path it monitors,
by hanging any more than by raising. Generous for a ``pg_locks`` /
``pg_stat_activity`` join. Module-level so tests can shrink it.
"""


class RetentionGapGate:
    """One stream subscription's retention-gap gate over the prune watermark.

    Bundles the per-subscription facts the gate needs on every poll: the
    stream's name (for the error a consumer sees) and the meaning of cursor
    ``0``. A ``"latest"`` subscriber can snapshot cursor ``0`` on a
    never-written log - that zero is a live-tail position, so
    *check_cursor_zero* arms the gate for it from the first poll. A replay's
    zero is different: the consumer asked for every surviving row, so the
    watermark as of its first read becomes the subscription's floor
    (whatever retention deleted before it started took rows it never asked
    for). A later advance above that floor which passes the replay's current
    cursor deleted a row the subscription *was* owed - it fails visible
    instead of silently skipping a post-startup event. The floor travels with
    the subscription, so surviving ids below it remain replayable.

    Stateful on purpose: the replay baseline is the one fact of this gate a
    bare function cannot carry, and a transport that re-created the gate per
    poll would re-arm the bypass it exists to remove.
    """

    def __init__(
        self,
        source: EventCursorSource,
        *,
        stream_name: str,
        check_cursor_zero: bool = False,
    ) -> None:
        self._source = source
        self._stream_name = stream_name
        self._check_cursor_zero = check_cursor_zero
        self._replay_baseline: int | None = None

    async def assert_no_gap(self, cursor: int) -> None:
        """Fail visible when *cursor* sits behind the event-prune horizon.

        The watermark (``backend.event_prune_watermark``, migration
        01.00.20_02, getattr-probed so a backend without the capability arms
        no signal) is the highest ``job_events`` id any retention deleter
        has committed a delete below-or-at: the event-retention sweep's age
        arm and the terminal prune's cascade both advance it in the same
        transaction as their deletes. For a resume or live tail, a positive
        cursor strictly below it therefore means at least one undelivered
        event id was deleted, a hole no poll can refill. A replay instead
        compares the current watermark with its initial baseline, so
        surviving ids below that pre-existing maximum deleted id remain
        readable.

        A cursor at or above the watermark never raises: every deleted id
        was at or below a position the consumer had already passed. A
        negative cursor never raises either; stream-specific cursor
        validation, where present, happens before this gate.
        """
        if cursor < 0:
            return
        watermark = await _read_event_prune_watermark(self._source)
        if watermark is None:
            return
        if self._check_cursor_zero:
            baseline = 0
        elif self._replay_baseline is None:
            if cursor == 0:
                # This replay's first read of the horizon: whatever retention
                # had already deleted is its floor, not its loss.
                self._replay_baseline = watermark
                return
            # A positive resume has no replay baseline: a pre-existing hole
            # behind its persisted cursor fails on this first read.
            if cursor < watermark:
                raise EventRetentionGapError(cursor, watermark, self._stream_name)
            return
        else:
            baseline = self._replay_baseline
        if watermark > baseline and cursor < watermark:
            raise EventRetentionGapError(cursor, watermark, self._stream_name)

    async def poll[Page](
        self,
        cursor: int,
        fetch: Callable[[int], Awaitable[Page]],
    ) -> Page:
        """One retention-gap-checked poll of a durable event cursor.

        *fetch* is the stream's own page read (``poll_reclaim_events``,
        ``poll_job_events``, ...); its page type passes through untouched, so
        the gate never needs to know an event's shape.

        The watermark is read before the scan (a resumed cursor already
        behind the horizon fails without paying for a page read it cannot
        use) and again after it with the *pre-poll* cursor. That second read
        is the race guard the first one cannot be: a sweep committing
        between the two makes the scan skip rows the consumer was owed,
        leaving the cursor about to advance over a hole with no error
        anywhere. Raising here refuses the page before a single event is
        delivered or the cursor moves. Both reads are single-row reads of
        the prune-state singleton.
        """
        await self.assert_no_gap(cursor)
        page = await fetch(cursor)
        await self.assert_no_gap(cursor)
        return page


async def _read_event_prune_watermark(source: EventCursorSource) -> int | None:
    """The prune watermark, or ``None`` on a backend without the capability."""
    read = getattr(source.backend, "event_prune_watermark", None)
    if read is None:
        return None
    return int(await read())


async def probe_visibility_risk(
    source: EventCursorSource,
    *,
    stream_name: str,
    visibility_delay: timedelta | None = None,
) -> None:
    """Run the backend's visibility-delay risk diagnostic, if it has one, and
    log a loud structured warning for every long-open ``job_events`` writer.

    This is the detection half of the trailing-watermark contract, wired in
    *by default*: the filter assumes every ``job_events`` writer commits
    within the margin of its INSERT, nothing in SQL enforces that, and a
    violation is otherwise a silently missed event. Running the diagnostic
    here turns "the operator must know
    ``check_reclaim_visibility_delay_risk`` exists and opt in" into "the
    watcher notices and says so loudly".

    Probe failures, including a hang past :data:`VISIBILITY_PROBE_TIMEOUT`,
    are logged and swallowed: a monitoring path must never take down the
    delivery path it monitors. The log event names are derived from
    *stream_name* so each stream keeps its own documented signal (and
    operator alert) without either stream owning this code.
    """
    check = getattr(source.backend, "check_reclaim_visibility_delay_risk", None)
    if check is None:
        return
    log_prefix = stream_name.replace("_", "-")
    try:
        check_result = (
            check() if visibility_delay is None else check(visibility_delay=visibility_delay)
        )
        writers = await asyncio.wait_for(check_result, timeout=VISIBILITY_PROBE_TIMEOUT)
    except Exception:
        logger.warning(f"{log_prefix}-visibility-risk-probe-failed", exc_info=True)
        return
    for writer in writers:
        logger.warning(
            f"{log_prefix}-visibility-delay-at-risk",
            pid=writer.pid,
            xact_age_seconds=round(writer.xact_age_seconds, 3),
            xact_start=writer.xact_start.isoformat(),
            action=(
                "a job_events writer transaction has been open longer than "
                "the visibility-delay margin; if it commits a lower-id row "
                "after the cursor passes it, that event is silently missed, "
                "investigate the stalled writer or raise "
                "reclaim_event_visibility_delay"
            ),
        )


async def maybe_probe_visibility_risk(
    source: EventCursorSource,
    last_probe: float,
    *,
    stream_name: str,
    visibility_delay: timedelta | None = None,
) -> float:
    """Time-gated :func:`probe_visibility_risk`: runs at most once per
    :data:`VISIBILITY_RISK_CHECK_INTERVAL` seconds. Returns the timestamp of
    the probe actually run, or *last_probe* unchanged."""
    now = asyncio.get_running_loop().time()
    if now - last_probe < VISIBILITY_RISK_CHECK_INTERVAL:
        return last_probe
    await probe_visibility_risk(
        source,
        stream_name=stream_name,
        visibility_delay=visibility_delay,
    )
    return now

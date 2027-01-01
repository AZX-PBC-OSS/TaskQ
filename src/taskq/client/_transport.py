"""Shared transport helpers for client streaming (Redis pub/sub and PG polling).

:func:`progress_event_stream` is the progress transport itself: it reads live
:class:`~taskq.progress.ProgressEvent` objects for a job, or for a whole
root-tree fan-out beneath it. :meth:`~taskq.client.JobHandle.progress_stream`
and :meth:`~taskq.client.TaskQ.progress_stream` are both thin wrappers around
it, so a job id they are given streams identically whichever entry point a
caller reaches for.
"""

import asyncio
import contextlib
import random
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import Any, Final, Literal, assert_never, cast
from uuid import UUID

import structlog
from pydantic import ValidationError

from taskq import _json
from taskq._close import CLOSE_TIMEOUT_SECS, close_redis_bounded
from taskq._ids import canonical_job_id
from taskq._redis_client import (
    is_publish_message,
    is_redis_connection_error,
    read_pubsub_message,
)
from taskq.backend._protocol import Backend, JobId, JobRow, JobStatus
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import ROOT_JOB_ID_METADATA_KEY, progress_channel, progress_root_channel
from taskq.exceptions import ClientNotOpenError, StreamUnavailable
from taskq.progress._events import ProgressEvent
from taskq.progress._tree import MAX_DRAINED_TREE_FRAMES, RootTreeTracker, TreeEnvelopeVerdict

logger = structlog.get_logger("taskq.client._transport")


def _decode_stream_payload(raw_data: Any, *, channel_log_fields: dict[str, object]) -> str | None:
    """Decode one Redis payload without putting its contents in error logs."""
    try:
        return (
            raw_data.decode("utf-8") if isinstance(raw_data, (bytes, bytearray)) else str(raw_data)
        )  # type: ignore[reportUnknownArgumentType]  # Why: redis-py stubs model payloads as Unknown.
    except Exception as exc:
        error_fields: dict[str, object] = {"error_type": type(exc).__name__}
        if isinstance(exc, UnicodeDecodeError):
            error_fields.update(
                error_encoding=exc.encoding,
                error_start=exc.start,
                error_end=exc.end,
                error_reason=exc.reason,
            )
        logger.warning(
            "stream-event-decode-error",
            **channel_log_fields,
            **error_fields,
        )
        return None


POLL_INTERVAL_FLOOR_SECS: Final[float] = 0.1
"""Shortest cadence the Postgres poll transport will re-read a job row at.

``TaskQ.stream`` lowers its cadence to ``poll_timeout`` when that is under
the default, so a caller asking for a 1 ms safety net on Redis would have
turned every Postgres-only stream into a thousand primary-key reads per
second. Ten reads per second per stream is the ceiling whatever the
caller asks for; the floor is the transport's own, not derived from
``poll_timeout``."""

POLL_JITTER_FRACTION: Final[float] = 0.2
"""Each wait between polls is spread uniformly over ±20% of the interval,
so N streams opened together do not re-read the database in lockstep for
their whole life."""

POLL_FAILURE_BUDGET_SECS: Final[float] = 30.0
"""How long consecutive poll failures are retried before the stream ends
with :class:`~taskq.exceptions.StreamUnavailable`.

A blip - a connection reset, a pool drained by a credential rotation -
clears in seconds and is retried silently beyond a warning per failed
poll. Thirty seconds without one successful read is the bound this tree
applies to every other wait on an outside system (the reload factory
timeout, the notify reconnect back-off ceiling): past it the database is
not coming back on its own, and a stream that keeps polling forever
leaves its caller's ``async for`` waiting on nothing with no error."""

PROGRESS_STREAM_POLL_TIMEOUT_SECS: Final[float] = 30.0
"""How long a progress stream waits on Redis before its safety net runs.

Redis pub/sub is fire-and-forget, so a terminal write whose message was
dropped (or that landed between the opening read and the subscribe) must
still end the stream. Every poll timeout re-reads the authoritative state
through the backend: the job row for a single-job stream, the root row plus
:meth:`~taskq.backend._protocol.Backend.has_active_descendants` for a
tree stream. The cadence is the stream's observation latency for a *lost*
message only - a delivered message reaches the caller immediately - so it
matches the client's other separation-from-truth bound, ``TaskQ``'s default
``poll_timeout``."""

PROGRESS_STREAM_PG_POLL_INTERVAL_SECS: Final[float] = 0.5
"""Poll cadence of a progress stream on Postgres alone.

Nothing announces a job's progress or terminal write over NOTIFY, so a
client without Redis observes the row at this cadence (the transport floors
it at :data:`POLL_INTERVAL_FLOOR_SECS` and jitters each wait, so a tiny
interval cannot hammer the database)."""


type _StreamPollOperation = Literal["reconcile", "liveness", "decode"]
"""Bounded attribution for database/decode failures charged to a Redis stream's budget."""


def _coerce_job_id(value: object) -> JobId:
    """Narrow a caller-supplied job id once to a canonical ``JobId`` (``UUID``).

    ``JobId`` is a static ``NewType`` over ``UUID``, so a runtime caller can
    still hand in an uppercase or hyphenless UUID string. Normalising once at
    the transport boundary keeps channel names, tracker state, and backend
    reads on the same canonical lowercase 36-character form.
    """
    if isinstance(value, UUID):
        return JobId(UUID(bytes=value.bytes)) if type(value) is not UUID else JobId(value)
    if isinstance(value, str):
        return JobId(UUID(value))
    raise TypeError(f"job_id must be a UUID or UUID string, got {type(value).__name__}")


def _is_infra_error(exc: BaseException) -> bool:
    import asyncpg

    return isinstance(exc, (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError))


def _is_terminal(event: Any) -> bool:
    return bool(getattr(event, "terminal", None))


def _log_progress_event_error(job_id: JobId, exc: Exception) -> None:
    """Log one discarded channel message without leaking its payload."""
    if isinstance(exc, ValidationError):
        # The failing locations and their count, never the error's repr: a
        # pydantic ValidationError embeds input_value, which is the message
        # payload itself - a user's progress detail or data field - and
        # this warning is emitted for every consumer of the channel.
        logger.warning(
            "stream-event-deserialise-error",
            job_id=str(job_id),
            error_type=type(exc).__name__,
            error_count=exc.error_count(),
            locations=sorted({".".join(str(part) for part in err["loc"]) for err in exc.errors()}),
        )
        return
    logger.warning(
        "stream-event-deserialise-error",
        job_id=str(job_id),
        error_type=type(exc).__name__,
    )


def _decode_progress_event(
    raw_str: str, *, job_id: JobId
) -> tuple[ProgressEvent, dict[str, object]] | None:
    """Parse one published progress message once, returning the model and raw envelope.

    The JSON text is decoded exactly once and validated from that parsed
    mapping, so callers that also need the envelope's raw string ids (the
    tree stream's canonical-lineage check) do not pay a second parse. A
    message on a job's channel that does not deserialise is discarded so the
    stream carries on - the next publish or the safety-net re-fetch still
    delivers the state - but never silently: a publisher emitting garbage on
    the channel is a defect an operator has to be able to see, so every
    discard is logged with the job it belonged to.
    """
    try:
        parsed: object = _json.loads(raw_str)
    except ValueError:
        # Match model_validate_json's established malformed-JSON log shape
        # without decoding the same payload a second time.
        logger.warning(
            "stream-event-deserialise-error",
            job_id=str(job_id),
            error_type=ValidationError.__name__,
            error_count=1,
            locations=[""],
        )
        return None
    except Exception as exc:
        _log_progress_event_error(job_id, exc)
        return None
    try:
        event = ProgressEvent.model_validate(parsed)
    except Exception as exc:
        _log_progress_event_error(job_id, exc)
        return None
    envelope = cast("dict[str, object]", parsed) if isinstance(parsed, dict) else {}
    return event, envelope


def parse_progress_event(raw_str: str, *, job_id: JobId) -> ProgressEvent | None:
    """Parse one published progress message, or ``None`` when it is not one.

    A message on a job's channel that does not deserialise is discarded so
    the stream carries on - the next publish or the safety-net re-fetch
    still delivers the state - but never silently: a publisher emitting
    garbage on the channel is a defect an operator has to be able to see,
    so every discard is logged with the job it belonged to. Both Redis
    streams (``TaskQ.stream`` and ``JobHandle.progress_stream``) go
    through here so neither can drop a message without a trace.
    """
    decoded = _decode_progress_event(raw_str, job_id=job_id)
    return None if decoded is None else decoded[0]


async def redis_event_stream[EventT](
    resolve_redis_client: Callable[[], Any | None],
    channels: str | Sequence[str],
    poll_timeout: float,
    decode_message: Callable[[str], Awaitable[EventT | None]],
    on_timeout: Callable[[], Awaitable[EventT | None]] | None = None,
    *,
    job_id: JobId,
    failure_budget: float = POLL_FAILURE_BUDGET_SECS,
    clock: Callable[[], float] = time.monotonic,
    ends_after: Callable[[EventT | None], Awaitable[bool]] | None = None,
    on_subscribed: Callable[[], Awaitable[EventT | None]] | None = None,
    drain_limit: int = 0,
) -> AsyncGenerator[EventT, None]:
    """Subscribe to one or more Redis channels and yield decoded events.

    *channels* is a single channel name or an ordered set of them, all
    subscribed on the SAME pubsub connection. The root-tree progress stream
    passes its two channels (the root's per-job channel and the tree channel)
    this way, so the second subscription cannot open a window between the two
    in which a published event is lost.

    *resolve_redis_client* hands back the Redis client this subscription
    rides on, resolved per read cycle rather than frozen at open: the
    facades pass the owning ``JobsClient``'s live handle, whose owner
    (:meth:`~taskq.client.TaskQ.reload_credentials`) swaps it for a
    replacement generation and closes the one it retired. A rotation is
    followed onto the replacement - the subscription is moved before the
    next read, and a ``ConnectionError`` that escapes redis-py's own
    retry when the retired client's close lands mid-read is answered the
    same way - so the consumer's stream never ends with the retired
    generation. The check must lead every read: redis-py's PubSub
    reconnects a command on a disconnected pubsub through the SAME
    client's pool and resubscribes on_connect, so a rotation that lands
    between reads would otherwise be silently served by a resurrected
    connection on the retired generation. The deduplication and replay
    state lives in the caller's *decode_message* / *on_timeout* closures,
    above this loop, so a resubscribe cannot double-deliver; events
    published in the swap's brief disconnect are covered by the same
    fire-and-forget safety net as any dropped message (the poll-timeout
    re-read). An owner close before a read raises ``ClientNotOpenError``
    without issuing another command on the retired pub/sub. A broker error
    with no replacement - the same client still live, or none at all after
    the read started - is a genuine outage, and the driver error propagates
    untouched, as before.

    Handles subscribe, the get_message loop, malformed message skipping,
    and cleanup (unsubscribe + close). *decode_message* is called for each
    valid message; *on_timeout* is called when get_message returns None
    (poll timeout). Both may return None to skip yielding.

    *on_subscribed* runs after the subscriptions open and before the first
    wait - on the opening subscribe and on every rotation resubscribe,
    since its opening read is what must not race the subscription either
    time - and yields the event it returns. A caller whose opening
    Postgres read must not race the subscription does that read here; an
    error out of it (``KeyError`` for a vanished row among them)
    propagates after the subscription is released, without spending the
    failure budget.

    *ends_after* decides when the stream is over, consulted after every
    wakeup that produced an event and after every poll-timeout reconciliation
    (where it receives ``None`` when the reconciliation yielded nothing, so a
    stream can end on state the safety net proved without emitting a
    duplicate). ``None`` (the default) ends the stream on a terminal event -
    the single-job contract both progress streams share.

    When *drain_limit* is positive and the stream decides to end (after
    *on_subscribed*, after *on_timeout*, or after a live message), already-
    buffered pub/sub frames are drained non-blockingly through *decode_message*
    before returning, up to *drain_limit* reads so a continuously speaking
    channel can never prevent closure. The drain belongs to the generation the
    stream ended on: a rotation that lands while it runs - before a read, or as
    the driver error of one - ends the stream rather than being followed, since
    the replacement has no queued tail and resubscribing would replay the
    terminal frame the consumer already has.

    An infrastructure error out of *on_timeout*, *decode_message*, or
    *ends_after* (a Postgres pool or connection failure, an OSError, a
    timeout) does not end the stream: one warning per failed call (``stream-poll-error``,
    the job id and the exception type only - never the message, which can
    carry server-side text) and the next poll timeout or message is the
    retry, the same survive-and-retry the PG poll transport gives its
    fetches. The budget is the stream's, not a leg's: ``TaskQ.stream``'s
    decode re-reads the row through the backend, so both legs fail with
    the same class of error against the same backing store and their
    failures spend one shared run. Failures spanning at least
    *failure_budget* seconds (measured on *clock*) end the stream with
    :class:`~taskq.exceptions.StreamUnavailable`, logged as
    ``stream-poll-abandoned``; a successful call on either leg resets the
    run. Any non-infra error propagates untouched - KeyError among them,
    ``TaskQ.stream``'s vanished-row contract.

    The return type is the async-generator type, not the iterator protocol:
    consumers close this generator FROM UPSTREAM (contextlib.aclosing) on
    every exit that is not exhaustion, and aclosing needs the aclose
    surface.
    """
    channel_names: tuple[str, ...] = (channels,) if isinstance(channels, str) else tuple(channels)
    channel_log_fields: dict[str, object] = (
        {"channel": channel_names[0]}
        if len(channel_names) == 1
        else {"channels": list(channel_names)}
    )
    failures_since: float | None = None  # clock reading of the first failure in the current run
    consecutive_failures = 0

    async def _ends(event: EventT | None) -> bool | None:
        """Whether this wakeup ends the stream; ``None`` means its check failed.

        Termination may read the same authoritative store as the poll and
        decode legs, so its infrastructure failures spend the shared budget
        rather than escaping as a raw driver error.
        """
        try:
            if ends_after is None:
                return _is_terminal(event)
            return await ends_after(event)
        except Exception as exc:
            if not _is_infra_error(exc):
                raise
            _budget_failure(exc, operation="liveness")
            return None

    def _budget_reset() -> None:
        """A healthy read on either leg ends the failure run."""
        nonlocal failures_since, consecutive_failures
        failures_since = None
        consecutive_failures = 0

    def _budget_failure(exc: Exception, *, operation: _StreamPollOperation) -> None:
        """Feed one infra failure to the stream's failure budget.

        All database-backed legs of the loop (``reconcile`` on timeout,
        ``liveness`` in ``ends_after``, and ``decode`` when a message decoder
        re-reads the row) funnel through here so the budget is the stream's,
        not a leg's, while keeping the failing leg visible in logs. Warns once
        per failure and raises :class:`~taskq.exceptions.StreamUnavailable`
        when failures span the budget; the caller retries its leg when this
        returns.
        """
        nonlocal failures_since, consecutive_failures
        now = clock()
        if failures_since is None:
            failures_since = now
        consecutive_failures += 1
        elapsed = now - failures_since
        if elapsed >= failure_budget:
            logger.error(
                "stream-poll-abandoned",
                job_id=str(job_id),
                operation=operation,
                **channel_log_fields,
                error_type=type(exc).__name__,
                consecutive_failures=consecutive_failures,
                elapsed_secs=round(elapsed, 3),
                failure_budget_secs=failure_budget,
            )
            raise StreamUnavailable(
                job_id,
                consecutive_failures=consecutive_failures,
                elapsed=elapsed,
                last_error=exc,
            ) from exc
        # One warning per failed call, named for the job, failing operation,
        # and exception type: enough to trace an outage, without the message
        # text (server errors can quote data). The next poll timeout or message
        # is the retry; a blip that clears is invisible beyond this line.
        logger.warning(
            "stream-poll-error",
            job_id=str(job_id),
            operation=operation,
            error_type=type(exc).__name__,
            consecutive_failures=consecutive_failures,
            elapsed_secs=round(elapsed, 3),
        )

    async def _bounded_broker_call(
        call: Awaitable[Any], *, operation: str, timeout_secs: float
    ) -> Any:
        """Bound one broker call, including redis-py's internal reconnect work."""
        try:
            async with asyncio.timeout(timeout_secs):
                return await call
        except TimeoutError:
            logger.warning(
                "stream-pubsub-timeout",
                job_id=str(job_id),
                operation=operation,
                timeout_secs=timeout_secs,
                **channel_log_fields,
            )
            raise

    async def _decode_raw_message(raw_msg: Any) -> tuple[EventT | None, bool]:
        """Decode one pub/sub message dict through *decode_message*.

        Returns ``(event, True)`` when decoding succeeded (``event`` may be
        ``None`` for a skipped/deduped message) and ``(None, False)`` when the
        frame carried no payload, failed UTF-8 decoding, or hit a retriable
        infra error. Non-infra errors propagate untouched.
        """
        raw_data: Any = raw_msg.get("data")  # type: ignore[reportUnknownArgumentType,reportUnknownVariableType]  # Why: redis-py stubs model get_message return with Unknown.
        if raw_data is None:
            return None, False

        raw_str = _decode_stream_payload(
            raw_data,
            channel_log_fields=channel_log_fields,
        )
        if raw_str is None:
            return None, False

        try:
            event = await decode_message(raw_str)
        except Exception as exc:
            if not _is_infra_error(exc):
                raise
            _budget_failure(exc, operation="decode")
            return None, False
        return event, True

    def _generation_retired(live: Any) -> bool:
        """Whether the owner now serves a Redis generation other than *live*.

        Unlike the read loop's inline check, a missing client or failing
        resolver counts as retired: the drain runs after the stream ended, so
        an owner that closed (whose resolver raises ``ClientNotOpenError`` or
        returns ``None``) has no tail left worth a read, and only a command
        could make redis-py reconnect the pool it closed.
        """
        try:
            current = resolve_redis_client()
        except Exception:
            return True
        return current is None or current is not live

    # One iteration per Redis generation. The facades choose the Redis
    # transport only while the resolver hands back a live client, but the
    # consumer's awaits between that decision and this body can straddle an
    # owner close, so a client-less entry fails by name rather than as an
    # AttributeError on None.
    live_client = resolve_redis_client()
    if live_client is None:
        raise ClientNotOpenError(
            "redis_event_stream opened with no live Redis client: the client that "
            "configured this stream was closed before its subscription could open."
        )
    while True:
        # A replacement captured before the previous pubsub's close may itself
        # have been retired during that await. Re-resolve before subscribing so
        # consecutive rotations never reopen a stale generation. If the owner
        # closed during that await, there is no live generation to subscribe.
        latest_client = resolve_redis_client()
        if latest_client is None:
            raise ClientNotOpenError(
                "redis_event_stream cannot open a replacement subscription with no live "
                "Redis client: the client that configured this stream was closed."
            )
        live_client = latest_client
        pubsub = live_client.pubsub()
        # Set on every path that knows this pubsub's client was retired by
        # its owner: the read-check below and the mid-read error handler.
        # The finally then skips the unsubscribe, which on a disconnected
        # pubsub would only make redis-py reconnect the retired client's
        # pool and resubscribe on it - the exact generation the owner
        # retired - before the close below disconnects it again.
        retired_generation = False
        try:
            await _bounded_broker_call(
                pubsub.subscribe(*channel_names),
                operation="subscribe",
                timeout_secs=CLOSE_TIMEOUT_SECS,
            )
            stream_ended = False
            if on_subscribed is not None:
                opening = await on_subscribed()
                if opening is not None:
                    yield opening
                if await _ends(opening):
                    stream_ended = True

            replacement_client: Any | None = None
            while not stream_ended:
                # Rotation check before every read, not only on a broker
                # error: redis-py's PubSub reconnects a command on a
                # disconnected pubsub through the SAME client's pool and
                # resubscribes on_connect, so a rotation that lands between
                # reads would otherwise be silently served by a resurrected
                # connection on the retired generation. One identity compare
                # per read cycle (a field read on the owning facade) buys
                # following the replacement before any such command runs.
                # No live client at all is the owner-close race, not a
                # rotation. Do not issue another command redis-py could use
                # to reconnect the pool its owner just closed.
                current = resolve_redis_client()
                if current is None:
                    retired_generation = True
                    raise ClientNotOpenError(
                        "redis_event_stream cannot read the next message: the client "
                        "that configured this stream was closed."
                    )
                if current is not live_client:
                    replacement_client = current
                    break
                raw_msg = await _bounded_broker_call(  # type: ignore[reportUnknownVariableType]  # Why: redis-py async stubs type get_message return as partially unknown.
                    read_pubsub_message(pubsub, poll_timeout),
                    operation="read",
                    # The delegated timeout bounds only the read, not a reconnect
                    # inside redis-py's response parser; the grace covers that work.
                    timeout_secs=poll_timeout + CLOSE_TIMEOUT_SECS,
                )
                if raw_msg is None:
                    if on_timeout is not None:
                        try:
                            event = await on_timeout()
                        except Exception as exc:
                            if not _is_infra_error(exc):
                                raise
                            _budget_failure(exc, operation="reconcile")
                            continue
                        if event is not None:
                            yield event
                        ended = await _ends(event)
                        if ended is None:
                            continue
                        # A successful re-read and termination check end the
                        # failure run, even when the row was unchanged. A healthy
                        # root read must not hide a failed descendant-liveness read.
                        _budget_reset()
                        if ended:
                            stream_ended = True
                            break
                    continue

                event, decoded_ok = await _decode_raw_message(raw_msg)
                if not decoded_ok:
                    continue
                if event is None:
                    # A message that is not one of ours is still a healthy read of
                    # the channel and ends the failure run.
                    _budget_reset()
                    continue
                yield event
                ended = await _ends(event)
                if ended is None:
                    continue
                _budget_reset()
                if ended:
                    stream_ended = True
                    break

            if replacement_client is not None:
                live_client = replacement_client
                retired_generation = True
                logger.info(
                    "stream-redis-rotation-followed",
                    job_id=str(job_id),
                    **channel_log_fields,
                )
                # The finally releases the retired pubsub; the loop's next
                # pass resubscribes on the replacement generation.
                continue
        except Exception as exc:
            # The retired generation of a credential rotation can also die
            # mid-read, the driver error escaping redis-py's own retry: a
            # different client from the resolver is the replacement, and the
            # loop's next pass resubscribes on it. The same client (or none)
            # is an outage or a closed owner, and the driver error stands -
            # resubscribing on a dead pool would only resurrect the retired
            # credential.
            if not is_redis_connection_error(exc):
                raise
            replacement = resolve_redis_client()
            if replacement is None or replacement is live_client:
                raise
            live_client = replacement
            retired_generation = True
            logger.info(
                "stream-redis-rotation-followed",
                job_id=str(job_id),
                **channel_log_fields,
            )
        else:
            # Only a clean end reaches the drain, and that is the point: it
            # ships the tail of a stream that has already ended, so a rotation
            # here must end the stream, never reach the handler above and
            # resubscribe a replacement that would replay the terminal frame.
            if drain_limit > 0:
                # Non-blocking bounded drain of already-queued frames before
                # closing. Reading with ignore_subscribe_messages=False lets the
                # drain step past subscribe acks sitting ahead of queued publishes
                # (e.g. immediately after on_subscribed) instead of stopping on
                # redis-py's None return for an ignored subscribe confirmation.
                for _ in range(drain_limit):
                    # The read loop's rotation check, with the opposite
                    # outcome: skip the read on a generation the owner no
                    # longer serves rather than following it.
                    if _generation_retired(live_client):
                        retired_generation = True
                        logger.debug(
                            "stream-close-drain-generation-retired",
                            job_id=str(job_id),
                            **channel_log_fields,
                        )
                        break
                    # A live generation's driver error propagates untouched;
                    # only a superseded generation ends the drain.
                    try:
                        raw_msg = await _bounded_broker_call(  # type: ignore[reportUnknownVariableType]  # Why: redis-py async stubs type get_message return as partially unknown.
                            pubsub.get_message(ignore_subscribe_messages=False, timeout=0.0),
                            operation="drain",
                            timeout_secs=CLOSE_TIMEOUT_SECS,
                        )
                    except Exception as exc:
                        if not is_redis_connection_error(exc):
                            raise
                        if not _generation_retired(live_client):
                            raise
                        retired_generation = True
                        logger.debug(
                            "stream-close-drain-generation-retired",
                            job_id=str(job_id),
                            **channel_log_fields,
                            error_type=type(exc).__name__,
                        )
                        break
                    if raw_msg is None:
                        break
                    if not is_publish_message(raw_msg):
                        continue
                    event, decoded_ok = await _decode_raw_message(raw_msg)
                    if not decoded_ok or event is None:
                        continue
                    yield event
                else:
                    logger.warning(
                        "stream-close-drain-limit-reached",
                        job_id=str(job_id),
                        drain_limit=drain_limit,
                        **channel_log_fields,
                    )
            return
        finally:
            if not retired_generation:
                try:
                    # A rotation can land after the last read, including while
                    # the consumer handles the terminal event. Never UNSUBSCRIBE
                    # through a generation the owner no longer serves.
                    retired_generation = resolve_redis_client() is not live_client
                except Exception:
                    # An unknown owner must not re-dial on a guess or mask the
                    # stream's outcome; the close below still releases the pubsub.
                    retired_generation = True
            if not retired_generation:
                with contextlib.suppress(Exception):
                    # unsubscribe awaits connect/send too, so it needs the same bound
                    # as subscribe rather than relying on the bounded close below.
                    await _bounded_broker_call(
                        pubsub.unsubscribe(*channel_names),
                        operation="unsubscribe",
                        timeout_secs=CLOSE_TIMEOUT_SECS,
                    )
            # Bounded (see the retired_generation note above for why a retired
            # pubsub is closed without unsubscribing): runs on every pass's
            # exit - normal end, raised error, and rotation continue - so no
            # generation's pubsub leaks, and a hung broker cannot wedge the
            # stream finalizer. Module-global read at call time (tests
            # monkeypatch CLOSE_TIMEOUT_SECS to shrink it); PubSub.aclose()
            # sends no command, so it cannot re-dial a retired pool the way
            # an unsubscribe would.
            await close_redis_bounded(pubsub, "client-transport", CLOSE_TIMEOUT_SECS)


async def pg_poll_event_stream[EventT](
    fetch_row: Callable[[], Awaitable[JobRow | None]],
    row_to_event: Callable[[JobRow, bool], EventT],
    *,
    job_id: JobId,
    poll_interval: float = 0.5,
    last_seq: int = -1,
    last_status: JobStatus | None = None,
    failure_budget: float = POLL_FAILURE_BUDGET_SECS,
    clock: Callable[[], float] = time.monotonic,
) -> AsyncGenerator[EventT, None]:
    """Poll for row changes and yield events on seq/status change.

    *row_to_event* receives the row and a ``status_changed`` flag so the
    caller can distinguish state-change events from progress-only updates.
    Terminates when a terminal status is reached - or, without a terminal
    event, when the row is no longer found (pruned or deleted underneath
    the stream); that end is logged as ``progress-stream-job-missing`` so
    a stream that stopped short of terminal can be traced to its cause.

    *poll_interval* is clamped to :data:`POLL_INTERVAL_FLOOR_SECS` and each
    wait is jittered by :data:`POLL_JITTER_FRACTION`, so a tiny interval
    cannot hammer the database and streams opened together drift apart.

    A transient pool or connection error on a fetch does not end the
    stream: one warning (``stream-poll-error``, the job id and the
    exception type only - never the message, which can carry server-side
    text) is logged and the loop retries after the next poll interval, the
    same survive-and-retry the LISTEN transport gave connection blips.
    Consecutive failures spanning at least *failure_budget* seconds
    (measured on *clock*) end the stream with
    :class:`~taskq.exceptions.StreamUnavailable`, logged as
    ``stream-poll-abandoned``: a database that has not answered in that
    long is not a blip, and the caller must not wait on it forever. A
    successful fetch resets the budget. A vanished row is not an error and
    still ends the generator, so ``TaskQ.stream``'s KeyError contract is
    unchanged.
    """
    interval = max(poll_interval, POLL_INTERVAL_FLOOR_SECS)
    seq = last_seq
    status = last_status
    failures_since = None  # clock reading of the first failure in the current run
    consecutive_failures = 0
    while True:
        await asyncio.sleep(_jittered(interval))
        try:
            row = await fetch_row()
        except Exception as exc:
            if not _is_infra_error(exc):
                raise
            now = clock()
            if failures_since is None:
                failures_since = now
            consecutive_failures += 1
            elapsed = now - failures_since
            if elapsed >= failure_budget:
                logger.error(
                    "stream-poll-abandoned",
                    job_id=str(job_id),
                    error_type=type(exc).__name__,
                    consecutive_failures=consecutive_failures,
                    elapsed_secs=round(elapsed, 3),
                    failure_budget_secs=failure_budget,
                )
                raise StreamUnavailable(
                    job_id,
                    consecutive_failures=consecutive_failures,
                    elapsed=elapsed,
                    last_error=exc,
                ) from exc
            # One warning per failed fetch, named for the job and the
            # exception type: enough to trace an outage, without the
            # message text (server errors can quote data). The next poll
            # interval is the retry; a blip that clears is invisible
            # beyond this line.
            logger.warning(
                "stream-poll-error",
                job_id=str(job_id),
                error_type=type(exc).__name__,
                consecutive_failures=consecutive_failures,
                elapsed_secs=round(elapsed, 3),
            )
            continue
        failures_since = None
        consecutive_failures = 0
        if row is None:
            logger.warning("progress-stream-job-missing", job_id=str(job_id))
            return
        if row.progress_seq == seq and row.status == status and row.status not in TERMINAL_STATUSES:
            continue
        # A terminal row always yields and ends, including when the caller's
        # snapshot already names that terminal state. Only unchanged
        # non-terminal rows are duplicates.
        status_changed = row.status != status or row.status in TERMINAL_STATUSES
        seq = row.progress_seq
        status = row.status
        yield row_to_event(row, status_changed)
        if row.status in TERMINAL_STATUSES:
            return


def _jittered(interval: float) -> float:
    """*interval* spread uniformly over ±:data:`POLL_JITTER_FRACTION`."""
    return interval * random.uniform(1.0 - POLL_JITTER_FRACTION, 1.0 + POLL_JITTER_FRACTION)  # noqa: S311  # Why: uniform is for poll-timing jitter, not cryptography; same non-crypto use as the notify reconnect back-off.


# ── Progress streams (JobHandle.progress_stream / TaskQ.progress_stream) ────


def row_to_progress_event(row: JobRow, *, status_changed: bool) -> ProgressEvent:
    """Synthesize a :class:`ProgressEvent` from a :class:`JobRow` snapshot.

    Shared by the Postgres polling fallback (which maps every poll) and the
    Redis paths' opening reads and on-timeout re-reads (which map a row read
    outside the subscription), so every transport emits identically shaped
    events for the same row.
    """
    kind = "state_change" if status_changed else "progress"
    return ProgressEvent(
        kind=kind,  # type: ignore[arg-type]  # Why: kind is narrowed to "progress"|"state_change" by the ternary but pyright cannot track str→Literal narrowing.
        job_id=row.id,
        parent_id=row.parent_id,
        root_job_id=canonical_job_id(row.metadata.get(ROOT_JOB_ID_METADATA_KEY)),
        actor=row.actor,
        ts=datetime.now(UTC),
        seq=row.progress_seq,
        status=row.status,
        step=row.progress_state.get("step"),  # type: ignore[arg-type]  # Why: progress_state is dict[str, object]; field types are runtime-correct but pyright cannot verify narrowing through a generic dict.
        percent=row.progress_state.get("percent"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
        detail=row.progress_state.get("detail"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
        data=row.progress_state.get("data"),  # type: ignore[arg-type]  # Why: same erasure boundary as above.
        terminal=row.status in TERMINAL_STATUSES,
    )


async def progress_event_stream(
    backend: Backend,
    job_id: JobId,
    *,
    snapshot: JobRow | None = None,
    resolve_redis_client: Callable[[], Any | None],
    schema_name: str | None = None,
    include_children: bool = False,
    missing_is_error: bool = False,
) -> AsyncGenerator[ProgressEvent, None]:
    """Stream :class:`ProgressEvent` objects for one job, or for its root tree.

    *snapshot* is the row the caller already holds for *job_id* - a
    :class:`~taskq.client.JobHandle` passes its last observed row - and it
    decides whether the opening row read is replayed as the stream's first
    event. A terminal row is always yielded. A non-terminal row is replayed
    only when *snapshot* is ``None`` (a stream opened from a bare job id or
    the facade), when its ``progress_seq`` differs from *snapshot*, or when
    its status differs; a snapshot that already matches the current sequence
    (zero or nonzero) and status gets no duplicate opening event, and the live
    tail starts at the current ``(progress_seq, status)`` across the single-job,
    tree, and Postgres polling transports. *missing_is_error* selects the
    facade's ``KeyError`` contract when a row vanishes; the handle's default
    keeps its documented quiet-end behaviour.

    *resolve_redis_client* supplies the live Redis client, resolved per
    read cycle: the owning ``JobsClient``'s current handle, so a
    ``TaskQ.reload_credentials`` rotation that swaps it is followed onto the
    replacement generation rather than ending this stream when the retired
    client's pubsub is drained.

    ``include_children=False`` is the single-job transport: Redis pub/sub when
    the resolver hands back a client and *schema_name* is given, otherwise the
    jittered Postgres poll fallback that synthesizes events from row diffs.

    ``include_children=True`` streams the whole fan-out tree beneath *job_id*
    (which must be the tree's root) over ONE pubsub connection carrying both
    the root's per-job channel and the tree channel, and terminates on
    Postgres' authoritative descendant check rather than on the first terminal
    event. It requires Redis: a descendant set has no bounded poll fallback, so
    a client without Redis gets ``NotImplementedError`` instead of a
    descendant query per poll, and a backend without pub/sub (the in-memory
    test backend) is refused the same way.

    Raises:
        NotImplementedError: the backend cannot publish progress events, or
            ``include_children=True`` was asked for without Redis.
        KeyError: ``include_children=True`` and the root row exists in neither
            ``jobs`` nor ``jobs_archive``, or *missing_is_error* and a
            single-job row is absent on the opening read or a later poll.
        ValueError: ``include_children=True`` was given a job that is itself a
            descendant: its tree's events are published to the ROOT's channel.
        ProgressTreeTooLargeError: ``include_children=True`` and the tree
            tracked more distinct jobs than the 4096-job bound.
        StreamUnavailable: the row could not be read for the transport's
            failure budget.
    """
    # getattr with the protocol default (True), not a bare attribute
    # read: ``Backend`` is a Protocol, so a structural (duck-typed)
    # backend that predates this capability does not inherit the
    # ClassVar default, and a bare read would turn the pre-capability
    # behavior (the stream runs and fails however its transport fails)
    # into an AttributeError on the flag read itself. The tolerant read
    # keeps missing-flag == True == exactly the pre-capability
    # behavior; the subscribe_* wake capabilities in worker/ use the
    # same pattern for structural backends.
    if not getattr(backend, "supports_progress_stream", True):
        raise NotImplementedError(
            "progress_stream requires Redis; in-memory backend does not support SSE."
        )

    job_id = _coerce_job_id(job_id)
    # Resolved once here to choose the transport; the arms re-resolve per
    # read cycle through the same callable, so a rotation between this
    # decision and the first subscribe lands on the replacement generation.
    redis_live = resolve_redis_client()

    if include_children:
        if redis_live is None or schema_name is None:
            raise NotImplementedError(
                "progress_stream(include_children=True) requires the Redis transport (a Redis "
                "client and the client's schema): a root tree has no bounded Postgres poll "
                "fallback, so configure Redis on the client to stream descendants."
            )
        async with contextlib.aclosing(
            _tree_progress_event_stream(
                backend, resolve_redis_client, schema_name, job_id, snapshot=snapshot
            )
        ) as feed:
            async for event in feed:
                yield event
        return

    if redis_live is not None and schema_name is not None:
        # The opening read: a job already terminal when this call was made
        # has nothing left to publish, so without it the generator would wait
        # on a silent channel forever. A handle's missing row falls through to
        # the subscription unchanged; the facade's missing_is_error raises.
        current = await backend.get(job_id)
        if current is None and missing_is_error:
            raise KeyError(job_id)
        if current is not None and current.status in TERMINAL_STATUSES:
            yield row_to_progress_event(current, status_changed=True)
            return
        # Opening replay: a non-terminal row is yielded as the first event
        # only when the caller holds no row (snapshot is None), when its
        # progress_seq differs from the caller's row, or when its status
        # differs - the same "the row as it stands when the stream is opened"
        # contract TaskQ.stream documents. Without it a re-attach after a
        # transport cut starved until the actor's next publish, minutes on a
        # slow actor; with it, a caller whose held snapshot already matches a
        # current sequence (zero or nonzero) and status does not receive a
        # duplicate opening event. Overlap with the live tail is deduped downstream
        # (decode drops seq <= last_seq below, the on-timeout re-read drops
        # unchanged rows).
        if current is not None and (
            snapshot is None
            or current.progress_seq != snapshot.progress_seq
            or current.status != snapshot.status
        ):
            # A replay whose status moved past the caller's row is a
            # state_change, matching the PG fallback's first event; progress-only
            # movement stays kind="progress" for a caller that already holds the
            # row.
            yield row_to_progress_event(
                current,
                status_changed=snapshot is None or current.status != snapshot.status,
            )
        # aclosing: closed FROM upstream on every exit that is not the
        # transport's own exhaustion - a consumer's ``break`` on the terminal
        # event closes it via GeneratorExit inside the consumer's aclosing,
        # never by draining to StopAsyncIteration. A bare ``async for`` would
        # abandon it suspended at its yield for the GC's asyncgen finalizer to
        # close later, one ``async_generator_athrow`` task per abandoned
        # generator - the residue the loop-leak guard names.
        async with contextlib.aclosing(
            _redis_progress_event_stream(
                backend,
                resolve_redis_client,
                progress_channel(schema_name, job_id),
                job_id,
                last_seq=current.progress_seq if current is not None else -1,
                last_status=current.status if current is not None else None,
                missing_is_error=missing_is_error,
            )
        ) as feed:
            async for event in feed:
                yield event
        return

    # The facade keeps its immediate opening read so an unknown id raises
    # KeyError without waiting for the first poll. A handle instead seeds the
    # poll cursor from its snapshot: the first fetch applies the same replay
    # rule inside the poll transport's failure budget, and an unchanged
    # non-terminal row is suppressed while a terminal row always yields.
    last_seq = -1
    last_status: JobStatus | None = None
    if missing_is_error:
        current = await backend.get(job_id)
        if current is None:
            raise KeyError(job_id)
        yield row_to_progress_event(current, status_changed=True)
        if current.status in TERMINAL_STATUSES:
            return
        last_seq = current.progress_seq
        last_status = current.status
    elif snapshot is not None:
        last_seq = snapshot.progress_seq
        last_status = snapshot.status

    # aclosing: same upstream-close contract as the Redis path above.
    async with contextlib.aclosing(
        _pg_progress_event_stream(
            backend,
            job_id,
            last_seq=last_seq,
            last_status=last_status,
            missing_is_error=missing_is_error,
        )
    ) as feed:
        async for event in feed:
            yield event


async def _redis_progress_event_stream(
    backend: Backend,
    resolve_redis_client: Callable[[], Any | None],
    channel: str,
    job_id: JobId,
    *,
    last_seq: int = -1,
    last_status: JobStatus | None = None,
    missing_is_error: bool = False,
) -> AsyncGenerator[ProgressEvent, None]:
    """Single-job Redis pub/sub arm of :func:`progress_event_stream`."""

    async def _refetch() -> ProgressEvent | None:
        """The safety-net row read behind the subscription: Redis pub/sub is
        fire-and-forget, so a terminal write whose message was dropped (or
        that landed between the opening read and the subscribe) would
        otherwise hang the stream forever. A changed row yields its event, and
        a terminal row ends the stream via the transport's terminal check."""
        nonlocal last_seq, last_status
        row = await backend.get(job_id)
        if row is None:
            if missing_is_error:
                raise KeyError(job_id)
            return None
        is_terminal = row.status in TERMINAL_STATUSES
        if not is_terminal and (
            row.progress_seq < last_seq
            or (row.progress_seq == last_seq and row.status == last_status)
        ):
            return None
        event = row_to_progress_event(row, status_changed=row.status != last_status)
        last_seq = max(last_seq, row.progress_seq)
        last_status = row.status
        return event

    async def decode(raw_str: str) -> ProgressEvent | None:
        nonlocal last_seq, last_status
        event = parse_progress_event(raw_str, job_id=job_id)
        if event is None:
            return None
        if event.kind == "progress" and event.seq <= last_seq:
            return None
        last_seq = max(last_seq, event.seq)
        # Why the cast: ProgressEvent.status is a plain str on the wire
        # (Redis pub/sub payload), the state variable carries JobStatus
        # for the row-diff comparison; every value here originated as a
        # JobRow.status literal.
        last_status = cast("JobStatus", event.status)
        return event

    # aclosing: closed FROM upstream on every exit that is not the
    # transport's own exhaustion (progress_event_stream's GeneratorExit); a
    # bare ``async for`` would abandon redis_event_stream suspended
    # mid-iteration, deferring the pubsub unsubscribe/close to the GC's
    # asyncgen finalizer - an ``async_generator_athrow`` task the
    # loop-leak guard names, and an unbounded delay on the cleanup.
    async with contextlib.aclosing(
        redis_event_stream(
            resolve_redis_client,
            channel,
            poll_timeout=PROGRESS_STREAM_POLL_TIMEOUT_SECS,
            decode_message=decode,
            on_timeout=_refetch,
            job_id=job_id,
        )
    ) as stream:
        async for event in stream:
            yield event


async def _pg_progress_event_stream(
    backend: Backend,
    job_id: JobId,
    *,
    last_seq: int = -1,
    last_status: JobStatus | None = None,
    missing_is_error: bool = False,
) -> AsyncGenerator[ProgressEvent, None]:
    """Postgres polling fallback of :func:`progress_event_stream`.

    Every wait is jittered and floored by the shared poll transport, so a
    stream per caller cannot park the database in lockstep.
    """

    def _row_to_event(row: JobRow, status_changed: bool) -> ProgressEvent:
        return row_to_progress_event(row, status_changed=status_changed)

    async def _fetch_row() -> JobRow | None:
        row = await backend.get(job_id)
        if row is None and missing_is_error:
            raise KeyError(job_id)
        return row

    # aclosing: closed FROM upstream on every exit that is not the
    # transport's own exhaustion; a bare ``async for`` would abandon
    # pg_poll_event_stream suspended mid-iteration for the GC's asyncgen
    # finalizer to close later - an ``async_generator_athrow`` task the
    # loop-leak guard names.
    async with contextlib.aclosing(
        pg_poll_event_stream(
            _fetch_row,
            _row_to_event,
            job_id=job_id,
            poll_interval=PROGRESS_STREAM_PG_POLL_INTERVAL_SECS,
            last_seq=last_seq,
            last_status=last_status,
        )
    ) as stream:
        async for event in stream:
            yield event


async def _tree_progress_event_stream(
    backend: Backend,
    resolve_redis_client: Callable[[], Any | None],
    schema_name: str,
    root_job_id: JobId,
    *,
    snapshot: JobRow | None,
) -> AsyncGenerator[ProgressEvent, None]:
    """Root-tree arm of :func:`progress_event_stream`.

    ``root_job_id`` is the tree's root, so the stream reads the root's own
    events from its per-job channel and every descendant's events from the
    tree channel, subscribing to both before its first Postgres read. It ends
    only when Postgres says the root is terminal *and* no descendant is live:
    a root that finishes before its children keeps streaming, and a descendant
    terminal message the fire-and-forget channel dropped is caught by the
    per-poll-timeout reconciliation.
    """
    root_job_id = _coerce_job_id(root_job_id)
    tracker = RootTreeTracker(root_job_id)
    channels = (
        progress_channel(schema_name, root_job_id),
        progress_root_channel(schema_name, root_job_id),
    )
    # The root's last observed status, the state the termination check reads.
    # Text rather than ``JobStatus`` because it is also assigned from a wire
    # envelope, whose status is plain text; a status this stream has never seen
    # simply is not terminal. ``None`` until one is observed, which is exactly a
    # caller that holds no row: the opening read is then a first observation,
    # not a repeat.
    root_status: str | None = snapshot.status if snapshot is not None else None

    async def read_root() -> JobRow:
        """The authoritative root row, or ``KeyError`` when neither tier has it.

        A root row that exists nowhere cannot be proven at rest, so the stream
        says so - as ``TaskQ.stream`` does for a vanished job - rather than
        waiting on a tree it can no longer observe.
        """
        row = await backend.get(root_job_id)
        if row is None:
            raise KeyError(root_job_id)
        return row

    def admit_root_row(row: JobRow) -> ProgressEvent | None:
        """Record the root row's state and return its event when it is new."""
        nonlocal root_status
        state_change = row.status != root_status or row.status in TERMINAL_STATUSES
        root_status = row.status
        admitted = tracker.admit(
            job_id=row.id, root_job_id=None, seq=row.progress_seq, status=row.status
        )
        if admitted is not TreeEnvelopeVerdict.DELIVER:
            return None
        return row_to_progress_event(row, status_changed=state_change)

    async def reconcile() -> ProgressEvent | None:
        """Poll-timeout safety net: re-read the root row.

        Redis pub/sub is fire-and-forget, so the root's terminal write (or a
        later progress tick) may never arrive as a message. The row is the
        authority, and it is routed through the same tracker as the wire, so a
        reconciliation cannot duplicate an event the channel already delivered.
        """
        return admit_root_row(await read_root())

    async def decode(raw_str: str) -> ProgressEvent | None:
        decoded = _decode_progress_event(raw_str, job_id=root_job_id)
        if decoded is None:
            return None
        event, envelope_map = decoded
        # Check the raw wire id strings rather than Pydantic's coerced UUIDs so
        # non-canonical renderings (uppercase, hyphenless) follow the same
        # canonical-marker rule on both Python and SSE. The mapping comes from
        # the same single JSON decode that produced the event.
        raw_job_id = envelope_map.get("job_id")
        raw_root_id = envelope_map.get("root_job_id")
        verdict = tracker.admit(
            job_id=raw_job_id if isinstance(raw_job_id, str) else "",
            root_job_id=raw_root_id if isinstance(raw_root_id, str) else None,
            seq=event.seq,
            status=event.status,
        )
        match verdict:
            case TreeEnvelopeVerdict.DELIVER:
                return event
            case TreeEnvelopeVerdict.DUPLICATE:
                return None
            case TreeEnvelopeVerdict.NOT_IN_TREE:
                # Never forwarded and never tracked - but never silent either:
                # an envelope on this tree's channel naming another tree (or a
                # non-canonical id rendering) means a publisher emitted lineage
                # it should not have, which an operator has to be able to see.
                logger.warning(
                    "progress-stream-foreign-event",
                    root_job_id=str(root_job_id),
                    job_id=raw_job_id if isinstance(raw_job_id, str) else str(event.job_id),
                    envelope_root_id=(
                        raw_root_id
                        if isinstance(raw_root_id, str)
                        else (str(event.root_job_id) if event.root_job_id is not None else None)
                    ),
                )
                return None
            case _:
                assert_never(verdict)

    async def tree_drained(event: ProgressEvent | None) -> bool:
        """Whether the whole tree has come to rest (the stream's end condition).

        Runs the authoritative Postgres check only when it could change the
        answer: the root is terminal, and either the safety-net reconciliation
        just ran (``event is None``) or a job's terminal event arrived. While
        the root is live it costs nothing, so a busy tree does not turn every
        descendant event into a database read.
        """
        nonlocal root_status
        if event is not None and event.job_id == root_job_id:
            root_status = event.status
        if root_status not in TERMINAL_STATUSES:
            return False
        if event is not None and not event.terminal:
            return False
        return not await backend.has_active_descendants(root_job_id)

    async def open_stream() -> ProgressEvent | None:
        """The opening read, run once the subscriptions are open.

        The row is admitted through the same path the safety net uses, which
        also seeds the dedup state with the root's current ``(seq, status)`` so
        the live tail cannot re-deliver it. Only a row with something to replay
        is emitted: the same rule the single-job stream applies, so a consumer
        of a contentless live root does not receive a phantom first event.
        """
        row = await read_root()
        # A descendant publishes into its ROOT's tree channel, never its own
        # parent's, so a stream opened on a sub-job would carry that job's
        # events only and end when it finished - a subtree watch that quietly
        # is not one. Refuse at the door instead (the marker is library-stamped
        # on every descendant, so this is decidable from the row).
        declared_root = canonical_job_id(row.metadata.get(ROOT_JOB_ID_METADATA_KEY))
        if declared_root is not None:
            raise ValueError(
                f"job {root_job_id} is a descendant of root {declared_root}, not a tree "
                f"root: a root-tree stream follows the ROOT's channel, so it must be "
                f"opened on {declared_root} (or without include_children to follow "
                f"this job alone)."
            )
        if row.parent_id is not None:
            raise ValueError(
                f"job {root_job_id} is a descendant (parent {row.parent_id}) with no canonical "
                "root_job_id marker, so its tree root cannot be determined: omit "
                "include_children to follow this job alone."
            )
        event = admit_root_row(row)
        if event is None:
            return None
        if event.terminal:
            return event
        if (
            snapshot is None
            or row.progress_seq != snapshot.progress_seq
            or row.status != snapshot.status
        ):
            return event
        return None

    async with contextlib.aclosing(
        redis_event_stream(
            resolve_redis_client,
            channels,
            poll_timeout=PROGRESS_STREAM_POLL_TIMEOUT_SECS,
            decode_message=decode,
            on_timeout=reconcile,
            job_id=root_job_id,
            ends_after=tree_drained,
            # Both channels are subscribed before this read, so an event
            # published between the row and the live tail is queued on the
            # connection rather than lost in a read-then-subscribe window.
            on_subscribed=open_stream,
            drain_limit=MAX_DRAINED_TREE_FRAMES,
        )
    ) as feed:
        # The transport owns termination (``ends_after`` above); a consumer's
        # ``break`` closes the chain through the enclosing aclosing.
        async for event in feed:
            yield event

"""FastAPI router: SSE progress bridge and poll-state endpoint.

Bridges Redis pub/sub progress events to Server-Sent Events for browsers and
API clients.  Mount at ``prefix="/jobs"`` to produce the canonical URLs:

    GET /jobs/api/job/{job_id}/progress/stream , SSE stream
    GET /jobs/api/job/{job_id}/state           , poll-state (JSON)

Importing this module requires the ``taskq[fastapi]`` optional extra (which
includes ``sse-starlette``).

Design notes
------------
- Subscribe-before-query: the Redis channel is subscribed before the PG
  snapshot read to eliminate the race window where an event published between
  the PG read and the subscribe would be silently lost.
- The PG connection is released immediately after the initial row fetch; no
  PG connection is held during streaming.
- The Redis subscribe and PG query happen in the handler body (before
  the response is created) so that 404/503 errors produce proper
  HTTP status codes rather than appearing inside an already-started SSE stream.
- Keepalive comments are emitted every ``sse_heartbeat_interval`` seconds via
  a ``get_message(timeout=...)`` polling loop (avoids blocking ``listen()``
  which has no per-message timeout support).
- Each broker read carries an app-level deadline: the delegated ``timeout=``
  bounds only the read itself, while a reconnect inside redis-py's
  ``parse_response`` (broker dropped mid-read) is bounded by nothing, so the
  loop wraps every read in ``asyncio.wait_for`` and a read that outlives the
  deadline ends the stream, exactly as broker death does.
- On client disconnect, ``try/finally`` in the generator calls
  ``pubsub.unsubscribe()`` and ``pubsub.aclose()`` to prevent stale Redis
  subscriptions.
- Session re-check : the router-level ``Depends(auth_dependency)`` runs
  once at request acceptance; a stream that authenticated once would otherwise
  keep delivering frames long after its session was revoked. The generator
  therefore re-invokes an optional ``session_verifier`` -- the re-check the
  auth dependency itself exposes (``create_auth_dependency`` attaches one) --
  before every yielded event and at every keepalive tick, and ends the stream
  on failure. The finally releases the SSE slot and the Redis subscription.
  Bounded staleness: at most one keepalive interval between the revocation and
  the stream ending; the effective keepalive interval is capped at
  ``_SSE_HEARTBEAT_CAP_SECS`` so the bound holds no matter how a host
  configures ``sse_heartbeat_interval`` (the clamp is logged at startup).
  The re-check itself is bounded too (``SESSION_RECHECK_TIMEOUT_SECS``): a
  verifier that hangs is fail-closed revocation, never a frozen generator.
  The check is cookie-only -- no session store, no DB round trip -- so
  server-side revocation of a still-validly-signed cookie is impossible by
  construction (docs/guides/sso.md states the same limits).
- Per-job authorization: when ``authorize_job`` is supplied to
  ``create_router``, both the SSE stream and the poll-state endpoint invoke it
  before touching Redis, SSE slots, or PostgreSQL (failing closed on any
  non-``True`` result, timeout, or exception). Live streams re-check per-job
  authorization at most once per effective heartbeat interval so bursty
  progress updates do not storm host authorization queries while revoked
  principals still lose stream access within a bounded window.
"""

import asyncio
import contextlib
import functools
import inspect
import math
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Literal, assert_never, cast
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sse_starlette.event import ServerSentEvent
from sse_starlette.sse import EventSourceResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from taskq import _json
from taskq._close import CLOSE_TIMEOUT_SECS, close_redis_bounded
from taskq._json_response import orjson_response_class
from taskq._shield import shield_with_retrieval
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    progress_channel,
    require_schema,
)
from taskq.obs import get_logger, get_meter, record_sse_connection_closed
from taskq.settings import TaskQSettings
from taskq.web._pool import BoundedPool
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web._routing import HeadForGetRoute
from taskq.web._sse_limit import (
    ManagedEventSourceResponse,
    SlotLease,
    acquire_sse_slot,
    release_stream_slot,
    session_gate,
)

type JobAuthorizer = Callable[[Request, UUID], Coroutine[Any, Any, bool]]

__all__ = ["JobAuthorizer", "create_router"]

logger = get_logger("taskq.web.progress")

_meter = get_meter()

_sse_malformed_counter = _meter.create_counter(
    name="taskq.sse.malformed_messages",
    description=(
        "Total Redis pub/sub messages discarded by the SSE progress bridge "
        "because they did not parse to the ProgressEvent envelope. The "
        "channel is not exclusively owned by this library so a drop is "
        "the correct outcome, but it must be visible: without the counter "
        "a publisher that stopped emitting the envelope is "
        "indistinguishable from a quiet channel."
    ),
    unit="1",
)

# ------------------------------------------------------------------
# Wire-format constants
# ------------------------------------------------------------------

# Cache-Control: no-cache keeps the SSE semantics (revalidation allowed)
# rather than no-store (no caching at all).  The EventSourceResponse default
# is no-store; we override it here.  X-Accel-Buffering and Connection are set
# automatically by EventSourceResponse but Cache-Control must be overridden.
_SSE_HEADERS: dict[str, str] = {
    "Cache-Control": "no-cache",
}

_SSE_SEPARATOR = "\n"

# Returned when Redis is not configured or unreachable at subscribe time.
_REDIS_503_BODY: dict[str, str] = {"error": "redis_not_configured"}

# The machine envelope the admin error boundary renders for a database outage;
# the standalone progress router answers the same status and detail so a host
# sees one contract whether or not the admin mount is present.
_PG_UNAVAILABLE_DETAIL: str = "postgres_unavailable"
_PG_UNAVAILABLE_RETRY_AFTER_SECS: str = "2"

# Grace added to the delegated heartbeat timeout to form the app-level
# deadline on each broker read in the streaming loop. get_message's own
# ``timeout=`` bounds only the read; redis-py's PubSub.parse_response
# re-enters the connection when the broker dropped (a reconnect with no
# connect timeout of its own), so a wedged/tarpitted broker can stall one
# read far past the heartbeat cadence while the subscription, the asyncio
# task, and the SSE slot stay pinned. Every TaskQ-initiated wait on a
# possibly-dead broker is bounded by this codebase (the admin health ping's
# 0.5 s wait_for in admin/_factory.py, every close via close_redis_bounded);
# the read gets the same treatment, one heartbeat window for the read
# itself, plus the same grace the health ping allows.
_BROKER_READ_GRACE_SECS: float = 0.5

# Wire ceiling for a resume cursor and an envelope's ``seq``. Storage is
# not the bound: the durable cursor is the jobs table's ``progress_seq``
# column, a bigint since migration 01.00.20_03 widened it from int4 (the
# migration's own header explains why the storage domain, not any wire
# choice, was the overflow risk). The 2^31-1 ceiling is wire hygiene: it
# bounds the domain a hostile cursor can name on the wire -- the query
# parameter, the ``Last-Event-ID`` header, and the seq an envelope may
# claim -- to far above anything the healthy pipeline issues and far
# below unbounded. The SSE generator discards beyond-the-ceiling
# envelopes as malformed rather than advancing its dedup cursor into a
# range no future event can reach.
_MAX_PROGRESS_SEQ: int = 2**31 - 1

# Cap on the effective keepalive/re-check cadence of a live stream. The
# keepalive tick is what bounds post-revocation staleness : the
# generator re-checks the session once per tick, so a host configuring
# ``sse_heartbeat_interval`` to hours would silently move the revocation
# bound to hours. Whatever the configured interval, a quiet stream re-checks
# at least every 60 seconds; the same cap governs sse-starlette's fallback
# ping below.
_SSE_HEARTBEAT_CAP_SECS: float = 60.0

# Upper bound on one per-job authorization callback invocation (both at
# request entry and on heartbeat-bounded mid-stream rechecks). A wedged
# host authorizer fails closed instead of pinning a request, SSE slot, or
# Redis pub/sub subscription.
_JOB_AUTHORIZATION_TIMEOUT_SECS: Final[float] = 5.0

# Monotonic clock seam read at call time so tests can drive heartbeat-bounded
# mid-stream authorization rechecks deterministically without sleeping.
_monotonic_clock: Callable[[], float] = time.monotonic

# JSON responses render through orjson (taskq._json), never stdlib json ,
# byte-identical bodies to starlette's stdlib JSONResponse for these payloads.
_OrjsonJSONResponse: "type[JSONResponse]" = orjson_response_class()

# SQL for the progress snapshot read (both initial connect and reconnect).
_PROGRESS_SQL = 'SELECT progress_state, progress_seq, status FROM "{schema}".jobs WHERE id = $1'


# ------------------------------------------------------------------
# Internal helpers
# ------------------------------------------------------------------


def _postgres_unavailable() -> HTTPException:
    """The 503 every route answers when no live PostgreSQL pool is available."""
    return HTTPException(
        status_code=503,
        detail=_PG_UNAVAILABLE_DETAIL,
        headers={"Retry-After": _PG_UNAVAILABLE_RETRY_AFTER_SECS},
    )


def _make_sse_event(*, event: str, seq: int, data: str) -> ServerSentEvent:
    """Return a ``ServerSentEvent`` for a progress/terminal payload."""
    return ServerSentEvent(
        data=data,
        event=event,
        id=str(seq),
        sep=_SSE_SEPARATOR,
    )


def _make_done_event() -> ServerSentEvent:
    """Return the ``event: done`` closing signal (no id, no data)."""
    return ServerSentEvent(event="done", sep=_SSE_SEPARATOR)


def _make_keepalive() -> ServerSentEvent:
    """Return a ``: keepalive`` SSE comment."""
    return ServerSentEvent(comment="keepalive", sep=_SSE_SEPARATOR)


def _serialize_progress_state(progress_state: Any) -> str:
    """Serialize the PG ``progress_state`` jsonb value to an SSE data string."""
    if progress_state is None:
        return "{}"
    if isinstance(progress_state, (str, bytes)):
        # asyncpg may decode jsonb as a str; pass through as-is
        return progress_state if isinstance(progress_state, str) else progress_state.decode()
    # asyncpg returns a dict for jsonb; re-serialize with our json module
    return _json.dumps_str(progress_state)


def _resolve_last_event_id(
    request: Request,
    query_param: int | None,
) -> int | None:
    """Resolve ``last_event_id`` from ``Last-Event-ID`` header (priority) or query param.

    Per WHATWG SSE spec §9.2.1: the ``Last-Event-ID`` header is sent
    automatically by the browser ``EventSource`` on reconnect; the query
    parameter is a curl/debugging convenience.  Header wins when both present.

    Every id this stream issues is a non-negative integer sequence number
    no greater than ``_MAX_PROGRESS_SEQ``, so an id that is not one cannot
    have come from it - a hand-rolled client, a proxy rewriting headers, or
    FastAPI parsing an arbitrary-precision query integer - and is rejected
    with a 400 naming its source. The ceiling is wire hygiene bounding the
    domain a hostile cursor can name, not the storage domain: the durable
    ``progress_seq`` column is a bigint (migration 01.00.20_03), and
    2^31-1 sits far above anything the healthy pipeline issues and far
    below unbounded. Reading a bad id as "no cursor" instead would replay
    the stream from the snapshot and silently shadow a valid query
    parameter.  And a cursor accepted ABOVE the ceiling is worse than a
    rejected one: it fails the generator's ``seq <= last_emitted_seq``
    dedup forever, a blackhole stream holding an SSE slot and a pubsub
    subscription for the life of the connection.
    """
    header_val = request.headers.get("Last-Event-ID")
    if header_val is not None:
        try:
            resolved = int(header_val)
        except ValueError:
            resolved = -1
        if not (0 <= resolved <= _MAX_PROGRESS_SEQ):
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Last-Event-ID must be a non-negative integer sequence number issued by "
                    f"this stream, got {header_val[:64]!r}"
                ),
            )
        return resolved
    if query_param is not None and not (0 <= query_param <= _MAX_PROGRESS_SEQ):
        # FastAPI parses the query parameter straight to ``int`` - negatives
        # and arbitrary-precision values included - so the same contract the
        # header path enforces is applied here at the boundary, naming the
        # query parameter the way the header 400 names the header.
        raise HTTPException(
            status_code=400,
            detail=(
                f"last_event_id must be a non-negative integer sequence number issued by "
                f"this stream, got {str(query_param)[:64]!r}"
            ),
        )
    return query_param


def _is_async_callable(obj: object) -> bool:
    """Return ``True`` when *obj* is a coroutine function or async callable object."""
    if not callable(obj):
        return False
    target: object = obj
    while isinstance(target, functools.partial):
        target = target.func
    if inspect.iscoroutinefunction(target):
        return True
    if inspect.isfunction(target) or inspect.ismethod(target) or inspect.isclass(target):
        return False
    return inspect.iscoroutinefunction(type(target).__call__)


@dataclass(frozen=True, slots=True)
class _AuthAllowed:
    pass


@dataclass(frozen=True, slots=True)
class _AuthDenied:
    pass


@dataclass(frozen=True, slots=True)
class _AuthHttpError:
    exc: StarletteHTTPException


@dataclass(frozen=True, slots=True)
class _AuthTimedOut:
    timeout_seconds: float


@dataclass(frozen=True, slots=True)
class _AuthFailed:
    exc: Exception


type _JobAuthOutcome = _AuthAllowed | _AuthDenied | _AuthHttpError | _AuthTimedOut | _AuthFailed


async def _evaluate_job_authorization(
    check: Callable[[], Awaitable[bool]],
) -> _JobAuthOutcome:
    """Invoke *check* under ``_JOB_AUTHORIZATION_TIMEOUT_SECS`` and classify the outcome.

    Single source of truth shared by request entry and mid-stream SSE rechecks:
    only an exact ``True`` result permits access; host ``HTTPException``
    instances are captured intact; expiry of TaskQ's timeout bound is
    distinguished from a host-raised ``TimeoutError`` via
    ``timeout_cm.expired()``; any other ``Exception`` (including a host-raised
    ``TimeoutError``) is classified as an unexpected failure; and
    ``BaseException`` (including ``asyncio.CancelledError``) propagates
    unchanged.
    """
    timeout_secs = _JOB_AUTHORIZATION_TIMEOUT_SECS
    timeout_cm = asyncio.timeout(timeout_secs)
    try:
        async with timeout_cm:
            result: object = await check()
    except StarletteHTTPException as exc:
        return _AuthHttpError(exc=exc)
    except TimeoutError as exc:
        if timeout_cm.expired():
            return _AuthTimedOut(timeout_seconds=timeout_secs)
        return _AuthFailed(exc=exc)
    except Exception as exc:
        return _AuthFailed(exc=exc)

    return _AuthAllowed() if result is True else _AuthDenied()


async def _authorize_job_request(
    authorize_job: JobAuthorizer,
    request: Request,
    job_id: UUID,
    *,
    endpoint: Literal["progress_stream", "job_state"],
) -> None:
    """Enforce per-job authorization at request entry, failing closed.

    Only an exact ``True`` result permits the request to proceed. Any other
    return value raises HTTP 403, host ``HTTPException`` instances propagate
    unchanged, expiry of TaskQ's timeout bound logs low-cardinality context
    and raises HTTP 503 with ``Retry-After: 2``, unexpected exceptions
    (including host-raised ``TimeoutError``) log structured context with
    ``exc_info`` and raise HTTP 500, and ``BaseException`` (including
    ``CancelledError``) propagates unchanged.
    """
    outcome = await _evaluate_job_authorization(lambda: authorize_job(request, job_id))
    match outcome:
        case _AuthAllowed():
            return
        case _AuthDenied():
            raise HTTPException(status_code=403, detail="job not authorized")
        case _AuthHttpError(exc=exc):
            raise exc
        case _AuthTimedOut(timeout_seconds=timeout_seconds):
            logger.warning(
                "progress-job-authorization-timeout",
                job_id=str(job_id),
                endpoint=endpoint,
                timeout_seconds=timeout_seconds,
            )
            raise HTTPException(
                status_code=503,
                detail="job authorization unavailable",
                headers={"Retry-After": "2"},
            )
        case _AuthFailed(exc=exc):
            logger.error(
                "progress-job-authorization-failed",
                job_id=str(job_id),
                endpoint=endpoint,
                error_type=type(exc).__name__,
                exc_info=exc,
            )
            raise HTTPException(
                status_code=500,
                detail="job authorization failed",
            ) from exc
        case _:
            assert_never(outcome)


def _job_authorization_gate(
    job_authorizer: Callable[[], Awaitable[bool]] | None,
    *,
    job_id: UUID,
    channel: str,
    recheck_interval_secs: float,
    last_authorized_at: float | None,
    clock: Callable[[], float],
) -> Callable[[Literal["initial", "streaming"]], Awaitable[bool]]:
    """Build a heartbeat-bounded per-job authorization gate for one SSE stream.

    Re-invokes *job_authorizer* immediately when *last_authorized_at* is
    ``None``, and thereafter only when ``clock() - last_authorized_at >=
    recheck_interval_secs``, bounding host authorization load to roughly one
    call per heartbeat interval regardless of event burst rate. Any
    non-``True`` return, ``HTTPException``, timeout, or unexpected exception
    fails closed and logs low-cardinality fields without secrets.
    """
    authorized_at = (
        0.0
        if job_authorizer is None
        else (-math.inf if last_authorized_at is None else last_authorized_at)
    )

    async def _job_still_authorized(stream_phase: Literal["initial", "streaming"]) -> bool:
        nonlocal authorized_at
        if job_authorizer is None:
            return True
        if clock() - authorized_at < recheck_interval_secs:
            return True

        outcome = await _evaluate_job_authorization(job_authorizer)
        match outcome:
            case _AuthAllowed():
                authorized_at = clock()
                return True
            case _AuthDenied():
                logger.warning(
                    "sse-job-authorization-revoked",
                    job_id=str(job_id),
                    channel=channel,
                    stream_phase=stream_phase,
                )
                return False
            case _AuthHttpError(exc=exc):
                logger.warning(
                    "sse-job-authorization-http-error",
                    job_id=str(job_id),
                    channel=channel,
                    stream_phase=stream_phase,
                    status_code=exc.status_code,
                )
                return False
            case _AuthTimedOut(timeout_seconds=timeout_seconds):
                logger.warning(
                    "sse-job-authorization-timeout",
                    job_id=str(job_id),
                    channel=channel,
                    stream_phase=stream_phase,
                    timeout_seconds=timeout_seconds,
                )
                return False
            case _AuthFailed(exc=exc):
                logger.error(
                    "sse-job-authorization-failed",
                    job_id=str(job_id),
                    channel=channel,
                    stream_phase=stream_phase,
                    error_type=type(exc).__name__,
                    exc_info=exc,
                )
                return False
            case _:
                assert_never(outcome)

    return _job_still_authorized


# ------------------------------------------------------------------
# SSE event generator
# ------------------------------------------------------------------


async def _event_generator(
    pubsub: Any,
    channel: str,
    job_id: UUID,
    is_terminal: bool,
    progress_seq: int,
    progress_data: str,
    resolved_last_event_id: int | None,
    heartbeat_secs: float,
    sse_slot_semaphore: asyncio.Semaphore | SlotLease | None = None,
    session_verifier: Callable[[], Awaitable[bool]] | None = None,
    pool_readiness: Callable[[], bool] | None = None,
    job_authorizer: Callable[[], Awaitable[bool]] | None = None,
    last_authorized_at: float | None = None,
    clock: Callable[[], float] | None = None,
) -> AsyncGenerator[ServerSentEvent, None]:
    """Yield SSE events from Redis pub/sub after the initial PG snapshot.

    This is the core streaming loop extracted from ``progress_stream`` so that
    unit tests can exercise the real production generator directly rather than
    reimplementing it.

    ``session_verifier`` is a request-scoped re-check (zero-argument here; the
    route binds the request) returning whether the session that opened the
    stream is still valid. When given, it runs before the initial snapshot and
    once per streaming-loop iteration -- before every yielded event and at
    every keepalive tick -- and a failure ends the stream: the finally below
    releases the SSE slot and unsubscribes/closes the Redis subscription. Any
    exception out of the verifier is treated as revocation (fail closed); the
    browser's EventSource reconnects and is refused at the door.

    ``pool_readiness`` is the host admin's cheap live-primary-pool check. It
    runs at the same cadence so closing the client ends even a stream whose
    ongoing transport is a caller-owned Redis client rather than Postgres.

    ``job_authorizer`` is the bound per-job authorization re-check. When given,
    it runs before yielding the initial snapshot or any streamed frame/keepalive
    whenever ``last_authorized_at is None`` or
    ``clock() - last_authorized_at >= heartbeat_secs``. Revocation, timeout, or
    unexpected error ends the stream immediately without emitting
    ``event: done`` so the finally releases pubsub and the SSE slot.
    """

    clock_fn = _monotonic_clock if clock is None else clock
    _session_still_valid = session_gate(
        session_verifier,
        logger,
        timeout_warning="sse-session-recheck-timeout",
        timeout_fields={"job_id": str(job_id), "channel": channel},
    )
    _job_still_authorized = _job_authorization_gate(
        job_authorizer,
        job_id=job_id,
        channel=channel,
        recheck_interval_secs=heartbeat_secs,
        last_authorized_at=last_authorized_at,
        clock=clock_fn,
    )

    def _pool_still_ready() -> bool:
        if pool_readiness is None or pool_readiness():
            return True
        logger.warning(
            "sse-pool-unavailable",
            job_id=str(job_id),
            channel=channel,
            stream_phase="streaming",
        )
        return False

    try:
        if not await _session_still_valid():
            logger.warning(
                "sse-session-revoked",
                job_id=str(job_id),
                channel=channel,
                stream_phase="initial",
            )
            return

        if not await _job_still_authorized("initial"):
            return

        last_emitted_seq: int
        if resolved_last_event_id is None:
            event_type = "terminal" if is_terminal else "progress"
            yield _make_sse_event(event=event_type, seq=progress_seq, data=progress_data)
            last_emitted_seq = progress_seq
            if is_terminal:
                yield _make_done_event()
                return
        else:
            if progress_seq > resolved_last_event_id:
                event_type = "terminal" if is_terminal else "progress"
                yield _make_sse_event(
                    event=event_type,
                    seq=progress_seq,
                    data=progress_data,
                )
                last_emitted_seq = progress_seq
                if is_terminal:
                    yield _make_done_event()
                    return
            elif is_terminal:
                # The reconnect blackhole: the row went terminal while the
                # client was away and the durable progress_seq never
                # advanced past the client's cursor (the terminal write's
                # greatest() expression can stand still), so there is
                # NOTHING to replay — falling through into the
                # pub/sub loop would only ever forward new events: the
                # reconnecting EventSource subscribed to a finished job
                # would receive keepalives forever. The client cannot learn
                # the job is over from any frame; tell it directly - the
                # replay contract is "catch up or say done", not "be quiet".
                yield _make_done_event()
                return
            else:
                last_emitted_seq = max(0, resolved_last_event_id)

        while True:
            if not _pool_still_ready():
                return
            try:
                raw_msg = await asyncio.wait_for(
                    pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=heartbeat_secs,
                    ),
                    timeout=heartbeat_secs + _BROKER_READ_GRACE_SECS,
                )
            except TimeoutError:
                # Fail-visible, matching broker death mid-stream: the stream
                # ends (the browser EventSource reconnects) and the finally
                # below releases the subscription and the SSE slot. A read
                # that outlives the deadline is reported, never silently
                # retried into another unbounded wait.
                logger.warning(
                    "sse-redis-read-timeout",
                    job_id=str(job_id),
                    channel=channel,
                    read_bound_secs=heartbeat_secs + _BROKER_READ_GRACE_SECS,
                )
                raise

            if not _pool_still_ready():
                return

            # Session re-check : once per streaming-loop iteration --
            # this point is both the keepalive tick and "before each yielded
            # event" -- and the read above suspends at most one heartbeat, so
            # a revoked session ends the stream within one keepalive
            # interval, never delivering another frame.
            if not await _session_still_valid():
                logger.warning(
                    "sse-session-revoked",
                    job_id=str(job_id),
                    channel=channel,
                    stream_phase="streaming",
                )
                return

            if not await _job_still_authorized("streaming"):
                return

            if raw_msg is None:
                yield _make_keepalive()
                continue

            raw_data: Any = raw_msg.get("data")
            if raw_data is None:
                continue

            raw_str: str
            try:
                raw_str = (
                    raw_data.decode("utf-8")
                    if isinstance(raw_data, (bytes, bytearray))
                    else str(raw_data)
                )
                # Performance: the published payload is already exactly
                # ``ProgressEvent.model_dump_json(exclude_none=True)`` bytes
                # (progress/_publish.py), and this generator reads only
                # ``seq`` and ``terminal``, so a pydantic validate→dump
                # round-trip per message per client (O(clients x events))
                # re-derives bytes the channel already carries. Parse the
                # envelope once with orjson, validate the required keys
                # cheaply, and emit the raw string verbatim.
                parsed: object = _json.loads(raw_str)
                if not isinstance(parsed, dict):
                    raise ValueError("envelope must be a JSON object")
                envelope = cast("dict[str, object]", parsed)
                seq = envelope["seq"]
                if not isinstance(seq, int) or isinstance(seq, bool):
                    raise ValueError("seq must be an integer")
                if not (0 <= seq <= _MAX_PROGRESS_SEQ):
                    # ``_MAX_PROGRESS_SEQ`` is a wire-hygiene ceiling, not
                    # the storage domain: the durable ``progress_seq``
                    # column is a bigint (migration 01.00.20_03 widened it
                    # from int4), and 2^31-1 bounds what the wire may claim
                    # far above anything the healthy pipeline issues. A lie
                    # that passes the type check with a huge value would
                    # advance ``last_emitted_seq`` past every future event
                    # and starve this stream into a blackhole; beyond the
                    # ceiling is malformed, discarded like any other
                    # malformed message.
                    raise ValueError("seq outside the int4 cursor domain")
                if envelope["job_id"] != str(job_id):
                    # The crossed-wire check: the channel is per-job, but
                    # a lying proxy can deliver another job's envelope on
                    # it. Without this compare the foreign event would be
                    # forwarded onto this stream (its seq could even gate
                    # this job's future events). Off-wire deliverables
                    # are malformed here, discarded like any other.
                    raise ValueError("envelope is for a different job")
                terminal = envelope.get("terminal", False)
                if not isinstance(terminal, bool):
                    raise ValueError("terminal must be a boolean")
                if envelope.get("kind") not in ("progress", "state_change"):
                    raise ValueError("kind must be a progress/state_change literal")
                # ProgressEvent declares these fields with no default, so a
                # message missing any of them failed full model validation
                # before; the cheap membership check keeps that drop behaviour.
                # Their VALUES are not type-checked here: published wire
                # always satisfies the model, and foreign junk that mimics
                # the envelope shape is forwarded as inert JSON.
                for _required in ("job_id", "actor", "ts", "status"):
                    if _required not in envelope:
                        raise ValueError(f"missing {_required!r}")
            except Exception:  # Why: malformed/non-ProgressEvent messages on the shared channel must be discarded with their counter, never crash the stream; the channel is not exclusively owned by this library.
                _sse_malformed_counter.add(1)
                logger.debug(
                    "sse-redis-malformed-message",
                    job_id=str(job_id),
                    channel=channel,
                )
                continue

            # filter duplicates.
            if seq <= last_emitted_seq:
                continue

            last_emitted_seq = seq

            if terminal:
                # terminal event, emit payload then done, close.
                yield _make_sse_event(
                    event="terminal",
                    seq=seq,
                    data=raw_str,
                )
                yield _make_done_event()
                return

            yield _make_sse_event(
                event="progress",
                seq=seq,
                data=raw_str,
            )

    finally:
        try:
            # Always release the Redis subscription; errors here must not mask
            # the primary exception.
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe(channel)
            # Bounded so a hung broker cannot wedge the stream finalizer.
            # Module-global read at call time: tests shrink the close timeout.
            await close_redis_bounded(pubsub, "web-progress", CLOSE_TIMEOUT_SECS)
        finally:
            # Admission returns only after broker cleanup, so a replacement
            # cannot subscribe while this stream's pubsub is still open. The
            # nested finally preserves that hand-back if cleanup is cancelled.
            if sse_slot_semaphore is not None:
                # Production's lease owns the gauge decrement idempotently;
                # direct-generation tests use a bare semaphore and step the
                # gauge here. The managed response covers unstarted bodies.
                release_stream_slot(sse_slot_semaphore, "progress", "progress-stream")


# ------------------------------------------------------------------
# Public factory
# ------------------------------------------------------------------


def create_router(
    pg_pool: asyncpg.Pool | None = None,
    redis_client: Any = None,  # redis.asyncio.Redis | None, typed Any at erasure boundary; redis is an optional dep
    *,
    schema: str = "taskq",
    auth_dependency: Callable[..., Any] | None = None,
    authorize_job: JobAuthorizer | None = None,
    sse_heartbeat_interval: timedelta = timedelta(seconds=15),
    max_sse_connections: int | None = None,
    resolve_pg_pool: Callable[[Request], asyncpg.Pool | None] | None = None,
    pool_readiness: Callable[[Request], bool] | None = None,
    resolve_schema: Callable[[Request], str] | None = None,
    resolve_redis_client: Callable[[Request], Any] | None = None,
    session_verifier: Callable[[Request], Awaitable[bool]] | None = None,
    include_in_schema: bool = False,
    route_class: type[HeadForGetRoute] = HeadForGetRoute,
) -> APIRouter:
    """Return a FastAPI ``APIRouter`` exposing the SSE progress bridge.

    Mount at ``prefix="/jobs"`` to produce the canonical paths::

        GET /jobs/api/job/{job_id}/progress/stream
        GET /jobs/api/job/{job_id}/state

    Parameters
    ----------
    pg_pool:
        asyncpg connection pool for snapshot reads and poll-state queries.
        May be ``None`` when *resolve_pg_pool* supplies the live pool per
        request (the admin router always does); one of the two is required.
    redis_client:
        ``redis.asyncio.Redis`` instance, or ``None`` when Redis is not
        configured.  If ``None``, the SSE endpoint returns HTTP 503.
    schema:
        PostgreSQL schema name (default ``"taskq"``).
    auth_dependency:
        Optional FastAPI dependency callable; if provided it is injected via
        ``Depends()`` on all routes (same pattern as
        ``taskq.web.admin.create_router``). Outside a dev environment
        (``TASKQ_ENVIRONMENT`` not ``dev``/``development``) the factory
        raises ``RuntimeError`` when it is omitted, unless
        ``TASKQ_PROGRESS_REQUIRE_AUTH=false`` suppresses the check; serving
        without auth always logs a warning.
    authorize_job:
        Optional async per-job authorization hook
        (``Callable[[Request, UUID], Coroutine[Any, Any, bool]]``). Must be an
        ``async def`` callable (coroutine function, bound async method,
        ``functools.partial`` wrapping one, or callable object whose
        ``__call__`` is ``async def``); passing a non-callable or plain
        synchronous callable raises ``TypeError`` at router creation. When
        provided, both the SSE stream and poll-state handlers invoke it at
        handler entry before checking Redis availability, resolving
        ``Last-Event-ID``, acquiring an SSE slot, subscribing to Redis,
        checking out a PostgreSQL connection, or evaluating ``If-None-Match``.
        Fails closed: only an exact ``True`` result permits access; any other
        return value raises HTTP 403, a host ``HTTPException`` (FastAPI or
        Starlette) propagates unchanged (allowing HTTP 404 to hide job
        existence), exceeding TaskQ's 5 s timeout returns HTTP 503 with
        ``Retry-After: 2``, and any other exception (including a host-raised
        ``TimeoutError``) returns HTTP 500. Live SSE streams also re-invoke
        ``authorize_job`` on a heartbeat-bounded cadence (at most once per
        effective heartbeat interval, capped at 60 s) and end the stream
        without ``event: done`` on revocation or failure. Passing
        ``authorize_job`` does not satisfy or bypass the ``auth_dependency``
        startup gate.
    sse_heartbeat_interval:
        Cadence for ``': keepalive'`` SSE comments (default 15 s).
    max_sse_connections:
        Maximum concurrent progress streams this process will serve; further
        connections get HTTP 429. Defaults to
        ``TASKQ_PROGRESS_MAX_SSE_CONNECTIONS`` (50). Each stream holds a Redis
        pubsub subscription and an asyncio task for as long as the client stays
        connected, so an uncapped endpoint lets any principal who can reach the
        route exhaust Redis connections, event-loop tasks and file descriptors
        on the app hosting the pipeline. The admin ``/sse/{topic}`` endpoint has
        had such a cap; this one did not.
    resolve_pg_pool / resolve_redis_client:
        Per-request resolvers for the pool and the Redis client, used
        instead of *pg_pool* / *redis_client* when given. A host whose pool
        is replaced while it runs - ``taskq ui serve`` rebuilds it on a
        credential rotation - resolves the live one from its own state on
        every request rather than serving from the pool this router was
        constructed with, which that rotation has closed. Each is a
        FastAPI dependency: it may declare ``request: Request``. A resolver
        that reports no pool (``None``, or the admin state's
        ``AdminPoolUnavailableError`` for a closed client) answers the same
        ``503 postgres_unavailable`` the database outage does.
    pool_readiness:
        Optional cheap, synchronous liveness check for an already-started
        stream. The embedded admin checks its live primary pool so closing its
        client ends the Redis-backed stream at the next keepalive.
    resolve_schema:
        Per-request schema resolver, used by the embedded admin so replacing
        its bundle also moves these routes onto the replacement's schema.
    session_verifier:
        Optional async re-check for long-lived SSE streams
        : ``Callable[[Request], Awaitable[bool]]`` returning whether the
        session that opened the stream is still valid. Live streams re-invoke
        it before every yielded event and at every keepalive tick and end on
        failure, so a session revoked mid-stream (secret rotation, expiry, an
        allowlist change) stops receiving frames within one keepalive
        interval, capped at 60 s. Each invocation is bounded by
        ``SESSION_RECHECK_TIMEOUT_SECS`` (5 s): a verifier that hangs or
        outlives the bound is treated as failure -- fail closed -- so a wedged
        host verifier cannot freeze the generator inside its keepalive path.
        When omitted, the router derives it from the ``session_verifier``
        attribute the taskq auth dependencies (``create_auth_dependency``,
        ``token_auth``) attach to the callable they return. A host supplying
        its own ``auth_dependency`` MUST pass ``session_verifier`` explicitly
        to keep the re-check: without the attribute the router logs a
        one-per-router ``progress-stream-no-session-verifier`` warning and
        the streams authenticate once, with no per-frame re-check.
    include_in_schema:
        Whether this router's routes appear in the host app's OpenAPI schema
        (default ``False``). Streaming endpoints make poor codegen targets
        (the SSE wire shape is not expressible as a JSON schema), so the
        routes stay out of the schema unless an embedding host explicitly
        opts in.
    route_class:
        The ``APIRoute`` subclass every route is built with (default
        :class:`~taskq.web._routing.HeadForGetRoute`). The admin bundle
        passes its own subclass, which renders the admin's error surfaces
        from inside the route so a host's more specific exception handler
        cannot answer an admin request before the admin's boundary.
    """
    require_schema(schema)

    if authorize_job is not None and not _is_async_callable(authorize_job):
        raise TypeError(
            "authorize_job must be an async def callable (coroutine function, "
            "bound async method, functools.partial wrapping one, or callable "
            f"object with async def __call__), got {type(authorize_job).__name__}"
        )

    settings = TaskQSettings.load()

    if auth_dependency is None:
        if not settings.is_dev_environment and settings.progress_require_auth:
            raise RuntimeError(
                "progress router requires auth_dependency in non-dev environments "
                "(set TASKQ_PROGRESS_REQUIRE_AUTH=false to disable)"
            )
        # Why this warning sits outside the environment test that governs the
        # RuntimeError above: a dev-labeled process is the only configuration
        # that actually serves an unauthenticated progress router, so it is
        # the one that most needs a log line. Keeping the warning inside the
        # non-dev branch meant the silent case was the dangerous one.
        suppressed_by = (
            "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
            if settings.is_dev_environment
            else "TASKQ_PROGRESS_REQUIRE_AUTH is false, so the fail-closed "
            "startup check was suppressed"
        )
        logger.warning(
            "progress-router-no-auth",
            environment=settings.environment,
            detail=(
                "the progress router is being served with no authentication: "
                f"{suppressed_by}. The SSE stream and per-job state endpoints "
                "are reachable by anyone who can reach this port, and each "
                "stream holds a Redis pubsub subscription and an asyncio task "
                "for as long as the client stays connected. Pass "
                "auth_dependency to create_router, or set TASKQ_ENVIRONMENT "
                "to the real environment so startup fails closed."
            ),
        )

    router_kwargs: dict[str, Any] = {
        "tags": ["progress"],
        "route_class": route_class,
        "include_in_schema": include_in_schema,
    }
    if auth_dependency is not None:
        router_kwargs["dependencies"] = [Depends(auth_dependency)]

    # Checked after the auth gate, so a router that also fails closed on
    # authentication reports that first: an app left open is the more
    # serious mistake. One of the two pool sources must exist, but a deferred
    # wiring is a real shape - the pool arrives per request from the host's
    # state - so only the absence of both is refused.
    if pg_pool is None and resolve_pg_pool is None:
        raise ValueError(
            "progress create_router: pass pg_pool or resolve_pg_pool; the routes "
            "have nothing to read without a PostgreSQL pool"
        )

    class _PoolReadinessRoute(route_class):
        """Translate pool readiness failures without wrapping FastAPI dependencies."""

        def get_route_handler(self) -> Callable[..., Any]:
            original_handler = super().get_route_handler()

            async def translate_pool_readiness(request: Request) -> Response:
                try:
                    return await original_handler(request)
                except AdminPoolUnavailableError as exc:
                    raise _postgres_unavailable() from exc

            return translate_pool_readiness

    router_kwargs["route_class"] = _PoolReadinessRoute
    router = APIRouter(**router_kwargs)

    # Session re-check derivation : prefer the explicit parameter, fall
    # back to the attribute the taskq auth dependencies attach to the callable
    # they return. An auth dependency without a re-check cannot be safely
    # re-invoked by us (it may need FastAPI dependency injection), so the
    # honest fallback is a loud warning, not a silent best-effort call.
    if session_verifier is None and auth_dependency is not None:
        derived: Any = getattr(auth_dependency, "session_verifier", None)
        session_verifier = cast("Callable[[Request], Awaitable[bool]] | None", derived)
    if auth_dependency is not None and session_verifier is None:
        logger.warning(
            "progress-stream-no-session-verifier",
            detail=(
                "auth_dependency exposes no session_verifier re-check, so SSE "
                "streams authenticate once at subscribe and will keep "
                "delivering frames after a session is revoked. Pass a "
                "session_verifier to create_router, or build the dependency "
                "with taskq's create_auth_dependency/token_auth, which attach "
                "one."
            ),
        )

    _heartbeat_secs = sse_heartbeat_interval.total_seconds()
    # Why the cap: the keepalive tick is the revocation bound  -- the
    # generator re-checks the session once per tick -- so a host-configured
    # interval of hours would silently move that bound to hours. The loop and
    # the fallback ping below are both capped at _SSE_HEARTBEAT_CAP_SECS.
    _effective_heartbeat_secs = min(_heartbeat_secs, _SSE_HEARTBEAT_CAP_SECS)
    if _heartbeat_secs > _SSE_HEARTBEAT_CAP_SECS:
        # The clamp itself must not be silent: a host that asked for an hour
        # between keepalives otherwise discovers the 60 s floor only by
        # reading the source. Once per router (this runs in create_router).
        logger.warning(
            "sse-heartbeat-interval-clamped",
            configured_seconds=_heartbeat_secs,
            effective_seconds=_effective_heartbeat_secs,
            detail=(
                "sse_heartbeat_interval exceeds the "
                f"{_SSE_HEARTBEAT_CAP_SECS:g} s cap and is clamped: the "
                "keepalive tick is also the session re-check cadence "
                ", so a longer interval would silently loosen the "
                "bound on how long a revoked session keeps receiving "
                "frames."
            ),
        )
    _acquire_timeout = settings.admin_acquire_timeout

    # The degraded-mode log fires once per router, not per request: the
    # first stream a misconfigured portal refuses names the condition,
    # every later 503 is the same fact (a per-request warning is a log
    # flood that gets filtered out, which is the same as being silent).
    _degraded_mode_logged = False

    def _constructed_redis() -> Any:
        return redis_client

    def _constructed_pool() -> asyncpg.Pool | None:
        return pg_pool

    def _constructed_schema() -> str:
        return schema

    _resolve_pool: Callable[..., Any] = (
        resolve_pg_pool if resolve_pg_pool is not None else _constructed_pool
    )
    _resolve_schema: Callable[..., Any] = (
        resolve_schema if resolve_schema is not None else _constructed_schema
    )

    def _get_schema(resolved: str = Depends(_resolve_schema)) -> str:
        return require_schema(resolved)

    def _get_pool(pool: asyncpg.Pool | None = Depends(_resolve_pool)) -> BoundedPool:
        # Every checkout below is bounded (TASKQ_ADMIN_ACQUIRE_TIMEOUT): a
        # pool with nothing to give answers 503 instead of hanging the
        # request and every request behind it. A resolver that reports no
        # pool is the same outage to the caller, so it answers the same 503.
        if pool is None:
            raise _postgres_unavailable()
        return BoundedPool(pool, acquire_timeout=_acquire_timeout, role="progress")

    def _stream_pool_readiness(request: Request) -> Callable[[], bool] | None:
        readiness = pool_readiness
        if readiness is None:
            return None

        def _ready() -> bool:
            try:
                return readiness(request)
            except AdminPoolUnavailableError:
                return False

        return _ready

    _get_redis: Callable[..., Any] = (
        resolve_redis_client if resolve_redis_client is not None else _constructed_redis
    )
    if max_sse_connections is None:
        max_sse_connections = settings.progress_max_sse_connections
    _max_sse = max_sse_connections

    # ----------------------------------------------------------------
    # SSE endpoint
    # ----------------------------------------------------------------

    @router.get(
        "/api/job/{job_id}/progress/stream",
        response_class=EventSourceResponse,
    )
    async def progress_stream(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        job_id: UUID,
        request: Request,
        last_event_id: int | None = None,
        pg_pool: BoundedPool = Depends(_get_pool),
        redis_client: Any = Depends(_get_redis),
        schema: str = Depends(_get_schema),
    ) -> Response:
        """Stream progress events for a job via SSE.

        On initial connection (no ``last_event_id`` / ``Last-Event-ID``
        header): emits the current PG snapshot, then streams Redis events.

        On reconnect (``last_event_id`` present): subscribes Redis first,
        emits one catch-up event from PG if ``progress_seq > last_event_id``,
        then resumes streaming.

        HTTP 400, invalid ``Last-Event-ID`` header or ``last_event_id`` query parameter.
        HTTP 403, job not authorized.
        HTTP 404, job not found (or host authorizer chose 404).
        HTTP 429, concurrent SSE connection limit reached.
        HTTP 500, job authorization failed unexpectedly.
        HTTP 503, PostgreSQL pool unavailable (for example, ``resolve_pg_pool``
        returned ``None`` before handler entry or pool acquisition timed out),
        job authorization timed out, or Redis not configured/unavailable.
        """
        nonlocal _degraded_mode_logged
        last_authorized_at: float | None = None
        if authorize_job is not None:
            await _authorize_job_request(
                authorize_job,
                request,
                job_id,
                endpoint="progress_stream",
            )
            last_authorized_at = _monotonic_clock()

        if redis_client is None:
            # One-time degraded-mode log (the operator-side companion of
            # the factory's ``admin-ui-no-redis-client`` startup warning):
            # this 503 is what puts the browser into polling mode, so the
            # log names it. Once per router; see the flag above.
            if not _degraded_mode_logged:
                _degraded_mode_logged = True
                logger.warning(
                    "progress-stream-polling-degraded",
                    detail=(
                        "the admin portal answered a progress stream with "
                        "no Redis client (503 redis_not_configured): the "
                        "dashboard falls back to polling the per-job state "
                        "endpoint. Set TASKQ_REDIS_URL and pass the client "
                        "to create_router to restore live SSE progress"
                    ),
                )
            return _OrjsonJSONResponse(  # pyright: ignore[reportReturnType]  # Why: FastAPI accepts any Response subclass here; the JSON response is returned for the 503 before SSE upgrade.
                status_code=503,
                content=_REDIS_503_BODY,
                headers={"Retry-After": "2"},
            )

        # Why here: after authorization and the cheap 503 guard (so an
        # unauthorized request or unconfigured Redis does not consume a slot)
        # and before any pubsub subscription is created, so a rejected
        # connection allocates nothing.
        sse_slot_semaphore = await acquire_sse_slot("progress-stream", _max_sse)
        # One idempotent owner for the permit and the gauge: whichever exit
        # reaches release first -- this handler's except-arm before a
        # response exists, the streaming generator's finally, or the managed
        # response's finalizer when the body never started (HEAD,
        # pre-first-chunk aborts) -- hands the slot back exactly once.
        slot_lease = SlotLease(
            sse_slot_semaphore,
            on_release=lambda: record_sse_connection_closed("progress", "progress-stream"),
        )
        try:
            return await _serve_progress_stream(
                job_id=job_id,
                request=request,
                last_event_id=last_event_id,
                slot_lease=slot_lease,
                pg_pool=pg_pool,
                redis_client=redis_client,
                schema=schema,
                session_verifier=session_verifier,
                authorize_job=authorize_job,
                last_authorized_at=last_authorized_at,
            )
        except BaseException:
            slot_lease.release()
            raise

    async def _serve_progress_stream(  # pyright: ignore[reportUnusedFunction]  # Why: called by progress_stream above; not a route.
        *,
        job_id: UUID,
        request: Request,
        last_event_id: int | None,
        slot_lease: SlotLease,
        pg_pool: BoundedPool,
        redis_client: Any,
        schema: str,
        session_verifier: Callable[[Request], Awaitable[bool]] | None,
        authorize_job: JobAuthorizer | None,
        last_authorized_at: float | None,
    ) -> Response:
        resolved_last_event_id = _resolve_last_event_id(request, last_event_id)
        channel = progress_channel(schema, job_id)
        progress_sql = _PROGRESS_SQL.format(schema=schema)

        # ------------------------------------------------------------------
        # Phase 1: subscribe-before-query.
        #
        # Both the Redis subscribe and the PG query run in the handler body
        # (before the response is constructed) so that 404/503 errors are
        # returned as proper HTTP status codes rather than appearing mid-
        # stream after a 200 has already been sent.
        # ------------------------------------------------------------------

        pubsub = redis_client.pubsub()

        async def _release_pubsub() -> None:
            """The exactly-once hand-back of the broker subscription.

            The streaming generator's ``finally`` on the exits that started
            it, the managed response's ``on_close`` on the exits that never
            did (HEAD, pre-first-chunk aborts) — one closure, so the two
            owners cannot double-close or skip. Unsubscribe is suppressed (a
            dead broker must not mask the primary error) and the close is
            bounded (a hung broker cannot wedge either path). The shield lets
            cleanup finish when a repeat cancellation interrupts this await.
            """

            async def _cleanup() -> None:
                with contextlib.suppress(Exception):
                    await pubsub.unsubscribe(channel)
                await close_redis_bounded(pubsub, "web-progress", CLOSE_TIMEOUT_SECS)

            await shield_with_retrieval(_cleanup())

        try:
            await pubsub.subscribe(channel)
        except Exception as exc:
            logger.warning(
                "sse-redis-subscribe-failed",
                job_id=str(job_id),
                channel=channel,
                error=str(exc),
            )
            await _release_pubsub()
            slot_lease.release()
            return _OrjsonJSONResponse(
                status_code=503,
                content=_REDIS_503_BODY,
                headers={"Retry-After": "2"},
            )
        except BaseException:
            # Cancellation (or any BaseException) between subscribe and the
            # response: the subscription is given back before it propagates.
            await _release_pubsub()
            raise

        # short-lived PG connection, released before any SSE
        # byte is written.
        try:
            async with pg_pool.acquire() as conn:
                row = await conn.fetchrow(progress_sql, job_id)
        except BaseException:
            # Cleanup must not mask the original exception from the PG query.
            await _release_pubsub()
            raise

        if row is None:
            await _release_pubsub()
            raise HTTPException(status_code=404, detail="job not found")

        # Extract snapshot data from PG row.
        #
        # Why the guard: the slot and the pubsub subscription are both live
        # in this third region - between the 503/PG-error/404 arms above and
        # the generator's finally taking ownership below. A raise here (a
        # host-installed custom jsonb codec surfacing through
        # _serialize_progress_state; unreachable with stock codecs, where
        # asyncpg hands back a str/dict the serializer never fails on)
        # propagates to progress_stream's lease release with the subscription
        # still open: a leaked broker subscription per failed request. Every
        # early exit between subscribe and the generator has to give it
        # back, so the same cleanup runs here - suppressed and bounded, the
        # original exception still propagates.
        try:
            raw_progress_state: Any = row["progress_state"]
            progress_seq: int = row["progress_seq"]
            status: str = row["status"]
            is_terminal = status in TERMINAL_STATUSES
            progress_data = _serialize_progress_state(raw_progress_state)

            # ------------------------------------------------------------------
            # Phase 2: build and return the managed response.
            #
            # The generator owns pubsub from here; its finally ensures
            # cleanup even on client disconnect (CancelledError), and the
            # response's on_close covers the exits that never start it.
            # ------------------------------------------------------------------

            # Bind the request into the re-check once: the verifier reads the
            # same cookie (or bearer token) the request arrived with, and a
            # session revoked mid-stream -- secret rotation, expiry, an
            # allowlist change -- fails the re-check even though those bytes
            # are unchanged.
            _session_verifier: Callable[[], Awaitable[bool]] | None = (
                (lambda: session_verifier(request)) if session_verifier is not None else None
            )
            _job_authorizer: Callable[[], Awaitable[bool]] | None = (
                (lambda: authorize_job(request, job_id)) if authorize_job is not None else None
            )

            return ManagedEventSourceResponse(
                _event_generator(
                    pubsub=pubsub,
                    channel=channel,
                    job_id=job_id,
                    is_terminal=is_terminal,
                    progress_seq=progress_seq,
                    progress_data=progress_data,
                    resolved_last_event_id=resolved_last_event_id,
                    sse_slot_semaphore=slot_lease,
                    heartbeat_secs=_effective_heartbeat_secs,
                    session_verifier=_session_verifier,
                    pool_readiness=_stream_pool_readiness(request),
                    job_authorizer=_job_authorizer,
                    last_authorized_at=last_authorized_at,
                    clock=_monotonic_clock,
                ),
                leases=(slot_lease,),
                on_close=_release_pubsub,
                headers=_SSE_HEADERS,
                # We emit our own keepalive comments via the get_message timeout
                # loop; sse-starlette's ping is only a fallback. Bounded at twice
                # the effective (capped) heartbeat: an unbounded value is a
                # no-lifetime-cap stream, while ping=0 causes a tight loop
                # (anyio.sleep(0) returns immediately).
                ping=_effective_heartbeat_secs * 2,
                sep=_SSE_SEPARATOR,
            )
        except BaseException:
            # Cleanup must not mask the original exception from the snapshot
            # region.
            await _release_pubsub()
            raise

    # ----------------------------------------------------------------
    # Poll-state endpoint
    # ----------------------------------------------------------------

    @router.get("/api/job/{job_id}/state")
    async def job_state(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
        job_id: UUID,
        request: Request,
        pg_pool: BoundedPool = Depends(_get_pool),
        schema: str = Depends(_get_schema),
    ) -> Response:
        """Return the current progress state for a job (polling fallback).

        Polling is a first-class mode of the admin UI, so the poll is
        conditional: a client that already rendered the current state
        sends ``If-None-Match`` with the progress sequence it has (the
        seq doubles as the ETag), and an unchanged tick is answered
        ``304`` with no body at all - the poll cadence never re-downloads
        data the client already has.

        Response body::

            {"status": <str>, "progress_state": <dict | null>, "progress_seq": <int>}

        HTTP 304, ``If-None-Match`` matches the current progress_seq: the
        client's rendered state is current, nothing to download.
        HTTP 403, job not authorized.
        HTTP 404, job not found (or host authorizer chose 404).
        HTTP 500, job authorization failed unexpectedly.
        HTTP 503, PostgreSQL pool unavailable (for example, ``resolve_pg_pool``
        returned ``None`` before handler entry or pool acquisition timed out)
        or job authorization timed out.
        """
        if authorize_job is not None:
            await _authorize_job_request(
                authorize_job,
                request,
                job_id,
                endpoint="job_state",
            )

        progress_sql = _PROGRESS_SQL.format(schema=schema)
        async with pg_pool.acquire() as conn:
            row = await conn.fetchrow(progress_sql, job_id)

        if row is None:
            raise HTTPException(status_code=404, detail="job not found")

        # The progress sequence is a monotonically increasing write cursor
        # on the progress bytes this endpoint returns, so it is the ETag
        # for the progress state: a seq the client already rendered means
        # every progress field (including the fingerprint the client
        # derives from it) is unchanged.
        #
        # The terminal rows are the exception: the terminal writes' seq
        # expression is greatest(progress_seq, $buffer_seq) and the
        # consumer passes the seq its progress buffer just flushed,
        # exactly the row's current cursor, so the status flips terminal
        # and the cursor stands still. A 304 there would hide the
        # terminal transition behind an unchanged cursor, and the poll
        # client (realtime.js stops only on a downloaded terminal status)
        # would render running forever. A terminal row therefore always
        # answers 200: the terminal body is the last body a poll client
        # needs, the one download that ends the poll loop, so the cost is
        # one bounded download per job and the seq-matching 304 keeps
        # serving the steady non-terminal state.
        etag = f'"{row["progress_seq"]}"'
        is_terminal = row["status"] in TERMINAL_STATUSES
        if not is_terminal and request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag})

        raw_ps: Any = row["progress_state"]
        progress_state: dict[str, object] | None
        if raw_ps is None:
            progress_state = None
        elif isinstance(raw_ps, dict):
            progress_state = cast("dict[str, object]", raw_ps)
        else:
            # asyncpg may return a str for jsonb; parse it.
            parsed: Any = _json.loads(raw_ps)
            progress_state = cast("dict[str, object]", parsed) if isinstance(parsed, dict) else None

        return _OrjsonJSONResponse(
            content={
                "status": row["status"],
                "progress_state": progress_state,
                "progress_seq": row["progress_seq"],
            },
            headers={"ETag": etag},
        )

    return router

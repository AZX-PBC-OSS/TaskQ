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
- PG connections are short-lived: neither the opening snapshot nor a keepalive
  reconciliation checkout is held across a broker wait.
- The Redis subscribe and PG query happen in the handler body (before
  the response is created) so that 404/503 errors produce proper
  HTTP status codes rather than appearing inside an already-started SSE stream.
- Keepalive comments are emitted every ``sse_heartbeat_interval`` seconds via
  a ``get_message(timeout=...)`` polling loop (avoids blocking ``listen()``
  which has no per-message timeout support).
- Each broker read carries an app-level deadline: the delegated ``timeout=``
  bounds only the read itself, while a reconnect inside redis-py's
  ``parse_response`` (broker dropped mid-read) is bounded by nothing, so
  ``taskq.web._stream_broker.read_broker_message`` wraps every read in
  ``asyncio.timeout`` and a read that outlives the deadline ends the stream,
  exactly as broker death does.
- On client disconnect, ``try/finally`` in the generator closes the stream's
  active Redis generation (unsubscribing it) and releases the SSE slot. A
  generation retired by a credential rotation is closed without an
  ``UNSUBSCRIBE``: redis-py's unsubscribe awaits connect/send and would
  re-dial the pool the owner just retired.
- Live rotation: one :class:`taskq.web._stream_broker.StreamBroker` per stream
  owns the current Redis subscription generation. Before every read it
  re-resolves the live client
  the request's resolver reports and, when that is a different client, retires
  the current pub/sub (closed without ``UNSUBSCRIBE``) and subscribes the
  replacement. A driver error mid-read is followed the same way when the
  resolver already names a replacement, so a credential rotation
  (``TaskQ.reload_credentials()``) neither strands an active stream on a
  retired broker nor lets redis-py resurrect one. Keepalive reconciliation
  reads (the single-job keepalive tick and the tree's terminal liveness read)
  re-resolve the live PostgreSQL pool on every read for the same reason. A host
  resolver that FastAPI cannot re-invoke safely (nested ``Depends``, a yield
  dependency, extra parameters) is not called mid-stream:
  the stream keeps the handle its request resolved and logs
  ``progress-stream-resolver-not-reinvocable`` once per standalone router or
  admin app.
- Standalone ``client=`` wiring: a host that already holds a ``TaskQ`` client
  passes it instead of the pool, Redis client, readiness check, and schema.
  The router reads the client's live handles per request and per keepalive and
  never closes them, so a pool or Redis rotation needs no
  re-wiring, a closed client fails closed until the host reopens a client that
  supports reopening, and a client that was never opened answers the same
  ``503`` a dead primary does.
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
  The shared gate owns the reporting of every denial: a revoked session and a
  re-check that outlived its bound each emit one warning, and a verifier that
  raised emits one error, so one incident never reads as two contradictions.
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
- Durable reconciliation: Redis pub/sub is fire-and-forget, so a published
  terminal (or progress) event can be dropped. On every keepalive tick a
  single-job stream reads the job's own row - ``jobs`` first, then
  ``jobs_archive`` - and ends the stream if PostgreSQL proves it terminal, or
  forwards the durable snapshot when its ``progress_seq`` moved past the
  stream's cursor. A tick PostgreSQL cannot answer (outage, timeout, no live
  pool) or a row present in neither table ends the stream without ``event:
  done``, so an outage never hides behind endless keepalives; the client
  reconnects and recovers. Frames the channel does deliver are deduplicated the
  way the Python client transport does it: only a ``progress`` envelope at or
  behind the cursor is a duplicate, because a terminal ``state_change`` whose
  ``progress_seq`` stood still is the event that closes the stream.
- Opt-in root-tree streaming (``?include_children=true``): follows the whole
  fan-out beneath the requested job over two channels on ONE pubsub connection
  and one SSE slot - the root's per-job channel and the tree channel every
  descendant publishes to - and closes only when the root is terminal AND
  PostgreSQL reports no live descendant. Tree frames carry no ``id:`` and the
  route rejects a resume cursor with HTTP 400, so a browser ``EventSource``
  never reconnects into a cursor it cannot use. The per-job admission rules
  (cross-root drop, ``(seq, status)`` dedup, the 4096-job fail-closed bound)
  are shared with the Python client transport in ``taskq.progress._tree``.
"""

import asyncio
import inspect
import math
import threading
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from functools import lru_cache, partial
from typing import TYPE_CHECKING, Any, Final, Literal, assert_never, cast
from uuid import UUID

import anyio
import asyncpg
import fastapi.routing as _fastapi_routing
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from sse_starlette.event import ServerSentEvent
from sse_starlette.sse import EventSourceResponse

from taskq import _json
from taskq._config_bounds import require_positive_int, require_positive_timedelta
from taskq._ids import canonical_job_id
from taskq._json_response import orjson_response_class
from taskq._redis_client import is_publish_message
from taskq.backend._protocol import JobId
from taskq.backend._reads import (
    _has_active_descendants,  # pyright: ignore[reportPrivateUsage]  # Why: the root-tree liveness statement and its READ ONLY + statement_timeout guard live once in the backend reads; a copy here would drift from the indexed predicate.
)
from taskq.backend._records import jsonb_to_dict
from taskq.backend._sql_templates import SqlTemplates, render
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    ROOT_JOB_ID_METADATA_KEY,
    progress_channel,
    progress_root_channel,
    require_schema,
)
from taskq.exceptions import ProgressTreeTooLargeError
from taskq.obs import get_logger, get_meter, record_sse_connection_closed
from taskq.progress._tree import (
    MAX_DRAINED_TREE_FRAMES,
    MAX_TRACKED_TREE_JOBS,
    RootTreeTracker,
    TreeEnvelopeVerdict,
)
from taskq.settings import TaskQSettings
from taskq.web import _stream_broker
from taskq.web._authorization import AuthAllowed as _AuthAllowed
from taskq.web._authorization import AuthDenied as _AuthDenied
from taskq.web._authorization import AuthFailed as _AuthFailed
from taskq.web._authorization import AuthHttpError as _AuthHttpError
from taskq.web._authorization import AuthOutcome as _JobAuthOutcome
from taskq.web._authorization import AuthTimedOut as _AuthTimedOut
from taskq.web._authorization import evaluate_authorization, is_async_callable
from taskq.web._client_wiring import (
    client_pool_readiness,
    client_pool_resolver,
    client_redis_resolver,
    reject_client_resource_conflicts,
    resolve_client_schema,
)
from taskq.web._pg_errors import PG_UNAVAILABLE_EXCEPTIONS
from taskq.web._pool import BoundedPool
from taskq.web._readiness import AdminPoolUnavailableError
from taskq.web._routing import HeadForGetRoute
from taskq.web._settings import resolve_router_settings
from taskq.web._sse_limit import (
    ManagedEventSourceResponse,
    SlotLease,
    acquire_sse_permit,
    release_stream_slot,
    session_gate,
)
from taskq.web._statement_timeout import set_statement_timeout
from taskq.web._stream_broker import (
    STREAM_CLOSED,
    LiveResolver,
    ResolverKind,
    StreamBroker,
    bind_stream_resolver,
)

if TYPE_CHECKING:
    # Why: a standalone progress mount must import without the TaskQ client (and
    # the worker it builds); the client is named for typing only.
    from taskq.client import TaskQ

type JobAuthorizer = Callable[[Request, UUID], Coroutine[Any, Any, bool]]

__all__ = ["AdminPoolUnavailableError", "JobAuthorizer", "create_router"]

logger = get_logger("taskq.web.progress")

_meter = get_meter()

_sse_malformed_counter = _meter.create_counter(
    name="taskq.sse.malformed_messages",
    description=(
        "Total Redis pub/sub messages discarded by the SSE progress bridge "
        "because they did not parse to the ProgressEvent envelope, or "
        "because a root-tree stream received one naming another tree. The "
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

# SQL for single-job snapshot reads, the poll-state endpoint, and every
# reconciliation tick (which read only progress_state, progress_seq, and
# status).
_PROGRESS_SQL = 'SELECT progress_state, progress_seq, status FROM "{schema}".jobs WHERE id = $1'

# The same projection from the retention archive: a job pruned to
# ``jobs_archive`` while a stream was open still has a durable terminal row,
# so a single-job reconciliation looks here when ``jobs`` no longer has it.
_ARCHIVED_PROGRESS_SQL = (
    'SELECT progress_state, progress_seq, status FROM "{schema}".jobs_archive WHERE id = $1'
)

# Tree-mode opening read also selects ``parent_id`` and ``metadata`` so
# ``_refuse_descendant_root`` can refuse both stamped descendants (naming their
# root) and parent-linked legacy rows whose root cannot be determined. Quiet
# reconciliation ticks reuse ``_PROGRESS_SQL`` so they never transfer or decode
# unused caller metadata.
_TREE_ROOT_OPEN_SQL = (
    "SELECT progress_state, progress_seq, status, parent_id, metadata "
    'FROM "{schema}".jobs WHERE id = $1'
)

# Statement timeout for the authoritative descendant-liveness read, and the
# app-level deadline the stream arms around its opening snapshot and every
# reconciliation read. The statement timeout bounds the server; the app-level
# deadline also covers a wedged socket the server-side bound cannot reach, plus
# the same grace the broker read allows.
_STREAM_PG_READ_TIMEOUT_SECS: Final[float] = 5.0

# The fail-closed tree bound's wire body: past MAX_TRACKED_TREE_JOBS distinct
# jobs the stream says so and closes, never silently truncating its dedup state.
_TREE_TOO_LARGE_DATA: Final[str] = _json.dumps_str(
    {"error": "tree_too_large", "limit": MAX_TRACKED_TREE_JOBS}
)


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


def _make_sse_event(*, event: str, seq: int | None, data: str) -> ServerSentEvent:
    """Return a ``ServerSentEvent`` for one progress payload.

    ``seq`` is the stream's resume cursor. Tree-mode frames pass ``None``: a
    tree stream is a latest-state view of many jobs, no single ``seq`` is a
    resumable cursor for it, and an ``id:`` there would make a browser
    ``EventSource`` reconnect with a ``Last-Event-ID`` the tree route refuses.
    """
    return ServerSentEvent(
        data=data,
        event=event,
        id=None if seq is None else str(seq),
        sep=_SSE_SEPARATOR,
    )


def _make_done_event() -> ServerSentEvent:
    """Return the ``event: done`` closing signal (no id, no data)."""
    return ServerSentEvent(event="done", sep=_SSE_SEPARATOR)


async def _completion(
    admit: Callable[[], Awaitable[bool]],
) -> AsyncGenerator[ServerSentEvent, None]:
    """The ``done`` frame, emitted only while stream admission still holds.

    When a completion follows a frame that was already read, that frame is
    still delivered: the snapshot and the terminal event describe work that has
    happened. ``done`` is different. It is the stream's claim that it finished
    the way its owner intended, and a browser acts on it by not reconnecting.
    Session, job authorization, and owner readiness are therefore checked again
    at the point of that claim, because the gate that admitted the previous
    frame ran one ``yield`` earlier.
    """
    if await admit():
        yield _make_done_event()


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
    query_param: int | str | None,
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
    parameter. And a cursor accepted ABOVE the ceiling is worse than a
    rejected one: every later ``progress`` envelope fails the generator's
    ``seq <= last_emitted_seq`` dedup, hiding all progress until a terminal
    state change closes the stream.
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
    resolved_query: int | None
    if isinstance(query_param, str):
        try:
            resolved_query = int(query_param)
        except ValueError:
            resolved_query = -1
    else:
        resolved_query = query_param
    if resolved_query is not None and not (0 <= resolved_query <= _MAX_PROGRESS_SEQ):
        # The route accepts the raw query text so tree mode can reject every
        # supplied cursor after authorization, before FastAPI would otherwise
        # turn a non-integer into a 422 ahead of the handler. Single-job mode
        # applies the same domain check; valid numeric resume is unchanged.
        raise HTTPException(
            status_code=400,
            detail=(
                f"last_event_id must be a non-negative integer sequence number issued by "
                f"this stream, got {str(query_param)[:64]!r}"
            ),
        )
    return resolved_query


def _reject_tree_cursor(request: Request, query_param: int | str | None) -> None:
    """Refuse a resume cursor for a root-tree stream, before allocating anything.

    Tree-mode frames carry no ``id:`` (see :func:`_make_sse_event`), so a cursor
    cannot have come from this stream and there is no snapshot it could catch
    up from: the tree stream always opens on the tree's current state. The
    rejection names both sources and the way back to resumable streaming, and it
    runs before the SSE slot and any pubsub subscription are taken, so a stale
    or hand-built reconnect allocates nothing.
    """
    if request.headers.get("Last-Event-ID") is not None or query_param is not None:
        raise HTTPException(
            status_code=400,
            detail=(
                "include_children=true streams a root tree, which has no resumable cursor: "
                "tree frames carry no id and a tree stream always opens on the tree's "
                "current state. Remove the Last-Event-ID header / last_event_id query "
                "parameter, or stream the single job without include_children to resume by seq."
            ),
        )


@lru_cache(maxsize=8)
def _sql_templates(schema: str) -> SqlTemplates:
    """The rendered SQL for *schema*, cached per schema.

    The tree stream needs the shared ``has_active_descendants`` statement from
    :mod:`taskq.backend._sql_templates` rather than a copy of its indexed
    predicate; rendering the template set costs a few milliseconds per schema
    and the object is immutable, so a stream never re-renders it. The cache is
    bounded because a host may mount several schemas in one process.
    """
    return render(schema)


def _validate_progress_envelope(raw_str: str) -> dict[str, object]:
    """Parse the cheap ``ProgressEvent`` envelope, raising ``ValueError`` otherwise.

    The published payload is already exactly
    ``ProgressEvent.model_dump_json(exclude_none=True)`` bytes
    (``progress/_publish.py``), and the bridge forwards those bytes verbatim,
    so a pydantic validate→dump round-trip per message per client
    (O(clients x events)) would re-derive what the channel already carries.
    The required keys are checked by membership; their values are not
    type-checked beyond what the stream reads, because published wire always
    satisfies the model and foreign junk that mimics the envelope shape is
    forwarded as inert JSON. A malformed payload is the caller's to drop.
    """
    parsed: object = _json.loads(raw_str)
    if not isinstance(parsed, dict):
        raise ValueError("envelope must be a JSON object")
    envelope = cast("dict[str, object]", parsed)
    seq = envelope["seq"]
    if not isinstance(seq, int) or isinstance(seq, bool):
        raise ValueError("seq must be an integer")
    if not (0 <= seq <= _MAX_PROGRESS_SEQ):
        # ``_MAX_PROGRESS_SEQ`` is a wire-hygiene ceiling, not the storage
        # domain: the durable ``progress_seq`` column is a bigint (migration
        # 01.00.20_03 widened it from int4), and 2^31-1 bounds what the wire
        # may claim far above anything the healthy pipeline issues. A lie that
        # passes the type check with a huge value would advance the single-job
        # cursor past every future progress event and hide all subsequent
        # progress; beyond the ceiling is malformed, discarded like any other
        # malformed message.
        raise ValueError("seq outside the int4 cursor domain")
    terminal = envelope.get("terminal", False)
    if not isinstance(terminal, bool):
        raise ValueError("terminal must be a boolean")
    if envelope.get("kind") not in ("progress", "state_change"):
        raise ValueError("kind must be a progress/state_change literal")
    # ProgressEvent declares these fields with no default, so a message missing
    # any of them failed full model validation in the single-job stream before
    # the zero-copy path existed; the membership check keeps that drop
    # behaviour.
    for _required in ("job_id", "actor", "ts", "status"):
        if _required not in envelope:
            raise ValueError(f"missing {_required!r}")
    return envelope


def _message_text(raw_data: Any) -> str:
    """The published payload as text: decoded bytes from Redis, text otherwise."""
    return raw_data.decode("utf-8") if isinstance(raw_data, (bytes, bytearray)) else str(raw_data)


def _progress_frame(*, status: str, data: str) -> ServerSentEvent:
    """A tree-mode frame for one job's progress payload, without a resume id."""
    return _make_sse_event(
        event="terminal" if status in TERMINAL_STATUSES else "progress",
        data=data,
        seq=None,
    )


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
    return await evaluate_authorization(check, timeout_secs=_JOB_AUTHORIZATION_TIMEOUT_SECS)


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
# Shared streaming-loop pieces (single-job and root-tree modes)
# ------------------------------------------------------------------


def _probe_pool_readiness(pool_readiness: Callable[[], bool] | None) -> Callable[[], bool]:
    """Silent liveness probe for broker teardown, deciding ``UNSUBSCRIBE`` without re-logging."""

    def _ready() -> bool:
        if pool_readiness is None:
            return True
        try:
            return pool_readiness()
        except Exception:
            return False

    return _ready


def _pool_readiness_gate(
    pool_readiness: Callable[[], bool] | None,
    *,
    log_fields: Mapping[str, object],
) -> Callable[[], bool]:
    """The host admin's cheap live-primary-pool check, bound once per stream.

    It runs at the keepalive cadence so closing the host's client ends even a
    stream whose ongoing transport is a caller-owned Redis client rather than
    Postgres. A failed check is reported and ends the stream (fail closed).
    """

    def _pool_still_ready() -> bool:
        if pool_readiness is None:
            return True
        try:
            ready = pool_readiness()
        except Exception as exc:
            # Unknown host liveness fails closed; teardown must still run.
            logger.warning(
                "sse-pool-unavailable",
                **log_fields,
                stream_phase="streaming",
                error=str(exc),
                error_type=type(exc).__name__,
                exc_info=exc,
            )
            return False
        if ready:
            return True
        logger.warning("sse-pool-unavailable", **log_fields, stream_phase="streaming")
        return False

    return _pool_still_ready


async def _admit_streaming_phase(
    *,
    session_valid: Callable[[], Awaitable[bool]],
    job_authorized: Callable[[Literal["initial", "streaming"]], Awaitable[bool]],
    pool_ready: Callable[[], bool],
) -> bool:
    """The per-iteration gates that run after every broker read.

    Order matters and is the contract: session first (the cheap cookie/token
    re-check), then per-job authorization, then owner readiness immediately
    before frame admission. The asynchronous checks can yield while the
    owner closes, so the earlier pre-read readiness check cannot speak for
    this one.

    Each gate reports its own denial on its own surface (``session_gate`` for
    the session, the authorization gate and the readiness gate for the other
    two); this helper only orders them.
    """
    if not await session_valid():
        return False
    if not await job_authorized("streaming"):
        return False
    return pool_ready()


async def _release_broker(
    broker: StreamBroker,
    sse_slot_semaphore: asyncio.Semaphore | SlotLease | None,
) -> None:
    """The streaming generator's exactly-once broker and slot hand-back."""
    try:
        await broker.close()
    finally:
        if sse_slot_semaphore is not None:
            # Production's lease owns the gauge decrement idempotently; tests
            # driving a generator directly use a bare semaphore.
            release_stream_slot(sse_slot_semaphore, "progress", "progress-stream")


class _Unavailable:
    """The bounded read could not be answered; its warning is already logged."""

    __slots__ = ()


def _stream_pg_read_deadline_secs() -> float:
    """The one app-level deadline for PostgreSQL reads and live pool resolution.

    The statement timeout bounds the server; this also covers a wedged socket
    and a host resolver that never answers, plus the same grace the broker read
    allows.
    """
    return _STREAM_PG_READ_TIMEOUT_SECS + _stream_broker.BROKER_READ_GRACE_SECS


_POOL_DEADLINE_SCOPE_KEY: Final[str] = "_taskq_progress_pool_deadline"


@dataclass(slots=True)
class _PoolDeadlineState:
    """An open pool-resolver deadline plus the fields its timeout warning names."""

    timeout: asyncio.Timeout
    resolver: str
    deadline_secs: float


def _pop_pool_deadline(request: Request) -> _PoolDeadlineState | None:
    """Remove and return the request's open pool-resolver deadline, if any."""
    state = request.scope.pop(_POOL_DEADLINE_SCOPE_KEY, None)
    if state is None:
        return None
    if not isinstance(state, _PoolDeadlineState):
        raise RuntimeError("progress pool deadline state is malformed")
    return state


def _raise_pool_resolver_timeout(
    state: _PoolDeadlineState, cause: BaseException | None = None
) -> None:
    """Log the pool-resolver deadline expiry and raise pool unavailability."""
    logger.warning(
        "progress-pool-resolver-timeout",
        resolver=state.resolver,
        deadline_secs=state.deadline_secs,
    )
    raise AdminPoolUnavailableError(
        "the PostgreSQL pool resolver did not answer within the read deadline"
    ) from cause


async def _close_pool_deadline(request: Request, exc: BaseException) -> None:
    """Exit a deadline left open by an unwinding dependency solve.

    A dependency graph that raises before the sibling end dependency resolves
    leaves the deadline entered. Exiting it here converts an expired
    cancellation into ``AdminPoolUnavailableError``; an unexpired deadline
    exits normally so the original exception propagates unchanged.
    """
    state = _pop_pool_deadline(request)
    if state is None:
        return
    try:
        await state.timeout.__aexit__(type(exc), exc, exc.__traceback__)
    except TimeoutError as timeout_exc:
        _raise_pool_resolver_timeout(state, timeout_exc)


def _is_sync_generator_callable(call: Any) -> bool:
    """Classify a FastAPI dependency as a synchronous generator dependency."""
    if not callable(call):
        return False
    target = call
    while isinstance(target, partial):
        target = target.func
    candidates: list[Any] = [target]
    if not inspect.isroutine(target):
        candidates.append(type(target).__call__)
    for candidate in candidates:
        unwrapped = inspect.unwrap(candidate)
        if inspect.isasyncgenfunction(unwrapped):
            return False
        if inspect.isgeneratorfunction(unwrapped):
            return True
    return False


def _dependant_has_sync_generator(dependant: Any) -> bool:
    """Return whether any dependency in *dependant* enters a synchronous generator."""
    for sub_dependant in getattr(dependant, "dependencies", ()) or ():
        if _is_sync_generator_callable(getattr(sub_dependant, "call", None)):
            return True
        if _dependant_has_sync_generator(sub_dependant):
            return True
    return False


class _OwnedSyncManagerEntry:
    """Own a synchronous dependency manager's entry and late cleanup.

    FastAPI enters synchronous generator dependencies in a worker thread. If
    the request deadline cancels the wait before entry completes, the worker
    eventually returns a resource with no remaining request lifecycle to
    release it. This owner marks the entry abandoned; if entry later succeeds,
    the same worker thread runs the manager exit before returning, so a timed
    out request does not delay its response or strand the resource.
    """

    def __init__(self, manager: Any) -> None:
        self._manager = manager
        self._lock = threading.Lock()
        self._abandoned = False
        self._entered = False

    async def enter(self) -> Any:
        try:
            return await anyio.to_thread.run_sync(self._enter_in_worker, abandon_on_cancel=True)
        except BaseException:
            self._abandon_entry()
            raise

    def _enter_in_worker(self) -> Any:
        try:
            value = self._manager.__enter__()
        except BaseException as exc:
            with self._lock:
                abandoned = self._abandoned
            if abandoned:
                logger.warning(
                    "progress-sync-dependency-late-entry-failed",
                    error_type=type(exc).__name__,
                )
                return None
            raise
        with self._lock:
            abandoned = self._abandoned
            if not abandoned:
                self._entered = True
        if abandoned:
            self._run_abandoned_exit()
            return None
        return value

    def _abandon_entry(self) -> None:
        with self._lock:
            self._abandoned = True
            cleanup_in_loop = self._entered
        if cleanup_in_loop:
            asyncio.get_running_loop().run_in_executor(None, self._run_abandoned_exit)

    def _run_abandoned_exit(self) -> None:
        try:
            self._manager.__exit__(None, None, None)
        except BaseException as exc:
            logger.warning(
                "progress-sync-dependency-late-cleanup-failed",
                error_type=type(exc).__name__,
            )

    async def exit(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: Any,
    ) -> bool:
        result: Any = False
        with anyio.CancelScope(shield=True):
            # Why a fresh limiter per exit: FastAPI gives synchronous
            # contextmanager exit its own CapacityLimiter(1) so a blocking
            # __exit__ cannot wait behind saturated default worker capacity.
            result = await anyio.to_thread.run_sync(
                self._manager.__exit__,
                exc_type,
                exc,
                tb,
                limiter=anyio.CapacityLimiter(1),
            )
        return bool(result)


class _SyncYieldDependency:
    """Async-generator adapter that safely owns a synchronous yield dependency."""

    __wrapped__: Callable[..., Any]
    __signature__: inspect.Signature
    __name__: str

    def __init__(self, resolver: Callable[..., Any]) -> None:
        self._resolver = resolver
        self.__wrapped__ = resolver
        self.__signature__ = inspect.signature(resolver)
        self.__name__ = getattr(resolver, "__name__", type(resolver).__name__)

    async def __call__(self, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
        result = self._resolver(*args, **kwargs)
        if isinstance(result, AbstractContextManager):
            manager = cast("Any", result)
        else:
            manager = contextmanager(lambda: result)()
        owner = _OwnedSyncManagerEntry(manager)
        value = await owner.enter()
        try:
            yield value
        except BaseException as exc:
            suppress = await owner.exit(type(exc), exc, exc.__traceback__)
            if not suppress:
                raise
        else:
            await owner.exit(None, None, None)


class _SyncYieldOverrideProvider:
    """Dependency-overrides provider that preserves FastAPI key semantics."""

    def __init__(self, provider: Any | None, *, has_sync_generator: bool) -> None:
        self._provider = provider
        self.has_sync_generator = has_sync_generator
        self._wrappers: dict[Any, _SyncYieldDependency] = {}
        self.dependency_overrides = _SyncYieldOverrides(self)

    def real_overrides(self) -> Any:
        if self._provider is None:
            return {}
        return getattr(self._provider, "dependency_overrides", {})

    def wrap(self, call: Any) -> Any:
        if not _is_sync_generator_callable(call):
            return call
        try:
            wrapped = self._wrappers.get(call)
        except TypeError:
            return _SyncYieldDependency(call)
        if wrapped is None:
            wrapped = _SyncYieldDependency(call)
            try:
                self._wrappers[call] = wrapped
            except TypeError:
                return wrapped
        return wrapped


class _SyncYieldOverrides:
    """FastAPI provider override mapping that wraps synchronous yield dependencies."""

    def __init__(self, provider: _SyncYieldOverrideProvider) -> None:
        self._provider = provider

    def __bool__(self) -> bool:
        return self._provider.has_sync_generator or bool(self._provider.real_overrides())

    def get(self, key: Any, default: Any = None) -> Any:
        real = self._provider.real_overrides()
        chosen = real.get(key, default) if real else default
        return self._provider.wrap(chosen)


async def _read_live_pg[T](
    resolve_pg_pool: Callable[[], Awaitable[BoundedPool | None]],
    read: Callable[[BoundedPool], Awaitable[T]],
    *,
    unavailable_event: str,
    log_fields: Mapping[str, object],
) -> T | _Unavailable:
    """Run one durable read through the live pool, or report it cannot be answered.

    The one owner of the fail-closed read contract both stream families close
    on. The pool is resolved per call, so a rotation that retired the pool the
    previous read used is followed instead of surfacing as a closed-pool error,
    and a resolver reporting no pool is the same outage as a failed read. Pool
    resolution and the read itself run under
    ``_STREAM_PG_READ_TIMEOUT_SECS + BROKER_READ_GRACE_SECS``, which also covers
    a wedged socket the statement's own server-side bound cannot reach.
    Failures are classified by :data:`~taskq.web._pg_errors.PG_UNAVAILABLE_EXCEPTIONS`
    plus ``BoundedPool``'s checkout ``HTTPException(503)``; a general
    ``PostgresError`` is deliberately absent, because a SQL error is this
    code's bug and must propagate rather than masquerade as an outage.

    An unavailable answer is fail-closed rather than a pass: a stream that
    cannot prove a job's state cannot be trusted to end normally, so every
    caller ends it without ``event: done`` and lets the client reconnect.
    """
    try:
        # The app-level deadline covers live pool resolution as well as a
        # wedged socket the statement's own server-side timeout cannot reach;
        # the grace matches the broker read.
        async with asyncio.timeout(_stream_pg_read_deadline_secs()):
            pg_pool = await resolve_pg_pool()
            if pg_pool is None:
                logger.warning(unavailable_event, **log_fields, error_type="no_live_pool")
                return _Unavailable()
            return await read(pg_pool)
    except HTTPException as exc:
        if exc.status_code != 503:
            raise
        # BoundedPool's checkout timeout is already the postgres outage shape.
        logger.warning(unavailable_event, **log_fields, error_type=type(exc).__name__)
        return _Unavailable()
    except PG_UNAVAILABLE_EXCEPTIONS as exc:
        logger.warning(unavailable_event, **log_fields, error_type=type(exc).__name__)
        return _Unavailable()


# ------------------------------------------------------------------
# SSE event generator
# ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _DurableProgressSql:
    """The job row projection shared by stream reconciliation and poll state, live table then archive.

    Both statements carry the same ``progress_state, progress_seq, status``
    projection and both are rendered from the schema the route resolved through
    ``require_schema``, so the table names are identifiers this module
    validated, never request text. Pairing them keeps a caller from wiring one
    table without the other: a job pruned to the archive mid-stream or before
    a poll is exactly the case the second statement exists for.
    """

    live: str
    archived: str


async def _load_progress_row(
    pg_pool: BoundedPool,
    sql: _DurableProgressSql,
    job_id: UUID,
) -> Mapping[str, Any] | None:
    """Read the job's durable progress row from ``jobs``, else ``jobs_archive``.

    One bounded, read-only lookup shared by the poll-state endpoint and the
    single-job stream's keepalive reconciliation: the live table is read first
    and the archive only on a miss, so a live job does not pay for an archive
    lookup and a pruned terminal job still answers. The transaction is
    ``READ ONLY`` and carries a transaction-local ``statement_timeout`` equal to the stream's
    server-side bound, so neither statement can outlive its budget or write.
    The caller wraps this in :func:`_read_live_pg`, which owns the application
    deadline and the outage classification.
    """
    async with pg_pool.acquire() as conn:  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        async with conn.transaction(readonly=True):
            await set_statement_timeout(
                conn,
                f"{max(1, int(_STREAM_PG_READ_TIMEOUT_SECS * 1000))}ms",
            )
            row = await conn.fetchrow(sql.live, job_id)
            if row is None:
                row = await conn.fetchrow(sql.archived, job_id)
            # Why the cast: asyncpg's Record is a mapping at runtime but its
            # stubs do not declare the Mapping protocol.
            return cast("Mapping[str, Any] | None", row)


async def _durable_progress_row(
    resolve_pg_pool: Callable[[], Awaitable[BoundedPool | None]],
    sql: _DurableProgressSql,
    job_id: UUID,
    *,
    log_fields: Mapping[str, object],
) -> Mapping[str, Any] | None:
    """The job's durable row from ``jobs``, else ``jobs_archive``; ``None`` if unproven.

    The authoritative answer a single-job stream acts on at a keepalive tick.
    ``None`` is fail-closed rather than a pass: a job whose state PostgreSQL
    cannot prove is one the stream cannot be trusted to keep open, so it ends
    without ``event: done`` and the client reconnects. The two ways of not
    getting an answer are logged apart - ``sse-progress-reconcile-unavailable``
    from :func:`_read_live_pg` (no live pool, a checkout timeout, a read
    timeout, a PostgreSQL outage) and ``sse-progress-reconcile-missing`` here
    (the row is in neither table).

    The live table is read first and the archive only on a miss, so a
    streaming job does not pay for an archive lookup and a pruned terminal job
    still answers.
    """

    async def _read(pg_pool: BoundedPool) -> Mapping[str, Any] | None:
        return await _load_progress_row(pg_pool, sql, job_id)

    row = await _read_live_pg(
        resolve_pg_pool,
        _read,
        unavailable_event="sse-progress-reconcile-unavailable",
        log_fields=log_fields,
    )
    if isinstance(row, _Unavailable):
        return None
    if row is None:
        # Gone from both tables means the row was hard-deleted past retention
        # (or never existed in this schema): either way the stream can no
        # longer prove what the job did.
        logger.warning("sse-progress-reconcile-missing", **log_fields)
    return row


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
    resolve_pg_pool: Callable[[], Awaitable[BoundedPool | None]] | None = None,
    durable_progress_sql: _DurableProgressSql | None = None,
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
    exception out of the verifier is treated as revocation (fail closed) and
    reported under ``sse-session-verifier-error`` with its cause, never as a
    revoked session; the browser's EventSource reconnects and is refused at
    the door.

    ``pool_readiness`` is the host admin's cheap live-primary-pool check. It
    runs at the same cadence so closing the client ends even a stream whose
    ongoing transport is a caller-owned Redis client rather than Postgres.

    ``pubsub`` is normally the route's :class:`StreamBroker`, which owns the
    live subscription generation; a raw pub/sub (the direct-call shape) is
    wrapped on entry in a broker that holds it and never rotates.

    ``job_authorizer`` is the bound per-job authorization re-check. When given,
    it runs before yielding the initial snapshot or any streamed frame/keepalive
    whenever ``last_authorized_at is None`` or
    ``clock() - last_authorized_at >= heartbeat_secs``. Revocation, timeout, or
    unexpected error ends the stream immediately without emitting
    ``event: done`` so the finally releases pubsub and the SSE slot.

    ``resolve_pg_pool`` and ``durable_progress_sql`` together turn on the
    keepalive reconciliation every production route uses: a tick with no
    published message reads the job's durable row (live table, then archive)
    and ends the stream when PostgreSQL proves it terminal, forwards the row's
    snapshot when its ``progress_seq`` moved past this stream's cursor, and
    otherwise keeps the keepalive. A tick it cannot answer - an outage, a
    timeout, no live pool, or a row in neither table - ends the stream without
    ``event: done`` so an outage is never hidden behind endless keepalives.
    Both are optional so a direct caller can drive the pub/sub loop alone.
    """

    clock_fn = _monotonic_clock if clock is None else clock
    log_fields: dict[str, object] = {"job_id": str(job_id), "channel": channel}
    _session_still_valid = session_gate(
        session_verifier,
        logger,
        revoked_warning="sse-session-revoked",
        timeout_warning="sse-session-recheck-timeout",
        log_fields=log_fields,
    )
    _job_still_authorized = _job_authorization_gate(
        job_authorizer,
        job_id=job_id,
        channel=channel,
        recheck_interval_secs=heartbeat_secs,
        last_authorized_at=last_authorized_at,
        clock=clock_fn,
    )
    _pool_still_ready = _pool_readiness_gate(pool_readiness, log_fields=log_fields)

    async def _admit_completion() -> bool:
        return await _admit_streaming_phase(
            session_valid=_session_still_valid,
            job_authorized=_job_still_authorized,
            pool_ready=_pool_still_ready,
        )

    # Normalised once at entry. Production hands the route's broker (one owner
    # for the whole stream, rotation included); a raw pub/sub gets a broker that
    # holds exactly it and answers no rotation source.
    broker: StreamBroker = (
        pubsub
        if isinstance(pubsub, StreamBroker)
        else StreamBroker(
            pubsub=pubsub,
            generation=pubsub,
            channels=(channel,),
            resolve_client=None,
            pool_ready=_pool_still_ready,
            log_fields=log_fields,
            teardown_pool_ready=_probe_pool_readiness(pool_readiness),
        )
    )

    try:
        if not await _session_still_valid():
            return

        if not await _job_still_authorized("initial"):
            return

        # The opening snapshot was read before response creation and is still
        # delivered when readiness fails; readiness governs subsequent frames.
        last_emitted_seq: int
        if resolved_last_event_id is None:
            event_type = "terminal" if is_terminal else "progress"
            yield _make_sse_event(event=event_type, seq=progress_seq, data=progress_data)
            last_emitted_seq = progress_seq
            if is_terminal:
                async for frame in _completion(_admit_completion):
                    yield frame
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
                    async for frame in _completion(_admit_completion):
                        yield frame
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
                async for frame in _completion(_admit_completion):
                    yield frame
                return
            else:
                last_emitted_seq = max(0, resolved_last_event_id)

        while True:
            raw_msg = await broker.next_message(heartbeat_secs)
            if raw_msg is STREAM_CLOSED:
                return

            if not await _admit_streaming_phase(
                session_valid=_session_still_valid,
                job_authorized=_job_still_authorized,
                pool_ready=_pool_still_ready,
            ):
                return

            if raw_msg is None:
                if resolve_pg_pool is None or durable_progress_sql is None:
                    yield _make_keepalive()
                    continue

                row = await _durable_progress_row(
                    resolve_pg_pool, durable_progress_sql, job_id, log_fields=log_fields
                )
                # The reconciliation awaits PostgreSQL after the admission
                # gates; a revocation or owner loss during that wait wins over
                # the frame or keepalive it would have produced.
                if not await _admit_streaming_phase(
                    session_valid=_session_still_valid,
                    job_authorized=_job_still_authorized,
                    pool_ready=_pool_still_ready,
                ):
                    return
                if row is None:
                    return

                row_status: str = row["status"]
                row_seq: int = row["progress_seq"]
                row_data = _serialize_progress_state(row["progress_state"])
                if row_status in TERMINAL_STATUSES:
                    # The dropped terminal publish: the browser must learn the
                    # job is over, so the row's own terminal state is delivered
                    # even at or behind the seq the stream already emitted. The
                    # wire cursor still only ever advances.
                    last_emitted_seq = max(last_emitted_seq, row_seq)
                    yield _make_sse_event(event="terminal", seq=last_emitted_seq, data=row_data)
                    async for frame in _completion(_admit_completion):
                        yield frame
                    return
                if row_seq > last_emitted_seq:
                    last_emitted_seq = row_seq
                    yield _make_sse_event(event="progress", seq=last_emitted_seq, data=row_data)
                    continue
                yield _make_keepalive()
                continue

            raw_data: Any = raw_msg.get("data")
            if raw_data is None:
                continue

            try:
                raw_str = _message_text(raw_data)
                envelope = _validate_progress_envelope(raw_str)
                if envelope["job_id"] != str(job_id):
                    # The crossed-wire check: the channel is per-job, but
                    # a lying proxy can deliver another job's envelope on
                    # it. Without this compare the foreign event would be
                    # forwarded onto this stream (its seq could even gate
                    # this job's future events). Off-wire deliverables
                    # are malformed here, discarded like any other.
                    raise ValueError("envelope is for a different job")
                seq = cast("int", envelope["seq"])
                terminal = cast("bool", envelope.get("terminal", False))
            except Exception:  # Why: malformed/non-ProgressEvent messages on the shared channel must be discarded with their counter, never crash the stream; the channel is not exclusively owned by this library.
                _sse_malformed_counter.add(1)
                logger.debug("sse-redis-malformed-message", **log_fields)
                continue

            # Duplicate filter, mirroring the Python client transport: only a
            # ``progress`` envelope at or behind the cursor is a duplicate. A
            # terminal write's seq expression can stand still, so a
            # ``state_change`` at the cursor is the event that closes the
            # stream and dropping it strands the browser on keepalives.
            if envelope["kind"] == "progress" and seq <= last_emitted_seq:
                continue

            last_emitted_seq = max(last_emitted_seq, seq)

            if terminal:
                # terminal event, emit payload then done, close.
                yield _make_sse_event(
                    event="terminal",
                    seq=last_emitted_seq,
                    data=raw_str,
                )
                async for frame in _completion(_admit_completion):
                    yield frame
                return

            yield _make_sse_event(
                event="progress",
                seq=last_emitted_seq,
                data=raw_str,
            )

    finally:
        # Admission returns only after broker cleanup, so a replacement cannot
        # subscribe while this stream's pubsub is still open.
        await _release_broker(broker, sse_slot_semaphore)


# ------------------------------------------------------------------
# Root-tree SSE generator
# ------------------------------------------------------------------


type _TreeTickOutcome = Literal["live", "drained", "unavailable"]


@dataclass(frozen=True, slots=True)
class _TreeTick:
    """One reconciliation result: the frame it produced and what it proved."""

    outcome: _TreeTickOutcome
    """``live`` (tree still open), ``drained`` (at rest), ``unavailable``."""

    frame: ServerSentEvent | None
    """The tree root's newest event, when the reconciliation observed one."""


async def _tree_drained(
    resolve_pg_pool: Callable[[], Awaitable[BoundedPool | None]],
    sql: SqlTemplates,
    root_job_id: UUID,
    *,
    log_fields: Mapping[str, object],
) -> bool | None:
    """Whether PostgreSQL proves the root tree at rest, or ``None`` if it cannot say.

    The authoritative answer the stream closes on: Redis pub/sub is
    fire-and-forget, so a dropped terminal message must not keep the stream - or
    its SSE slot and subscription - alive forever. ``None`` is fail-closed, not a
    pass: a tree whose liveness cannot be proven is a tree this stream cannot be
    trusted to end, so the caller ends the stream and lets the client reconnect.

    The pool is resolved per call, so a rotation that retired the pool the
    previous read used is followed here rather than surfacing as a closed-pool
    error. ``None`` from the resolver is the same outage as a failed read.
    """

    async def _read(pg_pool: BoundedPool) -> bool:
        return await _has_active_descendants(
            pg_pool,
            sql,
            # Why the cast: the route's path parameter is a plain UUID; the
            # read's parameter is the same value under the domain newtype.
            cast("JobId", root_job_id),
            timeout=_STREAM_PG_READ_TIMEOUT_SECS,
        )

    active = await _read_live_pg(
        resolve_pg_pool,
        _read,
        unavailable_event="sse-tree-liveness-unavailable",
        log_fields=log_fields,
    )
    if isinstance(active, _Unavailable):
        return None
    return not active


def _refuse_descendant_root(row: Mapping[str, Any], job_id: UUID) -> None:
    """Refuse a root-tree stream opened on a sub-job, before any frame is sent.

    A descendant publishes into its ROOT's tree channel, so a stream opened on a
    sub-job would carry that job's events only and end the moment it terminated -
    a subtree watch that quietly is not one. A stamped descendant names its
    root; a parent-linked legacy row without a canonical ``root_job_id`` marker
    is also refused because its root cannot be determined without guessing.
    """
    metadata = jsonb_to_dict(row["metadata"], column="metadata")
    declared_root = (
        None if metadata is None else canonical_job_id(metadata.get(ROOT_JOB_ID_METADATA_KEY))
    )
    if declared_root is not None:
        raise HTTPException(
            status_code=400,
            detail=(
                f"job {job_id} is a descendant of root {declared_root}, not a tree root: "
                "include_children=true follows the ROOT's tree channel, so open the stream "
                f"on {declared_root} (or omit include_children to follow this job alone)."
            ),
        )
    parent_id = row["parent_id"]
    if parent_id is not None:
        raise HTTPException(
            status_code=400,
            detail=(
                f"job {job_id} is a descendant (parent {parent_id}) with no canonical "
                "root_job_id marker, so its tree root cannot be determined: "
                "omit include_children to follow this job alone."
            ),
        )


@dataclass(frozen=True, slots=True)
class _TreeEnvelope:
    """One published envelope after the tree rules admitted it.

    Carries the validated routing fields the stream needs (so the caller never
    re-reads the raw dict) beside the tracker's verdict.
    """

    verdict: TreeEnvelopeVerdict
    job_id: str
    root_id: str | None
    status: str
    terminal: bool


def _admit_tree_envelope(tracker: RootTreeTracker, raw_str: str) -> _TreeEnvelope:
    """Validate one published envelope and record it in *tracker*.

    Raises ``ValueError`` for anything that is not a usable ``ProgressEvent``
    envelope and :class:`~taskq.exceptions.ProgressTreeTooLargeError` when the
    envelope introduces a job past the tracker's bound; the caller turns those
    into a drop (with its counter) and the fail-closed ``error`` frame
    respectively.
    """
    envelope = _validate_progress_envelope(raw_str)
    job_text = envelope["job_id"]
    if not isinstance(job_text, str):
        raise ValueError("job_id must be a UUID string")
    status = envelope["status"]
    if not isinstance(status, str):
        raise ValueError("status must be a string")
    raw_root = envelope.get("root_job_id")
    envelope_root = raw_root if isinstance(raw_root, str) else None
    verdict = tracker.admit(
        job_id=job_text,
        root_job_id=envelope_root,
        seq=cast(
            "int", envelope["seq"]
        ),  # Why the cast: validated as an int in _validate_progress_envelope; a dict value is statically ``object``.
        status=status,
    )
    return _TreeEnvelope(
        verdict=verdict,
        job_id=job_text,
        root_id=envelope_root,
        status=status,
        terminal=cast(
            "bool", envelope.get("terminal", False)
        ),  # Why the cast: validated as a bool in _validate_progress_envelope; a dict value is statically ``object``.
    )


@dataclass(frozen=True, slots=True)
class _TreeFrameAction:
    """Result of admitting one raw pub/sub message on a root-tree stream."""

    kind: Literal["deliver", "error"]
    frame: ServerSentEvent
    terminal: bool = False


async def _tree_event_generator(
    broker: StreamBroker,
    channels: tuple[str, str],
    root_job_id: UUID,
    root_status: str,
    progress_seq: int,
    progress_data: str,
    initial_drained: bool,
    heartbeat_secs: float,
    resolve_pg_pool: Callable[[], Awaitable[BoundedPool | None]],
    sql: SqlTemplates,
    sql_text: str,
    sse_slot_semaphore: asyncio.Semaphore | SlotLease | None = None,
    session_verifier: Callable[[], Awaitable[bool]] | None = None,
    pool_readiness: Callable[[], bool] | None = None,
    job_authorizer: Callable[[], Awaitable[bool]] | None = None,
    last_authorized_at: float | None = None,
    clock: Callable[[], float] | None = None,
) -> AsyncGenerator[ServerSentEvent, None]:
    """Yield SSE frames for a root job's whole fan-out tree.

    The opening frame is the root row the route already read (``progress_data``,
    ``root_status``, ``progress_seq``), admitted through the same tracker as the
    live tail so a queued message cannot re-deliver it. ``initial_drained`` is
    the route's answer to "root terminal and no live descendant" at connect: when
    true the snapshot is followed by ``event: done`` and the stream closes.

    Every frame omits ``id:`` (see :func:`_make_sse_event`), every envelope is
    admitted by the shared :class:`~taskq.progress._tree.RootTreeTracker`
    (cross-root drop, per-job ``(seq, status)`` dedup, the 4096-job fail-closed
    bound), and the raw published bytes are forwarded verbatim.

    Termination is authoritative and checked in three places: at connect, after a
    terminal event once the root is terminal, and on every keepalive tick - which
    re-reads the root row (catching a dropped root terminal message) and asks
    PostgreSQL whether any descendant is still live. A tick whose PostgreSQL read
    cannot complete ends the stream without ``event: done``: the client
    reconnects, and a tree this bridge cannot prove is at rest never keeps a slot
    and a subscription alive. Every read resolves its pool through
    ``resolve_pg_pool``, so a credential rotation that retired the previous pool
    (including one landing between the root read and the liveness read) is
    followed instead of surfacing as a closed pool.

    The gates are the single-job stream's own (session re-check, heartbeat-bounded
    per-job authorization, host pool readiness), failing closed on every frame.
    """
    clock_fn = _monotonic_clock if clock is None else clock
    log_fields: dict[str, object] = {
        "root_job_id": str(root_job_id),
        "channels": list(channels),
    }
    root_text = str(root_job_id)
    tracker = RootTreeTracker(root_job_id)
    _session_still_valid = session_gate(
        session_verifier,
        logger,
        revoked_warning="sse-session-revoked",
        timeout_warning="sse-session-recheck-timeout",
        log_fields=log_fields,
    )
    _job_still_authorized = _job_authorization_gate(
        job_authorizer,
        job_id=root_job_id,
        channel=channels[1],
        recheck_interval_secs=heartbeat_secs,
        last_authorized_at=last_authorized_at,
        clock=clock_fn,
    )
    _pool_still_ready = _pool_readiness_gate(pool_readiness, log_fields=log_fields)

    async def _admit_completion() -> bool:
        return await _admit_streaming_phase(
            session_valid=_session_still_valid,
            job_authorized=_job_still_authorized,
            pool_ready=_pool_still_ready,
        )

    async def _reconcile() -> _TreeTick:
        """The tick's safety net: re-read the root row, then prove the tree at rest.

        The row is the authority for both the root's own terminal write (whose
        pub/sub message may have been dropped) and its latest progress; routing
        it through the tracker keeps it from duplicating an event the channel
        already delivered. The descendant read runs only once the root is known
        to be terminal, so a busy tree does not turn every tick into a query.
        """
        nonlocal root_status

        async def _read(pg_pool: BoundedPool) -> Mapping[str, Any] | None:
            async with pg_pool.acquire() as conn:
                # Why the cast: asyncpg's Record is a mapping at runtime but its
                # stubs do not declare the Mapping protocol.
                return cast("Mapping[str, Any] | None", await conn.fetchrow(sql_text, root_job_id))

        row = await _read_live_pg(
            resolve_pg_pool,
            _read,
            unavailable_event="sse-tree-reconcile-unavailable",
            log_fields=log_fields,
        )
        if isinstance(row, _Unavailable):
            return _TreeTick(outcome="unavailable", frame=None)
        if row is None:
            # The stream cannot prove a tree it can no longer observe has come
            # to rest; say so instead of serving keepalives forever.
            logger.warning("sse-tree-root-missing", **log_fields)
            return _TreeTick(outcome="unavailable", frame=None)

        # Annotated rather than cast: asyncpg's Record indexes as ``Any``, and the
        # columns' types are the row contract the snapshot read above already
        # relies on.
        status_text: str = row["status"]
        row_seq: int = row["progress_seq"]
        frame: ServerSentEvent | None = None
        verdict = tracker.admit(
            job_id=root_job_id,
            root_job_id=None,
            seq=row_seq,
            status=status_text,
        )
        if verdict is TreeEnvelopeVerdict.DELIVER:
            root_status = status_text
            frame = _progress_frame(
                status=status_text,
                data=_serialize_progress_state(row["progress_state"]),
            )
        if root_status not in TERMINAL_STATUSES:
            return _TreeTick(outcome="live", frame=frame)
        drained = await _tree_drained(resolve_pg_pool, sql, root_job_id, log_fields=log_fields)
        if drained is None:
            return _TreeTick(outcome="unavailable", frame=frame)
        return _TreeTick(outcome="drained" if drained else "live", frame=frame)

    def _process_tree_message(raw_msg: Any) -> _TreeFrameAction | None:
        """Admit one pub/sub message through the shared tree rules.

        Shared by the live loop and the close-time drain so every frame passes
        the identical envelope validation, cross-root drop, dedup, and
        fail-closed tree-size check.
        """
        nonlocal root_status
        raw_data: Any = raw_msg.get("data")
        if raw_data is None:
            return None

        try:
            raw_str = _message_text(raw_data)
            admitted = _admit_tree_envelope(tracker, raw_str)
        except ProgressTreeTooLargeError as exc:
            # Fail closed, never evict: forgetting an earlier job id would
            # re-deliver that job's later events as new. No ``id:`` here
            # either - a tree stream has no resume cursor.
            logger.warning(
                "sse-tree-too-large",
                **log_fields,
                limit=exc.limit,
                tracked=exc.tracked,
            )
            return _TreeFrameAction(
                kind="error",
                frame=_make_sse_event(event="error", seq=None, data=_TREE_TOO_LARGE_DATA),
            )
        except Exception:  # Why: a malformed envelope on the shared tree channel must be dropped with its counter and never crash the stream; the channel is not exclusively owned by this library.
            _sse_malformed_counter.add(1)
            logger.debug("sse-redis-malformed-message", **log_fields)
            return None

        match admitted.verdict:
            case TreeEnvelopeVerdict.NOT_IN_TREE:
                # A forged or stale lineage marker names another tree: never
                # forwarded, never tracked, but never silent either - the
                # counter is what makes a mis-stamping publisher visible.
                _sse_malformed_counter.add(1)
                logger.debug(
                    "sse-tree-foreign-envelope",
                    **log_fields,
                    envelope_job_id=admitted.job_id,
                    envelope_root_id=admitted.root_id,
                )
                return None
            case TreeEnvelopeVerdict.DUPLICATE:
                return None
            case TreeEnvelopeVerdict.DELIVER:
                pass
            case _:
                assert_never(admitted.verdict)

        if admitted.job_id == root_text:
            root_status = admitted.status
        return _TreeFrameAction(
            kind="deliver",
            frame=_make_sse_event(
                event="terminal" if admitted.terminal else "progress",
                seq=None,
                data=raw_str,
            ),
            terminal=admitted.terminal,
        )

    try:
        if not await _session_still_valid():
            return
        if not await _job_still_authorized("initial"):
            return

        # As in single-job mode, the already-read opening snapshot is delivered
        # even when the first streaming readiness check fails.
        # The route's opening row is the first frame and the tracker's first
        # observation, so the live tail cannot re-deliver it.
        tracker.admit(
            job_id=root_job_id,
            root_job_id=None,
            seq=progress_seq,
            status=root_status,
        )
        yield _progress_frame(status=root_status, data=progress_data)

        tree_at_rest = initial_drained

        while not tree_at_rest:
            raw_msg = await broker.next_message(heartbeat_secs)
            if raw_msg is STREAM_CLOSED:
                return

            if not await _admit_streaming_phase(
                session_valid=_session_still_valid,
                job_authorized=_job_still_authorized,
                pool_ready=_pool_still_ready,
            ):
                return

            if raw_msg is None:
                tick = await _reconcile()
                # Reconciliation awaits PostgreSQL after the admission gates;
                # revocation or owner loss during that wait wins over its frame.
                if not await _admit_streaming_phase(
                    session_valid=_session_still_valid,
                    job_authorized=_job_still_authorized,
                    pool_ready=_pool_still_ready,
                ):
                    return
                if tick.frame is not None:
                    yield tick.frame
                if tick.outcome == "drained":
                    tree_at_rest = True
                    break
                if tick.outcome == "unavailable":
                    return
                if tick.frame is None:
                    yield _make_keepalive()
                continue

            action = _process_tree_message(raw_msg)
            if action is None:
                continue
            if action.kind == "error":
                yield action.frame
                return
            yield action.frame
            if action.terminal and root_status in TERMINAL_STATUSES:
                # A root or descendant terminal transition while the root is
                # terminal may be the last thing the tree does.
                drained = await _tree_drained(
                    resolve_pg_pool, sql, root_job_id, log_fields=log_fields
                )
                if drained is None:
                    return
                if drained:
                    tree_at_rest = True
                    break

        # Non-blocking bounded drain of already-queued frames before emitting
        # ``done`` (for example, a descendant terminal published before its
        # commit made ``has_active_descendants`` return False, or a frame queued
        # between subscribe and the opening snapshot). Reading with
        # ignore_subscribe_messages=False steps past subscribe acks sitting
        # ahead of queued publish frames without stopping early. The tree is at
        # rest here, so a rotation is not followed: the broker marks the retired
        # generation and answers ``None``, which closes on ``done`` without
        # opening a subscription nothing would read.
        for _ in range(MAX_DRAINED_TREE_FRAMES):
            raw_msg = await broker.drain_message()
            if raw_msg is STREAM_CLOSED:
                return
            # The non-blocking drain still awaits the broker. Re-admit after
            # every read, including an empty one, before any frame or ``done``.
            if not await _admit_streaming_phase(
                session_valid=_session_still_valid,
                job_authorized=_job_still_authorized,
                pool_ready=_pool_still_ready,
            ):
                return
            if raw_msg is None:
                break
            if not is_publish_message(raw_msg):
                continue
            action = _process_tree_message(raw_msg)
            if action is None:
                continue
            if action.kind == "error":
                yield action.frame
                return
            yield action.frame
        else:
            logger.warning(
                "sse-tree-close-drain-limit-reached",
                **log_fields,
                drain_limit=MAX_DRAINED_TREE_FRAMES,
            )

        # The drain's last frame was yielded one iteration ago; admission is
        # checked once more at the completion itself.
        async for frame in _completion(_admit_completion):
            yield frame
    finally:
        await _release_broker(broker, sse_slot_semaphore)


# ------------------------------------------------------------------
# Public factory
# ------------------------------------------------------------------


def create_router(
    pg_pool: asyncpg.Pool | None = None,
    redis_client: Any = None,  # redis.asyncio.Redis | None, typed Any at erasure boundary; redis is an optional dep
    *,
    schema: str | None = None,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
    client: "TaskQ | None" = None,
    auth_dependency: Callable[..., Any] | None = None,
    authorize_job: JobAuthorizer | None = None,
    sse_heartbeat_interval: timedelta = timedelta(seconds=15),
    max_sse_connections: int | None = None,
    resolve_pg_pool: Callable[..., asyncpg.Pool | Awaitable[asyncpg.Pool | None] | None]
    | None = None,
    pool_readiness: Callable[[Request], bool] | None = None,
    resolve_schema: Callable[[Request], str] | None = None,
    resolve_redis_client: Callable[..., Any] | None = None,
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
        request (the admin router always does) or when *client* supplies it;
        one of ``pg_pool``, *resolve_pg_pool*, or *client* is required.
    redis_client:
        ``redis.asyncio.Redis`` instance, or ``None`` when Redis is not
        configured.  If ``None``, the SSE endpoint returns HTTP 503.
    schema:
        PostgreSQL schema name. Defaults to *settings*' ``schema_name``
        (``"taskq"`` unless configured), or to *client*'s own schema when one
        is given, so an embedded host that supplies settings does not repeat
        the schema here. ``resolve_schema``, when given, remains the runtime
        authority per request.
    settings:
        Where the router's settings come from: a loaded
        :class:`~taskq.settings.TaskQSettings` (used as given, with no
        ``os.environ`` or dotfile reads), a mapping of settings field names
        to raw values (resolved through ``load_with_overrides``, so unknown
        field names raise ``ValueError``), or ``None`` (default) for the
        ``.env`` cascade and process environment. The schema default, the
        fail-closed auth gate, ``admin_acquire_timeout``, and
        ``progress_max_sse_connections`` all come from the resolved settings,
        so an injected instance - not a conflicting ambient
        ``TASKQ_ENVIRONMENT`` - decides what this router enforces.
    client:
        A :class:`taskq.client.TaskQ` the router should serve from, for an
        embedded host that already holds one. The client supplies the live
        PostgreSQL pool, the live Redis client, the per-keepalive readiness
        check, and the schema, so none of *pg_pool*, *redis_client*,
        *resolve_pg_pool*, *resolve_redis_client*, *pool_readiness*, or
        *resolve_schema* may be passed alongside it: two live sources for one
        resource leave no rule for which the routes read, so combining them
        raises ``ValueError`` naming every conflicting argument.
        *auth_dependency*, *authorize_job*, *session_verifier*,
        *sse_heartbeat_interval*, *max_sse_connections*, *include_in_schema*,
        and *route_class* compose freely with it.

        Construction reads only ``client.schema``, so the router may be built
        before ``await client.open()``: the pool and the Redis handle are read
        per request and, while a stream is open, before every broker read. That
        is what makes an active stream follow
        ``TaskQ.reload_credentials()``. An omitted *schema* inherits the
        client's; passing the same schema confirms it, and passing a different
        one raises ``ValueError``.

        The router never closes the client or anything the client owns. While
        the client is not open (never opened, or closed by its owner) both
        routes answer ``503`` ``{"detail": "postgres_unavailable"}`` with
        ``Retry-After: 2``, and an active stream ends without ``event: done``
        so its browser reconnects. An open client with no Redis configured
        still serves the poll-state endpoint and answers the stream with
        ``503`` ``{"error": "redis_not_configured"}``. Reopening a client
        that supports reopening restores both without re-wiring the router.
        A client that delegates credential-provider teardown serves one
        lifecycle instead and requires a new client and router after close.
    auth_dependency:
        Optional FastAPI dependency callable; if provided it is injected via
        ``Depends()`` on all routes (same pattern as
        ``taskq.web.admin.create_router``). Outside a dev environment (the
        resolved settings' environment is not ``dev``/``development``) the
        factory raises ``RuntimeError`` when it is omitted, unless the
        resolved ``progress_require_auth`` is false; serving without auth
        always logs a warning.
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
        Cadence for ``': keepalive'`` SSE comments (default 15 s). Must be
        a positive ``timedelta``; zero, negative, and non-``timedelta``
        values raise ``ValueError`` before the router is built.
    max_sse_connections:
        Maximum concurrent progress streams this router will serve; further
        connections get HTTP 429. Must be an integer at least 1; zero,
        negative, boolean, fractional, non-numeric, and non-finite values
        raise ``ValueError`` before the router is built. Defaults to the
        resolved settings' ``progress_max_sse_connections``
        (``TASKQ_PROGRESS_MAX_SSE_CONNECTIONS``, itself defaulting to 50).
        The cap belongs to the mount: each router
        enforces its own budget, so two routers in one process cannot consume
        each other's permits, and the value each enforces is the one its own
        resolved settings name. Each stream holds a Redis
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
        FastAPI dependency: it may declare ``request: Request`` or nested
        ``Depends``. The pool resolver's request-time graph is bounded by the
        stream read deadline. A pool resolver that reports no pool (``None``, or
        the admin state's :class:`~taskq.web.progress.AdminPoolUnavailableError`
        for a closed client) or exceeds that deadline answers the same
        ``503 postgres_unavailable`` the database outage does.

        An **already-open** stream follows the resolver too, so a credential
        rotation no longer strands it on a retired handle. Their own shape
        decides whether that is safe and is checked per stream: zero
        parameters, or exactly one ``request: Request`` parameter with no
        default, no ``Annotated`` metadata and no generator body (either may be
        sync or ``async``). A resolver of any other shape - a nested
        ``Depends``, a yield dependency, an injected header, extra parameters -
        is never re-invoked mid-stream: the stream keeps the handle its request
        resolved and logs ``progress-stream-resolver-not-reinvocable`` once per
        router per resource kind, so a rotation ends that stream at its next
        broker or database error and the browser reconnects onto the live
        resource. A re-invocable resolver has its live client re-read before
        every Redis read (the retired subscription is closed without an
        ``UNSUBSCRIBE`` and the replacement is subscribed, preserving the
        stream's dedup cursor, authorization, and SSE slot), and its live pool
        re-read before every reconciliation and liveness read (a single-job
        keepalive tick, and in tree mode every root and descendant read). A
        FastAPI ``app.dependency_overrides`` entry for the resolver is honoured
        the same way: the override itself participates in the shape check.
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
        A verifier that raises is fail-closed too, and is reported once as
        ``sse-session-verifier-error`` with the exception's type and scrubbed
        traceback, never as a revoked session, so a broken session store is
        not misread as an operator logging out.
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
    sse_heartbeat_interval = require_positive_timedelta(
        sse_heartbeat_interval,
        field="progress create_router 'sse_heartbeat_interval'",
    )
    if max_sse_connections is not None:
        max_sse_connections = require_positive_int(
            max_sse_connections,
            field="progress create_router 'max_sse_connections'",
        )

    settings_to_resolve = settings
    if isinstance(settings, Mapping) and (
        schema is not None or max_sse_connections is not None or client is not None
    ):
        # Explicit factory arguments win before the mapping's raw values are
        # validated. None removes the superseded value from both the mapping
        # and its ambient cascade; the explicit argument is then applied below
        # with its own established validation semantics.
        mapping_settings = dict(settings)
        if schema is not None or client is not None:
            mapping_settings["schema_name"] = None
        if max_sse_connections is not None:
            mapping_settings["progress_max_sse_connections"] = None
        settings_to_resolve = mapping_settings
    resolved_settings = resolve_router_settings(settings_to_resolve)

    if authorize_job is not None and not is_async_callable(authorize_job):
        raise TypeError(
            "authorize_job must be an async def callable (coroutine function, "
            "bound async method, functools.partial wrapping one, or callable "
            f"object with async def __call__), got {type(authorize_job).__name__}"
        )

    _enforce_progress_auth_gate(resolved_settings, auth_dependency)

    # Resource wiring is validated after the auth gate, because an app served
    # to anonymous callers is the more serious mistake and gets reported first.
    # A ``TaskQ`` client owns its pool, Redis handle, and schema, so it cannot
    # be combined with a second source for the same
    # resource; ``client`` mode then binds the client's own live accessors in
    # place of those parameters, which is the single seam every consumer below
    # already reads (request dependencies, mid-stream rotation, readiness).
    reject_client_resource_conflicts(
        client=client,
        pg_pool=pg_pool,
        redis_client=redis_client,
        resolve_pg_pool=resolve_pg_pool,
        resolve_redis_client=resolve_redis_client,
        pool_readiness=pool_readiness,
        resolve_schema=resolve_schema,
    )
    effective_schema = resolve_client_schema(schema, client, resolved_settings.schema_name)
    if client is not None:
        resolve_pg_pool = client_pool_resolver(client)
        resolve_redis_client = client_redis_resolver(client)
        pool_readiness = client_pool_readiness(client)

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

    # Session re-check derivation : prefer the explicit parameter, fall
    # back to the attribute the taskq auth dependencies attach to the callable
    # they return. An auth dependency without a re-check cannot be safely
    # re-invoked by us (it may need FastAPI dependency injection), so the
    # honest fallback is a loud warning, not a silent best-effort call.
    if session_verifier is None and auth_dependency is not None:
        derived: Any = getattr(auth_dependency, "session_verifier", None)
        session_verifier = cast("Callable[[Request], Awaitable[bool]] | None", derived)
    if auth_dependency is not None and session_verifier is None:
        _warn_progress_no_session_verifier()

    if max_sse_connections is None:
        max_sse_connections = resolved_settings.progress_max_sse_connections
    max_sse_connections = require_positive_int(
        max_sse_connections,
        field="progress create_router 'max_sse_connections'",
    )
    # One budget per router, not one per process: the cap comes from this
    # mount's resolved settings, so two mounts are two configurations and a
    # saturated one-permit mount must not refuse another mount's first
    # stream. A process-wide registry keyed by (family, limit) could not
    # tell those mounts apart without leaking an entry per router, and the
    # admin SSE routes keep their own deliberate process-wide budget.
    _sse_budget = asyncio.Semaphore(max_sse_connections)
    _acquire_timeout = resolved_settings.admin_acquire_timeout
    # The degraded-mode log fires once per router, not per request: the
    # first stream a misconfigured portal refuses names the condition,
    # every later 503 is the same fact (a per-request warning is a log
    # flood that gets filtered out, which is the same as being silent).
    _degraded_mode_logged = False
    # Same once-per-router discipline for wiring that cannot follow a live
    # rotation: one line per resource kind, on the first stream that would
    # have needed it, rather than one per SSE connection.
    _not_reinvocable_logged: set[ResolverKind] = set()

    def _resolve_acquire_timeout(_request: Request) -> float:
        return _acquire_timeout

    def _resolve_session_verifier(
        _request: Request,
    ) -> Callable[[Request], Awaitable[bool]] | None:
        return session_verifier

    def _resolve_sse_budget(_request: Request) -> asyncio.Semaphore:
        return _sse_budget

    def _mark_degraded_mode_logged(_request: Request) -> bool:
        nonlocal _degraded_mode_logged
        if _degraded_mode_logged:
            return False
        _degraded_mode_logged = True
        return True

    def _mark_not_reinvocable_logged(_request: Request, kind: ResolverKind) -> bool:
        if kind in _not_reinvocable_logged:
            return False
        _not_reinvocable_logged.add(kind)
        return True

    return _build_progress_router(
        pg_pool=pg_pool,
        redis_client=redis_client,
        effective_schema=effective_schema,
        auth_dependency=auth_dependency,
        authorize_job=authorize_job,
        sse_heartbeat_interval=sse_heartbeat_interval,
        resolve_pg_pool=resolve_pg_pool,
        pool_readiness=pool_readiness,
        resolve_schema=resolve_schema,
        resolve_redis_client=resolve_redis_client,
        include_in_schema=include_in_schema,
        route_class=route_class,
        resolve_acquire_timeout=_resolve_acquire_timeout,
        resolve_session_verifier=_resolve_session_verifier,
        resolve_sse_budget=_resolve_sse_budget,
        mark_degraded_mode_logged=_mark_degraded_mode_logged,
        mark_not_reinvocable_logged=_mark_not_reinvocable_logged,
        frame_http_exception=None,
    )


def _enforce_progress_auth_gate(
    resolved_settings: TaskQSettings,
    auth_dependency: Callable[..., Any] | None,
) -> None:
    """Refuse an unauthenticated progress router outside the dev carve-out."""
    if auth_dependency is not None:
        return
    if not resolved_settings.is_dev_environment and resolved_settings.progress_require_auth:
        raise RuntimeError(
            "progress router requires auth_dependency in non-dev environments "
            "(set TASKQ_PROGRESS_REQUIRE_AUTH=false when loading the router settings "
            "to disable)"
        )
    # Why this warning sits outside the environment test that governs the
    # RuntimeError above: a dev-labeled process is the only configuration
    # that actually serves an unauthenticated progress router, so it is
    # the one that most needs a log line. Keeping the warning inside the
    # non-dev branch meant the silent case was the dangerous one.
    suppressed_by = (
        "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
        if resolved_settings.is_dev_environment
        else "TASKQ_PROGRESS_REQUIRE_AUTH is false, so the fail-closed startup check was suppressed"
    )
    logger.warning(
        "progress-router-no-auth",
        environment=resolved_settings.environment,
        detail=(
            "the progress router is being served with no authentication: "
            f"{suppressed_by}. The SSE stream and per-job state endpoints "
            "are reachable by anyone who can reach this port, and each "
            "stream holds a Redis pubsub subscription and an asyncio task "
            "for as long as the client stays connected. Pass "
            "auth_dependency to create_router, or to compile_admin_router "
            "when this stream comes from the admin UI's embedded progress "
            "routes, or set TASKQ_ENVIRONMENT to the real environment "
            "when loading the router settings so startup fails closed."
        ),
    )


def _warn_progress_no_session_verifier() -> None:
    """Warn that a third-party auth dependency carries no SSE re-check."""
    logger.warning(
        "progress-stream-no-session-verifier",
        detail=(
            "auth_dependency exposes no session_verifier re-check, so SSE "
            "streams authenticate once at subscribe and will keep "
            "delivering frames after a session is revoked. Pass a "
            "session_verifier to create_router, or to "
            "AdminBlueprint.bind(...) when these routes are the admin "
            "UI's embedded progress routes, or build the dependency "
            "with taskq's create_auth_dependency/token_auth, which "
            "attach one."
        ),
    )


def _build_progress_router(
    *,
    pg_pool: asyncpg.Pool | None,
    redis_client: Any,
    effective_schema: str | None,
    auth_dependency: Callable[..., Any] | None,
    authorize_job: JobAuthorizer | None,
    sse_heartbeat_interval: timedelta,
    resolve_pg_pool: Callable[..., Any] | None,
    pool_readiness: Callable[[Request], bool] | None,
    resolve_schema: Callable[[Request], str] | None,
    resolve_redis_client: Callable[..., Any] | None,
    include_in_schema: bool,
    route_class: type[HeadForGetRoute],
    resolve_acquire_timeout: Callable[[Request], float],
    resolve_session_verifier: Callable[[Request], Callable[[Request], Awaitable[bool]] | None],
    resolve_sse_budget: Callable[[Request], asyncio.Semaphore],
    mark_degraded_mode_logged: Callable[[Request], bool],
    mark_not_reinvocable_logged: Callable[[Request, ResolverKind], bool],
    frame_http_exception: Callable[[Request, HTTPException], None] | None,
) -> APIRouter:
    """Build the progress router from resolved inputs and per-request runtime hooks.

    The public ``create_router`` passes closure-backed hooks reproducing its
    per-router runtime. The admin mount passes hooks that resolve each app's
    mutable runtime from ``request.app.state``, so one router serves isolated
    apps without capturing per-app settings, latches, or semaphores. The admin
    also supplies ``frame_http_exception`` for pool-readiness errors translated
    after its route wrapper has unwound; standalone routes need no such hook.
    """
    sse_heartbeat_interval = require_positive_timedelta(
        sse_heartbeat_interval,
        field="progress router 'sse_heartbeat_interval'",
    )
    router_kwargs: dict[str, Any] = {
        "tags": ["progress"],
        "route_class": route_class,
        "include_in_schema": include_in_schema,
    }
    if auth_dependency is not None:
        router_kwargs["dependencies"] = [Depends(auth_dependency)]

    class _PoolReadinessRoute(route_class):
        """Translate pool readiness failures without wrapping FastAPI dependencies."""

        def get_route_handler(self) -> Callable[..., Any]:
            route: Any = self
            # FastAPI builds included routes from an effective route context and
            # captures that context's dependency-overrides provider in the handler.
            # Wrap that provider so override lookup still uses the host's resolver key.
            context_var = getattr(_fastapi_routing, "_effective_route_context_var", None)
            if context_var is not None:
                effective = context_var.get()
                if effective is not None and getattr(effective, "original_route", None) is self:
                    route = effective
            dependant = getattr(route, "dependant", None)
            has_sync_generator = dependant is not None and _dependant_has_sync_generator(dependant)
            original_provider = getattr(route, "dependency_overrides_provider", None)
            if has_sync_generator or original_provider is not None:
                route.dependency_overrides_provider = _SyncYieldOverrideProvider(
                    original_provider,
                    has_sync_generator=has_sync_generator,
                )
            try:
                original_handler = super().get_route_handler()
            finally:
                route.dependency_overrides_provider = original_provider

            async def translate_pool_readiness(request: Request) -> Response:
                try:
                    try:
                        return await original_handler(request)
                    except BaseException as exc:
                        await _close_pool_deadline(request, exc)
                        raise
                except AdminPoolUnavailableError as exc:
                    translated = _postgres_unavailable()
                    if frame_http_exception is not None:
                        frame_http_exception(request, translated)
                    raise translated from exc

            return translate_pool_readiness

    router_kwargs["route_class"] = _PoolReadinessRoute
    router = APIRouter(**router_kwargs)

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

    def _constructed_redis() -> Any:
        return redis_client

    def _constructed_pool() -> asyncpg.Pool | None:
        return pg_pool

    def _constructed_schema() -> str:
        if effective_schema is None:
            raise RuntimeError(
                "progress router was built without resolve_schema or effective_schema"
            )
        return effective_schema

    _resolve_pool: Callable[..., Any] = (
        resolve_pg_pool if resolve_pg_pool is not None else _constructed_pool
    )
    _resolve_schema: Callable[..., Any] = (
        resolve_schema if resolve_schema is not None else _constructed_schema
    )
    _resolver_name = getattr(_resolve_pool, "__name__", type(_resolve_pool).__name__)

    async def _begin_pool_deadline(request: Request) -> None:
        # Bracket the resolver graph as sibling dependencies of the outer
        # route solve, so the deadline covers exactly that graph while the
        # resolver keeps the request's FastAPI dependency cache, path-parameter
        # injection, overrides, and generator cleanup semantics.
        deadline_secs = _stream_pg_read_deadline_secs()
        timeout_cm = asyncio.timeout(deadline_secs)
        await timeout_cm.__aenter__()
        request.scope[_POOL_DEADLINE_SCOPE_KEY] = _PoolDeadlineState(
            timeout=timeout_cm,
            resolver=_resolver_name,
            deadline_secs=deadline_secs,
        )

    async def _end_pool_deadline(request: Request) -> None:
        state = _pop_pool_deadline(request)
        if state is None:
            return
        await state.timeout.__aexit__(None, None, None)
        if state.timeout.expired():
            _raise_pool_resolver_timeout(state)

    def _get_schema(resolved: str = Depends(_resolve_schema)) -> str:
        return require_schema(resolved)

    def _get_pool(
        request: Request,
        _pool_deadline_begin: None = Depends(_begin_pool_deadline),
        pool: asyncpg.Pool | None = Depends(_resolve_pool),
        _pool_deadline_end: None = Depends(_end_pool_deadline),
    ) -> BoundedPool:
        # Every checkout below is bounded (TASKQ_ADMIN_ACQUIRE_TIMEOUT): a
        # pool with nothing to give answers 503 instead of hanging the
        # request and every request behind it. A resolver that reports no
        # pool is the same outage to the caller, so it answers the same 503.
        if pool is None:
            raise _postgres_unavailable()
        return BoundedPool(pool, acquire_timeout=resolve_acquire_timeout(request), role="progress")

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

    def _warn_resolver_not_reinvocable(request: Request, kind: ResolverKind) -> None:
        """Report wiring that cannot rotate mid-stream through the configured latch."""
        if not mark_not_reinvocable_logged(request, kind):
            return
        logger.warning(
            "progress-stream-resolver-not-reinvocable",
            resolver_kind=kind,
            detail=(
                "the host resolver for this resource cannot be re-invoked while a "
                "progress stream is open, so an active stream keeps the handle its "
                "request resolved: a credential rotation that lands mid-stream ends "
                "that stream at its next read error and the browser reconnects onto "
                "the live resource. Declare the resolver with no parameters, or with "
                "only ``request: Request``, to follow rotations mid-stream."
            ),
        )

    def _stream_redis_resolver(request: Request) -> LiveResolver | None:
        """Re-invocable live Redis client resolver for this stream, when the host's shape allows it."""
        if resolve_redis_client is None:
            return None
        bound = bind_stream_resolver(request, resolve_redis_client)
        if bound is None:
            _warn_resolver_not_reinvocable(request, "redis_client")
        return bound

    def _stream_pool_resolver(
        request: Request, fallback: BoundedPool
    ) -> Callable[[], Awaitable[BoundedPool | None]]:
        """The stream's PostgreSQL resolver: a fresh bounded pool per read, or ``None`` when none is live.

        A static ``pg_pool`` (no resolver) always answers that same pool: there
        is nothing live to follow. A re-invocable host resolver is re-read on
        every call and its raw pool wrapped in a fresh ``BoundedPool``, so no
        read runs through a pool the owner has since closed - which is exactly
        what a credential rotation does to the one a stream opened with.
        """
        bound = bind_stream_resolver(request, resolve_pg_pool)
        if bound is None:
            if resolve_pg_pool is not None:
                _warn_resolver_not_reinvocable(request, "pg_pool")

            async def _static() -> BoundedPool | None:
                return fallback

            return _static

        async def _live() -> BoundedPool | None:
            try:
                pool = await bound()
            except AdminPoolUnavailableError:
                return None
            if pool is None:
                return None
            return BoundedPool(
                pool, acquire_timeout=resolve_acquire_timeout(request), role="progress"
            )

        return _live

    _get_redis: Callable[..., Any] = (
        resolve_redis_client if resolve_redis_client is not None else _constructed_redis
    )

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
        last_event_id: int | str | None = None,
        include_children: bool = False,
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

        With ``include_children=true`` the stream follows the whole fan-out tree
        rooted at ``job_id`` over the root's per-job channel plus the tree
        channel every descendant publishes to (one pubsub connection, one SSE
        slot), and closes only when the root is terminal and PostgreSQL reports
        no live descendant. Tree frames carry no ``id:``, so a resume cursor is
        refused: a ``Last-Event-ID`` header or ``last_event_id`` query parameter
        is HTTP 400 before any slot or subscription is taken.

        HTTP 400, invalid ``Last-Event-ID`` header or ``last_event_id`` query
        parameter; with ``include_children=true``, any resume cursor at all, or
        a ``job_id`` that is itself a descendant rather than a tree root.
        HTTP 403, job not authorized.
        HTTP 404, job not found (or host authorizer chose 404).
        HTTP 429, concurrent SSE connection limit reached.
        HTTP 500, job authorization failed unexpectedly.
        HTTP 503, PostgreSQL pool unavailable (for example, ``resolve_pg_pool``
        returned ``None`` before handler entry or pool acquisition timed out),
        job authorization timed out, or Redis not configured/unavailable.
        """
        session_verifier = resolve_session_verifier(request)
        last_authorized_at: float | None = None
        if authorize_job is not None:
            await _authorize_job_request(
                authorize_job,
                request,
                job_id,
                endpoint="progress_stream",
            )
            last_authorized_at = _monotonic_clock()

        if include_children:
            # Before the Redis guard, the SSE slot, and any subscription: a
            # resume cursor is the request's own contract error.
            _reject_tree_cursor(request, last_event_id)

        # Follow the live Redis client before anything is allocated: a rotation
        # that landed since this request's dependencies were resolved must not
        # be served by (or subscribed on) the retired generation, and a client
        # that went away answers the 503 contracts below instead of opening a
        # subscription its owner is tearing down. The resolver is re-invocable
        # only when its own shape allows it; otherwise the request's handle
        # stands, exactly as before.
        live_redis_resolver = _stream_redis_resolver(request)
        if live_redis_resolver is not None:
            try:
                async with asyncio.timeout(_stream_broker.CLOSE_TIMEOUT_SECS):
                    redis_client = await live_redis_resolver()
            except AdminPoolUnavailableError as exc:
                raise _postgres_unavailable() from exc
            except TimeoutError:
                logger.warning(
                    "sse-redis-unavailable",
                    job_id=str(job_id),
                    error_type="TimeoutError",
                )
                return _OrjsonJSONResponse(  # pyright: ignore[reportReturnType]  # Why: FastAPI accepts any Response subclass here; the JSON response is returned for the 503 before SSE upgrade.
                    status_code=503,
                    content=_REDIS_503_BODY,
                    headers={"Retry-After": "2"},
                )

        if redis_client is None:
            # One-time degraded-mode log (the operator-side companion of
            # the factory's ``admin-ui-no-redis-client`` startup warning):
            # this 503 is what puts the browser into polling mode, so the
            # log names it. The configured latch prevents a per-request flood.
            if mark_degraded_mode_logged(request):
                logger.warning(
                    "progress-stream-polling-degraded",
                    detail=(
                        "the admin portal answered a progress stream with "
                        "no Redis client (503 redis_not_configured): the "
                        "dashboard falls back to polling the per-job state "
                        "endpoint. Configure Redis on the wired TaskQ client "
                        "(without enable_redis=False) or pass a Redis client "
                        "to create_router, AdminBlueprint.bind(...), or "
                        "setup_admin_state(...) to enable live SSE progress; "
                        "no action is needed if Postgres-only polling is "
                        "intended"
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
        sse_slot_semaphore = await acquire_sse_permit(
            resolve_sse_budget(request), topic="progress-stream"
        )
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
                include_children=include_children,
                slot_lease=slot_lease,
                pg_pool=pg_pool,
                redis_client=redis_client,
                live_redis_resolver=live_redis_resolver,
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
        last_event_id: int | str | None,
        include_children: bool,
        slot_lease: SlotLease,
        pg_pool: BoundedPool,
        redis_client: Any,
        live_redis_resolver: LiveResolver | None,
        schema: str,
        session_verifier: Callable[[Request], Awaitable[bool]] | None,
        authorize_job: JobAuthorizer | None,
        last_authorized_at: float | None,
    ) -> Response:
        resolved_last_event_id = (
            None if include_children else _resolve_last_event_id(request, last_event_id)
        )
        # One connection carries both tree channels (the root's per-job channel
        # and the tree channel every descendant publishes to), so the second
        # subscription cannot open a window between the two in which a
        # published event is lost.
        progress_topic = progress_channel(schema, job_id)
        tree_channels = (progress_topic, progress_root_channel(schema, job_id))
        channels: tuple[str, ...] = tree_channels if include_children else (progress_topic,)
        reconcile_sql = _PROGRESS_SQL.format(schema=schema)
        open_sql = _TREE_ROOT_OPEN_SQL.format(schema=schema) if include_children else reconcile_sql
        log_fields: dict[str, object] = (
            {"root_job_id": str(job_id), "channels": list(tree_channels)}
            if include_children
            else {"job_id": str(job_id), "channel": progress_topic}
        )

        # ------------------------------------------------------------------
        # Phase 1: subscribe-before-query over live resources.
        #
        # Both the Redis subscribe and the PG query run in the handler body
        # (before the response is constructed) so that 404/503 errors are
        # returned as proper HTTP status codes rather than appearing mid-
        # stream after a 200 has already been sent.
        # ------------------------------------------------------------------

        _pool_readiness = _stream_pool_readiness(request)
        resolve_stream_pool = _stream_pool_resolver(request, pg_pool)
        broker = StreamBroker(
            pubsub=None,
            generation=redis_client,
            channels=channels,
            resolve_client=live_redis_resolver,
            pool_ready=_pool_readiness_gate(_pool_readiness, log_fields=log_fields),
            log_fields=log_fields,
            teardown_pool_ready=_probe_pool_readiness(_pool_readiness),
        )

        try:
            subscription = await broker.subscribe(redis_client)
        except Exception as exc:
            logger.warning(
                "sse-redis-subscribe-failed",
                **log_fields,
                error=str(exc),
                error_type=type(exc).__name__,
            )
            await broker.close()
            slot_lease.release()
            return _OrjsonJSONResponse(
                status_code=503,
                content=_REDIS_503_BODY,
                headers={"Retry-After": "2"},
            )
        except BaseException:
            # Cancellation (or any BaseException) between subscribe and the
            # response: the subscription is given back before it propagates.
            await broker.close()
            raise

        if subscription != "subscribed":
            await broker.close()
            slot_lease.release()
            return _OrjsonJSONResponse(
                status_code=503,
                content=(
                    _REDIS_503_BODY
                    if subscription == "redis_unavailable"
                    else {"detail": _PG_UNAVAILABLE_DETAIL}
                ),
                headers={"Retry-After": _PG_UNAVAILABLE_RETRY_AFTER_SECS},
            )

        # The broker is the single owner of the subscription from here: every
        # exit before the response exists gives it back, and after that the
        # generator's finally and the response's on_close name the same owner.
        try:
            # Short-lived PG connection, released before any SSE byte is
            # written. The app deadline covers live pool resolution, pool
            # checkout, and a wedged socket; without it a dead primary or a
            # wedged async resolver strands the subscription and the slot
            # before any generator's cleanup owner exists.
            try:
                async with asyncio.timeout(_stream_pg_read_deadline_secs()):
                    opening_pool = await resolve_stream_pool()
                    if opening_pool is None:
                        raise _postgres_unavailable()
                    async with opening_pool.acquire() as conn:
                        row = await conn.fetchrow(open_sql, job_id)
            except TimeoutError as exc:
                raise _postgres_unavailable() from exc

            if row is None:
                raise HTTPException(status_code=404, detail="job not found")

            # Extract snapshot data from PG row.
            raw_progress_state: Any = row["progress_state"]
            progress_seq: int = row["progress_seq"]
            status: str = row["status"]
            progress_data = _serialize_progress_state(raw_progress_state)

            # ------------------------------------------------------------------
            # Phase 2: build and return the managed response.
            #
            # The generator owns the broker from here; its finally ensures
            # cleanup even on client disconnect (CancelledError), and the
            # response's on_close covers the exits that never start it.
            # ------------------------------------------------------------------

            # Bind the request into the re-check once: the verifier reads the
            # same cookie (or bearer token) the request arrived with, and a
            # session revoked mid-stream (secret rotation, expiry, an
            # allowlist change) fails the re-check even though those bytes are
            # unchanged.
            _session_verifier: Callable[[], Awaitable[bool]] | None = (
                (lambda: session_verifier(request)) if session_verifier is not None else None
            )
            _job_authorizer: Callable[[], Awaitable[bool]] | None = (
                (lambda: authorize_job(request, job_id)) if authorize_job is not None else None
            )

            if include_children:
                _refuse_descendant_root(
                    # Why the cast: asyncpg's Record is a mapping at runtime but its
                    # stubs do not declare the Mapping protocol.
                    cast("Mapping[str, Any]", row),
                    job_id,
                )
                sql = _sql_templates(schema)
                initial_drained = False
                if status in TERMINAL_STATUSES:
                    # The root can already be at rest when the stream opens; the
                    # answer decides whether the opening snapshot is followed by
                    # ``done`` or by the live tail. An unanswerable PostgreSQL
                    # read is the same outage the request entry answers 503 for.
                    drained = await _tree_drained(
                        resolve_stream_pool, sql, job_id, log_fields=log_fields
                    )
                    if drained is None:
                        raise _postgres_unavailable()
                    initial_drained = drained
                body = _tree_event_generator(
                    broker=broker,
                    channels=tree_channels,
                    root_job_id=job_id,
                    root_status=status,
                    progress_seq=progress_seq,
                    progress_data=progress_data,
                    initial_drained=initial_drained,
                    sse_slot_semaphore=slot_lease,
                    heartbeat_secs=_effective_heartbeat_secs,
                    resolve_pg_pool=resolve_stream_pool,
                    sql=sql,
                    sql_text=reconcile_sql,
                    session_verifier=_session_verifier,
                    pool_readiness=_pool_readiness,
                    job_authorizer=_job_authorizer,
                    last_authorized_at=last_authorized_at,
                    clock=_monotonic_clock,
                )
            else:
                # The keepalive reconciliation reads the same projection from
                # the live table, then from the archive a pruned job moved to.
                durable_progress_sql = _DurableProgressSql(
                    live=reconcile_sql,
                    archived=_ARCHIVED_PROGRESS_SQL.format(schema=schema),
                )
                body = _event_generator(
                    pubsub=broker,
                    channel=progress_topic,
                    job_id=job_id,
                    is_terminal=status in TERMINAL_STATUSES,
                    progress_seq=progress_seq,
                    progress_data=progress_data,
                    resolved_last_event_id=resolved_last_event_id,
                    sse_slot_semaphore=slot_lease,
                    heartbeat_secs=_effective_heartbeat_secs,
                    session_verifier=_session_verifier,
                    pool_readiness=_pool_readiness,
                    job_authorizer=_job_authorizer,
                    last_authorized_at=last_authorized_at,
                    clock=_monotonic_clock,
                    resolve_pg_pool=resolve_stream_pool,
                    durable_progress_sql=durable_progress_sql,
                )

            return ManagedEventSourceResponse(
                body,
                leases=(slot_lease,),
                on_close=broker.close,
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
            # Cleanup must not mask the original exception from the snapshot or
            # response-building region.
            await broker.close()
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
        conditional: the response carries an ``ETag`` naming both the job's
        status and its progress sequence (``"<status>:<progress_seq>"``), and
        a client that already rendered that state sends it back in
        ``If-None-Match``. An unchanged non-terminal tick is answered ``304``
        with no body at all, while a status transition that leaves
        ``progress_seq`` standing still still answers ``200`` because the
        status is part of the validator. Terminal rows (live or archived)
        always answer ``200`` so the terminal body is the one download that
        ends a polling client's loop.

        The lookup reads ``jobs`` first and ``jobs_archive`` on a miss under
        the stream read deadline, inside a ``READ ONLY`` transaction with a
        transaction-local ``statement_timeout``.

        Response body::

            {"status": <str>, "progress_state": <dict | null>, "progress_seq": <int>}

        HTTP 304, ``If-None-Match`` matches the current non-terminal ETag: the
        client's rendered state is current, nothing to download.
        HTTP 403, job not authorized.
        HTTP 404, job not found in ``jobs`` or ``jobs_archive`` (or host
        authorizer chose 404).
        HTTP 500, job authorization failed unexpectedly.
        HTTP 503, PostgreSQL pool unavailable, the read timed out, or job
        authorization timed out.
        """
        if authorize_job is not None:
            await _authorize_job_request(
                authorize_job,
                request,
                job_id,
                endpoint="job_state",
            )

        sql = _DurableProgressSql(
            live=_PROGRESS_SQL.format(schema=schema),
            archived=_ARCHIVED_PROGRESS_SQL.format(schema=schema),
        )

        async def _resolve_pool() -> BoundedPool | None:
            return pg_pool

        row = await _read_live_pg(
            _resolve_pool,
            lambda pool: _load_progress_row(pool, sql, job_id),
            unavailable_event="progress-state-postgres-unavailable",
            log_fields={"job_id": str(job_id)},
        )
        if isinstance(row, _Unavailable):
            raise _postgres_unavailable()
        if row is None:
            raise HTTPException(status_code=404, detail="job not found")

        # The validator covers both fields of the progress body: the progress
        # sequence is a monotonically increasing write cursor and the status
        # can transition (scheduled -> pending -> running -> terminal) while
        # the cursor stands still, so a sequence-only validator would answer
        # 304 across a status change and leave a polling client rendering the
        # old status forever. The terminal rows remain the exception to the
        # 304 path: a terminal body is the last body a poll client needs, the
        # one download that ends the poll loop, so a terminal row always
        # answers 200.
        etag = f'"{row["status"]}:{row["progress_seq"]}"'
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

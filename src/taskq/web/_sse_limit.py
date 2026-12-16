"""Shared connection cap for Server-Sent Events endpoints.

Every SSE connection pins server resources for as long as the client keeps it
open: an asyncio task, a Postgres LISTEN connection or a Redis pubsub
subscription, and a socket/file descriptor. Without a cap, any principal who
can reach the route can open them until the process runs out -- on the app
hosting the ingestion pipeline, not on some isolated dashboard tier.

All four SSE endpoint families (the admin state feed ``/sse/{topic}``, the
flow progress stream, the workflow run stream, and the per-job progress
stream) share the permit mechanism from here rather than duplicating it:
:class:`SlotLease` owns one acquired permit plus its release side effects
(the gauge decrement, the LISTEN occupancy step) with exactly-once
semantics, and the two managed responses (:class:`ManagedStreamingResponse`,
:class:`ManagedEventSourceResponse`) own the lease for the ASGI response
lifetime -- every exit path (normal completion, mid-stream disconnect, a
send failure before the first chunk, and the HEAD short-circuit) runs the
same finalizer: close the body generator deterministically, clean up
resources acquired before the response existed, then release the leases
synchronously.

The admin endpoint families share one process-local budget keyed by family
and limit; multiple worker processes each get their own. The per-job
progress router owns a budget per mounted router instead
(:func:`acquire_sse_permit` over the semaphore its factory captured), because
its cap comes from that mount's resolved settings and two mounts must not
consume each other's permits.

The module also owns the SSE session re-check (``session_gate``): the
mid-stream verifier bound every streaming generator shares, beside the
``SESSION_RECHECK_TIMEOUT_SECS`` constant that bounds it. The gate is the
single owner of how a denied check is reported too: an ordinary revocation and
TaskQ's own timeout expiry each emit one surface-specific ``WARNING``, while an
unexpected verifier exception logs ``sse-session-verifier-error`` at ``ERROR``,
so one incident never produces two contradictory events and a verifier crash is
never misreported as a logout.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping
from typing import Any, Final

import structlog
from fastapi import HTTPException
from fastapi.responses import StreamingResponse
from sse_starlette.event import ServerSentEvent
from sse_starlette.sse import EventSourceResponse
from starlette.types import Receive, Scope, Send

from taskq._close import CLOSE_TIMEOUT_SECS
from taskq._shield import shield_with_retrieval
from taskq.obs import (
    SseListenDegradationReason,
    SseSurface,
    record_sse_connection_closed,
    record_sse_connection_opened,
    record_sse_listen_closed,
    record_sse_listen_degraded,
    record_sse_listen_opened,
    record_sse_rejection,
)

logger = structlog.get_logger("taskq.web._sse_limit")

__all__ = [
    "ADMIN_SSE_BUDGET_KEY",
    "ADMIN_SSE_RETRY_AFTER",
    "SESSION_RECHECK_TIMEOUT_SECS",
    "ManagedEventSourceResponse",
    "ManagedStreamingResponse",
    "SlotLease",
    "acquire_pool_listen_slot",
    "acquire_sse_permit",
    "acquire_sse_slot",
    "pool_is_saturated",
    "pool_listen_limit",
    "release_stream_slot",
    "session_gate",
]

#: Shared global budget key for all admin UI SSE endpoints (/sse/{topic},
#: /api/flow/{flow_id}/progress/stream, /api/runs/{run_id}/stream).
ADMIN_SSE_BUDGET_KEY: str = "admin-sse"

#: Retry-After header value sent on fast-fail 503 SSE budget rejections.
ADMIN_SSE_RETRY_AFTER: str = "2"

_SEMAPHORES: dict[tuple[str, int], asyncio.Semaphore] = {}

#: Bound on one SSE session re-check invocation . The re-check is a
#: host-supplied async callable; taskq's own verifiers are pure cookie/token
#: comparisons that cannot suspend, but a host verifier that awaits a wedged
#: IdP introspection endpoint would otherwise freeze the streaming generator
#: inside its own keepalive path -- the stream never ends, and the SSE slot
#: and the Redis subscription stay pinned for as long as the verifier hangs.
#: A check that outlives this bound is treated as revocation (fail closed):
#: unknown session state must not keep a privileged stream open.
SESSION_RECHECK_TIMEOUT_SECS: float = 5.0

_SESSION_VERIFIER_ERROR_EVENT: Final[str] = "sse-session-verifier-error"


class SlotLease:
    """One acquired permit plus its release side effects, released exactly once.

    The single idempotent owner of a semaphore permit and everything that
    must move with it (the open-connections gauge decrement, the LISTEN
    occupancy step): whichever exit path reaches :meth:`release` first
    performs the hand-back and every later call is a no-op, so the route
    handler's early-exit arm, the streaming generator's ``finally``, and
    the managed response's finalizer can all name the same lease without
    any possibility of double-releasing capacity above the configured cap
    or double-decrementing a gauge. *on_release* is synchronous by
    contract — it runs inside the response finalizer's innermost
    ``finally``, where no await (and therefore no cancellation) can
    interrupt it.
    """

    __slots__ = ("_on_release", "_released", "_semaphore")

    def __init__(
        self, semaphore: asyncio.Semaphore, on_release: Callable[[], None] | None = None
    ) -> None:
        self._semaphore = semaphore
        self._on_release = on_release
        self._released = False

    def release(self) -> None:
        """Return the permit and run the release side effects, once."""
        if self._released:
            return
        self._released = True
        self._semaphore.release()
        if self._on_release is not None:
            self._on_release()


def release_stream_slot(
    slot: asyncio.Semaphore | SlotLease, surface: SseSurface, topic: str
) -> None:
    """The streaming generator's exit hand-back of its SSE slot.

    Production generators receive the :class:`SlotLease` their endpoint's
    managed response owns: releasing it returns the permit and steps the
    open-connections gauge down exactly once, and the response's finalizer
    releasing the same lease later (on the exits that never started the
    generator) is an idempotent no-op. Direct-generation unit tests drive
    the generators with a bare ``asyncio.Semaphore``, which carries no
    release side effects of its own, so the gauge step runs here for that
    shape alone.
    """
    if isinstance(slot, SlotLease):
        slot.release()
    else:
        slot.release()
        record_sse_connection_closed(surface, topic)


class _BodyStarted:
    """Flips on the tracked body wrapper's first ``__anext__``.

    That is the exact signal the response finalizer needs: the ASGI layer
    began iterating the body, so the generator's own ``finally`` owns the
    pre-acquired resource cleanup. When the flag is still false at
    teardown (the HEAD short-circuit, a disconnect or send failure before
    the first chunk), the generator never ran and ``on_close`` must clean
    up the resources the route handler acquired before the response
    existed.
    """

    __slots__ = ("value",)

    def __init__(self) -> None:
        self.value = False


async def _tracked_body[ChunkT](
    started: _BodyStarted, content: AsyncGenerator[ChunkT, None]
) -> AsyncGenerator[ChunkT, None]:
    """Wrap *content*, recording that the body started once iteration begins.

    The ``aclosing`` is the same deterministic-close discipline the
    streaming generators apply to their own inner iterators: a disconnect
    closes this wrapper, never *content*, and without the close the inner
    generator is abandoned mid-iteration with its cleanup parked on the
    GC's asyncgen finalizer.
    """
    started.value = True
    async with contextlib.aclosing(content):
        async for chunk in content:
            yield chunk


async def _finalize_managed_stream(
    body_iterator: object,
    started: _BodyStarted,
    on_close: Callable[[], Awaitable[None]] | None,
    leases: tuple[SlotLease, ...],
) -> None:
    """The shared finalizer every managed SSE response runs on its exits.

    *body_iterator* is whatever ASGI iterable the base class stored; only
    its optional ``aclose()`` matters here. Three ordered steps, each
    failure-isolated from the next:

    1. Close the body iterator deterministically (bounded and shielded), so
       a *started* generator tears down its LISTEN connections and pubsub
       subscriptions before any permit returns to the pool. For an
       unstarted generator (HEAD, pre-first-chunk aborts) ``aclose`` never
       enters the generator body and is a no-op.
    2. Run ``on_close`` (bounded and shielded) for resources the route
       handler acquired before the response existed — only when the body
       never started, because a started generator's ``finally`` already
       took those resources over. Idempotence across the two owners is by
       construction, not coordination.
    3. Release every attached lease synchronously in an independent
       ``finally``, so cancellation, a close timeout, or a teardown error
       can never strand a permit or a gauge count. Releasing is a no-op for
       leases the generator's own ``finally`` already returned.

    A close or callback that outlives ``CLOSE_TIMEOUT_SECS`` is logged and
    given up on — no worse than the GC-driven status quo it replaces —
    while the original exception (or cancellation) still propagates to the
    ASGI caller.
    """
    try:
        aclose = getattr(body_iterator, "aclose", None)
        if aclose is not None:
            try:
                await shield_with_retrieval(asyncio.wait_for(aclose(), timeout=CLOSE_TIMEOUT_SECS))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "sse-body-close-failed",
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
    finally:
        try:
            if not started.value and on_close is not None:
                try:
                    await shield_with_retrieval(
                        asyncio.wait_for(on_close(), timeout=CLOSE_TIMEOUT_SECS)
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "sse-response-close-callback-failed",
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
        finally:
            for lease in leases:
                lease.release()


class ManagedStreamingResponse(StreamingResponse):
    """A :class:`StreamingResponse` whose permits live for the ASGI response.

    The base class has no HEAD branch at all: a HEAD request streams the
    whole body (the server discards the bytes but still waits for the
    generator to end), pinning the SSE and LISTEN permits until the client
    hangs up. This subclass short-circuits HEAD the way
    ``sse_starlette``'s ``EventSourceResponse`` does — headers and an
    empty body — with the sends inside the same ``try`` whose ``finally``
    releases everything, so a send failure on the HEAD path cannot leak
    either.

    Every other exit (normal completion, mid-stream disconnect, a send
    failure before the first chunk) runs :func:`_finalize_managed_stream`
    through the streaming base's own ``__call__``.
    """

    def __init__(
        self,
        content: AsyncGenerator[str | bytes, None],
        *,
        leases: Iterable[SlotLease] = (),
        on_close: Callable[[], Awaitable[None]] | None = None,
        **kwargs: Any,
    ) -> None:
        self._leases = tuple(leases)
        self._on_close = on_close
        self._body_started = _BodyStarted()
        super().__init__(_tracked_body(self._body_started, content), **kwargs)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            if scope["type"] == "http" and scope["method"].upper() == "HEAD":
                # The sends sit inside the same try as super().__call__:
                # an OSError/ClientDisconnect on http.response.start is
                # the exit path the finalizer exists for.
                await send(
                    {
                        "type": "http.response.start",
                        "status": self.status_code,
                        "headers": self.raw_headers,
                    }
                )
                await send({"type": "http.response.body", "body": b"", "more_body": False})
                if self.background is not None:
                    await self.background()
                return
            await super().__call__(scope, receive, send)
        finally:
            await _finalize_managed_stream(
                self.body_iterator, self._body_started, self._on_close, self._leases
            )


class ManagedEventSourceResponse(EventSourceResponse):
    """An :class:`EventSourceResponse` whose permits live for the ASGI response.

    HEAD is handled here rather than delegated because supported
    sse-starlette releases do not all short-circuit it. Every exit — HEAD,
    normal completion, disconnect, and send failure — runs
    :func:`_finalize_managed_stream`, so an unstarted body still gives up its
    permits and any pre-acquired resources.
    """

    # The base class stores its content as a broad AsyncContentStream
    # (a bare ``dict`` in the union leaves the attribute partially
    # unknown); this class is constructed with the tracked wrapper, whose
    # chunk type is exactly ServerSentEvent.
    body_iterator: AsyncGenerator[ServerSentEvent, None]

    def __init__(
        self,
        content: AsyncGenerator[ServerSentEvent, None],
        *,
        leases: Iterable[SlotLease] = (),
        on_close: Callable[[], Awaitable[None]] | None = None,
        **kwargs: Any,
    ) -> None:
        self._leases = tuple(leases)
        self._on_close = on_close
        self._body_started = _BodyStarted()
        super().__init__(_tracked_body(self._body_started, content), **kwargs)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            # sse-starlette added its own HEAD branch after the oldest
            # supported release. Own the short-circuit here so every supported
            # version completes HEAD without starting an infinite event body.
            if scope["type"] == "http" and scope["method"].upper() == "HEAD":
                await send(
                    {
                        "type": "http.response.start",
                        "status": self.status_code,
                        "headers": self.raw_headers,
                    }
                )
                await send({"type": "http.response.body", "body": b"", "more_body": False})
                if self.background is not None:
                    await self.background()
                return
            await super().__call__(scope, receive, send)
        finally:
            await _finalize_managed_stream(
                self.body_iterator, self._body_started, self._on_close, self._leases
            )


def session_gate(
    session_verifier: Callable[[], Awaitable[bool]] | None,
    log: structlog.stdlib.BoundLogger,
    *,
    revoked_warning: str,
    timeout_warning: str,
    log_fields: Mapping[str, object],
) -> Callable[[], Awaitable[bool]]:
    """The mid-stream session re-check, built once per stream: runs
    before the first frame and once per streaming loop iteration, gating
    the frame, frame batch, or keepalive that iteration emits. A failure
    ends the stream (fail closed); a check that outlives
    :data:`SESSION_RECHECK_TIMEOUT_SECS` is unknown state, also revocation
    (a hung host verifier must not freeze the stream inside its own
    keepalive path).

    Every SSE generator that re-checks a session rides this one gate, and
    the gate is the only place a denied check is logged: exactly one event
    per outcome, so a caller never has to guess which of several lines
    describes the incident.

    *log*, *revoked_warning*, *timeout_warning*, and *log_fields* carry the
    generator's own surface: its logger, the surface-specific ``WARNING`` event
    names for revocation and timeout, and the static low-cardinality fields
    (the job id, the channel, the topic, the run id) those events carry.
    Unexpected verifier exceptions always emit ``sse-session-verifier-error``
    at ``ERROR`` across every surface: one event name for a verifier crash,
    whatever stream it ended.

    The three outcomes and what each logs:

    - ordinary ``False``: *revoked_warning* at ``WARNING``;
    - TaskQ's own timeout expiry: *timeout_warning* at ``WARNING``, with the
      bound and the stream phase;
    - unexpected ``Exception`` (a host-raised ``TimeoutError`` included):
      ``sse-session-verifier-error`` at ``ERROR``, with the stream phase,
      ``error_type``, and the exception as ``exc_info`` so the scrubbers
      render a diagnostic traceback while keeping credentials and row values
      out of both TaskQ's output and any foreign root handler.

    The timeout is distinguished from a host-raised ``TimeoutError`` with
    :meth:`asyncio.Timeout.expired` (the same pattern
    :func:`taskq.web.progress._evaluate_job_authorization` uses), so a
    broken verifier never falsely claims a re-check timeout.
    """
    recheck_count = {"n": 0}

    async def _session_still_valid() -> bool:
        if session_verifier is None:
            return True
        first_check = recheck_count["n"] == 0
        recheck_count["n"] += 1
        surface: dict[str, object] = {
            **log_fields,
            "stream_phase": "initial" if first_check else "streaming",
        }
        timeout_cm = asyncio.timeout(SESSION_RECHECK_TIMEOUT_SECS)
        try:
            async with timeout_cm:
                still_valid = bool(await session_verifier())
        except Exception as exc:
            # Fail closed: an unknown session state must not keep a privileged
            # stream open. ``expired()`` separates our own bound expiring (a
            # hung verifier, its own incident) from a host-raised
            # ``TimeoutError``, which is the verifier failing and must not be
            # reported as a re-check timeout.
            if isinstance(exc, TimeoutError) and timeout_cm.expired():
                log.warning(
                    timeout_warning,
                    **surface,
                    timeout_secs=SESSION_RECHECK_TIMEOUT_SECS,
                )
            else:
                # The traceback is the operator's cause here -- this is the
                # only line that reports it.
                log.error(
                    _SESSION_VERIFIER_ERROR_EVENT,
                    **surface,
                    error_type=type(exc).__name__,
                    exc_info=exc,
                )
            return False
        if still_valid:
            return True
        log.warning(revoked_warning, **surface)
        return False

    return _session_still_valid


def _semaphore(key: str, limit: int) -> asyncio.Semaphore:
    # The limit is part of the key because one process can mount the same
    # family at several limits (the test suite does; a misconfigured process
    # could), and a later mount must enforce the limit it was given, keying
    # by family alone made the first mount's limit silently govern every
    # later one. Mounts that agree on the limit still share one budget,
    # which is the cross-router sharing the admin families exist to provide:
    # their routes are one surface with one settings-derived cap. A family
    # whose cap is per-mount (the progress router) passes its own semaphore
    # to acquire_sse_permit instead of taking an entry here.
    scoped = (key, limit)
    if scoped not in _SEMAPHORES:
        _SEMAPHORES[scoped] = asyncio.Semaphore(limit)
    return _SEMAPHORES[scoped]


async def _acquire_semaphore(semaphore: asyncio.Semaphore) -> None:
    """Take an available permit without queueing or a wall-clock deadline.

    ``asyncio.Semaphore.acquire`` returns without suspending when the semaphore
    is unlocked, so the locked check is the non-blocking admission decision.
    A short timeout is not a valid substitute: routine event-loop latency can
    exceed it and refuse a permit that was available all along.
    """
    if semaphore.locked():
        raise TimeoutError
    await semaphore.acquire()


async def acquire_sse_permit(
    semaphore: asyncio.Semaphore,
    *,
    topic: str,
    surface: SseSurface = "progress",
    status_code: int = 429,
    headers: Mapping[str, str] | None = None,
) -> asyncio.Semaphore:
    """Take one permit from *semaphore*, or fail fast with *status_code* (429 default).

    The admission decision every SSE family shares: a budget with no free
    permit refuses immediately rather than queueing (a queued client holds
    the request open, which is the exhaustion being prevented), the
    rejection is counted under *topic*, and an admitted connection opens the
    gauge. *surface* names the endpoint family for the SSE gauges (the
    closed ``SseSurface`` vocabulary).

    Returns *semaphore* so the caller can hold its permit for the life of
    the stream. The caller wraps it in a :class:`SlotLease` carrying its
    gauge-decrement hook and hands the lease to its managed response, which
    owns the release on every exit path; releasing in the route handler
    would free the slot while the stream is still open.
    """
    try:
        await _acquire_semaphore(semaphore)
    except TimeoutError:
        record_sse_rejection(surface, topic)
        raise HTTPException(
            status_code=status_code,
            detail=f"too many concurrent SSE connections for {topic!r}",
            headers=dict(headers) if headers is not None else None,
        ) from None
    record_sse_connection_opened(surface, topic)
    return semaphore


async def acquire_sse_slot(
    key: str,
    limit: int,
    *,
    surface: SseSurface = "progress",
    status_code: int = 429,
    headers: Mapping[str, str] | None = None,
    metric_topic: str | None = None,
) -> asyncio.Semaphore:
    """Take an SSE slot from the process-wide budget for *key* at *limit*.

    The admin families' entry point: the budget is shared by every mount of
    (*key*, *limit*) in this process, which is the deliberate global scope
    their routes are configured for. A family whose cap belongs to one
    mounted router calls :func:`acquire_sse_permit` with the semaphore its
    factory owns instead. *metric_topic* overrides the metric label when
    multiple topics share one global budget key (such as
    :data:`ADMIN_SSE_BUDGET_KEY`).
    """
    topic = metric_topic if metric_topic is not None else key
    return await acquire_sse_permit(
        _semaphore(key, limit),
        topic=topic,
        surface=surface,
        status_code=status_code,
        headers=headers,
    )


def pool_listen_limit(pool: Any, *, dedicated: bool = False) -> int | None:
    """Return max dedicated LISTEN connections safe for *pool*, or ``None`` if unknown.

    *dedicated* marks the host-supplied ``stream_pool``: a pool reserved for
    streaming can spend its whole ``max_size`` on LISTEN connections. The
    shared primary pool instead keeps at least half of itself for page renders
    and host queries, so long-lived ``LISTEN`` streams cannot starve a
    modestly sized pool; a shared pool with ``max_size <= 1`` cannot spare a
    LISTEN slot at all (0).
    """
    get_max_size = getattr(pool, "get_max_size", None)
    if not callable(get_max_size):
        return None
    max_size = get_max_size()
    if not isinstance(max_size, int) or isinstance(max_size, bool):
        return None
    return max(0, max_size) if dedicated else max(0, max_size // 2)


def pool_is_saturated(pool: Any) -> bool:
    """Return ``True`` when *pool* is at ``max_size`` with zero idle connections."""
    get_max_size = getattr(pool, "get_max_size", None)
    get_size = getattr(pool, "get_size", None)
    get_idle = getattr(pool, "get_idle_size", None)
    if not (callable(get_max_size) and callable(get_size) and callable(get_idle)):
        return False
    max_size = get_max_size()
    size = get_size()
    idle = get_idle()
    if not (
        isinstance(max_size, int)
        and not isinstance(max_size, bool)
        and isinstance(size, int)
        and not isinstance(size, bool)
        and isinstance(idle, int)
        and not isinstance(idle, bool)
    ):
        return False
    return max_size > 0 and size >= max_size and idle <= 0


def _app_listen_semaphore(state: Any, limit: int) -> asyncio.Semaphore:
    """Return the app-scoped LISTEN semaphore for *limit*.

    Keyed by limit alone, never by pool identity or by the dedicated flag: a
    credential rotation replaces the pool object while preserving
    ``max_size``, and keying by identity minted a fresh ``Semaphore(limit)``
    for the replacement while surviving streams still held permits from the
    old one — up to ``2 * limit`` concurrent LISTEN connections on one pool,
    the page-render starvation the budget exists to prevent. Keying by limit
    reuses the live semaphore, so reconnecting streams stay under the same
    cap. Stored on ``app.state.taskq_listen_budget`` (never a module-global
    dict) so tests and apps never leak entries.

    Changing the limit across a live rotation is unsupported for the
    zero-oversubscription guarantee: a replacement pool with a different
    ``max_size`` resolves a different limit and therefore a *new* semaphore
    while the surviving streams hold permits from the old one, transiently
    admitting ``old_limit + new_limit`` until they close. TaskQ's own
    rotation preserves ``max_size``; a host that swaps pools resizes them
    only once the streams on the old one have drained.
    """
    cached: Any = getattr(state, "taskq_listen_budget", None)
    if cached is not None:
        cached_limit, cached_sem = cached
        if cached_limit == limit:
            sem: asyncio.Semaphore = cached_sem
            return sem
    fresh = asyncio.Semaphore(limit)
    state.taskq_listen_budget = (limit, fresh)
    return fresh


def _degrade_to_polling(topic: str, reason: SseListenDegradationReason) -> None:
    """The ``fail_fast=False`` no-capacity exit: degrade loudly, never silently.

    The stream keeps serving on short-lived bounded checkouts, so no
    rejection is recorded — the degradation counter and this warning are
    the only visible trace of the live feed quietly slowing down.
    """
    record_sse_listen_degraded(topic, reason=reason)
    logger.warning(
        "admin-sse-listen-degraded-to-polling",
        topic=topic,
        reason=reason,
    )


async def acquire_pool_listen_slot(
    state: Any,
    pool: Any,
    *,
    topic: str,
    fail_fast: bool = True,
    dedicated: bool = False,
) -> SlotLease | None:
    """Reserve one dedicated PG LISTEN slot from *pool*'s safe SSE budget.

    Returns ``None`` when *pool* does not expose ``get_max_size()`` (test
    stubs), or when *fail_fast* is ``False`` and no LISTEN capacity is
    available (allowing callers to degrade to short-lived polling, with
    the degradation counted and warned by :func:`_degrade_to_polling`).
    *dedicated* marks a host-supplied ``stream_pool`` (see
    :func:`pool_listen_limit`): its whole ``max_size`` may carry LISTEN
    connections, while the shared primary pool reserves half for page
    renders.

    When *fail_fast* is ``True`` and capacity is unavailable or the pool
    is already saturated, records a rejection (reason ``pool_saturated``
    — which a ``max_size=1`` shared pool that cannot spare a dedicated
    LISTEN connection at all also maps to) and raises HTTP 503 with
    ``Retry-After``; a full LISTEN budget records reason ``listen_cap``.

    The returned lease owns both the LISTEN permit and the
    ``taskq.admin.sse.listen_connections`` gauge step: releasing it
    (wherever the stream's exit reaches it first) returns the permit and
    decrements the gauge exactly once.
    """
    limit = pool_listen_limit(pool, dedicated=dedicated)
    if limit is None:
        return None
    if limit <= 0 or pool_is_saturated(pool):
        if not fail_fast:
            _degrade_to_polling(topic, "pool_saturated")
            return None
        record_sse_rejection("admin", topic, reason="pool_saturated")
        raise HTTPException(
            status_code=503,
            detail="database pool has no available capacity for SSE LISTEN streams",
            headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
        )
    semaphore = _app_listen_semaphore(state, limit)
    try:
        await _acquire_semaphore(semaphore)
    except TimeoutError:
        if not fail_fast:
            _degrade_to_polling(topic, "listen_cap")
            return None
        record_sse_rejection("admin", topic, reason="listen_cap")
        raise HTTPException(
            status_code=503,
            detail="database pool SSE LISTEN budget exhausted",
            headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
        ) from None
    record_sse_listen_opened(topic)
    return SlotLease(semaphore, on_release=lambda: record_sse_listen_closed(topic))

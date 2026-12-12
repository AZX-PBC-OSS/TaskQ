"""SSE endpoint for the admin UI.

Wires PG LISTEN/NOTIFY to SSE so the admin UI receives real-time
state_change events. The route fails closed (503 ``postgres_unavailable``)
when the admin's primary pool is not live, and a running feed ends on the same
condition; the generators themselves fall back to keepalive-only when handed no
PG pool or schema. Total concurrent admin SSE connections are
bounded globally by ``settings.admin_max_sse_connections`` (and
dedicated PG LISTEN connections are further bounded by pool capacity)
returning HTTP 503 with ``Retry-After`` when exhausted.

Importing this module requires the ``taskq[fastapi]`` optional extra.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable

import asyncpg
import structlog
from fastapi import Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from taskq._close import CLOSE_TIMEOUT_SECS
from taskq._shield import shield_with_retrieval
from taskq.constants import events_channel
from taskq.obs import record_sse_connection_closed
from taskq.settings import TaskQSettings
from taskq.web._sse_limit import (
    ADMIN_SSE_BUDGET_KEY,
    ADMIN_SSE_RETRY_AFTER,
    ManagedStreamingResponse,
    SlotLease,
    acquire_pool_listen_slot,
    acquire_sse_slot,
    release_stream_slot,
    session_gate,
)
from taskq.web.admin._constants import MAX_STREAM_CONSECUTIVE_FAILURES
from taskq.web.admin._factory import (
    AdminRouter,
    get_pg_pool,
    get_realtime_ctx,
    get_schema,
    get_session_verifier,
    get_settings,
    get_stream_pool,
    has_dedicated_stream_pool,
)

# Re-exported for the SSE generator tests, which patch this module's binding
# as their seam; the ``as`` spelling marks it a deliberate re-export.
from taskq.web.admin._listen import listen_with_reconnect as listen_with_reconnect
from taskq.web.admin._state import (
    AdminPoolUnavailableError,
    admin_pool_ready,
    resolve_live_schema,
)

logger = structlog.get_logger("taskq.web.admin.sse")

_KEEPALIVE_INTERVAL: float = 30.0

#: The HITL broadcast topic. It rides the workflow surface: a deployment that
#: switched workflows off serves no hold feed either.
_HOLDS_TOPIC: str = "holds"

_RECONNECT_BACKOFF_INITIAL: float = 1.0

_RECONNECT_BACKOFF_MAX: float = 30.0

_SSE_HEADERS: dict[str, str] = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
}


def _admin_readiness(request: Request, *, expected_schema: str | None = None) -> Callable[[], bool]:
    """Whether the admin's primary pool and schema are still live for a running stream.

    A dedicated ``stream_pool`` isolates LISTEN capacity, not the admin's
    lifecycle: when the host's ``TaskQ`` client closes, every admin request
    fails closed, so a stream on the isolated pool must end rather than keep
    delivering frames a page can no longer fetch. A rebuilt bundle installed
    with a different schema likewise invalidates open feeds so browsers
    reconnect cleanly onto the new schema's channel instead of receiving
    keepalives on a retired one. Delegates to the shared
    :func:`~taskq.web.admin._state.admin_pool_ready` and
    :func:`~taskq.web.admin._state.resolve_live_schema` helpers (no query, no
    checkout).
    """
    state = request.app.state

    def _ready() -> bool:
        if not admin_pool_ready(state):
            return False
        return expected_schema is None or resolve_live_schema(state) == expected_schema

    return _ready


def _admin_unavailable(
    admin_ready: Callable[[], bool] | None, *, topic: str, schema: str | None
) -> bool:
    """Whether a running stream should end because the admin's pool is gone."""
    if admin_ready is None or admin_ready():
        return False
    logger.warning(
        "admin-sse-client-unavailable",
        topic=topic,
        schema=schema,
        stream_phase="streaming",
    )
    return True


async def _sse_generator(
    semaphore: asyncio.Semaphore | SlotLease,
    resolve_pool: Callable[[], asyncpg.Pool | None],
    schema: str | None,
    session_verifier: Callable[[], Awaitable[bool]] | None = None,
    topic: str = "",
    admin_ready: Callable[[], bool] | None = None,
) -> AsyncGenerator[str, None]:
    """Stream admin state_change events (or keepalives) as SSE strings.

    ``admin_ready`` is the admin's primary-pool liveness check, re-run every
    loop iteration: a closed ``TaskQ`` client (or an unbound deferred wiring)
    ends the stream at the next keepalive or event even when the LISTEN
    transport rides a host-owned ``stream_pool``.

    ``session_verifier`` is the request-scoped re-check for post-revocation
    auth : it runs before the first frame and once per loop iteration --
    before every yielded event and at every keepalive tick -- and a failure
    ends the stream, the finally releasing the topic's semaphore slot. Any
    exception out of the verifier is treated as revocation (fail closed), and
    so is a check that outlives ``SESSION_RECHECK_TIMEOUT_SECS``: a hung
    host verifier must not freeze the generator inside its own keepalive
    path.
    """

    _session_still_valid = session_gate(
        session_verifier,
        logger,
        timeout_warning="admin-sse-session-recheck-timeout",
        timeout_fields={"topic": topic, "schema": schema},
    )

    try:
        if not await _session_still_valid():
            logger.warning(
                "admin-sse-session-revoked",
                topic=topic,
                schema=schema,
                stream_phase="initial",
            )
            return

        yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'

        try:
            pool = resolve_pool()
        except AdminPoolUnavailableError as exc:
            # The headers are already sent: the stream can only end. The
            # managed response's finalizer releases the permits; an unhandled
            # exception here would crash the ASGI call instead.
            logger.warning(
                "admin-sse-no-pool",
                topic=topic,
                schema=schema,
                error_type=type(exc).__name__,
                error=str(exc),
            )
            return
        use_pg = pool is not None and schema is not None

        if use_pg:
            channel = events_channel(schema)  # type: ignore[arg-type]  # Why: use_pg guard ensures schema is str at runtime

            def _live_pool() -> asyncpg.Pool:
                # Re-resolved on every LISTEN (re)connect: a credential
                # rotation replaces the admin pool under a running stream, and
                # a closed client or rebuilt-bundle schema change ends the feed
                # before it can attach to the replacement on a retired channel.
                if admin_ready is not None and not admin_ready():
                    raise AdminPoolUnavailableError(
                        "the admin stream's pool or schema is no longer active"
                    )
                current = resolve_pool()
                if current is None:
                    raise AdminPoolUnavailableError(
                        "the admin pool was unset under a live SSE stream"
                    )
                return current

            feed = listen_with_reconnect(
                _live_pool,
                channel,
                keepalive_interval=_KEEPALIVE_INTERVAL,
                backoff_initial=_RECONNECT_BACKOFF_INITIAL,
                backoff_max=_RECONNECT_BACKOFF_MAX,
                max_consecutive_failures=MAX_STREAM_CONSECUTIVE_FAILURES,
            )
            try:
                async for payload in feed:
                    if _admin_unavailable(admin_ready, topic=topic, schema=schema):
                        return
                    # Once per iteration: bounds post-revocation staleness at one
                    # keepalive interval (payload None) and gates every event.
                    if not await _session_still_valid():
                        logger.warning(
                            "admin-sse-session-revoked",
                            topic=topic,
                            schema=schema,
                            stream_phase="streaming",
                        )
                        return
                    if payload is None:
                        yield ": keepalive\n\n"
                    else:
                        yield f"event: state_change\ndata: {payload}\n\n"
            finally:
                # Deterministic, bounded release of the LISTEN connection.
                # An ``async for`` never closes its iterator, and every
                # exit that is not the feed's own exhaustion - a client
                # disconnect closes this generator, never the inner one -
                # abandons *feed* mid-iteration. Without this close, the
                # feed's finally (remove_listener, unlisten,
                # pool.release) runs only when the GC finalizes the
                # abandoned generator: an unbounded delay pinning a
                # session-scoped LISTEN connection against the pool's
                # cap. Bounded by the same close timeout every
                # TaskQ-initiated close uses (read at call time, so tests
                # can shrink it); a close that outlives the bound gives
                # up loudly-suppressed, no worse than the GC-driven
                # status quo it replaces.
                #
                # The close must also survive the very cancellation that
                # interrupts the stream. wait_for cancels the task it is
                # waiting on when the wait itself is cancelled, and a
                # cancelled stream re-delivers cancellation at every
                # checkpoint (an anyio cancel scope does; that is the
                # shape every ASGI server streams under). Unshielded, the
                # second delivery kills the close mid-flight, the feed's
                # finally dies before pool.release, and the connection
                # strands against the pool cap for the life of the
                # process: a generator abandoned inside its own finally
                # is terminated and can never be closed again. shield
                # detaches the close into its own task that runs to
                # completion - the release happens even when this exit is
                # cancelled - while the CancelledError shield re-raises
                # here is deliberately left uncaught (an except below
                # re-raises it) so the stream still ends cancelled.
                # shield_with_retrieval, not plain shield: the detached
                # close's outcome must be retrieved, not lost as asyncio
                # "Task exception was never retrieved" noise - a close
                # that outlives its bound while detached raises
                # TimeoutError into nobody (see taskq._shield).
                #
                # A close that outlives the bound gives up loudly (the
                # wait_for TimeoutError is logged below, and the feed's
                # own cleanup is cancellation-tolerant and finishes the
                # release detached - see _listen_pump.release_listen_connection),
                # no worse than the GC-driven status quo it replaces.
                try:
                    await shield_with_retrieval(
                        asyncio.wait_for(feed.aclose(), timeout=CLOSE_TIMEOUT_SECS)
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # The close failed on this (observed) path - a
                    # suppressed-in-the-feed infra error surfaced by the
                    # closer. Silent suppression would hide a release that
                    # never happened; the detached path is covered by
                    # shield_with_retrieval above.
                    logger.warning(
                        "admin-sse-listen-close-failed",
                        topic=topic,
                        schema=schema,
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
        else:
            while True:
                if _admin_unavailable(admin_ready, topic=topic, schema=schema):
                    return
                if not await _session_still_valid():
                    logger.warning(
                        "admin-sse-session-revoked",
                        topic=topic,
                        schema=schema,
                        stream_phase="streaming",
                    )
                    return
                await asyncio.sleep(_KEEPALIVE_INTERVAL)
                yield ": keepalive\n\n"
    finally:
        # The streaming exit's hand-back: the lease (production) owns the
        # gauge decrement idempotently; a bare semaphore (direct-generation
        # tests) takes the gauge step here. The managed response's
        # finalizer releases the same lease on the exits that never
        # started this generator (HEAD, pre-first-chunk aborts), and the
        # 503 path never constructed it.
        release_stream_slot(semaphore, "admin", topic)


async def _holds_generator(
    semaphore: asyncio.Semaphore | SlotLease,
    resolve_pool: Callable[[], asyncpg.Pool | None],
    schema: str | None,
    session_verifier: Callable[[], Awaitable[bool]] | None = None,
    topic: str = _HOLDS_TOPIC,
    admin_ready: Callable[[], bool] | None = None,
) -> AsyncGenerator[str, None]:
    """Stream the HITL broadcast as SSE ``hold`` frames — the
    TYPED listener's events (``HoldCreated`` / ``HoldResolved`` /
    ``HoldExpired`` / ``Backfilled``) straight to the browser, the open
    holds BACKFILLED at subscribe (a page render sees the pending
    approvals without a poll). The ``Backfilled`` reconcile snapshot
    rides every (re)backfill: a hold resolved or expired during an
    outage never announces its own death — the browser board drops any
    card the snapshot disowns. The resolve/deliver door is UNCHANGED —
    this is the read face only. The session re-check gates every
    frame exactly as the state_change feed's does; the exit runs one bounded,
    cancellation-shielded teardown whose listener stop sits in the frame
    close's inner finally (a client disconnect closes THIS generator; the
    frames unsubscribe, the pump stops, and that pump stop is what returns
    the dedicated LISTEN connection — the release is only as sustainable as
    the stop)."""
    from taskq.workflows.api._hitl_listen import (
        HitlListener,  # the import law (the import law): lazy, never at module scope
    )

    _session_still_valid = session_gate(
        session_verifier,
        logger,
        timeout_warning="admin-sse-session-recheck-timeout",
        timeout_fields={"topic": topic, "schema": schema},
    )
    try:
        if not await _session_still_valid():
            logger.warning(
                "admin-sse-session-revoked",
                topic=topic,
                schema=schema,
                stream_phase="initial",
            )
            return
        try:
            pool = resolve_pool()
        except AdminPoolUnavailableError as exc:
            # The headers are already sent: end the stream instead of crashing
            # the ASGI call. The managed response's finalizer owns the permits.
            logger.warning(
                "admin-sse-no-pool",
                topic=topic,
                schema=schema,
                error_type=type(exc).__name__,
                error=str(exc),
            )
            return
        if pool is None or schema is None:
            # The polling-degraded mode: keepalives only (the state feed's
            # own shape — a page that rendered degraded upgrades on
            # reload).
            while True:
                if _admin_unavailable(admin_ready, topic=topic, schema=schema):
                    return
                if not await _session_still_valid():
                    logger.warning(
                        "admin-sse-session-revoked",
                        topic=topic,
                        schema=schema,
                        stream_phase="streaming",
                    )
                    return
                await asyncio.sleep(_KEEPALIVE_INTERVAL)
                yield ": keepalive\n\n"

        def _live_pool() -> asyncpg.Pool:
            # Re-resolved on every LISTEN (re)connect: a rotation replaces
            # the stream pool under a running holds stream, and a closed client
            # or rebuilt-bundle schema change ends the feed before it can
            # attach to the replacement on a retired schema.
            if admin_ready is not None and not admin_ready():
                raise AdminPoolUnavailableError(
                    "the holds stream's pool or schema is no longer active"
                )
            current = resolve_pool()
            if current is None:
                raise AdminPoolUnavailableError(
                    "the stream pool was unset under a live holds stream"
                )
            return current

        listener = HitlListener(
            pool,
            schema=schema,
            keepalive_interval=_KEEPALIVE_INTERVAL,
            max_consecutive_failures=MAX_STREAM_CONSECUTIVE_FAILURES,
            resolve_pool=_live_pool,
        )
        frames = listener.frames()
        try:
            await listener.start()
            async for frame in frames:
                if _admin_unavailable(admin_ready, topic=topic, schema=schema):
                    return
                if not await _session_still_valid():
                    logger.warning(
                        "admin-sse-session-revoked",
                        topic=topic,
                        schema=schema,
                        stream_phase="streaming",
                    )
                    return
                if frame is None:
                    yield ": keepalive\n\n"
                else:
                    yield f"event: hold\ndata: {frame.model_dump_json()}\n\n"
        finally:
            # One bounded teardown owns both halves of this consumer's
            # exit: the frames close runs first (it unsubscribes this
            # consumer's queue from the fan-out), and the listener stop
            # runs in the close's inner finally (it cancels and reaps
            # the pump task — the pump stop is what returns the
            # dedicated LISTEN connection). Stop therefore runs on
            # every exit that reaches this teardown — a successful
            # close, the logged ordinary close failure, the close's
            # own timeout, or a BaseException out of the close,
            # cancellation included. The whole coroutine is awaited
            # exactly once through shield_with_retrieval: a
            # cancellation delivered here detaches the teardown — the
            # detached teardown and the stop's nested shielded release
            # cleanup may then outlive this caller, including at the
            # stop bound — while the cancellation still propagates out
            # of this generator and the detached outcome is retrieved
            # (and logged when it failed). The two bounds are the same
            # CLOSE_TIMEOUT_SECS, sequential and independent; they
            # bound TaskQ's cooperative waits only — neither universal
            # completion nor a universal wall-clock connection-release
            # guarantee (a cleanup that detached under the shield runs
            # until the backend operations themselves return). A
            # frames-close timeout can also defer the inner iterator's
            # own unsubscribe finalization; a stop that returns through
            # its reap phase still ends every subscriber by clearing
            # the fan-out registry, even when the inner frames close
            # timed out.
            async def teardown() -> None:
                try:
                    await asyncio.wait_for(frames.aclose(), timeout=CLOSE_TIMEOUT_SECS)
                except Exception as exc:
                    logger.warning(
                        "admin-sse-holds-close-failed",
                        topic=topic,
                        schema=schema,
                        error_type=type(exc).__name__,
                        error=str(exc),
                    )
                finally:
                    await asyncio.wait_for(listener.stop(), timeout=CLOSE_TIMEOUT_SECS)

            await shield_with_retrieval(teardown())
    finally:
        release_stream_slot(semaphore, "admin", topic)


def register(router: AdminRouter) -> None:
    """Attach the ``GET /sse/mode`` probe and the ``GET /sse/{topic}`` SSE endpoint.

    ``/sse/mode`` is registered first: FastAPI matches routes in registration
    order, so the probe must exist before the ``{topic}`` catch-all or the
    topic route claims the path (and answers 400 for an unknown topic).

    The topic vocabulary is fixed here, from the router's resolved workflow
    switch: with the workflow surface disabled the ``holds`` feed is not a
    topic at all, so ``/sse/holds`` answers ``404`` like the workflow routes
    (an unknown topic still answers ``400``).
    """
    valid_topics = frozenset({"queues", "jobs", "workers", "history"})
    if router.workflows_enabled:
        valid_topics = valid_topics | {_HOLDS_TOPIC}

    @router.get("/sse/mode")
    async def sse_mode(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        realtime_ctx: tuple[str, str] = Depends(get_realtime_ctx),
    ) -> JSONResponse:
        """The page-render Redis verdict, re-checked through the same 5 s cache.

        The admin UI's job-detail script polls this every 30 s so a page that
        rendered in polling-degraded mode upgrades itself when Redis returns,
        without a manual reload. This is the only reachable reachability probe
        a mounted admin router has: the worker health router's
        ``/jobs/health/ready`` answers a different process's deps and is not
        registered here, so the admin page needs this same-process probe.

        It resolves the mode through the page render's own dependency, so this
        endpoint and the badge it corrects can never disagree about which
        cache holds the app's current verdict.
        """
        mode, _label = realtime_ctx
        return JSONResponse({"realtime": mode == "realtime"})

    @router.get("/sse/{topic}")
    async def sse_endpoint(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator; pyright cannot see the route registration.
        topic: str,
        request: Request,
        settings: TaskQSettings = Depends(get_settings),
        schema: str | None = Depends(get_schema),
        session_verifier: Callable[[Request], Awaitable[bool]] | None = Depends(
            get_session_verifier
        ),
    ) -> StreamingResponse:
        if topic not in valid_topics:
            if topic == _HOLDS_TOPIC:
                # Refused before the pool probe and every permit below: the
                # feed is unregistered surface on this deployment, not a
                # stream that starts and fails.
                raise HTTPException(
                    status_code=404,
                    detail=(
                        "the holds feed is disabled on this deployment: its workflow "
                        "surface is switched off (TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false "
                        "or create_router(enable_workflows=False))"
                    ),
                )
            raise HTTPException(status_code=400, detail=f"unknown SSE topic: {topic!r}")
        # The primary pool is authoritative for the whole admin surface: a
        # dedicated stream_pool isolates LISTEN capacity, not the client
        # lifecycle. A closed client refuses a new stream before it takes any
        # permit, exactly as it refuses the pages.
        get_pg_pool(request)
        # Every permit below is a SlotLease released exactly once: by this
        # handler's except-arm on the exits that never returned a response,
        # or by the managed response's finalizer once ASGI owns it (the
        # streaming generators release the same leases idempotently on
        # their own exits). The acquire itself sits inside the try so a
        # cancellation between acquire and construction cannot strand a
        # permit.
        leases: list[SlotLease] = []
        try:
            sse_semaphore = await acquire_sse_slot(
                ADMIN_SSE_BUDGET_KEY,
                settings.admin_max_sse_connections,
                surface="admin",
                status_code=503,
                headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
                metric_topic=topic,
            )
            sse_lease = SlotLease(
                sse_semaphore, on_release=lambda: record_sse_connection_closed("admin", topic)
            )
            leases.append(sse_lease)
            listen_lease: SlotLease | None = None
            if schema is not None:
                listen_lease = await acquire_pool_listen_slot(
                    request.app.state,
                    get_stream_pool(request),
                    topic=topic,
                    fail_fast=True,
                    dedicated=has_dedicated_stream_pool(request),
                )
                if listen_lease is not None:
                    leases.append(listen_lease)
            # Bind the request into the re-check once: the verifier reads the same
            # session cookie the request arrived with, and a session revoked
            # mid-stream fails the re-check even though those bytes are unchanged.
            # None when the host wired no verifier: the stream then
            # authenticates once at subscribe only, with no mid-stream re-check.
            _session_verifier: Callable[[], Awaitable[bool]] | None = (
                (lambda: session_verifier(request)) if session_verifier is not None else None
            )
            if topic == _HOLDS_TOPIC:
                # the typed listener's events — backfilled at subscribe, then the
                # live NOTIFYs. The pool is re-resolved on every LISTEN
                # (re)connect: a rotation (the primary pool in shared mode, or a
                # host-swapped dedicated stream pool) replaces it under the
                # stream.
                gen = _holds_generator(
                    sse_lease,
                    lambda: get_stream_pool(request),
                    schema,
                    _session_verifier,
                    topic=topic,
                    admin_ready=_admin_readiness(request, expected_schema=schema),
                )
            else:
                gen = _sse_generator(
                    sse_lease,
                    lambda: get_stream_pool(request),
                    schema,
                    _session_verifier,
                    topic=topic,
                    admin_ready=_admin_readiness(request, expected_schema=schema),
                )
            return ManagedStreamingResponse(
                content=gen,
                leases=leases,
                media_type="text/event-stream; charset=utf-8",
                headers=_SSE_HEADERS,
            )
        except BaseException:
            for lease in leases:
                lease.release()
            raise

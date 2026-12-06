"""Shared connection cap for Server-Sent Events endpoints.

Every SSE connection pins server resources for as long as the client keeps it
open: an asyncio task, a Postgres LISTEN connection or a Redis pubsub
subscription, and a socket/file descriptor. Without a cap, any principal who
can reach the route can open them until the process runs out -- on the app
hosting the ingestion pipeline, not on some isolated dashboard tier.

`web/admin/sse.py` caps its own `/sse/{topic}` endpoint this way; the
per-job progress stream (``/jobs/api/job/{job_id}/progress/stream``, which
holds a Redis pubsub subscription) shares the mechanism from here rather
than duplicating it.

The semaphore is keyed by endpoint family and limit, and is process-local.
Multiple worker processes each get their own budget, which is the same
semantics the admin endpoint already had.

The module also owns the SSE session re-check (``session_gate``): the
mid-stream verifier bound every streaming generator shares, beside the
``SESSION_RECHECK_TIMEOUT_SECS`` constant that bounds it.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from typing import Any

import structlog
from fastapi import HTTPException

from taskq.obs import (
    SseSurface,
    record_sse_connection_closed,
    record_sse_connection_opened,
    record_sse_rejection,
)

__all__ = [
    "ADMIN_SSE_BUDGET_KEY",
    "ADMIN_SSE_RETRY_AFTER",
    "SESSION_RECHECK_TIMEOUT_SECS",
    "acquire_pool_listen_slot",
    "acquire_sse_slot",
    "pool_is_saturated",
    "pool_listen_limit",
    "release_after",
    "release_semaphore_after",
    "session_gate",
]

#: Shared global budget key for all admin UI SSE endpoints (/sse/{topic},
#: /api/flow/{flow_id}/progress/stream, /api/runs/{run_id}/stream).
ADMIN_SSE_BUDGET_KEY: str = "admin-sse"

#: Retry-After header value sent on fast-fail 503 SSE budget rejections.
ADMIN_SSE_RETRY_AFTER: str = "2"

#: The progress stream's one endpoint-family key (the constant
#: ``web/progress.py`` passes ``acquire_sse_slot``); also the default
#: ``release_after`` topic. The gauge's closed topic vocabulary keeps
#: this a constant, never caller text.
_PROGRESS_TOPIC = "progress-stream"

_SEMAPHORES: dict[tuple[str, int], asyncio.Semaphore] = {}

#: Non-blocking acquire. A waiting client would hold the request open while
#: queueing for a slot, which is the resource exhaustion being prevented.
_ACQUIRE_TIMEOUT: float = 0.001

#: Bound on one SSE session re-check invocation . The re-check is a
#: host-supplied async callable; taskq's own verifiers are pure cookie/token
#: comparisons that cannot suspend, but a host verifier that awaits a wedged
#: IdP introspection endpoint would otherwise freeze the streaming generator
#: inside its own keepalive path -- the stream never ends, and the SSE slot
#: and the Redis subscription stay pinned for as long as the verifier hangs.
#: A check that outlives this bound is treated as revocation (fail closed):
#: unknown session state must not keep a privileged stream open.
SESSION_RECHECK_TIMEOUT_SECS: float = 5.0


def session_gate(
    session_verifier: Callable[[], Awaitable[bool]] | None,
    log: structlog.stdlib.BoundLogger,
    *,
    timeout_warning: str,
    timeout_fields: Mapping[str, object],
) -> Callable[[], Awaitable[bool]]:
    """The mid-stream session re-check, built once per stream: runs
    before the first frame and once per loop iteration — before every
    yielded event and at every keepalive tick. A failure ends the
    stream (fail closed); a verifier exception is revocation; a check
    that outlives :data:`SESSION_RECHECK_TIMEOUT_SECS` is unknown
    state, also revocation (a hung host verifier must not freeze the
    stream inside its own keepalive path).

    Every SSE generator that re-checks a session rides this one gate;
    *log*, *timeout_warning* and *timeout_fields* carry the generator's
    own surface — its logger and the timeout incident's event name and
    static fields (the job id, the channel, the topic, the run id), so
    each stream's timeout reads under its own vocabulary. The bound and
    the stream phase ride every timeout event the helper logs.
    """
    recheck_count = {"n": 0}

    async def _session_still_valid() -> bool:
        if session_verifier is None:
            return True
        first_check = recheck_count["n"] == 0
        try:
            recheck_count["n"] += 1
            return bool(
                await asyncio.wait_for(
                    session_verifier(),
                    timeout=SESSION_RECHECK_TIMEOUT_SECS,
                )
            )
        except TimeoutError:
            # A verifier that outlives its bound is an unknown session
            # state, not a pass: fail closed, and say why -- a hung
            # verifier (wedged IdP introspection call) wedging the
            # stream is a different incident from a revoked session.
            log.warning(
                timeout_warning,
                **timeout_fields,
                timeout_secs=SESSION_RECHECK_TIMEOUT_SECS,
                stream_phase="initial" if first_check else "streaming",
            )
            return False
        except Exception:
            # Fail closed: an unknown session state must not keep a
            # privileged stream open. The generator names the
            # revocation on its own surface.
            return False

    return _session_still_valid


def _semaphore(key: str, limit: int) -> asyncio.Semaphore:
    # The limit is part of the key because one process can mount the same
    # family at several limits (the test suite does; a misconfigured process
    # could), and a later mount must enforce the limit it was given, keying
    # by family alone made the first mount's limit silently govern every
    # later one. Mounts that agree on the limit still share one budget,
    # which is the cross-router sharing the family key exists to provide.
    scoped = (key, limit)
    if scoped not in _SEMAPHORES:
        _SEMAPHORES[scoped] = asyncio.Semaphore(limit)
    return _SEMAPHORES[scoped]


async def acquire_sse_slot(
    key: str,
    limit: int,
    *,
    surface: SseSurface = "progress",
    status_code: int = 429,
    headers: Mapping[str, str] | None = None,
    metric_topic: str | None = None,
) -> asyncio.Semaphore:
    """Take an SSE slot for *key* or fail fast with *status_code* (default 429).

    Returns the semaphore so the caller can release it when its stream ends.
    Callers MUST release exactly once, in a ``finally`` inside the streaming
    generator -- releasing in the route handler would free the slot while the
    stream is still open. *surface* names the endpoint family for the SSE
    gauges (the closed SseSurface vocabulary); *metric_topic* overrides the
    metric label when multiple topics share one global budget key (such as
    :data:`ADMIN_SSE_BUDGET_KEY`).
    """
    topic = metric_topic if metric_topic is not None else key
    semaphore = _semaphore(key, limit)
    try:
        await asyncio.wait_for(semaphore.acquire(), timeout=_ACQUIRE_TIMEOUT)
    except TimeoutError:
        record_sse_rejection(surface, topic)
        raise HTTPException(
            status_code=status_code,
            detail=f"too many concurrent SSE connections for {topic!r}",
            headers=dict(headers) if headers is not None else None,
        ) from None
    record_sse_connection_opened(surface, topic)
    return semaphore


def pool_listen_limit(pool: Any) -> int | None:
    """Return max dedicated LISTEN connections safe for *pool*, or ``None`` if unknown.

    Reserves at least half of the pool for page renders and host queries so
    long-lived ``LISTEN`` streams cannot starve a modestly sized host pool.
    A pool with ``max_size <= 1`` cannot spare a dedicated LISTEN slot (0).
    """
    get_max_size = getattr(pool, "get_max_size", None)
    if not callable(get_max_size):
        return None
    max_size = get_max_size()
    if not isinstance(max_size, int) or isinstance(max_size, bool):
        return None
    return max(0, max_size // 2)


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


def _app_listen_semaphore(state: Any, pool: Any, limit: int) -> asyncio.Semaphore:
    """Return the app-scoped LISTEN semaphore for *(pool, limit)*.

    Stored on ``app.state.taskq_listen_budget`` (never a module-global dict)
    so rotated pools reset automatically and tests/apps never leak entries.
    """
    cached: Any = getattr(state, "taskq_listen_budget", None)
    if cached is not None:
        cached_pool, cached_limit, cached_sem = cached
        if cached_pool is pool and cached_limit == limit:
            sem: asyncio.Semaphore = cached_sem
            return sem
    fresh = asyncio.Semaphore(limit)
    state.taskq_listen_budget = (pool, limit, fresh)
    return fresh


async def acquire_pool_listen_slot(
    state: Any,
    pool: Any,
    *,
    topic: str,
    fail_fast: bool = True,
) -> asyncio.Semaphore | None:
    """Reserve one dedicated PG LISTEN slot from *pool*'s safe SSE budget.

    Returns ``None`` when *pool* does not expose ``get_max_size()`` (test
    stubs), or when *fail_fast* is ``False`` and no LISTEN capacity is
    available (allowing callers to degrade to short-lived polling). When
    *fail_fast* is ``True`` and capacity is unavailable or the pool is already
    saturated, records a rejection and raises HTTP 503 with ``Retry-After``.
    """
    limit = pool_listen_limit(pool)
    if limit is None:
        return None
    if limit <= 0 or pool_is_saturated(pool):
        if not fail_fast:
            return None
        record_sse_rejection("admin", topic)
        raise HTTPException(
            status_code=503,
            detail="database pool has no available capacity for SSE LISTEN streams",
            headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
        )
    semaphore = _app_listen_semaphore(state, pool, limit)
    try:
        await asyncio.wait_for(semaphore.acquire(), timeout=_ACQUIRE_TIMEOUT)
    except TimeoutError:
        if not fail_fast:
            return None
        record_sse_rejection("admin", topic)
        raise HTTPException(
            status_code=503,
            detail="database pool SSE LISTEN budget exhausted",
            headers={"Retry-After": ADMIN_SSE_RETRY_AFTER},
        ) from None
    return semaphore


async def release_semaphore_after[GenT](
    semaphore: asyncio.Semaphore,
    gen: AsyncGenerator[GenT, None],
) -> AsyncGenerator[GenT, None]:
    """Wrap *gen*, deterministically closing it and releasing *semaphore* on any exit."""
    try:
        async with contextlib.aclosing(gen):
            async for chunk in gen:
                yield chunk
    finally:
        semaphore.release()


async def release_after[GenT](
    semaphore: asyncio.Semaphore,
    gen: AsyncGenerator[GenT, None],
    topic: str = _PROGRESS_TOPIC,
    *,
    surface: SseSurface = "progress",
) -> AsyncGenerator[GenT, None]:
    """Wrap *gen*, releasing *semaphore* when it finishes for any reason.

    Client disconnect surfaces as ``CancelledError`` thrown into the
    generator, so the release has to be in a ``finally`` around the
    iteration rather than after it. *topic* must be the family key the
    slot was acquired with, so the connections gauge counts the release
    the semaphore's release performs.
    """
    try:
        # Deterministic close of the wrapped generator on every exit: a
        # disconnect closes this generator (CancelledError at the yield /
        # an explicit aclose), never the inner one, and without the
        # aclosing the ``async for`` abandons *gen* suspended mid-iteration.
        # The inner generator's cleanup then waits on the GC's asyncgen
        # finalizer, which mints an ``async_generator_athrow`` task per
        # abandoned generator - the residue the loop-leak guard names.
        async with contextlib.aclosing(gen):
            async for chunk in gen:
                yield chunk
    finally:
        semaphore.release()
        # The level gauge moves where the slot moves. *topic* must be the
        # family key the slot was acquired with (the gauge's closed
        # vocabulary); the default is the progress stream's own constant,
        # the only production caller's key.
        record_sse_connection_closed(surface, topic)

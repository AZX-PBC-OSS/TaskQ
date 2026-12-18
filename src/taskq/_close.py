"""Bounded graceful-close helpers shared by worker, client, and CLI teardown,
plus the rate-limit cancellation-cleanup budget the worker's shutdown model
and the rate-limit registry both size against.

Leaf module by design: imports nothing from taskq's worker/client/cli/
migrate packages, so every layer can depend on it without the client→worker
layering inversion (worker modules already import taskq.client._enqueuer)
and without a deps↔shutdown module cycle.
"""

import asyncio
import inspect
import math
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from contextvars import ContextVar
from typing import TYPE_CHECKING, Final, Literal, Protocol

from taskq.obs import get_logger

if TYPE_CHECKING:
    # Annotation-only imports: keep this leaf import-weight-free (taskq.testing
    # pins that importing it must not transitively import asyncpg).
    import asyncpg

__all__ = [
    "CLOSE_TIMEOUT_SECS",
    "CONN_CLOSE_TIMEOUT_TERMINATING_EVENT",
    "CONN_DRAIN_TIMEOUT_TERMINATING_EVENT",
    "CONN_TEARDOWN_CLOSE_TIMEOUT_TERMINATING_EVENT",
    "DEFAULT_ISOLATE_KILL_GRACE_SECS",
    "ISOLATE_CLOSE_HEADROOM_SECS",
    "PUBLISH_DRAIN_TIMEOUT_SECS",
    "RATE_LIMIT_CLEANUP_TIMEOUT_SECS",
    "CloseEventFamily",
    "CloseTimeoutPhase",
    "call_sync_or_async",
    "close_conn_bounded",
    "close_pool_bounded",
    "close_provider_bounded",
    "close_redis_bounded",
    "close_sync_or_async",
    "isolated_pool_close_timeout",
    "log_conn_timeout_terminating",
    "registry_has_isolated_actors",
    "worst_case_client_close_timeout",
    "worst_case_teardown_tail",
]

logger = get_logger(__name__)

# Which structlog event family a bounded close logs. ``teardown`` marks final
# teardown (default); ``mid_run`` marks an alive-worker emergency close
# (conn only); ``drain`` marks the credential-reload drain path (the
# background-task wrappers in ``taskq.worker.deps``). Event names are kept as
# literals in every branch so they remain grep-able by log alerts.
type CloseEventFamily = Literal["teardown", "mid_run", "drain"]
type CloseTimeoutPhase = Literal["drain", "close"]

CONN_DRAIN_TIMEOUT_TERMINATING_EVENT: Final[str] = "conn-drain-timeout-terminating"
CONN_CLOSE_TIMEOUT_TERMINATING_EVENT: Final[str] = "conn-close-timeout-terminating"
CONN_TEARDOWN_CLOSE_TIMEOUT_TERMINATING_EVENT: Final[str] = (
    "conn-teardown-close-timeout-terminating"
)

# Bounds every TaskQ-initiated graceful close (pools, dedicated conns,
# redis) on teardown and mid-run error paths. The bound is per-resource and
# exit stacks unwind sequentially, so the per-resource bound multiplies.
# See worst_case_teardown_tail() below for the modelled total and for why
# it is additive on top of the shutdown phase graces rather than inside
# them. WorkerSettings surfaces the consequence at startup
# (`shutdown-budget-exceeds-termination-grace`).
CLOSE_TIMEOUT_SECS: float = 5.0

# Total budget for one rate-limit composition's cancellation cleanup: settling
# an in-flight store acquire whose caller was cancelled plus rolling back every
# handle the composition already holds, one shared monotonic envelope (the
# ratelimit registry owns the split; see its _CleanupBudget). It matches the
# close bound so one wedged store cleanup cannot hold a shutdown open longer
# than a wedged close, and the worker's shutdown model counts it as its own
# additive term beside worst_case_teardown_tail() — a consumer cancelled
# mid-admission during the exit-stack unwind pays it sequentially after the
# grace phases, before the bounded closes.
RATE_LIMIT_CLEANUP_TIMEOUT_SECS: float = CLOSE_TIMEOUT_SECS

# Bounded closes that unwind sequentially on the worker's AsyncExitStack:
# up to 4 pools (dispatcher, heartbeat, worker, and the conditional
# per-slot transaction pool) + notify_conn + redis_client + the two
# credential providers (pg, redis) a provider-backed deployment resolves.
#
# The slot pool is conditional (it exists only when a loop-scope
# connection is registered and max_concurrency > 1), but this constant
# models the worst case, a deployment's SIGTERM budget must not be
# silently short one close timeout because its worker happens to run
# the per-slot path. The providers follow the same rule: a managed-
# identity deployment resolves at most one pg provider and one redis
# provider, and each is closed once, after every resource built through
# it (open_worker_deps pushes them first so they unwind last).
#
# Scope note: this models the boot-time stack. Workflow deps factories are
# declaration-dependent, so the bootstrap adds their per-app close timeouts
# to this base in its own startup budget warning rather than guessing a count
# here. Each credential reload
# pushes one more bounded close per factory-backed pool onto the same
# stack, so a worker that has rotated K times unwinds (this count + K)
# sequential closes, a pre-existing property of the reload
# registration pattern, shared by the role pools; size crash budgets on
# rotation-heavy deployments accordingly.
#
# The leader connection is deliberately not counted. orchestrate_shutdown
# closes and nulls it before the stack unwinds, so the stack's own
# leader guard sees None and skips -- and that close runs concurrently
# with the unwind rather than before it, because the orchestrator task is
# awaited outside the `async with open_worker_deps` block. Counting it
# would overstate the SIGTERM tail by one close.
#
# Caveat, sibling-crash path: when a sibling crash (not SIGTERM) tears
# the worker down (worker/_bootstrap.py's _guarded sets shutdown_event
# with no orchestrator), the early leader close never ran, so the exit
# stack's leader guard closes a TaskQ-owned leader conn sequentially
# too: 9 closes + publish drain ≈ 47s on that path (51s with isolated
# actors at the default 2s kill grace), not the 42s base modelled here.
# The startup warning's number understates the crash path by one close.
_SEQUENTIAL_BOUNDED_CLOSES: int = 8

# Bound on the trailing progress-publish drain (asyncio.wait timeout in the
# worker's teardown callback). Additive on top of the closes above.
PUBLISH_DRAIN_TIMEOUT_SECS: float = 2.0

# Default kill grace and headroom for closing the isolated sync-actor process
# pool concurrently before disarming the shutdown watchdog. The pool close
# establishes a single monotonic deadline of max(0.0, kill_grace) +
# ISOLATE_CLOSE_HEADROOM_SECS covering background respawn cancellation, the
# full configured SIGTERM-to-SIGKILL grace window, and bounded concurrent
# fallback reap + pipe/drain-task cleanup.
DEFAULT_ISOLATE_KILL_GRACE_SECS: float = 2.0
ISOLATE_CLOSE_HEADROOM_SECS: float = 2.0


def registry_has_isolated_actors(registry: Mapping[str, object] | None) -> bool:
    """Return ``True`` when any registered actor declares ``isolate=True``."""
    if not registry:
        return False
    return any(getattr(ref, "isolate", False) is True for ref in registry.values())


def isolated_pool_close_timeout(
    kill_grace: float = DEFAULT_ISOLATE_KILL_GRACE_SECS,
) -> float:
    """Single wall-clock envelope for closing the isolated process pool concurrently."""
    return max(0.0, kill_grace) + ISOLATE_CLOSE_HEADROOM_SECS


def worst_case_teardown_tail(
    close_timeout: float = CLOSE_TIMEOUT_SECS,
    *,
    has_isolated_actors: bool = False,
    isolate_kill_grace: float = DEFAULT_ISOLATE_KILL_GRACE_SECS,
) -> float:
    """Modelled worst-case teardown tail, in seconds, against a dead backend.

    This tail is strictly ADDITIVE on top of the shutdown phase graces
    (``cancellation_grace_period`` + ``cleanup_grace_period``): the phases
    run inside the worker's ``open_worker_deps`` context, and this tail is
    the exit-stack unwind (plus the isolated-pool concurrent teardown when
    ``has_isolated_actors=True``) that happens after they finish. A
    deployment whose pod grace is sized only from ``termination_grace_period``
    is therefore under-provisioned by this amount, and gets SIGKILLed
    mid-unwind -- truncating in-flight terminal writes so those jobs are
    recovered later by crash reclaim instead of finalizing cleanly.

    Only reachable against a genuinely dead or hung Postgres/Redis (or
    isolated child processes that ignore SIGTERM until SIGKILL); every close
    returns promptly in the normal case. Counts the conditional per-slot
    pool; ``has_isolated_actors`` is declaration-dependent (like workflow
    deps bindings), so base workers stay at 42s (87s total) while workers
    hosting ``@actor(isolate=True)`` add
    :func:`isolated_pool_close_timeout` (+4s at the default 2s kill grace ->
    46s tail, 91s total).

    Sibling-crash caveat: on the path where a sibling crash (not an
    orchestrated shutdown) tears the worker down, the orchestrator's
    early leader-conn close never ran and the exit stack's leader guard
    closes a TaskQ-owned leader conn sequentially as well, nine
    bounded closes, ~47s base (~51s with isolated actors at default grace),
    understated by one close in the modelled total.
    """
    base = _SEQUENTIAL_BOUNDED_CLOSES * close_timeout + PUBLISH_DRAIN_TIMEOUT_SECS
    if has_isolated_actors:
        return base + isolated_pool_close_timeout(isolate_kill_grace)
    return base


#: How long the terminate path waits for asyncpg's cancelled maintenance task.
#: The task is already cancelled and normally finishes in microseconds; the
#: bound only keeps a task that ignores cancellation from turning teardown
#: into an unbounded wait (the failure mode close_pool_bounded exists for).
_MAINTENANCE_DRAIN_TIMEOUT_SECS: float = 1.0


def worst_case_client_close_timeout(
    close_timeout: float = CLOSE_TIMEOUT_SECS, *, close_providers: bool = False
) -> float:
    """Modelled worst-case tail of the client's ``close()``, in seconds.

    ``close()`` runs two sequential phases, each bounded per resource, so a
    host that caps its lifespan below the total cancels teardown mid-flight.

    1. Resource drains, concurrently: the jobs client (with its Redis exit
       stack), the TaskQ-built Redis clients and retired generations, and the
       TaskQ-built pool. A hung pool close is terminated at ``close_timeout``
       and then drains the cancelled asyncpg maintenance task for up to
       ``_MAINTENANCE_DRAIN_TIMEOUT_SECS``, which makes the pool the longest
       leg at ``close_timeout + _MAINTENANCE_DRAIN_TIMEOUT_SECS``.
    2. Delegated provider drains, concurrently: every provider opted in with
       ``close_pg_provider`` / ``close_redis_provider``, each bounded by
       ``close_timeout``. One step however many were delegated, because they
       close together, and no step at all when none was opted in.

    So ``close_providers=True`` adds one ``close_timeout`` to phase one above.
    This models a dead or hung Postgres/Redis, where every bounded close runs
    to its deadline; a healthy backend returns far sooner. A caller-supplied
    ``pool`` is never closed, so a client that owns no pool models one second
    more than its close can spend.

    It is a model, not a wall-clock guarantee. Excluded: event-loop
    scheduling headroom, pre-publication cleanup of an in-flight scheduled
    rotation (stopping the rotation cancels an active ``reload_credentials()``;
    if cancelled before publication, reaping it awaits a bounded provisional
    pool close of up to one additional pool-close bound,
    ``close_timeout + _MAINTENANCE_DRAIN_TIMEOUT_SECS``, before phase one
    starts), a concurrent explicit ``reload_credentials()`` holding the reload
    lock, generator cleanup for active ``watch_reclaims()`` or ``stream()``
    iterators, coroutines that resist cancellation under ``asyncio.wait_for``,
    and a synchronous provider ``close()`` that outlives the await bounding it
    (``call_sync_or_async`` bounds the await, not the worker thread). Size
    a host's outer lifespan timeout at
    ``client.worst_case_close_timeout + headroom`` (adding one additional
    pool-close bound on deployments running scheduled rotation where a close
    can land mid-rotation).

    Raises ``TypeError`` when ``close_timeout`` is not a number or
    ``close_providers`` is not a ``bool``, and ``ValueError`` when
    ``close_timeout`` is not finite and positive.
    """
    if isinstance(close_timeout, bool) or not isinstance(close_timeout, int | float):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamically typed host call site can pass a bool or non-number; the annotation cannot enforce the boundary this guard exists for.
        raise TypeError(
            f"close_timeout must be a number of seconds, got {type(close_timeout).__name__}"
        )
    if not math.isfinite(close_timeout) or close_timeout <= 0:
        raise ValueError(
            f"close_timeout must be a finite, positive number of seconds, got {close_timeout!r}"
        )
    if not isinstance(close_providers, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime boundary guard; an untyped truthy value must not silently model a provider phase the client will not run.
        raise TypeError(f"close_providers must be a bool, got {type(close_providers).__name__}")
    if not close_providers:
        return close_timeout + _MAINTENANCE_DRAIN_TIMEOUT_SECS
    return (2.0 * close_timeout) + _MAINTENANCE_DRAIN_TIMEOUT_SECS


async def _drain_pool_maintenance(pool: "asyncpg.Pool") -> None:
    """Await the cancelled ``Pool._maintain_min_size`` task after ``terminate()``.

    asyncpg 0.32's ``Pool.terminate()`` cancels the maintained-floor
    background task but never awaits it, so the cancelled coroutine can still
    be pending when the loop closes (the suite's loop guard reports it, and a
    real shutdown can log "Task was destroyed but it is pending"). ``close()``
    does await it; this is the terminate path getting the same quiescence.
    Never raises: teardown keeps unwinding, and a task that ignores its
    cancellation must not turn a bounded close into an unbounded wait.
    """
    task: asyncio.Task[None] | None = getattr(
        pool, "_maintenance_task", None
    )  # Why: asyncpg exposes no public handle for the task; the attribute is the only way to await what terminate() cancelled.
    if task is None:
        return
    task.cancel()
    # ``asyncio.wait`` (not ``wait_for``): it returns at the timeout without
    # waiting for the cancellation to be observed, so a task that ignores
    # CancelledError cannot park teardown. The task keeps the cancellation
    # request; nothing here needs its outcome. Exception-only suppression: an
    # outer cancellation (a BaseException) must still unwind the teardown.
    with suppress(Exception):
        done, _pending = await asyncio.wait({task}, timeout=_MAINTENANCE_DRAIN_TIMEOUT_SECS)
        for settled in done:
            if settled.cancelled():
                continue
            # Retrieve any outcome so a maintenance failure does not surface
            # later as an unretrieved-exception warning.
            with suppress(Exception):
                settled.result()


async def close_pool_bounded(
    pool: "asyncpg.Pool", label: str, close_timeout: float, *, family: CloseEventFamily = "teardown"
) -> None:
    """Close a pool during final teardown, bounded by ``close_timeout``.

    never raises: on timeout the pool is *terminated*, ``close()`` waits
    for checked-out connections to be released, which a dead PG can block
    indefinitely (the CI chaos hang this helper exists to prevent), so
    ``terminate()`` kills them immediately. Any other error is logged and
    swallowed so teardown keeps unwinding. ``CancelledError`` (a
    ``BaseException``) is deliberately not caught, so outer cancellation
    still unwinds promptly. The reload path's ``_drain_old_pool`` in
    ``taskq.worker.deps`` delegates here with ``family="drain"``.

    ``family`` selects the structlog event family: the default
    ``pool-teardown-close-*`` marks final teardown and carries the
    ``close_timeout=`` field; ``family="drain"`` emits the reload path's
    ``pool-drain-*`` family (announced by ``pool-draining`` first) with the
    ``drain_timeout=`` field, so the teardown close bound stays
    distinguishable from the reload drain bound in log alerts. Event names
    are kept as literals in both branches so they remain grep-able.
    """
    if family == "drain":
        logger.info("pool-draining", pool=label, drain_timeout=close_timeout)
    try:
        await asyncio.wait_for(pool.close(), timeout=close_timeout)
    except TimeoutError:
        if family == "drain":
            logger.warning(
                "pool-drain-timeout-terminating", pool=label, drain_timeout=close_timeout
            )
        else:
            logger.warning(
                "pool-teardown-close-timeout-terminating", pool=label, close_timeout=close_timeout
            )
        with suppress(Exception):
            pool.terminate()
        await _drain_pool_maintenance(pool)
    except Exception as exc:
        if family == "drain":
            logger.warning("pool-drain-error", pool=label, error=repr(exc))
        else:
            logger.warning("pool-teardown-close-error", pool=label, error=repr(exc))


def log_conn_timeout_terminating(
    label: str,
    timeout: float,
    *,
    family: CloseEventFamily = "teardown",
    phase: CloseTimeoutPhase = "close",
) -> None:
    """Emit the family-scoped timeout-termination warning with the expired bound.

    ``phase="drain"`` records ``drain_timeout=timeout`` when an in-flight wire
    operation did not go quiet before the drain grace expired (so ``close()``
    was never attempted). ``phase="close"`` records ``close_timeout=timeout``
    for ``mid_run`` and ``teardown`` families (and ``drain_timeout=timeout``
    for ``family="drain"``).
    """
    if family == "drain":
        logger.warning(
            CONN_DRAIN_TIMEOUT_TERMINATING_EVENT,
            label=label,
            phase=phase,
            drain_timeout=timeout,
        )
        return
    event = (
        CONN_CLOSE_TIMEOUT_TERMINATING_EVENT
        if family == "mid_run"
        else CONN_TEARDOWN_CLOSE_TIMEOUT_TERMINATING_EVENT
    )
    if phase == "drain":
        logger.warning(event, label=label, phase="drain", drain_timeout=timeout)
    else:
        logger.warning(event, label=label, phase="close", close_timeout=timeout)


async def close_conn_bounded(
    conn: "asyncpg.Connection",
    label: str,
    close_timeout: float,
    *,
    family: CloseEventFamily = "teardown",
) -> None:
    """Close a dedicated connection, bounded by ``close_timeout``.

    Same never-raise contract as :func:`close_pool_bounded`: timeout →
    warning log + ``terminate()``; any other error → warning log only.
    ``CancelledError`` propagates. The reload path's ``_drain_old_conn``
    in ``taskq.worker.deps`` delegates here with ``family="drain"``.

    ``family`` selects the structlog event family: the default
    ``conn-teardown-close-*`` family marks final teardown (where a dead PG
    at shutdown is expected-ish); ``family="mid_run"`` (leader watchdog/
    election, notify reconnect, isolate-self) emits the ``conn-close-*``
    family so an unexpected mid-run close timeout , worker alive, conn so
    dead that even close() hung, stays distinguishable in log alerts;
    ``family="drain"`` emits the reload path's ``conn-drain-*`` family with
    the ``drain_timeout=`` field. Event names are defined as constants in this
    module so callers share one source of truth.
    """
    try:
        await asyncio.wait_for(conn.close(), timeout=close_timeout)
    except TimeoutError:
        log_conn_timeout_terminating(label, close_timeout, family=family, phase="close")
        with suppress(Exception):
            conn.terminate()
    except Exception as exc:
        if family == "drain":
            logger.warning("conn-drain-error", label=label, error=repr(exc))
        elif family == "mid_run":
            logger.warning("conn-close-error", label=label, error=repr(exc))
        else:
            logger.warning("conn-teardown-close-error", label=label, error=repr(exc))


class _AsyncCloseable(Protocol):
    """Structural boundary for Redis resources: an async ``aclose()``.

    Covers ``redis.asyncio.Redis`` clients and ``redis.asyncio.client.PubSub``
    (pub/sub closes are bounded by the same helper) without a runtime import
    of the optional ``[redis]`` extra, this module must stay a leaf.
    """

    async def aclose(self) -> None: ...


async def close_redis_bounded(client: _AsyncCloseable, label: str, close_timeout: float) -> None:
    """Close a Redis client/pubsub during teardown, bounded by ``close_timeout``.

     On timeout log-and-continue (Redis has no ``terminate()``); any other
     error is logged and swallowed so teardown keeps unwinding. Never raises
    , ``CancelledError`` (a ``BaseException``) still propagates. ``label``
     identifies which resource hung/errored and is carried on both log
     events, matching the pool/conn siblings' ``resource, label, timeout``
     signature order.
    """
    try:
        await asyncio.wait_for(client.aclose(), timeout=close_timeout)
    except TimeoutError:
        logger.warning("redis-teardown-close-timeout", label=label, close_timeout=close_timeout)
    except Exception as exc:
        logger.warning("redis-teardown-close-error", label=label, error=repr(exc))


_OFFLOAD_IN_FLIGHT: ContextVar[list[bool] | None] = ContextVar(
    "_taskq_close_offload_in_flight", default=None
)


def _resolve_release_callable(resource: object) -> Callable[[], object] | None:
    """Return callable ``aclose``, falling back to callable ``close``, or ``None``."""
    release: object = getattr(resource, "aclose", None)
    if not callable(release):
        release = getattr(resource, "close", None)
    if not callable(release):
        return None
    return release


async def call_sync_or_async[**P, R](
    fn: Callable[P, Awaitable[R] | R], *args: P.args, **kwargs: P.kwargs
) -> R:
    """Invoke *fn* inline when it is a coroutine function, otherwise offload it.

    Non-coroutine callables run on the default executor via
    :func:`asyncio.to_thread` so blocking work never stalls the event loop;
    any awaitable returned by a sync wrapper is then awaited on the event loop.

    An enclosing timeout or cancellation bounds the ``await``, not an in-flight
    synchronous worker-thread call, which may outlive the timeout and delay
    default-executor or process shutdown.
    """
    if inspect.iscoroutinefunction(fn):
        return await fn(*args, **kwargs)
    offload_state = _OFFLOAD_IN_FLIGHT.get()
    if offload_state is not None:
        offload_state[0] = True
    try:
        result = await asyncio.to_thread(fn, *args, **kwargs)
    except Exception:
        if offload_state is not None:
            offload_state[0] = False
        raise
    if offload_state is not None:
        offload_state[0] = False
    if inspect.isawaitable(result):
        return await result  # type: ignore[no-any-return]  # Why: inspect.isawaitable narrows to Awaitable[Any] in typeshed; R is preserved from fn's return union.
    return result  # type: ignore[return-value]  # Why: narrowed non-awaitable branch of Awaitable[R] | R.


async def close_sync_or_async(resource: object) -> None:
    """Release *resource* through callable ``aclose`` or ``close``, sync or async.

    Prefers callable ``aclose`` and falls back to callable ``close``; returns
    without touching an executor when neither is callable. Non-coroutine
    callables are offloaded via :func:`call_sync_or_async` so blocking teardown
    never stalls the event loop, and any returned awaitable is awaited on the
    event loop.

    An enclosing timeout or cancellation bounds the ``await``, not an in-flight
    synchronous worker-thread call, which may outlive the timeout and delay
    default-executor or process shutdown.
    """
    release = _resolve_release_callable(resource)
    if release is None:
        return
    await call_sync_or_async(release)


async def close_provider_bounded(provider: object, label: str, close_timeout: float) -> None:
    """Close a credential provider during teardown, bounded by ``close_timeout``.

    Prefers a callable ``aclose`` and falls back to a callable ``close``; a
    provider with neither (a token signer, a caller-owned Vault client) has
    nothing to release and is left alone without touching an executor.
    Coroutine functions run inline on the event loop; non-coroutine callables
    are offloaded to a worker thread via :func:`asyncio.to_thread` and any
    returned awaitable is awaited on the event loop.

    Same log-and-continue contract as :func:`close_redis_bounded`: never
    raises, a failing or hung close is reported and teardown keeps unwinding.
    ``close_timeout`` bounds the ``await``, not an in-flight synchronous
    worker-thread call: when a synchronous release outlives the deadline,
    ``provider-teardown-close-timeout`` carries ``offloaded=True`` (versus
    ``offloaded=False`` when an async coroutine was cancelled) to signal that
    the background thread may still be running and delay default-executor or
    process shutdown.
    """
    release = _resolve_release_callable(provider)
    if release is None:
        return
    offload_state = [False]
    token = _OFFLOAD_IN_FLIGHT.set(offload_state)
    try:
        await asyncio.wait_for(call_sync_or_async(release), timeout=close_timeout)
    except TimeoutError:
        logger.warning(
            "provider-teardown-close-timeout",
            label=label,
            close_timeout=close_timeout,
            offloaded=offload_state[0],
        )
    except Exception as exc:
        logger.warning("provider-teardown-close-error", label=label, error=repr(exc))
    finally:
        _OFFLOAD_IN_FLIGHT.reset(token)

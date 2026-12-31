"""Cron scheduling types, decorator, and helpers.

Public surface: :class:`CronScheduleSpec`, :class:`ScheduleRecord`,
:class:`ScheduleHandle`, :func:`cron` decorator, and helper functions
``compute_next_fire_after`` and ``resolve_payload`` that are shared by
downstream modules (schedule CRUD, cron loop, admin ops).
"""

import asyncio
import contextlib
import functools
import importlib
import inspect
import queue
import threading
from collections.abc import Awaitable, Callable
from concurrent.futures import Executor, Future
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast, get_args, overload
from uuid import UUID
from zoneinfo import ZoneInfo

from pydantic import BaseModel

from taskq._json import check_no_nul_str, loads
from taskq._reaper import reap_cancelled_child
from taskq._validation import validate_actor_payload
from taskq.actor import ActorRef
from taskq.backend._protocol import (
    CRON_OVERLAPS,
    DST_STRATEGIES,
    Backend,
    CronOverlap,
    CronScheduleOwner,
    DstStrategy,
    IdentityKey,
    ScheduleConvergenceResult,
    ScheduleDisabledBy,
    ScheduleRecord,
    ScheduleUpdateArgs,
    validate_cron_expr,
    validate_cron_overlap,
    validate_cron_owner,
    validate_timezone,
)
from taskq.constants import DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT
from taskq.exceptions import SystemExitCarrierError
from taskq.obs import get_logger

__all__ = [
    "CRON_OVERLAPS",
    "DST_STRATEGIES",
    "CronDefinitionOwner",
    "CronOverlap",
    "CronScheduleOwner",
    "CronScheduleSpec",
    "DstStrategy",
    "PayloadFactoryCallable",
    "ScheduleConvergenceResult",
    "ScheduleDisabledBy",
    "ScheduleHandle",
    "ScheduleRecord",
    "compute_next_fire_after",
    "cron",
    "resolve_payload",
    "validate_cron_overlap",
]

type CronDefinitionOwner = Literal["operator", "code"]

type PayloadFactoryCallable = Callable[
    [], BaseModel | dict[str, Any] | Awaitable[BaseModel | dict[str, Any]]
]
"""A zero-argument payload factory passed inline instead of as a dotted path.

Only a module-level function can be serialised into the schedule's
``payload_factory`` column, and the worker re-imports it by that path: the
callable itself is never stored. The factory may return a payload directly
or an awaitable of one, mirroring :func:`resolve_payload`'s two phases.

This erased alias matches string-actor schedules. Typed ``ActorRef[P, ...]``
overloads check the factory return type directly against ``P``
(``Callable[[], P | Awaitable[P]]``), so annotate factories passed to typed
actor refs with their concrete payload model rather than this alias.
"""

_CRON_DEFINITION_OWNERS: Final[frozenset[str]] = frozenset(get_args(CronDefinitionOwner.__value__))

_log = get_logger(__name__)

_factory_cache: dict[str, Callable[[], Any]] = {}
# Why: factory return type is erased here; resolve_payload re-types the result


def _resolve_factory(dotted_path: str) -> Callable[[], Any]:
    # pyright: ignore[reportReturnType]  # Why: factory return is erased; re-typed in resolve_payload
    """Resolve a dotted path string to a callable.

    Uses ``importlib.import_module`` + ``getattr``. Results are cached in
    ``_factory_cache``.  Raises ``ImportError`` or ``AttributeError`` on
    failure, the caller increments ``consecutive_failures`` and may
    auto-disable the schedule.
    """
    if dotted_path in _factory_cache:
        return _factory_cache[dotted_path]
    module_path, _, attr = dotted_path.rpartition(".")
    if not module_path:
        raise ImportError(f"Invalid dotted path: {dotted_path!r}")
    module = importlib.import_module(module_path)
    factory = getattr(module, attr)
    _factory_cache[dotted_path] = factory
    return factory


def _resolve_payload_factory_path(
    payload_factory: str | Callable[..., Any] | None,
) -> str | None:
    """Resolve a payload-factory declaration to the dotted path a schedule stores.

    A string is already that path, checked for NULs because PostgreSQL
    cannot store them in a ``text`` column. A callable is only accepted
    when the worker can import it back by name from its module, so a
    lambda, a closure, a bound method, or a callable instance is rejected
    rather than stored as a path that fails to import at fire time. The
    module attribute is compared for identity without calling the factory,
    so a slow or coroutine factory body never runs at declaration time.

    Raises:
        ValueError: the callable is not a module-level function, or the
            module attribute with that name is a different object.
        ImportError: the callable's module cannot be imported.
    """
    if payload_factory is None:
        return None
    if isinstance(payload_factory, str):
        check_no_nul_str(payload_factory, what="payload_factory")
        return payload_factory
    if inspect.ismethod(payload_factory):
        raise ValueError(
            f"payload_factory {payload_factory.__qualname__!r} is a bound method; "
            "pass a module-level function or its dotted path so the worker can "
            "import it by name"
        )
    if not inspect.isfunction(payload_factory):
        raise ValueError(
            "payload_factory must be a dotted path string or a module-level "
            f"function, got {type(payload_factory).__name__}; callable instances "
            "cannot be imported by name"
        )
    name = payload_factory.__name__
    if name == "<lambda>":
        raise ValueError(
            "payload_factory is a lambda; define a named module-level function "
            "or pass its dotted path so the worker can import it by name"
        )
    if payload_factory.__qualname__ != name:
        raise ValueError(
            f"payload_factory {payload_factory.__qualname__!r} is not a module-level "
            "function; a nested function, closure, or class member cannot be "
            "imported by name"
        )
    module_name = payload_factory.__module__
    if not module_name or module_name == "__main__":
        raise ValueError(
            f"payload_factory {name!r} is defined in {module_name!r}; "
            "define it in an importable module (not '__main__') or pass its "
            "dotted path so the worker can import it by name"
        )
    module = importlib.import_module(module_name)
    if getattr(module, name, None) is not payload_factory:
        raise ValueError(
            f"payload_factory {module_name}.{name} is not a "
            "module-level function under that name; define it there or pass "
            "its dotted path string"
        )
    path = f"{module_name}.{name}"
    check_no_nul_str(path, what="payload_factory")
    return path


_FACTORY_POOL_SIZE: Final = 4
"""Worker cap on the payload-factory executor.

The per-factory deadline bounds how long a tick WAITS, not how long a
sync factory runs: a cut-off call stays parked on its thread until the
factory itself returns, which a truly hung one never does.  Cron ticks
forever, so a permanently hung schedule strands one thread per fire.
A private, capped pool turns that unbounded leak into a bounded one and
keeps it off the loop's default executor, where sync actor bodies run:
sharing that pool would let one stuck schedule consume the worker's own
execution capacity until unrelated actors have no thread left, and would
let a busy fleet of sync actors starve an instantaneous factory past its
deadline while the tick holds the cron advisory lock.

The cap alone is not the whole defence: a running thread cannot be
recalled, so enough concurrently-hung schedules (or one hung schedule
whose ``cron_auto_disable_threshold`` an operator raised past the pool
size) strand every worker and would starve healthy factories for the
process's life. The submit path therefore retires a generation whose
every thread is stranded on work its waiter already abandoned, see
:func:`_submit_factory_call`, which is also why no upper-bound validation
on the threshold is needed: saturation self-heals regardless of how it
was reached, up to :data:`_FACTORY_POOL_RESIDUE_LIMIT`.
"""

_FACTORY_POOL_PENDING_LIMIT: Final = 64
"""Calls that may wait for a payload-factory thread at once.

Admission is bounded so a burst of slow factories cannot queue unbounded
work behind threads that may never free: a call that finds the queue full
fails immediately with a named error instead of waiting out its own
deadline in a queue nobody drains. The real submitters are the cron tick,
which resolves one schedule's factory at a time, and admin "run now"
requests, so 64 concurrent waiters is far above any real load. It must
stay at or above :data:`_FACTORY_POOL_SIZE`, because retirement wakes each
idle worker with one sentinel on this bounded queue.
"""

_FACTORY_POOL_RESIDUE_LIMIT: Final = 16
"""Process-wide ceiling on abandoned payload-factory calls.

Each abandoned call is one thread parked in a factory that has not
returned, the one resource a retired generation cannot reclaim. A new
generation is created only while the process still has room for it to
strand completely, so pathological repetition stops at this many parked
threads and the submit path fails loudly instead of spawning generation
after generation. A hung factory that eventually returns releases its
slot, so a transient burst of hangs heals on its own.
"""


class CronFactoryPoolRefusedError(RuntimeError):
    """Raised when the payload-factory pool refused a call without running it.

    Subclasses ``RuntimeError`` so callers catching ``RuntimeError`` keep
    working, while the cron tick can route shared pool saturation or queue-full
    refusals through its no-strike deferral path without catching factory-raised
    ``RuntimeError`` instances.
    """


type _WorkItem = tuple[Future[Any], Callable[[], Any]]
"""One queued call: the future its waiter awaits, and the bound callable
that runs it on a worker thread."""


class _DaemonFactoryExecutor(Executor):
    """Bounded payload-factory executor whose worker threads are daemons.

    ``concurrent.futures.ThreadPoolExecutor`` cannot serve this: its workers
    are non-daemon, and ``concurrent.futures.thread._python_exit`` joins every
    one of them at interpreter shutdown. A factory blocked forever in user
    code or in uninterruptible I/O therefore outlives the deadline that cut
    its waiter and hangs process exit with it, which for a worker means its
    SIGTERM shutdown overruns whatever budget the supervisor allowed. Daemon
    workers are abandoned by the interpreter instead, the only honest outcome
    for a thread parked in code nothing can interrupt.

    Queue insertion is bounded (*pending_limit* queued calls) and non-blocking,
    so a saturated pool refuses instead of parking the event loop on a put.
    Retiring a generation
    (``shutdown``) refuses new calls immediately, lets already-queued calls
    run, and wakes every worker so it exits once the queue drains.

    Queue admission and the retired flag share one lock, so a call is either
    admitted to an open generation or refused: it can never land in a
    generation that has already handed its workers their exit sentinels.
    """

    def __init__(
        self,
        *,
        max_workers: int,
        pending_limit: int,
        thread_name_prefix: str,
    ) -> None:
        if pending_limit < max_workers:
            raise ValueError(
                f"pending_limit ({pending_limit}) must be at least max_workers "
                f"({max_workers}): retirement wakes each idle worker with one "
                "sentinel on the bounded queue, so all of them must fit at once"
            )
        self._max_workers = max_workers
        self._pending_limit = pending_limit
        self._thread_name_prefix = thread_name_prefix
        self._work_queue: queue.Queue[_WorkItem | None] = queue.Queue(maxsize=pending_limit)
        self._lock = threading.Lock()
        self._closed = False
        self._threads: list[threading.Thread] = []

    def submit[T](self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> Future[T]:
        """Queue ``fn(*args, **kwargs)`` for a worker thread.

        Raises:
            CronFactoryPoolRefusedError: this generation is retired,
                *pending_limit* calls already wait for a thread, or a worker
                cannot be started. The refusal is reported to the caller
                instead of blocking it, and the call never ran.
        """
        future: Future[T] = Future()
        item: _WorkItem = (future, functools.partial(fn, *args, **kwargs))
        with self._lock:
            if self._closed:
                raise CronFactoryPoolRefusedError(
                    "the payload factory pool generation is retired: its threads "
                    "were stranded on calls their waiters abandoned, so a newer "
                    "generation owns all further work"
                )
            if len(self._threads) < self._max_workers:
                # Start before admission: a failed start must not leave this
                # call queued to run after its caller sees the error.
                self._start_worker_locked()
            try:
                self._work_queue.put_nowait(item)
            except queue.Full as exc:
                raise CronFactoryPoolRefusedError(
                    "the payload factory pool queue is full: "
                    f"{self._pending_limit} calls already wait for a thread the "
                    "factories ahead of them have not returned"
                ) from exc
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Retire this generation: refuse new calls and let workers exit.

        Queued calls are left to run; their waiters hold their own per-factory
        deadlines, and cancelling them here would inject an exception shape a
        cron tick does not otherwise handle. Hence *cancel_futures* is
        unsupported rather than silently ignored.

        *wait* joins the workers. Retiring a stranded factory pool never
        waits: the generation is retired precisely because a thread may be
        parked in a factory that will not return, and waiting for that is the
        hang this executor exists to avoid.
        """
        if cancel_futures:
            raise NotImplementedError(
                "retiring a factory pool drains queued calls instead of "
                "cancelling them: their waiters hold per-factory deadlines"
            )
        with self._lock:
            threads = list(self._threads)
            self._closed = True
            for _ in threads:
                try:
                    self._work_queue.put_nowait(None)
                except queue.Full:
                    # The queue is full of calls no worker has reached yet, so
                    # every worker is busy or runnable with one of them and
                    # exits through _next_work_item's closed check once the
                    # queue drains. Only an idle worker needs a sentinel, and
                    # an idle worker means the queue was empty here, where the
                    # pending limit leaves room for one sentinel per worker.
                    break
        if wait:
            for thread in threads:
                thread.join()

    def _start_worker_locked(self) -> None:
        thread = threading.Thread(
            target=self._worker,
            name=f"{self._thread_name_prefix}-{len(self._threads)}",
            daemon=True,
        )
        try:
            thread.start()
        except (RuntimeError, OSError) as exc:
            raise CronFactoryPoolRefusedError(
                f"the payload factory pool could not start a worker thread: {exc}"
            ) from exc
        self._threads.append(thread)

    def _worker(self) -> None:
        """Serve queued calls until this generation is retired.

        A factory's exception rides the future instead of escaping: an
        escaping ``BaseException`` would kill this worker for the process's
        life. ``resolve_payload`` is the seam that converts a factory's
        ``SystemExit``; every other signal reaches its waiter unchanged.
        """
        while True:
            item = self._next_work_item()
            if item is None:
                return
            future, work = item
            result: object = None
            try:
                if not future.set_running_or_notify_cancel():
                    # The waiter gave up while this call was still queued (its
                    # deadline cut it, or it was cancelled). Run nothing: a call
                    # nobody waits for must never enter user code, and must never
                    # occupy a thread a waiting call could have had.
                    continue
                try:
                    result = work()
                except BaseException as exc:  # Why: attached to the future, never re-raised, so the worker survives a factory's SystemExit.
                    future.set_exception(exc)
                else:
                    future.set_result(result)
            finally:
                # Do not carry the last call or its result into a blocking queue wait.
                del future, work, item, result

    def _next_work_item(self) -> _WorkItem | None:
        """The next queued call, or None once this generation is retired.

        The non-blocking check is what lets a retired worker exit even when
        ``shutdown`` could not enqueue a sentinel: a full queue means every
        worker is busy or runnable with one of those calls, so once they drain
        it the check finds the generation closed and empty and returns.
        """
        try:
            return self._work_queue.get_nowait()
        except queue.Empty:
            if self._is_closed():
                return None
            return self._work_queue.get()

    def _is_closed(self) -> bool:
        with self._lock:
            return self._closed


class _FactoryCall:
    """One submitted payload-factory call and where it stands.

    ``pool`` names the generation the call was admitted to, so residue can be
    counted per generation and across the process. ``waiter_gone`` records
    that the awaiting side stopped waiting: the waiter can leave in the
    instant after the worker claims the call and before
    :func:`_run_factory_call` publishes it as running, and a call that only
    reaches a thread after its waiter gave up is residue from its first
    instruction.
    """

    __slots__ = ("pool", "waiter_gone")

    def __init__(self, pool: _DaemonFactoryExecutor) -> None:
        self.pool = pool
        self.waiter_gone = False


_factory_pool: _DaemonFactoryExecutor | None = None
_factory_pool_generations = 0
_factory_pool_lock = threading.Lock()
"""Guards the live generation, its replacement, and the call registries.

The payload-factory pool is process-global: the cron tick and the admin
"run now" action share it, so a hung factory can only ever hold one
process's worth of threads. Every mutation of that shared state happens
under this lock. The executor's own lock is a leaf taken only for its queue
admission and never held while this one is acquired elsewhere, so the two
cannot deadlock.
"""

_live_factory_calls: set[_FactoryCall] = set()
"""Admitted calls until their future completes, whether queued or running."""

_running_factory_calls: set[_FactoryCall] = set()
"""Calls holding a factory thread right now, parked ones included."""

_abandoned_factory_calls: set[_FactoryCall] = set()
"""Calls parked on a factory thread whose waiter already gave up.

These are the threads a retired generation can never reclaim: the process's
residue, and what :data:`_FACTORY_POOL_RESIDUE_LIMIT` bounds.
"""


def _new_factory_pool() -> _DaemonFactoryExecutor:
    """A fresh payload-factory generation. Caller holds ``_factory_pool_lock``."""
    global _factory_pool_generations
    _factory_pool_generations += 1
    return _DaemonFactoryExecutor(
        max_workers=_FACTORY_POOL_SIZE,
        pending_limit=_FACTORY_POOL_PENDING_LIMIT,
        # The generation number in the thread name is what tells a stack dump
        # of hung factories apart: the newest generation is the one still
        # accepting work.
        thread_name_prefix=f"taskq-cron-factory-{_factory_pool_generations}",
    )


def _running_call_count(pool: _DaemonFactoryExecutor) -> int:
    """Calls holding a thread of *pool* right now. Caller holds the lock."""
    return sum(1 for call in _running_factory_calls if call.pool is pool)


def _abandoned_call_count(pool: _DaemonFactoryExecutor | None = None) -> int:
    """Calls parked on an abandoned thread of *pool*, or of the whole process
    when *pool* is None. Caller holds ``_factory_pool_lock``."""
    return sum(1 for call in _abandoned_factory_calls if pool is None or call.pool is pool)


def _potential_factory_thread_count(extra_pool: _DaemonFactoryExecutor | None = None) -> int:
    """Threads that live calls can occupy, including one call to *extra_pool*.

    A generation can run at most four calls, but its queued live calls can
    replace completed ones and become residue later. Charging min(live, four)
    per generation therefore bounds future occupancy without bounding the
    queue itself. Caller holds ``_factory_pool_lock``.
    """
    by_pool: dict[_DaemonFactoryExecutor, int] = {}
    for call in _live_factory_calls:
        by_pool[call.pool] = by_pool.get(call.pool, 0) + 1
    if extra_pool is not None:
        by_pool[extra_pool] = by_pool.get(extra_pool, 0) + 1
    return sum(min(count, _FACTORY_POOL_SIZE) for count in by_pool.values())


def _finish_factory_call(call: _FactoryCall, _future: Future[Any]) -> None:
    """Release the call's process-wide occupancy allowance when it settles."""
    with _factory_pool_lock:
        _live_factory_calls.discard(call)


def _run_factory_call(call: _FactoryCall, factory: Callable[[], Any]) -> Any:
    """Run *factory* on a pool thread, maintaining the residue accounting.

    Runs inside the pool thread. The waiter's abandoned branch and this
    start path are serialized by ``_factory_pool_lock``, so exactly one of
    them counts a call as residue: this one when the call was a thread-less
    queued item whose waiter left (``waiter_gone``), the waiter when the call
    was already running.
    """
    with _factory_pool_lock:
        _running_factory_calls.add(call)
        if call.waiter_gone:
            _abandoned_factory_calls.add(call)
    try:
        return factory()
    finally:
        with _factory_pool_lock:
            _running_factory_calls.discard(call)
            _abandoned_factory_calls.discard(call)


def _submit_factory_call(
    factory: Callable[[], Any], *, name: str
) -> tuple[_FactoryCall, Future[Any]]:
    """Admit one sync factory call to the live payload-factory generation.

    Lazy so a process that registers no factory-backed schedule, the common
    case, never pays for the threads.

    Retirement fires when every thread of the live generation is parked on a
    call its waiter abandoned: that generation can never serve new work, so
    new work gets a fresh generation instead of queueing behind residue for
    the rest of the process's life. The retired generation is closed in the
    same critical section that swaps it, so a concurrent submit lands either
    in the old generation before it closes or in the new one, never in a
    generation that already handed its workers their exit sentinels. Its
    parked threads cannot be waited for; they leave when their factories
    return.

    Args:
        factory: the resolved zero-argument factory.
        name: the factory's dotted path, included in the residue-ceiling
            refusal recorded against the schedule.

    Raises:
        CronFactoryPoolRefusedError: the live generation's queue is full, a
            worker thread could not be started, or admitting the call could let
            live and abandoned calls exceed :data:`_FACTORY_POOL_RESIDUE_LIMIT`
            factory threads. Either way the factory never ran.
    """
    retired: _DaemonFactoryExecutor | None = None
    retired_occupied = 0
    retired_abandoned = 0
    global _factory_pool

    with _factory_pool_lock:
        pool = _factory_pool
        if pool is None:
            pool = _factory_pool = _new_factory_pool()
        elif _abandoned_call_count(pool) >= _FACTORY_POOL_SIZE:
            # Every thread of the live generation is parked on work nobody
            # waits for, so it can never serve new work. A replacement adds
            # one potential thread; live calls in older generations count too,
            # because their waiters can abandon them after this swap.
            potential = _potential_factory_thread_count() + 1
            if potential > _FACTORY_POOL_RESIDUE_LIMIT:
                raise CronFactoryPoolRefusedError(
                    f"cron payload factory {name!r} was not started: "
                    f"{potential - 1} of the {_FACTORY_POOL_RESIDUE_LIMIT} "
                    "factory-thread slots are already occupied or reserved by "
                    "live calls, so the pool residue ceiling refused a "
                    "replacement generation"
                )
            retired = pool
            retired_occupied = _running_call_count(pool)
            retired_abandoned = _abandoned_call_count(pool)
            pool = _factory_pool = _new_factory_pool()
            # Non-blocking close, inside the swap: a parked factory thread
            # cannot be joined, and the idle ones exit on the retire sentinels.
            retired.shutdown(wait=False)
        potential = _potential_factory_thread_count(pool)
        if potential > _FACTORY_POOL_RESIDUE_LIMIT:
            raise CronFactoryPoolRefusedError(
                f"cron payload factory {name!r} was not started: admitting it "
                f"would reserve {potential} of the {_FACTORY_POOL_RESIDUE_LIMIT} "
                "factory threads this process may abandon, so the pool residue "
                "ceiling refused the call"
            )
        call = _FactoryCall(pool)
        future = pool.submit(_run_factory_call, call, factory)
        _live_factory_calls.add(call)
        # Lock invariant: _finish_factory_call reacquires _factory_pool_lock, so
        # registering it under the lock is only deadlock-free because
        # _run_factory_call must acquire this same lock before settling the
        # future and no external caller holds the future yet to cancel it.
        future.add_done_callback(functools.partial(_finish_factory_call, call))
    if retired is not None:
        _log.warning(
            "cron-factory-pool-saturated-retired",
            kind="cron_factory_pool_saturated_retired",
            pool_size=_FACTORY_POOL_SIZE,
            occupied=retired_occupied,
            abandoned=retired_abandoned,
        )
    return call, future


def _loop_clock() -> float:
    """The clock a payload factory's budget is measured on.

    A factory runs under whichever deadline its caller armed on the running
    loop's clock (the cron tick's whole-tick scope, a request handler's own
    bound), so reading this one function keeps a factory's remaining budget in
    the same domain as the deadline that will cancel that caller, which
    ``time.monotonic`` is not on a non-default loop.
    """
    return asyncio.get_running_loop().time()


def _reclaim_unawaited(result: object) -> None:
    """Take back a factory result nobody will ever await.

    A sync factory may return a coroutine (the published contract), and the
    caller can leave before it arrives.  An unawaited coroutine holds its frame
    and makes Python report ``coroutine ... was never awaited`` against a
    factory that only did what its contract allows, so it is closed the moment
    it is known to be orphaned.  Closing an unstarted coroutine throws
    ``GeneratorExit`` into it and touches no event loop, so this is safe from
    the worker thread that completes an abandoned call.

    A Task or Future result owns work that is already running on a loop:
    dropping it would leave that work alive behind the timeout or
    cancellation the waiter already received, outside the one budget the
    factory was granted.  It is therefore cancelled on the loop that owns
    it, because ``Future.cancel`` is not thread-safe and this runs on the
    worker thread.  A result whose owning loop is already closed can be
    scheduled nowhere, and its loop's pending tasks die with that loop, so
    the reclaim is complete either way.
    """
    if inspect.iscoroutine(result):
        result.close()
    elif isinstance(result, asyncio.Future):
        # The owning loop being closed is not an error to surface: nothing
        # can be scheduled on it, and its pending tasks already die with it.
        with contextlib.suppress(RuntimeError):
            result.get_loop().call_soon_threadsafe(result.cancel)


def _reclaim_abandoned_result(future: Future[object]) -> None:
    """Done-callback for a payload-factory call whose waiter already left.

    The call keeps running on its worker thread after the deadline cut its
    waiter, and it may still return a coroutine nothing will attend to or a
    Task nobody will wait for; this reclaims that result as it arrives
    instead of leaving it running (or retaining its frame) until the garbage
    collector reaches the abandoned future.
    """
    if future.cancelled() or future.exception() is not None:
        return
    _reclaim_unawaited(future.result())


async def _await_factory_bounded(
    payload_factory: str,
    work: Awaitable[object],
    *,
    deadline_at: float,
    budget_s: float,
) -> object:
    """Await one phase of a payload factory under the factory's deadline.

    *deadline_at* is the factory's single absolute deadline on
    :func:`_loop_clock`'s clock and *budget_s* the budget behind it, shared
    by both phases of the factory: a call that spends part of its budget
    leaves only the remainder for the awaitable it returns, so the pair can
    never consume twice what the caller granted.  The cron tick passes its
    ``cron_payload_factory_timeout`` setting already clamped to what is left
    of its whole-tick budget, so a per-factory budget can never silently
    exceed it (the leader's whole-tick ``asyncio.timeout`` would then cancel
    mid-factory, losing the named per-schedule failure this path exists to
    record).

    A timeout raises ``TimeoutError`` naming the factory's dotted path and
    its budget: the schedule's error text is the only place an operator sees
    WHICH factory hung.  A factory that fails with its own ``TimeoutError``
    reason keeps that reason, "pool exhausted" is the diagnosis, "hung for
    5s" would be a lie.  The type stays ``TimeoutError`` so every
    classification and catch site downstream is unchanged.

    An exhausted budget refuses to await the factory's result, so that
    result is reclaimed instead of dropped: a returned coroutine is closed,
    and a returned Task or Future is cancelled with its cancellation
    awaited to land, the same settling ``asyncio.wait_for`` would have
    done, so no factory work outlives the grant that just ran out.
    """
    remaining = deadline_at - _loop_clock()
    if remaining <= 0:
        # The earlier phase spent the budget, so nothing may be awaited now:
        # a returned coroutine is closed (or Python reports it as never
        # awaited), and a returned Task or Future is cancelled with the
        # cancellation awaited to land, so no work outlives the grant.
        if isinstance(work, asyncio.Future):
            work.cancel()
            # A result that already failed on its own is discarded (the await
            # also retrieves it, so it is never reported as an unretrieved
            # exception): the spent budget is the diagnosis this branch
            # exists to raise.
            with contextlib.suppress(Exception):
                await reap_cancelled_child(work)
        else:
            _reclaim_unawaited(work)
        raise TimeoutError(
            f"cron payload factory {payload_factory!r} timed out after {budget_s:g}s: "
            "its whole budget was spent before this phase could run"
        )
    try:
        return await asyncio.wait_for(work, timeout=remaining)
    except TimeoutError as exc:
        reason = str(exc)
        if reason:
            raise TimeoutError(f"cron payload factory {payload_factory!r}: {reason}") from exc
        raise TimeoutError(
            f"cron payload factory {payload_factory!r} timed out after {budget_s:g}s"
        ) from exc


async def resolve_payload(
    payload_factory: str | None,
    raw_metadata: object,
    *,
    timeout_s: float | None = None,
) -> dict[str, object]:
    """Resolve payload from a factory dotted path or static metadata.

    If *payload_factory* is set, resolves the dotted path via
    :func:`_resolve_factory` and calls it.  A coroutine FUNCTION is called
    directly on the loop: the call only constructs a coroutine object and
    cannot block, so routing it through a thread buys nothing.  Any other
    callable may block, so the call runs on cron's own bounded, daemon
    worker executor (:func:`_submit_factory_call`), never the loop's default
    pool, which sync actor bodies also check out of, bounded by the
    per-factory ``wait_for``, so a sync factory that blocks is cut at the
    deadline instead of freezing every timer on the loop (this bound and the
    caller's whole-tick deadline alike) while the tick holds the cron
    advisory lock.  A factory that RETURNS an awaitable keeps loop
    affinity: the awaitable is awaited back on the loop under the SAME
    per-factory deadline, not a second one, and when the budget is
    exhausted or the waiter leaves before that await finishes, the result
    is reclaimed rather than dropped: a returned coroutine is closed, and a
    returned Task or Future is cancelled on the loop that owns it, so no
    factory work outlives the grant.  ``BaseModel`` results are
    converted via ``.model_dump(mode="json")``, the same JSON-safe
    projection :meth:`~taskq.client.JobsClient.enqueue` stores, so a
    ``Decimal``, an enum, or a custom serialiser round-trips through the job
    payload identically whether a cron fire or a direct enqueue produced it;
    ``dict`` results are returned as-is.  Raises ``TypeError`` for
    unexpected return types.

    Thread-safety contract: a sync payload factory runs on a worker
    thread, it must be thread-safe and must not require the event loop;
    a coroutine factory keeps loop affinity.

    If no *payload_factory*, extracts ``static_payload`` from
    *raw_metadata*.  Returns ``{}`` if neither is set.

    Raises:
        TypeError: factory returned an unexpected type (not dict or
            BaseModel).
        TimeoutError: the factory's whole budget (default
            :data:`~taskq.constants.DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT`, or
            *timeout_s*) elapsed across module resolution, its call, and the
            awaitable it returned; the message names the factory and the budget.
        ImportError / AttributeError: propagated from :func:`_resolve_factory`.
        CronFactoryPoolRefusedError: the factory pool refused the call without
            running it: its queue is full, a worker thread could not be
            started, or admitting the call would let live and abandoned calls
            exceed the process-wide residue ceiling.
    """
    if payload_factory is not None:
        # ONE deadline for the whole factory, captured before module resolution
        # and either execution phase runs: a slow cold import, the call phase,
        # and the awaitable it returns all spend the same budget so none of
        # them can push past the tick's funded instant into its write reserve.
        budget_s = DEFAULT_CRON_PAYLOAD_FACTORY_TIMEOUT if timeout_s is None else timeout_s
        deadline_at = _loop_clock() + budget_s
        factory = _resolve_factory(payload_factory)
        if deadline_at - _loop_clock() <= 0:
            raise TimeoutError(
                f"cron payload factory {payload_factory!r} timed out after {budget_s:g}s: "
                "its whole budget was spent before the factory could run"
            )
        result: object
        if inspect.iscoroutinefunction(factory):
            # Calling a coroutine function builds a coroutine object and
            # runs no user code, so the loop is never at risk and the
            # call needs no thread at all.
            result = factory()
        else:
            # Called inline, a sync factory that blocks freezes every
            # timer on the loop, this deadline and the caller's
            # whole-tick asyncio.timeout alike, so the tick would hold
            # the cron advisory lock for as long as the factory blocks.
            loop = asyncio.get_running_loop()
            call, future = _submit_factory_call(factory, name=payload_factory)
            try:
                result = await _await_factory_bounded(
                    payload_factory,
                    asyncio.wrap_future(future, loop=loop),
                    deadline_at=deadline_at,
                    budget_s=budget_s,
                )
            except SystemExit as exc:
                raise SystemExitCarrierError(exc, source="cron payload factory") from exc
            except (Exception, asyncio.CancelledError):
                # Cancel the original future synchronously: cancellation of the
                # asyncio wrapper reaches it only through a later loop callback,
                # which can let a newly freed worker start the abandoned call.
                future.cancel()
                # The waiter is leaving (the per-factory deadline cut the
                # call, the caller's own deadline cancelled it, or the
                # factory raised). A call already parked on a thread, a
                # factory that never returns, is now residue nothing can
                # recall: count it so the submit path recognizes a
                # fully-stranded generation and retires it, and so the
                # process-wide ceiling sees it. ``waiter_gone`` closes the
                # race with the worker, which may claim the call between
                # here and the registry update in ``_run_factory_call``.
                with _factory_pool_lock:
                    call.waiter_gone = True
                    if call in _running_factory_calls:
                        _abandoned_factory_calls.add(call)
                # The call keeps running after this waiter leaves, and a sync
                # factory may still return an awaitable nobody will await.
                future.add_done_callback(_reclaim_abandoned_result)
                raise
        if inspect.isawaitable(result):
            # An awaitable-returning factory keeps loop affinity: its body
            # runs here, on the loop, under whatever is left of the budget
            # the call phase above shared with it.
            try:
                result = await _await_factory_bounded(
                    payload_factory,
                    result,
                    deadline_at=deadline_at,
                    budget_s=budget_s,
                )
            except SystemExit as exc:
                raise SystemExitCarrierError(exc, source="cron payload factory") from exc
        if isinstance(result, BaseModel):
            return result.model_dump(mode="json")
        if isinstance(result, dict):
            return cast(dict[str, object], result)
        raise TypeError(
            f"cron factory {payload_factory!r} returned "
            f"{type(result).__name__}; expected dict or BaseModel"
        )
    if isinstance(raw_metadata, dict):
        metadata = cast(dict[str, object], raw_metadata)
    elif raw_metadata:
        metadata = cast(dict[str, object], loads(str(raw_metadata)))
    else:
        metadata = {}
    static = metadata.get("static_payload")
    if isinstance(static, dict):
        return cast(dict[str, object], static)
    return {}


def compute_next_fire_after(
    cron_expr: str,
    timezone_name: str,
    after: datetime,
    dst_strategy: DstStrategy = "skip",
) -> list[datetime]:
    """Compute the next fire time(s) for *cron_expr* after *after*.

    Uses croniter. *after* should be timezone-aware; the
    result preserves the schedule's timezone.

    Raises:
        ValueError: *cron_expr* passes ``croniter.is_valid()`` but no
            calendar date can ever satisfy it (day 30 in February, day 31
            in a 30-day month), or the timezone name is unknown.  The
            message names the expression and the diagnosis; croniter's own
            ``CroniterBadDateError`` (a ``ValueError`` subclass carrying
            only "failed to find next date") is deliberately re-wrapped so
            every caller - the ``@cron`` decoration gate, the client's
            ``create_schedule``, the worker's registration pass and the
            tick's strike text in ``last_fire_error`` - surfaces the same
            self-describing error instead of a bare croniter line.

    The DST semantics (gap/overlap handling per *dst_strategy*) are
    documented on the implementation, :func:`_compute_next_fire_after_walking`.
    """
    from croniter import CroniterBadDateError

    # The "day-of-month field" blame below is asserted, not derived:
    # croniter's CroniterBadDateError carries no field attribution, and
    # day-of-month is the only field whose starvation (day 30 in
    # February, day 31 in a 30-day month) reaches this walk today.
    # Revisit the wording if a second field ever produces this error.
    try:
        return _compute_next_fire_after_walking(cron_expr, timezone_name, after, dst_strategy)
    except CroniterBadDateError as exc:
        raise ValueError(
            f"Invalid cron expression: {cron_expr!r} never matches any "
            "calendar date (the day-of-month field has no occurrence in "
            "the months the expression selects)"
        ) from exc


def _compute_next_fire_after_walking(
    cron_expr: str,
    timezone_name: str,
    after: datetime,
    dst_strategy: DstStrategy = "skip",
) -> list[datetime]:
    """The croniter walk behind :func:`compute_next_fire_after`.

    Uses croniter. *after* should be timezone-aware; the
    result preserves the schedule's timezone.

    DST handling:
      - **Gaps** (spring-forward): a cron match that falls inside a gap
        (e.g. 02:30 on a day where 02:00→03:00) fires once at the gap's
        END instant: the fire still happens that day, delayed by the
        gap's length.  This is croniter's own aware-seed resolution,
        the path every production seed reaches, and all three
        strategies share it (a gap has no fold pair, so ``allof``
        answers a single instant on a gap day).  Matches after the gap
        are unaffected.  The round-trip branch below is the defensive
        layer for a croniter that ever returns a nonexistent candidate:
        it advances such a candidate to the next valid cron match after
        it, and ``_check_gap`` minute-steps naive-walk answers out of
        the gap.
      - **Overlaps** (fall-back): croniter may return a local time that
        occurs twice (e.g. 01:30 on a day where 02:00→01:00). The
        overlap is detected by computing both the earlier and later UTC
        interpretations and checking that they differ. For ``skip`` and
        ``firstof``, the earlier (first) occurrence is used. For
        ``allof``, both occurrences are returned so the caller can
        enqueue a job for each. A fold-0 seed inside a repeated range is
        special under ``allof``: once the range's fold-0 matches are
        spent, the next owed fire is the fold-1 pass's first match, a
        wall time at or before the seed's that the naive walk cannot
        see, so it is computed directly. Under ``skip`` and
        ``firstof`` the repeated range counts as one slot at the earlier
        occurrence, so the walk's answer stands. A fold-1 seed inside
        the range is the mirror: every in-range wall match's earlier
        occurrence is spent, so under ``allof`` the next owed fire is
        the next in-range match's fold-1 occurrence, and under ``skip``
        and ``firstof`` the answer is the first match beyond the range
       , the naive walk alone would answer an instant at or before the
        seed.

    Returns a list of 1 or 2 datetimes. A single-element list is the
    normal case; a two-element list is returned only when
    ``dst_strategy='allof'`` and the fire time falls in a DST overlap.
    """
    # Lazy import: croniter (+ dateutil) costs ~16ms at import time and is
    # only needed on the cron-tick path, not for ``import taskq``.
    from croniter import croniter

    tz = validate_timezone(timezone_name)
    after_local = after.astimezone(tz)

    # A repeated range plays twice: its wall matches fire once as fold-0
    # instants, then the whole range re-plays as fold-1 instants.
    # croniter's walk sees only wall time, it finds every match
    # strictly after the seed's wall, but it cannot see the fold-1 pass
    # at all: those matches' walls sit at or before the seed's wall.
    # Only ``allof`` owes that pass, ``skip`` and ``firstof`` fire a
    # repeated range once, at the earlier occurrence, which the seed's
    # range has already given, so for those strategies the walk's
    # answer stands.  This is reachable whenever a leader outage or a
    # manual edit leaves ``next_fire_at`` inside the range: without
    # this branch the fold-1 pass is silently lost for a year.
    if dst_strategy == "allof":
        fold1_next = _next_fold1_fire(cron_expr, after_local, tz)
        if fold1_next is not None:
            return [fold1_next]

    # A fold-1 seed inside the range is the mirror image: every wall
    # match at or before the seed's wall has spent its earlier
    # occurrence, all of the range's fold-0 instants precede all of
    # its fold-1 instants, and the naive walk cannot express that
    # ordering.  It answers the next wall match's fold-0 interpretation
    # (an instant before the seed) or, under ``allof``, a pair whose
    # first member precedes the seed, a function named
    # ``compute_next_fire_after`` may never answer at or before its
    # seed.  ``allof`` owes the fold-1 occurrence of the next in-range
    # match; ``skip`` and ``firstof`` owe nothing further in the range
    # (each slot fires once, at the earlier occurrence, all spent), so
    # they advance to the first match beyond it.  A candidate outside
    # the seed's range, a later match, possibly in a later repeated
    # range, is ordered correctly by the ordinary walk below.
    if after_local.fold != 0:
        bounds = repeated_range_bounds(after_local, tz)
        if bounds is not None:
            range_start, range_end = bounds
            cr = croniter(cron_expr, after_local)
            candidate = cr.get_next(datetime)
            if candidate.tzinfo is None:
                candidate = candidate.replace(tzinfo=tz)
            if range_start <= candidate.replace(tzinfo=None) < range_end:
                if dst_strategy == "allof":
                    return [_fold_to_utc(candidate, tz, fold=1)]
                cr = croniter(cron_expr, candidate.replace(tzinfo=None))
                beyond = cr.get_next(datetime)
                while range_start <= beyond < range_end:
                    cr = croniter(cron_expr, beyond)
                    beyond = cr.get_next(datetime)
                return [_check_gap(beyond.replace(tzinfo=tz), tz)]

    cr = croniter(cron_expr, after_local)
    candidate = cr.get_next(datetime)

    if dst_strategy == "skip" and timezone_name == "UTC":
        return [candidate]

    if candidate.tzinfo is None:
        candidate = candidate.replace(tzinfo=tz)

    after_utc = after.astimezone(UTC)
    candidate_utc = candidate.astimezone(UTC)
    candidate_roundtrip = candidate_utc.astimezone(tz)

    is_gap = candidate_roundtrip.replace(second=0, microsecond=0) != candidate.replace(
        second=0, microsecond=0
    )
    if is_gap:
        cr2 = croniter(cron_expr, candidate_roundtrip)
        next_valid = cr2.get_next(datetime)
        if next_valid.tzinfo is None:
            next_valid = next_valid.replace(tzinfo=tz)
        return [_check_gap(next_valid, tz)]

    is_overlap = _is_ambiguous_time(candidate, tz)
    if is_overlap:
        if dst_strategy == "allof":
            earlier_utc = _fold_to_utc(candidate, tz, fold=0)
            later_utc = _fold_to_utc(candidate, tz, fold=1)
            return [earlier_utc, later_utc]
        earlier_utc = _fold_to_utc(candidate, tz, fold=0)
        if earlier_utc > after_utc:
            return [earlier_utc]
        # The candidate's earlier occurrence is at or before the seed: the
        # seed itself was that occurrence (the slot just fired at the
        # earlier instant, croniter answered the fold-1 replay). Under
        # ``skip``/``firstof`` the repeated range counts as one slot at the
        # earlier occurrence, so the replay is owed nothing -- returning the
        # fold-0 instant again would answer at or before the seed, the
        # fixed point that leaves ``next_fire_at`` unadvanced and re-fires
        # the schedule every tick through the rest of the repeated hour.
        # The next owed fire is the first match beyond the range, the same
        # answer a fold-1 seed inside the range already gets above.
        return [_first_match_beyond_repeated_range(cron_expr, candidate, tz)]

    return [candidate]


def _first_match_beyond_repeated_range(
    cron_expr: str, candidate: datetime, tz: ZoneInfo
) -> datetime:
    """The first *candidate expression* match after the repeated wall range
    that contains *candidate*'s wall time, as an aware instant in *tz*.

    Mirrors the beyond-range walk the fold-1 seed branch runs above: wall
    matches are found by a naive croniter walk (it cannot see folds), so
    matches inside the repeated range are stepped over explicitly until
    the answer lands beyond it. The result goes through
    :func:`_check_gap` so a walk that lands in a DST gap advances out of
    it rather than answering a wall time that does not exist.
    """
    from croniter import croniter

    bounds = repeated_range_bounds(candidate, tz)
    cr = croniter(cron_expr, candidate.replace(tzinfo=None))
    beyond = cr.get_next(datetime)
    if bounds is not None:
        range_start, range_end = bounds
        while range_start <= beyond < range_end:
            cr = croniter(cron_expr, beyond)
            beyond = cr.get_next(datetime)
    return _check_gap(beyond.replace(tzinfo=tz), tz)


def repeated_range_bounds(after_local: datetime, tz: ZoneInfo) -> tuple[datetime, datetime] | None:
    """The repeated (fall-back) wall range containing *after_local*'s wall
    time, as naive dated walls ``[start, end)``, or None when the wall is
    not ambiguous in *tz*.

    The bounds are walked from the wall rather than assumed hour-aligned:
    half-hour repeat zones (Lord Howe repeats 02:00→01:30) answer the
    same way full-hour zones do.
    """
    if not _is_ambiguous_time(after_local, tz):
        return None
    start = after_local.replace(tzinfo=None, second=0, microsecond=0)
    while _is_ambiguous_time((start - timedelta(minutes=1)).replace(tzinfo=tz), tz):
        start = start - timedelta(minutes=1)
    end = start + timedelta(minutes=1)
    while _is_ambiguous_time(end.replace(tzinfo=tz), tz):
        end = end + timedelta(minutes=1)
    return start, end


def _next_fold1_fire(
    cron_expr: str,
    after_local: datetime,
    tz: ZoneInfo,
) -> datetime | None:
    """The next fire the fold-1 (later) pass of a repeated range owes
    from a fold-0 seed inside it, or None when the ordinary walk already
    answers the next owed fire.

    A repeated range plays twice: its wall matches fire once as fold-0
    instants, then the whole range re-plays as fold-1 instants.  The
    naive walk sees only wall time, so it finds every match strictly
    after the seed's wall, the fold-0 pass's remaining matches, but
    it cannot see the fold-1 pass at all: those matches' walls sit at
    or before the seed's wall.  Once the fold-0 pass owes nothing more,
    the next owed fire is the fold-1 pass's first match, and only this
    computation can name it.  That match is the seed's own match's twin
    in the founding case (a single match in the range), the MATCH's
    twin, not the seed's, when the seed sits past it, and the
    range's first match when the seed sits late in the range.

    None (the walk answers) when the seed is not a fold-0 instant of a
    repeated range, when a fold-0 match still remains in the range ,
    the walk finds it and its own overlap branch returns its pair, or
    when the expression matches nothing in the range: the seed's own
    match, if any, already fired, and the walk's beyond-range answer
    stands.
    """
    from croniter import croniter

    if after_local.fold != 0:
        return None
    bounds = repeated_range_bounds(after_local, tz)
    if bounds is None:
        return None
    start, end = bounds
    naive = after_local.replace(tzinfo=None)
    nxt = croniter(cron_expr, naive).get_next(datetime)
    if nxt < end:
        return None
    first = croniter(cron_expr, start - timedelta(seconds=1)).get_next(datetime)
    if first >= end:
        return None
    return _fold_to_utc(first.replace(tzinfo=tz), tz, fold=1)


def _is_ambiguous_time(dt: datetime, tz: ZoneInfo) -> bool:
    """Return True if *dt*'s wall-clock time is ambiguous in *tz* (DST overlap)."""
    if dt.tzinfo is not tz:
        dt = dt.astimezone(tz)
    naive = dt.replace(tzinfo=None)
    try:
        dt0 = naive.replace(tzinfo=tz, fold=0)
        dt1 = naive.replace(tzinfo=tz, fold=1)
    except Exception:
        return False
    return dt0.astimezone(UTC) != dt1.astimezone(UTC)


def _fold_to_utc(dt: datetime, tz: ZoneInfo, fold: int) -> datetime:
    """Convert an ambiguous local *dt* to UTC using the given *fold* value."""
    naive = dt.replace(tzinfo=None)
    resolved = naive.replace(tzinfo=tz, fold=fold)
    return resolved.astimezone(tz)


def _check_gap(dt: datetime, tz: ZoneInfo) -> datetime:
    """Verify *dt* is not in a DST gap; if it is, advance one minute and retry."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    dt_utc = dt.astimezone(UTC)
    dt_roundtrip = dt_utc.astimezone(tz)
    if dt_roundtrip.replace(second=0, microsecond=0) != dt.replace(second=0, microsecond=0):
        from datetime import timedelta as _td

        advanced = dt + _td(minutes=1)
        return _check_gap(advanced, tz)
    return dt


@dataclass(frozen=True, slots=True)
class CronScheduleSpec:
    """Immutable specification for a cron schedule row.

    Created by the :func:`cron` decorator or constructed directly for
    ``register_cron()``. ``owner``, ``definition_owner``, and ``overlap`` are
    validated at construction time (``__post_init__``), while ``cron_expr``,
    ``timezone``, ``dst_strategy``, and ``payload_factory``/``static_payload``
    mutual exclusion are validated at registration (:func:`cron` /
    :func:`~taskq.scheduler.register_cron`).

    ``dst_strategy`` controls how DST gaps and overlaps are handled.
    See :data:`DstStrategy` for the semantics of each strategy.

    ``overlap`` controls whether a due fire is suppressed while a job from
    the same schedule is still active. ``"allow"`` (default) keeps today's
    behaviour; ``"skip"`` suppresses the fire until the schedule has no
    ``pending``, ``scheduled``, or ``running`` job, advancing the next fire
    without recording a failure strike. See :data:`CronOverlap`.

    ``owner`` controls who owns the schedule's enable/disable lifecycle:

    * ``"code"`` (default): the schedule is declared by a ``@cron`` decorator
      and the worker registration pass owns the enable state at startup. A
      schedule the cron loop auto-disabled on a *transient* failure blip is
      re-enabled when the code re-declares the schedule (the boot is proof
      the declaration is live again); an operator's deliberate disable is
      never reverted.
    * ``"operator"``: an operator owns the lifecycle (a schedule created
      through ``JobsClient.create_schedule``). The registration pass never
      re-enables it, whatever disabled it.

    ``definition_owner`` is orthogonal to ``owner`` and controls whether worker
    startup converges an existing row's definition columns (``cron_expr``,
    ``timezone``, ``dst_strategy``, ``overlap``, ``payload_factory``,
    ``identity_key``, and ``metadata["static_payload"]``):

    * ``"operator"`` (default): create-only, skip-on-conflict with drift
      warnings when the stored row differs from the code declaration.
    * ``"code"``: atomically converge the stored definition on conflict while
      preserving ``enabled``, ``disabled_by``, failure counters, and unrelated
      metadata keys, recomputing ``next_fire_at`` only when ``cron_expr``,
      ``timezone``, or ``dst_strategy`` actually changed.
    """

    actor: str
    cron_expr: str
    timezone: str = "UTC"
    dst_strategy: DstStrategy = "skip"
    payload_factory: str | None = None
    static_payload: dict[str, object] | None = None
    name: str = ""
    identity_key: IdentityKey | None = None
    enabled: bool = True
    owner: CronScheduleOwner = "code"
    definition_owner: CronDefinitionOwner = "operator"
    # Appended to preserve the positional constructor layout of existing callers.
    overlap: CronOverlap = "allow"
    """Stored active-job suppression mode: ``"allow"`` or ``"skip"``."""

    def __post_init__(self) -> None:
        validate_cron_overlap(self.overlap)
        validate_cron_owner(self.owner)
        if self.definition_owner not in _CRON_DEFINITION_OWNERS:
            raise ValueError(
                f"Invalid definition_owner: {self.definition_owner!r}; "
                f"valid definition owners are {sorted(_CRON_DEFINITION_OWNERS)}"
            )


@dataclass(frozen=True, slots=True)
class ScheduleHandle:
    """Immutable handle for a cron schedule, returned by ``JobsClient`` methods.

    The handle fields are a point-in-time snapshot of schedule state, including
    ``overlap`` (the stored active-job suppression mode, ``"allow"`` or
    ``"skip"``). Async methods delegate to the ``Backend`` injected at construction time
    (not part of the public ``__init__`` signature) via ``ScheduleUpdateArgs``.
    ``enable()`` passes ``ScheduleUpdateArgs(enabled=True)``; the backend
    resets ``consecutive_failures=0``, ``last_fire_error=NULL`` and
    ``disabled_by=NULL`` when ``enabled=True`` is set. ``disable()`` passes
    ``enabled=False``, which stamps ``disabled_by='operator'``: a deliberate
    disable is operator intent, and the worker's startup registration pass
    reverts only the cron loop's own ``'auto'`` marker.
    """

    schedule_id: UUID
    actor: str
    cron_expr: str
    timezone: str
    enabled: bool
    next_fire_at: datetime
    _backend: Backend = field()
    dst_strategy: DstStrategy = "skip"
    name: str = ""
    identity_key: IdentityKey | None = None
    # Appended to preserve the positional constructor layout of existing callers.
    overlap: CronOverlap = "allow"
    """Stored active-job suppression mode: ``"allow"`` or ``"skip"``."""

    async def disable(self) -> None:
        """Disable this schedule.

        Writes ``disabled_by='operator'`` alongside ``enabled=false``: a
        deliberate disable is operator intent, recorded so the worker's
        startup registration pass never reverts it (only the cron loop's
        own auto-disable is recoverable, see :class:`CronScheduleSpec`).
        """
        await self._backend.update_schedule(
            self.schedule_id,
            ScheduleUpdateArgs(enabled=False),
        )

    async def enable(self) -> None:
        await self._backend.update_schedule(
            self.schedule_id,
            ScheduleUpdateArgs(enabled=True),
        )

    async def delete(self) -> None:
        await self._backend.delete_schedule(self.schedule_id)


def _resolve_actor_name(actor: str | ActorRef[Any, Any]) -> str:
    """The stored actor name for a typed ref or a plain name string."""
    return actor.name if isinstance(actor, ActorRef) else actor


def _serialize_static_payload(
    static_payload: BaseModel | dict[str, object] | None,
    *,
    actor: str | ActorRef[Any, Any] | None = None,
) -> dict[str, object] | None:
    """The JSON-safe static payload a schedule row stores.

    With a typed ``ActorRef`` the payload is validated against that
    actor's payload model (``PayloadValidationError`` on a wrong model or
    an invalid field) and serialised from the validated model, so defaults
    and coercions match the payload the actor receives at fire time. JSON
    mode keeps ``Decimal``, enums, dates, and custom serialisers identical
    to ``JobsClient.enqueue``. Without an actor model to validate against
    (a string actor name, or ``update_schedule``, which is keyed by schedule
    id and passes no actor) a ``BaseModel`` is still serialised in JSON mode
    and a ``dict`` is stored unchanged. ``None`` stays ``None`` without
    running any validator, so a schedule created now for a later payload
    never invokes user model validators at declaration time.
    """
    if static_payload is None:
        return None
    if isinstance(actor, ActorRef):
        validated = validate_actor_payload(actor.payload_type, static_payload, actor.name)
        return validated.model_dump(mode="json")
    if isinstance(static_payload, BaseModel):
        return static_payload.model_dump(mode="json")
    return static_payload


@overload
def cron[P: BaseModel](
    expression: str,
    actor: ActorRef[P, Any],
    *,
    static_payload: P,
    payload_factory: None = None,
    name: str = "",
    identity_key: IdentityKey | None = None,
    timezone: str = "UTC",
    dst_strategy: DstStrategy = "skip",
    overlap: CronOverlap = "allow",
    enabled: bool = True,
    definition_owner: CronDefinitionOwner = "operator",
) -> CronScheduleSpec: ...


@overload
def cron[P: BaseModel](
    expression: str,
    actor: ActorRef[P, Any],
    *,
    payload_factory: str | Callable[[], P | Awaitable[P]],
    static_payload: None = None,
    name: str = "",
    identity_key: IdentityKey | None = None,
    timezone: str = "UTC",
    dst_strategy: DstStrategy = "skip",
    overlap: CronOverlap = "allow",
    enabled: bool = True,
    definition_owner: CronDefinitionOwner = "operator",
) -> CronScheduleSpec: ...


@overload
def cron[P: BaseModel](
    expression: str,
    actor: ActorRef[P, Any],
    *,
    payload_factory: None = None,
    static_payload: None = None,
    name: str = "",
    identity_key: IdentityKey | None = None,
    timezone: str = "UTC",
    dst_strategy: DstStrategy = "skip",
    overlap: CronOverlap = "allow",
    enabled: bool = True,
    definition_owner: CronDefinitionOwner = "operator",
) -> CronScheduleSpec: ...


@overload
def cron(
    expression: str,
    actor: str,
    *,
    payload_factory: str | PayloadFactoryCallable | None = None,
    static_payload: BaseModel | dict[str, object] | None = None,
    name: str = "",
    identity_key: IdentityKey | None = None,
    timezone: str = "UTC",
    dst_strategy: DstStrategy = "skip",
    overlap: CronOverlap = "allow",
    enabled: bool = True,
    definition_owner: CronDefinitionOwner = "operator",
) -> CronScheduleSpec: ...


def cron(
    expression: str,
    actor: str | ActorRef[Any, Any],
    *,
    payload_factory: str | PayloadFactoryCallable | None = None,
    static_payload: BaseModel | dict[str, object] | None = None,
    name: str = "",
    identity_key: IdentityKey | None = None,
    timezone: str = "UTC",
    dst_strategy: DstStrategy = "skip",
    overlap: CronOverlap = "allow",
    enabled: bool = True,
    definition_owner: CronDefinitionOwner = "operator",
) -> CronScheduleSpec:
    """Declare a cron schedule and auto-register it.

    Validates *expression* via ``croniter.is_valid()`` and then a
    landability walk: an expression that is syntactically valid but
    matches no calendar date (day 30 in February, day 31 in a 30-day
    month) also raises :class:`ValueError`.  Raises
    :class:`ValueError` if both *payload_factory* and *static_payload*
    are provided, or if *timezone*, *dst_strategy*, *overlap*, or
    *definition_owner* is invalid.

    *actor* is either an :class:`~taskq.actor.ActorRef` symbol or the
    actor's registered name. With a typed ref, static typing checks
    *static_payload* against that actor's payload model and a *payload_factory*
    callable against returning that model (or an awaitable of it); at runtime
    *static_payload* also accepts a raw ``dict`` that validates against the
    actor's model. A payload that does not validate against the actor's model
    raises :class:`~taskq.exceptions.PayloadValidationError` at declaration
    time.

    *payload_factory* is either a dotted path string or a module-level
    callable that returns the payload (or an awaitable of it). Only the
    resolved dotted path is stored, so a lambda, closure, bound method, or
    callable instance is rejected with :class:`ValueError`: the worker
    could not import it.

    The returned :class:`CronScheduleSpec` is registered via
    :func:`~taskq.scheduler.register_cron` at decoration time so
    decorated schedules are auto-discovered at worker startup without
    any explicit ``register_cron()`` call.

    By default (``definition_owner="operator"``), startup auto-discovery is
    **create-only, skip-on-conflict** and logs drift warnings when the stored
    row differs from the code declaration. Passing ``definition_owner="code"``
    opts into converging the stored definition columns on worker boot while
    preserving ``enabled``, ``disabled_by``, failure counters, and unrelated
    metadata keys.

    Args:
        dst_strategy: How to handle DST gaps and overlaps.
            ``skip`` (default) advances past gaps, uses the first
            occurrence in overlaps. ``firstof`` explicitly selects the
            earlier wall-clock time in overlaps. ``allof`` fires at
            both occurrences in overlaps (the caller receives two
            datetimes from ``compute_next_fire_after``).
        overlap: Whether a due fire is suppressed while a job from the
            same schedule is active. ``allow`` (default) enqueues every
            due fire; ``skip`` suppresses the fire while a job stamped
            with this schedule's id is ``pending``, ``scheduled``, or
            ``running``.
        definition_owner: Controls whether worker startup leaves existing
            definitions untouched (``"operator"``, default) or converges
            them to match the declaration (``"code"``).
    """
    validate_cron_expr(expression)
    if payload_factory is not None and static_payload is not None:
        raise ValueError(
            "payload_factory and static_payload are mutually exclusive; "
            "provide one or the other, not both"
        )
    spec = CronScheduleSpec(
        actor=_resolve_actor_name(actor),
        cron_expr=expression,
        timezone=timezone,
        dst_strategy=dst_strategy,
        overlap=overlap,
        payload_factory=_resolve_payload_factory_path(payload_factory),
        static_payload=_serialize_static_payload(static_payload, actor=actor),
        name=name,
        identity_key=identity_key,
        enabled=enabled,
        definition_owner=definition_owner,
    )
    from taskq.scheduler import register_cron

    register_cron(spec)
    return spec

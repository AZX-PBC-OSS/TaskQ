"""The shared primitives of the dispatch-admission test suites.

The suites that pin queue-cap admission (the PostgreSQL claim-routing
suite, the in-memory twin, and the workflow fleet gate) each need the
same harness pieces: a marker payload with a queue-observing handler,
the minimal ``WorkerDeps`` double, the DI-wired ``dispatch_one_job``
driver, and the PostgreSQL queue-cap setup. One module owns them now,
following ``tests/_di_scopes.py`` and ``tests/_job_record.py``; each
suite's own choreography (fleet moves, workflow apps, the in-memory
clock domain) stays local to its test file.

``actor_config`` and ``lease`` are required at every call site on
purpose: the suites differ deliberately in denial-backoff jitter (the
PostgreSQL routing suite's ``fleet_actor_config()`` pins ``jitter=0.0``
so denial scheduling stays deterministic; the in-memory twin runs
``RetryPolicy()``'s default) and in cap lease duration, and a default
here would silently re-key whichever suite adopted it without turning
an assertion red.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq.actor import ActorRef
from taskq.backend._protocol import AttemptOutcome, Backend, JobId, JobRow
from taskq.backend.clock import Clock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.ratelimit._provider import register_rate_limit_registry
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import ActorConfigLike, RetryPolicy
from taskq.settings import WorkerSettings
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import WorkerDeps
from taskq.worker.dispatch import dispatch_one_job
from taskq.worker.queue_ops import set_queue_max_concurrent
from taskq.worker.shutdown import ShutdownPhase
from tests._di_scopes import BootstrappedScopes

__all__ = [
    "FakeWorkerDeps",
    "QueueObservingHandler",
    "dispatch_claimed_row",
    "register_pg_queue_cap",
]


class MarkerPayload(BaseModel):
    """The payload the admission handler validates: a job's own marker."""

    marker: str = ""


class QueueObservingHandler:
    """Shared observation state and the async handler dispatched for it.

    ``run`` is a bound method, the call shape the DI solver introspects
    for every actor registered on a worker. It records the queue each
    run's context named (``observed_queue``) and can hold one job open
    (``hold_job_id``) so a sibling dispatch meets a genuinely occupied
    cap slot instead of racing an empty one. ``live`` / ``peak`` are the
    concurrency observation a cap assertion reads: incremented on entry
    and decremented on exit, so ``peak`` is how many of this actor's
    jobs ever ran at the same instant.
    """

    def __init__(self, hold_job_id: JobId | None = None) -> None:
        self.hold_job_id = hold_job_id
        self.holding = asyncio.Event()
        self.release = asyncio.Event()
        self.observed_queue: dict[JobId, str] = {}
        self.live = 0
        self.peak = 0

    async def run(self, payload: MarkerPayload, ctx: JobContext[MarkerPayload]) -> None:
        del payload
        self.observed_queue[ctx.job_id] = ctx.queue
        self.live += 1
        self.peak = max(self.peak, self.live)
        try:
            if self.hold_job_id is not None and ctx.job_id == self.hold_job_id:
                self.holding.set()
                await self.release.wait()
        finally:
            self.live -= 1


class FakeWorkerDeps:
    """The ``WorkerDeps`` fields the dispatch path reads, with no PG pool,
    no slot pool, and no Redis: the unit-suite stand-in for a worker.

    Field types mirror :class:`taskq.worker.deps.WorkerDeps` itself —
    ``shutdown_started_at`` is the monotonic ``float | None``, not a
    datetime — so a dispatch reading a field off this double sees the
    same shape production hands it.
    """

    def __init__(self, *, settings_overrides: Mapping[str, str] | None = None) -> None:
        self.active_jobs = ActiveJobRegistry()
        self.worker_pool: asyncpg.Pool | None = None
        self.slot_pool: asyncpg.Pool | None = None
        # Mirrors WorkerDeps.shutdown_phase's default: the consumer's
        # cancel handler reads it on every cancellation, so a worker not
        # shutting down must carry the faithful ShutdownPhase.NONE, not
        # omit the attribute.
        self.shutdown_phase: ShutdownPhase = ShutdownPhase.NONE
        self.shutdown_started_at: float | None = None
        # Mirrors WorkerDeps.slot_pool_connection_init: None = this pool's
        # connections are not known to carry the registration's hook (the
        # injected-pool shape every slot-pool test drives).
        self.slot_pool_connection_init: Callable[[asyncpg.Connection], Awaitable[None]] | None = (
            None
        )
        self.pending_publish_tasks: set[asyncio.Task[None]] = set()
        # Why load_from_dict, not WorkerSettings(): the bare constructor
        # skips post_load, leaving every field None - including the ones
        # the consumer reads on the success path (result_max_bytes).
        # *settings_overrides* narrow the double further, e.g.
        # ``TASKQ_MAX_CONCURRENCY`` to give it one consumer slot and keep
        # a denial's local re-probe budget short and deterministic.
        self.settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://taskq:taskq@127.0.0.1:1/taskq",
                **(settings_overrides or {}),
            }
        )
        self.settings.worker_group = "default"
        self.redis_client: Any | None = None
        self.redis_client_registered_in_di = False
        self.progress_buffers: dict[UUID, Any] = {}
        self.disowned_jobs: set[UUID] = set()


async def dispatch_claimed_row(
    *,
    backend: Backend,
    deps: WorkerDeps,
    job: JobRow,
    worker_id: UUID,
    actor_name: str,
    actor_queue: str,
    handler: QueueObservingHandler,
    registry: RateLimitRegistry,
    clock: Clock,
    actor_config: ActorConfigLike,
) -> AttemptOutcome:
    """Run one claimed row through the worker's DI dispatch path.

    *actor_config* is required: the suites sharing this driver pin
    different denial-backoff jitters, and a default would silently
    re-key one of them (see the module docstring).
    """
    di_registry = ProviderRegistry()
    register_rate_limit_registry(di_registry, registry)
    actor_ref: ActorRef[MarkerPayload, None] = ActorRef(
        name=actor_name,
        queue=actor_queue,
        fn=handler.run,
        wants_ctx=True,
        dependencies={},
        payload_type=MarkerPayload,
        result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; the dispatch path never reads the adapter for these outcomes.
        retry=RetryPolicy(),
        result_ttl=None,
    )
    async with BootstrappedScopes(di_registry, settings=deps.settings) as scopes:
        return await dispatch_one_job(
            backend=backend,
            deps=deps,
            job=job,
            worker_id=worker_id,
            registry=scopes.registry,
            process_scope=scopes.process_scope,
            thread_scope=scopes.thread_scope,
            loop_scope=scopes.loop_scope,
            actor_ref=actor_ref,  # type: ignore[arg-type]  # Why: ActorRef[MarkerPayload, None] cannot widen to the BaseModel-generic parameter pyright infers; the runtime contract is sound.
            actor_config=actor_config,
            clock=clock,
            active_jobs=deps.active_jobs,
            enqueuer=SubJobEnqueuer(
                backend=backend,
                loop_scope_resolved=None,
                worker_pool=deps.worker_pool,
            ),
        )


async def register_pg_queue_cap(
    pool: asyncpg.Pool,
    schema: str,
    queue: str,
    *,
    slots: int,
    lease: timedelta,
    registry: RateLimitRegistry,
) -> ConcurrencyReservation:
    """Store *queue*'s ``max_concurrent`` cap and register it in *registry*
    as the worker's refresh loop would, backed by the real
    ``reservation_slots`` bucket (the queue row and its slot bucket are
    one write). *lease* is required: each suite keeps its own cap lease
    duration, and a default would silently re-key one of them.
    """
    async with pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, slots, schema=schema)
    reservation = ConcurrencyReservation(
        name=queue_concurrency_reservation_name(queue),
        slots=slots,
        lease=lease,
        schema=schema,
    )
    registry.register_queue_cap_reservation(reservation)
    return reservation
